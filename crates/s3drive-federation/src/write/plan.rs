//! What one put decided before a byte moves: the plan, its admission and its placement.
//!
//! Steps 1 to 3 of the write order the parent module documents. Nothing here writes: the
//! two planners read the pool, the capacity view and the routing table and hand back a
//! [`Plan`] the landing half executes.
//!
//! Both planners take the store state snapshot they decide against, and every copy
//! target keeps the member store that was current in that snapshot: a reload that
//! swaps the store mid-write does not change where this write lands.

use std::sync::Arc;

use s3drive_capacity::{AdmissionRequest, PoolLimits, admit, member_total};
use s3drive_catalog::federation::journal::IntentDetail;
use s3drive_catalog::federation::ledger::MemberLimit;
use s3drive_catalog::federation::{LocationRole, ObjectOrigin};
use s3drive_core::ObjectKey;
use s3drive_pool::{
    Filter, MemberId, Placement, PlacementCandidate, PlacementDecision, PlacementError,
    PlacementReason, PlacementRequest, Pool, ResolvedReplication,
};
use s3drive_storage::StorageError;

use crate::{CapacityView, FederatedStore, MemberStore, StoreState, router::ObjectRoute};

use super::admission_refused;

/// One planned copy.
pub(super) struct CopyTarget {
    pub(super) member: MemberId,
    /// the member's store from the snapshot this plan was decided against: the write
    /// lands on this adapter even if a reload swaps the store while it runs
    pub(super) member_store: Arc<MemberStore>,
    /// the key the member really stores
    pub(super) physical_key: String,
    pub(super) role: LocationRole,
    /// the member's own etag the catalog recorded for this copy — the only thing a
    /// conditional overwrite can send back
    pub(super) recorded_etag: Option<String>,
}

/// The plan a put lands.
pub(super) struct Plan {
    /// the federation key every copy belongs to
    pub(super) key: String,
    /// the pool description the plan was decided under (policy, epoch)
    pub(super) pool: Arc<Pool>,
    pub(super) targets: Vec<CopyTarget>,
    /// the members that already hold a copy of this key, whether or not this write can
    /// reach them. An overwrite rewrites every copy it can, and a copy it cannot reach
    /// keeps the previous revision's bytes: the row is what has to say so.
    pub(super) previous_copies: Vec<String>,
    /// the revision the caller's condition is checked against; `0` means "no live row"
    pub(super) version: u64,
    /// where the object row came from, kept as it was on an overwrite
    pub(super) origin: ObjectOrigin,
    /// was there no live row before this put?
    pub(super) created: bool,
    /// copies the policy asked for
    pub(super) copies_expected: u8,
    /// why these copies were chosen, stored on every intent
    pub(super) detail: IntentDetail,
}

/// A new key: admission, then placement, one decision per copy.
pub(super) fn create_plan(
    store: &FederatedStore,
    state: &StoreState,
    key: &ObjectKey,
    size: u64,
    view: &CapacityView,
    limits: &PoolLimits,
) -> Result<Plan, StorageError> {
    let pool = Arc::clone(&state.pool);
    let path = store.path_of(key);
    let copies = pool.resolve_replication(path.as_deref());

    // step 2, the pool-wide question: "is there room for these bytes anywhere at all".
    // The per-copy admission in `write_copy` asks the member that was chosen; this one
    // refuses early, with the pool's number, when nothing has room.
    admit(&AdmissionRequest {
        limits,
        members: &view.members,
        target: None,
        bytes: size,
    })
    .map_err(|error| admission_refused(key, size, &error))?;

    // step 3: placement, once per copy, excluding the members already taken so two
    // copies cannot land on one member — the table would collapse them into one row and
    // the copy promise would be a lie
    let candidates = crate::candidates::of(&pool, view, limits);
    let mut targets = Vec::with_capacity(usize::from(copies.copies.max(1)));
    let mut taken: Vec<MemberId> = Vec::new();
    let mut detail = IntentDetail {
        copies: Some(copies.copies),
        failure_domain: Some(copies.failure_domain.as_str().to_owned()),
        epoch: Some(pool.epoch),
        ..IntentDetail::default()
    };

    for index in 0..copies.copies.max(1) {
        let reason = if index == 0 {
            PlacementReason::NewObject
        } else {
            PlacementReason::Replica
        };
        let decision = choose(
            &pool,
            state.placement.as_ref(),
            key,
            size,
            path.as_deref(),
            &copies,
            reason,
            &taken,
            &candidates,
            view,
        )?;
        if index == 0 {
            detail.rule = Some(decision.rule.to_string());
            detail.strategy = Some(decision.strategy.as_str().to_owned());
            detail.candidates = Some(decision.candidates);
            detail.considered = Some(decision.considered);
        }
        let member_store =
            state
                .member(&decision.member)
                .ok_or_else(|| StorageError::Unavailable {
                    member: decision.member.as_str().to_owned(),
                    reason: "the pool has no store for this member".to_owned(),
                })?;
        taken.push(decision.member.clone());
        targets.push(CopyTarget {
            member: decision.member,
            member_store,
            // the pool key is the physical key: a member's own prefix is the adapter's
            // business, and the digest derivation the schema mentions has no owner yet
            physical_key: key.as_str().to_owned(),
            role: if index == 0 {
                LocationRole::Primary
            } else {
                LocationRole::Replica
            },
            recorded_etag: None,
        });
    }

    Ok(Plan {
        key: key.as_str().to_owned(),
        pool,
        targets,
        previous_copies: Vec::new(),
        version: 0,
        origin: ObjectOrigin::Created,
        created: true,
        copies_expected: copies.copies.max(1),
        detail,
    })
}

/// A live object: its own copies decide, and placement is not asked.
pub(super) fn overwrite_plan(
    state: &StoreState,
    object: &ObjectRoute,
) -> Result<Plan, StorageError> {
    if object.copies.is_empty() {
        return Err(StorageError::InvalidRequest(format!(
            "the catalog holds {} live at version {} with no copy at all; \
             run a verify pass before writing over it",
            object.object.key, object.object.version
        )));
    }

    // the primary first: it is the copy a read prefers and the one the revision is named
    // for, then the replicas in the catalog's own order
    let primary = object
        .copies
        .iter()
        .position(|copy| copy.role == LocationRole::Primary);
    let ordered = primary
        .into_iter()
        .chain((0..object.copies.len()).filter(|index| Some(*index) != primary))
        .filter_map(|index| object.copies.get(index));

    let mut targets: Vec<CopyTarget> = Vec::new();
    for copy in ordered {
        // a row on a member this store was not built with cannot be written; it is not
        // dropped silently, and the object is reported degraded by the copy count
        let Ok(member) = MemberId::new(copy.member_id.clone()) else {
            tracing::warn!(
                key = %object.object.key,
                member = %copy.member_id,
                "the catalog records a copy member id the pool cannot spell; \
                 this overwrite leaves that copy alone"
            );
            continue;
        };
        let Some(member_store) = state.member(&member) else {
            tracing::warn!(
                key = %object.object.key,
                member = %copy.member_id,
                "the catalog holds a copy on a member this store has no adapter for; \
                 this overwrite leaves it stale"
            );
            continue;
        };
        targets.push(CopyTarget {
            member,
            member_store,
            physical_key: copy.physical_key.clone(),
            role: copy.role,
            recorded_etag: copy.member_etag.clone(),
        });
    }
    if targets.is_empty() {
        return Err(StorageError::Unavailable {
            member: "(no copy)".to_owned(),
            reason: format!(
                "every copy of {} lives on a member this store was not built with",
                object.object.key
            ),
        });
    }

    Ok(Plan {
        key: object.object.key.clone(),
        pool: Arc::clone(&state.pool),
        targets,
        // every copy the object had, including the ones this write has no adapter for:
        // a copy nobody rewrote is not a copy of the revision this put publishes
        previous_copies: object
            .copies
            .iter()
            .map(|copy| copy.member_id.clone())
            .collect(),
        version: object.object.version,
        origin: object.object.origin,
        created: false,
        copies_expected: object.object.copies_expected,
        detail: IntentDetail {
            strategy: Some("in-place".to_owned()),
            copies: Some(object.object.copies_expected),
            epoch: Some(state.pool.epoch),
            ..IntentDetail::default()
        },
    })
}

/// One placement question.
#[allow(clippy::too_many_arguments)]
fn choose(
    pool: &Pool,
    placement: &dyn Placement,
    key: &ObjectKey,
    size: u64,
    path: Option<&str>,
    copies: &ResolvedReplication,
    reason: PlacementReason,
    taken: &[MemberId],
    candidates: &[PlacementCandidate],
    view: &CapacityView,
) -> Result<PlacementDecision, StorageError> {
    let mut request =
        PlacementRequest::new_object(key, size).with_strategy(pool.placement.default_strategy);
    request.path = path;
    request.copies = copies.copies;
    request.domain = copies.failure_domain;
    // a pool write always carries a condition (one writer per pool is a promise), so a
    // member that cannot honour one is
    // not a candidate — this is what keeps a conditional write off a member that would
    // silently ignore it
    request.require_condition = true;
    request.exclude = taken.to_vec();
    request.reason = reason;

    placement
        .choose(&request, candidates)
        .map_err(|error| placement_refused(key, size, error, view.totals.free))
}

/// The ledger's ceiling and floor for one member.
pub(super) fn member_limit(
    view: &CapacityView,
    limits: &PoolLimits,
    member: &MemberId,
) -> MemberLimit {
    let total = view
        .member(member)
        .and_then(|row| member_total(&row.capacity, limits));
    match total {
        Some(total) => MemberLimit::of(total).with_reserve(limits.reserve),
        None => MemberLimit::undeclared().with_reserve(limits.reserve),
    }
}

/// Refusals of the placement chooser.
fn placement_refused(key: &ObjectKey, size: u64, error: PlacementError, free: u64) -> StorageError {
    match &error {
        PlacementError::NoCandidate { reason, .. } if reason.contains(Filter::Capacity) => {
            StorageError::InsufficientCapacity {
                member: "(the pool)".to_owned(),
                needed: size,
                free,
            }
        }
        _ => StorageError::InvalidRequest(format!(
            "no member can take {} ({size} bytes): {error}",
            key.as_str()
        )),
    }
}
