//! Where a new multipart upload's bytes will land, and what revision it started over.
//!
//! Placement is one decision, made once, for a key the pool does not hold. A key it does
//! hold is not a placement question at all: an overwrite goes back to the member that
//! already has the object, under the key it already has (§5.6), because moving a live
//! object is the rebalancer's decision and never a write's.

use s3drive_pool::{
    MemberId, PlacementCandidate, PlacementError, PlacementReason, PlacementRequest, RuleRef,
    Strategy,
};

use super::{capacity_error, corrupt_member, object_row, storage_from_store};
use crate::FederatedStore;
use crate::router::{self, Route};
use s3drive_capacity::free_of;
use s3drive_catalog::federation::LocationRole;
use s3drive_core::ObjectKey;
use s3drive_storage::StorageError;

/// Where the bytes of a new upload will go, and what revision the object is at.
pub(super) struct Target {
    /// The member the upload lives on.
    pub(super) member: MemberId,
    /// The key that member stores the object at.
    pub(super) physical_key: String,
    /// The revision the upload expects to produce over, when the object has one.
    pub(super) expected_version: Option<u64>,
}

/// Decide the member and the physical key for a new upload.
///
/// `now` is the instant `create_multipart` read once and passes down; nothing here asks the
/// host what time it is.
///
/// # Errors
///
/// [`StorageError::InvalidRequest`] for a control key or a live object with no copy;
/// [`StorageError::Provider`] with the code `placement` when no member can take the
/// object, or `catalog`/`capacity` when the numbers behind the decision cannot be read.
pub(super) async fn place(
    store: &FederatedStore,
    key: &ObjectKey,
    now: u64,
) -> Result<Target, StorageError> {
    match router::route(store, key)
        .await
        .map_err(storage_from_store)?
    {
        Route::Object(object) => {
            let primary = object
                .copies
                .iter()
                .find(|copy| copy.role == LocationRole::Primary)
                .or_else(|| object.copies.first())
                .ok_or_else(|| {
                    StorageError::InvalidRequest(format!(
                        "{} is a live object with no recorded copy, so there is nothing to \
                         overwrite",
                        key.as_str()
                    ))
                })?;
            Ok(Target {
                member: MemberId::new(primary.member_id.clone())
                    .map_err(|error| corrupt_member(&primary.member_id, error))?,
                physical_key: primary.physical_key.clone(),
                expected_version: Some(object.object.version),
            })
        }
        Route::Control(control) => Err(StorageError::InvalidRequest(format!(
            "{} is a control key of member {}; it never takes a multipart upload",
            key.as_str(),
            control.member.as_str()
        ))),
        Route::Unknown => {
            let candidates = candidates(store, now).await?;
            let path = store.path_of(key);
            let rule = path
                .as_deref()
                .map(|path| store.pool().resolve_rule(path))
                .unwrap_or(RuleRef::Default);
            let replication = store.pool().resolve_replication(path.as_deref());
            let request = PlacementRequest {
                key,
                // "not known yet" in the pool crate's own words: a file still being written
                // has no size, and a request that invented one would be filtered against a
                // number nobody measured
                size: 0,
                path: path.as_deref(),
                strategy: strategy_of(store, rule),
                copies: replication.copies,
                domain: replication.failure_domain,
                require_condition: true,
                exclude: Vec::new(),
                reason: PlacementReason::NewObject,
            };
            let decision = store.placement().choose(&request, &candidates).map_err(
                |error: PlacementError| StorageError::Provider {
                    code: Some("placement".to_owned()),
                    message: error.to_string(),
                },
            )?;
            // a tombstone keeps the version it was deleted at and a create after it has to
            // move forward, so the expectation is the row's number, not "nothing"
            let expected_version = object_row(store, key).await?.map(|row| row.version);
            Ok(Target {
                member: decision.member,
                physical_key: key.as_str().to_owned(),
                expected_version,
            })
        }
    }
}

/// The strategy a rule resolves to, or the policy's default.
fn strategy_of(store: &FederatedStore, rule: RuleRef) -> Strategy {
    let policy = &store.pool().placement;
    policy
        .rule(rule)
        .map_or(policy.default_strategy, |rule| rule.strategy)
}

/// Every member the pool holds, as the placement chooser wants them.
///
/// The numbers come from the store's capacity source — the same one `pool status` reads —
/// so placement and the per-part room check cannot disagree about how full a member is.
async fn candidates(
    store: &FederatedStore,
    now: u64,
) -> Result<Vec<PlacementCandidate>, StorageError> {
    let limits = store.capacity().limits();
    let view = store
        .capacity()
        .view(now)
        .map_err(|error| capacity_error(&error))?;
    let mut candidates = Vec::with_capacity(view.members.len());
    for member in &view.members {
        let Some(spec) = store.pool().member(&member.capacity.id) else {
            continue;
        };
        candidates.push(PlacementCandidate {
            id: member.capacity.id.clone(),
            health: member.health,
            lifecycle: member.lifecycle,
            free: free_of(&member.capacity, &limits),
            total: s3drive_capacity::member_total(&member.capacity, &limits),
            weight: spec.weight,
            // the placement engine feeds this from real calls; this path made none
            latency_ema_micros: None,
            cost_micros_per_gib_month: spec
                .cost
                .has_figures()
                .then_some(spec.cost.storage_per_gib_month_micros),
            // the multipart ceiling needs a part size this seam does not carry; the part
            // path enforces the member's `max_parts` instead (see the module doc)
            max_object_bytes: spec.max_object_bytes.unwrap_or(u64::MAX),
            multipart: spec.supports_multipart,
            conditional_writes: spec.conditional_writes,
            current_copies: 0,
        });
    }
    Ok(candidates)
}
