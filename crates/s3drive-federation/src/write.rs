//! Writing one object, and deleting one: policy, admission, placement, the member
//! write, the catalog commit.
//!
//! ## The order, and why it is this order
//!
//! ```text
//! 1. policy        resolve replication (copies, failure domain) for the logical path,
//!                  and settle the overwrite question: a live object is not re-placed
//! 2. admission     does anybody have room, and does the chosen member, per
//!                  s3drive-capacity's numbers
//! 3. placement     for a new key only: one decision per copy
//! 4. intent        begin_intent(op = place|replicate) — before a byte leaves
//! 5. reserve       the ledger's claim on those bytes, on that member
//! 6. member write  with the *member's* condition, the checksum attached
//! 7. commit        commit_put (object row + locations + ledger + release), the intent
//!                  applied then committed, and the pool_state watermark bumped
//! 8. replicas      written per on_replica_failure (§7.3), each in its own journal row
//! ```
//!
//! The intent exists because a crash between the member's `200` and the catalog commit
//! would otherwise leave bytes nobody can route to; the recovery pass
//! ([`crate::recovery`]) settles them (§3.5). The reservation exists because a 40 GiB
//! object in flight must not be invisible to the next admission decision.
//!
//! ## Overwrite is not a placement decision (§5.6)
//!
//! A live object goes back to its **current primary**, under the physical key the
//! catalog recorded, and every copy it already has is rewritten — writing only the
//! primary would leave a replica serving the previous bytes under the new pool
//! revision, which is worse than a conflict. Nothing is re-placed: two copies of one
//! path on two members is a fork, and moving bytes is the rebalancer's job.
//!
//! A live object with **no** copy row is a catalog no write can honour: there is no
//! member to write to and no etag to guard it. That is refused rather than guessed at.
//!
//! ## No silent unconditional write
//!
//! The condition the layer above sends is a *pool* condition and is translated by
//! [`crate::revision::write_condition`] with the catalog's version and that copy's
//! recorded member etag; the pool's etag is never forwarded. Two rules keep the
//! translation from becoming a lie:
//!
//! 1. a caller who asked for a guard (`CreateNew`, `MatchEtag`) never gets an
//!    unconditional write — if the copy records no member etag there is nothing to
//!    send as `If-Match`, and the write is refused instead of sent bare;
//! 2. the member must confirm it honours conditions
//!    ([`s3drive_storage::Capabilities::supports_condition`]) or the write is refused.
//!    A member that accepts `If-None-Match` and ignores it is exactly the silent
//!    rewrite this subsystem exists to prevent, so placement never routes a
//!    conditional write to one (§5.2 filter 4, `require_condition`) and this module
//!    refuses one that somehow arrived.
//!
//! ## The ack rules for extra copies (§7.3)
//!
//! Copies are written before anything is committed, so a policy of
//! `on_replica_failure = "fail"` can refuse the whole write without un-writing a
//! committed object. Then:
//!
//! - `degrade` (the default): the primary lands, every copy that landed commits, the
//!   put succeeds and [`PutReport`] says `degraded` — the object is below its promise,
//!   and `pool repair` can see it;
//! - `fail`: the write fails with [`s3drive_storage::StorageError::Unavailable`] and
//!   **nothing** is committed; the bytes this put wrote are deleted again.
//!
//! `fail` is a statement about a *new* object. An overwrite of an existing object
//! cannot be un-written — the old bytes are already gone from the members this put
//! reached — so a copy that fails during an overwrite degrades whatever the policy
//! says, and the copy the catalog can no longer vouch for is marked `stale` so no read
//! is served from it. That deviation is deliberate: it is the one branch where
//! honouring `fail` would destroy data.
//!
//! ## Delete
//!
//! The tombstone is written first ([`objects::commit_delete_keeping`], checked against the
//! pool condition), so the key stops reading as a file immediately; then every copy is
//! deleted at its own member with the etag the catalog recorded for it, with one
//! journal row per member (`op = delete`), so a crash mid-way leaves a record per
//! member instead of a surprising half-deleted object.
//!
//! The tombstone keeps the rows of the copies this delete will not even ask about: a member
//! the pool has no adapter for, or one that is not provably reachable (offline, detached).
//! Those bytes are still in that bucket, so dropping the row would take them out of the
//! ledger and leave them as orphans no row can name again. The kept row stays
//! `unverified` and stays in `capacity.indexed_used`; its journal row stays **open**
//! (`failed`, which is not terminal) for the sweep that will one day reach that member. A
//! member that *is* reached and fails anyway keeps only the open intent: the row is already
//! gone with the tombstone, and recovery is what finds those bytes.
//!
//! ## The clock
//!
//! The seam's request carries no time and the store holds no clock (`lib.rs` says so),
//! so the module's `now_ms` is the one place this file asks the host what time it is, once
//! per call. Every value it produces is a timestamp on a catalog row.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use s3drive_capacity::{AdmissionRequest, CapacityError, PoolLimits, admit, free_of, member_total};
use s3drive_catalog::federation::{
    Checksum as StoredChecksum, JournalOp, LocationRole, LocationRow, LocationState, ObjectOrigin,
    journal::{self, IntentDetail, IntentOutcome, NewIntent},
    ledger::{LedgerError, MemberLimit, NewReservation, ReservationId},
    objects::{self, CommitOutcome, CommittedLocation, CommittedPut},
};
use s3drive_core::{
    Checksum, ChecksumAlgorithm, Etag, ObjectKey, PutOutcome, ReadCondition, WriteCondition,
};
use s3drive_pool::{
    Filter, MemberHealth, MemberId, OnReplicaFailure, PlacementCandidate, PlacementDecision,
    PlacementError, PlacementReason, PlacementRequest, ResolvedReplication, WriteShape,
    member_max_object_bytes,
};
use s3drive_storage::{DeleteRequest, PutRequest, StorageError, ensure_not_cancelled};
use tokio_util::sync::CancellationToken;

use crate::{
    CapacityView, FederatedStore, MemberStore, StoreError, revision, router,
    router::{ControlRoute, ObjectRoute, Route},
};

/// What one put did, beyond the outcome the seam hands back.
///
/// [`PutOutcome`] is four fields of object identity and has no room for "two copies were
/// promised and one landed". A pool write that succeeded below its copy promise is a
/// success this product must *report* (a mount's log line, `pool status`, `doctor`), so
/// the report carries the counts beside the outcome and [`put`] drops them for the seam.
#[derive(Debug, Clone)]
pub struct PutReport {
    /// The committed object under the pool revision.
    pub outcome: PutOutcome,
    /// Copies the replication policy asked for at this write.
    pub copies_expected: u8,
    /// Copies that took the bytes.
    pub copies_present: u8,
    /// Members whose copy did not take the bytes, in the order they were tried.
    pub failed_members: Vec<MemberId>,
    /// The object holds fewer copies than it promised.
    pub degraded: bool,
}

/// Write one object through the pool.
///
/// # Errors
///
/// [`StorageError::InsufficientCapacity`] with the numbers that refused the write,
/// [`StorageError::PreconditionFailed`] when the caller's condition is not the catalog's
/// revision, [`StorageError::InvalidRequest`] for a condition that is not a pool
/// revision, [`StorageError::Unavailable`] for a member that is gone or cannot honour
/// the guard, and whatever the members answer.
pub async fn put(
    store: &FederatedStore,
    request: PutRequest,
    cancel: CancellationToken,
) -> Result<PutOutcome, StorageError> {
    put_report(store, request, cancel)
        .await
        .map(|report| report.outcome)
}

/// As [`put`], with the copy counts the object ended up holding.
///
/// # Errors
///
/// as [`put`].
pub async fn put_report(
    store: &FederatedStore,
    request: PutRequest,
    cancel: CancellationToken,
) -> Result<PutReport, StorageError> {
    ensure_not_cancelled(&cancel)?;
    let key = request.key.clone();
    let size = request.data.len() as u64;
    let now = now_ms();

    match route_or_storage(store, &key).await? {
        Route::Control(control) => control_put(store, &control, request, cancel).await,
        Route::Object(object) => {
            let plan = overwrite_plan(store, &object)?;
            let limits = store.capacity().limits();
            let view = store
                .capacity()
                .view(now)
                .map_err(|error| capacity_refused(&key, &error))?;
            land(store, plan, key, request, size, now, &view, &limits, cancel).await
        }
        Route::Unknown => {
            let limits = store.capacity().limits();
            let view = store
                .capacity()
                .view(now)
                .map_err(|error| capacity_refused(&key, &error))?;
            let plan = create_plan(store, &key, size, &view, &limits)?;
            land(store, plan, key, request, size, now, &view, &limits, cancel).await
        }
    }
}

/// Remove one object from every copy it has.
///
/// # Errors
///
/// [`StorageError::PreconditionFailed`] when the caller's condition is not the catalog's
/// revision, [`StorageError::InvalidRequest`] for a condition that is not a pool
/// revision, and the members' own answers — except that a member which cannot be reached
/// does not fail the delete: its journal row stays open instead, because the key is gone
/// either way and the bytes behind it are not.
pub async fn delete(
    store: &FederatedStore,
    request: DeleteRequest,
    cancel: CancellationToken,
) -> Result<(), StorageError> {
    ensure_not_cancelled(&cancel)?;
    let key = request.key.clone();
    let now = now_ms();

    match route_or_storage(store, &key).await? {
        Route::Control(control) => control_delete(store, &control, request, cancel).await,
        Route::Unknown => {
            // nothing live: an unconditional delete of a key nobody wrote is already the
            // desired end state, and `commit_delete` answers exactly that
            let expectation = delete_expectation(&request.condition, 0)?;
            let name = key.as_str().to_owned();
            store
                .catalog()
                .write(move |tx| {
                    objects::commit_delete(tx, &name, &expectation, now)?;
                    Ok(())
                })
                .await
                .map_err(catalog_failed)?;
            Ok(())
        }
        Route::Object(object) => object_delete(store, &object, request, cancel, now).await,
    }
}

// ---------------------------------------------------------------------------
// what one put decided before a byte moves
// ---------------------------------------------------------------------------

/// One planned copy.
struct CopyTarget {
    member: MemberId,
    /// the key the member really stores
    physical_key: String,
    role: LocationRole,
    /// the member's own etag the catalog recorded for this copy — the only thing a
    /// conditional overwrite can send back
    recorded_etag: Option<String>,
}

/// One copy that took the bytes, with the bookkeeping its commit needs.
struct Landed {
    target: CopyTarget,
    intent: u64,
    reservation: ReservationId,
    member_etag: Option<String>,
}

/// The plan a put lands.
struct Plan {
    /// the federation key every copy belongs to
    key: String,
    targets: Vec<CopyTarget>,
    /// the revision the caller's condition is checked against; `0` means "no live row"
    version: u64,
    /// where the object row came from, kept as it was on an overwrite
    origin: ObjectOrigin,
    /// was there no live row before this put?
    created: bool,
    /// copies the policy asked for
    copies_expected: u8,
    /// why these copies were chosen, stored on every intent
    detail: IntentDetail,
}

/// A new key: admission, then placement, one decision per copy.
fn create_plan(
    store: &FederatedStore,
    key: &ObjectKey,
    size: u64,
    view: &CapacityView,
    limits: &PoolLimits,
) -> Result<Plan, StorageError> {
    let path = store.path_of(key);
    let copies = store.pool().resolve_replication(path.as_deref());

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
    let candidates = candidates(store, view, limits);
    let mut targets = Vec::with_capacity(usize::from(copies.copies.max(1)));
    let mut taken: Vec<MemberId> = Vec::new();
    let mut detail = IntentDetail {
        copies: Some(copies.copies),
        failure_domain: Some(copies.failure_domain.as_str().to_owned()),
        ..IntentDetail::default()
    };

    for index in 0..copies.copies.max(1) {
        let reason = if index == 0 {
            PlacementReason::NewObject
        } else {
            PlacementReason::Replica
        };
        let decision = choose(
            store,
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
        taken.push(decision.member.clone());
        targets.push(CopyTarget {
            member: decision.member,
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
        targets,
        version: 0,
        origin: ObjectOrigin::Created,
        created: true,
        copies_expected: copies.copies.max(1),
        detail,
    })
}

/// A live object: its own copies decide, and placement is not asked (§5.6).
fn overwrite_plan(store: &FederatedStore, object: &ObjectRoute) -> Result<Plan, StorageError> {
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
        if store.member(&member).is_none() {
            tracing::warn!(
                key = %object.object.key,
                member = %copy.member_id,
                "the catalog holds a copy on a member this store has no adapter for; \
                 this overwrite leaves it stale"
            );
            continue;
        }
        targets.push(CopyTarget {
            member,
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
        targets,
        version: object.object.version,
        origin: object.object.origin,
        created: false,
        copies_expected: object.object.copies_expected,
        detail: IntentDetail {
            strategy: Some("in-place".to_owned()),
            copies: Some(object.object.copies_expected),
            ..IntentDetail::default()
        },
    })
}

// ---------------------------------------------------------------------------
// landing: intent, claim, member write, commit
// ---------------------------------------------------------------------------

/// Walk the plan: for each copy an intent, a claim and the bytes, then the commits.
#[allow(clippy::too_many_arguments)]
async fn land(
    store: &FederatedStore,
    plan: Plan,
    key: ObjectKey,
    request: PutRequest,
    size: u64,
    now: u64,
    view: &CapacityView,
    limits: &PoolLimits,
    cancel: CancellationToken,
) -> Result<PutReport, StorageError> {
    let entry = sha256_entry(&request.data);
    let primary_member = plan.targets.first().map(|target| target.member.clone());
    let policy_fails = store.pool().replication.on_replica_failure == OnReplicaFailure::Fail;

    let mut landed: Vec<Landed> = Vec::new();
    let mut failed: Vec<MemberId> = Vec::new();

    for (index, target) in plan.targets.iter().enumerate() {
        let condition = member_condition(store, target, &request.condition, plan.version)?;
        let source = if target.role == LocationRole::Primary {
            None
        } else {
            primary_member.as_ref()
        };
        let answer = write_copy(
            store, &plan, target, source, condition, &request, &entry, size, now, view, limits,
            &cancel,
        )
        .await;

        match answer {
            Ok(copy) => landed.push(copy),
            Err(error) => {
                let primary = index == 0;
                // `fail` is a promise about a new object: an overwrite cannot be
                // un-written, so it degrades instead (see the module docs)
                if primary || (policy_fails && plan.created) {
                    unwind(store, &landed, plan.created, now, &cancel).await;
                    return Err(error);
                }
                tracing::warn!(
                    key = %key.as_str(),
                    member = %target.member,
                    error = %error,
                    "an extra copy did not take the bytes; the object is degraded"
                );
                failed.push(target.member.clone());
            }
        }
    }

    if landed.is_empty() {
        return Err(StorageError::Unavailable {
            member: "(no copy)".to_owned(),
            reason: format!("no copy of {} took the bytes", key.as_str()),
        });
    }

    let content_type = request.content_type.clone();
    let mut version = 0_u64;
    let mut committed = 0_usize;
    for copy in &landed {
        // the primary commits under the caller's own condition; every later copy rides on
        // the revision that commit produced, because a replica of a revision somebody
        // already replaced is not a copy of this content
        let condition = if committed == 0 {
            request.condition.clone()
        } else {
            WriteCondition::MatchEtag(etag_of(version)?)
        };
        let mut put = CommittedPut::new(key.as_str(), size, plan.origin, now);
        put.checksum = Some(entry.clone());
        put.content_type = content_type.clone();
        put.copies_expected = plan.copies_expected;
        put.condition = condition;
        put.release_reservations = vec![copy.reservation.as_str().to_owned()];
        let mut location = CommittedLocation::new(
            copy.target.member.as_str(),
            copy.target.physical_key.as_str(),
            copy.target.role,
        );
        location.member_etag = copy.member_etag.clone();
        location.member_size = Some(size);
        // a put is not a verification: the copy reads only once somebody looked at it
        location.state = LocationState::Unverified;
        put.locations = vec![location];

        match commit_one(store, copy.intent, put, now).await {
            Ok(outcome) => {
                version = outcome.version;
                committed += 1;
            }
            Err(error) if committed == 0 => {
                // nothing is committed, so the whole put can still be walked back
                unwind(store, &landed, plan.created, now, &cancel).await;
                return Err(error);
            }
            Err(error) => {
                // the object is already live at this revision: a copy whose own commit was
                // refused is an orphan plus a degraded object, never a failed write — the
                // caller's bytes did land where the catalog points
                tracing::warn!(
                    key = %key.as_str(),
                    member = %copy.target.member,
                    error = %error,
                    "a copy's commit was refused after the object was committed; \
                     the object is degraded"
                );
                release(store, &copy.reservation).await;
                finish_best_effort(store, copy.intent, IntentOutcome::Failed, now).await;
                failed.push(copy.target.member.clone());
            }
        }
    }

    let copies_present = u8::try_from(committed).unwrap_or(u8::MAX);
    Ok(PutReport {
        outcome: PutOutcome {
            key,
            revision: revision::revision_of(version),
            size,
            checksum: Some(entry_core(&entry)?),
        },
        copies_expected: plan.copies_expected,
        copies_present,
        degraded: copies_present < plan.copies_expected || !failed.is_empty(),
        failed_members: failed,
    })
}

/// One copy, end to end, with the failure paths that belong to it alone.
#[allow(clippy::too_many_arguments)]
async fn write_copy(
    store: &FederatedStore,
    plan: &Plan,
    target: &CopyTarget,
    source: Option<&MemberId>,
    condition: WriteCondition,
    request: &PutRequest,
    entry: &StoredChecksum,
    size: u64,
    now: u64,
    view: &CapacityView,
    limits: &PoolLimits,
    cancel: &CancellationToken,
) -> Result<Landed, StorageError> {
    let member = member_or_unavailable(store, &target.member)?;

    // the request this member will actually receive: the pool key translated to the key
    // the member stores, and the digest of the bytes. Built before anything is written
    // down, so a row this build cannot use costs no intent and no claim.
    let mut member_request = request.clone();
    member_request.key = physical_key(&target.physical_key)?;
    member_request.condition = condition;
    member_request.checksum = Some(entry_core(entry)?);

    // step 2 for this copy: the chosen member's own room, refused with its numbers
    admit(&AdmissionRequest {
        limits,
        members: &view.members,
        target: Some(&target.member),
        bytes: size,
    })
    .map_err(|error| admission_refused(&request.key, size, &error))?;

    // step 4: the intent, in the transaction that does nothing else
    let intent = begin_intent(store, plan, target, source, entry, size, now).await?;

    // step 5: the claim, immediately after. Not the same transaction: `begin_intent`
    // takes a `&Transaction` and the ledger's `reserve` opens its own `IMMEDIATE` one on
    // `&mut PoolCatalog`, so the two cannot share a unit through the doors this store
    // opens. The order is still intent → claim → bytes, which is what recovery needs.
    let limit = member_limit(view, limits, &target.member);
    let reservation = match reserve(store, &request.key, target, size, intent, limit, now).await {
        Ok(reservation) => reservation,
        Err(error) => {
            finish_best_effort(store, intent, IntentOutcome::Failed, now).await;
            return Err(error);
        }
    };

    // step 6: the bytes, outside any transaction
    let answer = member
        .object_store()
        .put(member_request, cancel.clone())
        .await;

    match answer {
        Ok(outcome) if outcome.size == size => Ok(Landed {
            target: CopyTarget {
                member: target.member.clone(),
                physical_key: target.physical_key.clone(),
                role: target.role,
                recorded_etag: target.recorded_etag.clone(),
            },
            intent,
            reservation,
            member_etag: outcome
                .revision
                .etag
                .as_ref()
                .map(|etag| etag.as_str().to_owned()),
        }),
        Ok(outcome) => {
            // a member that answers a different size than it was sent is not a member
            // whose numbers the ledger may adopt
            release(store, &reservation).await;
            finish_best_effort(store, intent, IntentOutcome::Failed, now).await;
            Err(StorageError::Provider {
                code: Some("SizeMismatch".to_owned()),
                message: format!(
                    "member {} stored {} bytes of {} for {}",
                    target.member,
                    outcome.size,
                    size,
                    request.key.as_str()
                ),
            })
        }
        Err(error) => {
            if matches!(error, StorageError::InsufficientCapacity { .. }) {
                // §4.5: a member that refuses for space is full until somebody clears the
                // flag, and placement must stop choosing it
                member.set_health(MemberHealth::Full);
            }
            release(store, &reservation).await;
            finish_best_effort(store, intent, IntentOutcome::Failed, now).await;
            Err(error)
        }
    }
}

/// The condition this member receives, or the refusal that it cannot be guarded.
fn member_condition(
    store: &FederatedStore,
    target: &CopyTarget,
    caller: &WriteCondition,
    version: u64,
) -> Result<WriteCondition, StorageError> {
    let translated = revision::write_condition(caller, version, target.recorded_etag.as_deref())?;
    let caller_demanded_a_guard = !matches!(caller, WriteCondition::Unconditional);
    if caller_demanded_a_guard && translated == WriteCondition::Unconditional {
        return Err(StorageError::Unavailable {
            member: target.member.as_str().to_owned(),
            reason: "the catalog records no member etag for this copy, so the write would go \
                     out without a condition; verify the copy first"
                .to_owned(),
        });
    }
    let member = member_or_unavailable(store, &target.member)?;
    if !member.capabilities().supports_condition(&translated) {
        return Err(StorageError::Unavailable {
            member: target.member.as_str().to_owned(),
            reason: format!(
                "the member does not honour conditional writes, and this write carries \
                 {translated:?}: refusing rather than writing over whatever is there"
            ),
        });
    }
    Ok(translated)
}

// ---------------------------------------------------------------------------
// the catalog transactions
// ---------------------------------------------------------------------------

/// Write the intent: `place` for a primary, `replicate` for an extra copy — the shape the
/// recovery table (§3.5) has for each.
async fn begin_intent(
    store: &FederatedStore,
    plan: &Plan,
    target: &CopyTarget,
    source: Option<&MemberId>,
    entry: &StoredChecksum,
    size: u64,
    now: u64,
) -> Result<u64, StorageError> {
    let op = if target.role == LocationRole::Primary {
        JournalOp::Place
    } else {
        JournalOp::Replicate
    };
    let mut intent = NewIntent::new(op, plan.key.clone())
        .destination(target.member.as_str())
        .destination_physical(target.physical_key.as_str())
        .sized(size)
        .with_checksum(entry.clone())
        .with_detail(plan.detail.clone());
    if plan.version > 0 {
        intent = intent.expecting(plan.version);
    }
    if let Some(source) = source {
        intent = intent.source(source.as_str());
    }
    // `begin_intent` validates the shape, so an intent recovery could not act on is
    // refused here rather than discovered after a crash
    store
        .catalog()
        .write(move |tx| {
            journal::begin_intent(tx, intent, now).map_err(|error| journal_refused(0, error))
        })
        .await
        .map_err(catalog_failed)
}

/// `commit_put` and the intent, in one transaction, then the watermark.
///
/// `IMMEDIATE`, not the deferred default: `commit_put` validates the caller's
/// write condition against `objects.version` and then writes. A deferred
/// transaction would read a snapshot and only then ask for the write lock, so a
/// writer that committed in between would make the upgrade fail
/// (`SQLITE_BUSY_SNAPSHOT`) instead of the version check seeing the new revision
/// and answering with a condition refusal (§11: one writer per pool is a promise,
/// not a mechanism).
async fn commit_one(
    store: &FederatedStore,
    intent: u64,
    put: CommittedPut,
    now: u64,
) -> Result<CommitOutcome, StorageError> {
    store
        .catalog()
        .write_immediate(move |tx| {
            let outcome = objects::commit_put(tx, put)?;
            journal::finish_intent(tx, intent, IntentOutcome::Applied, now)
                .map_err(|error| journal_refused(intent, error))?;
            journal::finish_intent(tx, intent, IntentOutcome::Committed, now)
                .map_err(|error| journal_refused(intent, error))?;
            bump_watermark(tx, intent, now)?;
            Ok(outcome)
        })
        .await
        .map_err(commit_failed)
}

/// Move `pool_state.seq`, the snapshot watermark, to `seq`.
///
/// Nothing else in this tree writes it, and a watermark stuck at `0` makes restore's
/// "control records past the snapshot contradict it" check compare against nothing. The
/// statement is here rather than in the catalog because no door for it exists yet (T14
/// froze that API): it is the one place the store writes a catalog table outside the
/// catalog's own functions, and it says so out loud.
fn bump_watermark(tx: &rusqlite::Transaction<'_>, seq: u64, now: u64) -> Result<(), StoreError> {
    let seq = sql_int(seq, "journal seq")?;
    let now = sql_int(now, "the clock")?;
    tx.execute(
        "UPDATE pool_state SET seq = MAX(seq, ?1), updated_at_ms = MAX(updated_at_ms, ?2) \
         WHERE id = 1",
        rusqlite::params![seq, now],
    )?;
    Ok(())
}

fn sql_int(value: u64, field: &str) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| {
        StoreError::Catalog(s3drive_catalog::federation::FederationError::CorruptRow {
            table: "pool_state",
            id: "1".to_owned(),
            reason: format!("{field} {value} does not fit sqlite's integer"),
        })
    })
}

/// Give the claim back. Idempotent by the ledger's own contract, so a double release is a
/// no-op rather than an error.
async fn release(store: &FederatedStore, reservation: &ReservationId) {
    let id = reservation.clone();
    let answer = store
        .catalog()
        .with_pool(move |catalog| catalog.release(&id))
        .await;
    match answer {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => tracing::warn!(%error, "the ledger refused to give a claim back"),
        Err(error) => tracing::warn!(%error, "the claim's release task died"),
    }
}

/// Close an intent we are walking away from, loudly but without failing the caller twice:
/// the error that made us walk away is the one they see.
async fn finish_best_effort(store: &FederatedStore, intent: u64, outcome: IntentOutcome, now: u64) {
    let answer = store
        .catalog()
        .write(move |tx| {
            journal::finish_intent(tx, intent, outcome, now)
                .map_err(|error| journal_refused(intent, error))
        })
        .await;
    if let Err(error) = answer {
        tracing::warn!(intent, %error, "an intent could not be closed");
    }
}

/// Put the pool back where it was before this put.
///
/// The claims go back and the intents are closed. The bytes are deleted **only** when
/// this put created the key: deleting the bytes of an object that already existed would
/// destroy the copy the catalog still points at, so an overwrite leaves them and its
/// intents stay `failed` for recovery to settle by asking the member (§3.5).
async fn unwind(
    store: &FederatedStore,
    copies: &[Landed],
    delete_bytes: bool,
    now: u64,
    cancel: &CancellationToken,
) {
    for copy in copies {
        if delete_bytes
            && let Some(member) = store.member(&copy.target.member)
            && let Ok(key) = physical_key(&copy.target.physical_key)
        {
            let answer = member
                .object_store()
                .delete(DeleteRequest::new(key), cancel.clone())
                .await;
            if let Err(error) = answer {
                tracing::warn!(
                    member = %copy.target.member,
                    %error,
                    "the bytes this put wrote could not be deleted; the sweep will meet them"
                );
            }
        }
        release(store, &copy.reservation).await;
        finish_best_effort(store, copy.intent, IntentOutcome::Failed, now).await;
    }
}

// ---------------------------------------------------------------------------
// delete
// ---------------------------------------------------------------------------

/// Tombstone first, then the bytes at every copy, one journal row per member.
async fn object_delete(
    store: &FederatedStore,
    object: &ObjectRoute,
    request: DeleteRequest,
    cancel: CancellationToken,
    now: u64,
) -> Result<(), StorageError> {
    let key = request.key.as_str().to_owned();
    let version = object.object.version;
    let expectation = delete_expectation(&request.condition, version)?;

    // one intent per copy before any member is asked: a crash after the tombstone then
    // leaves a record per member instead of a surprising half-deleted object
    let mut intents: Vec<(LocationRow, u64)> = Vec::new();
    for copy in &object.copies {
        let mut intent =
            NewIntent::new(JournalOp::Delete, key.clone()).source(copy.member_id.clone());
        if version > 0 {
            intent = intent.expecting(version).sized(object.object.size);
        }
        if let Some(checksum) = object.object.checksum.clone() {
            intent = intent.with_checksum(checksum);
        }
        let seq = store
            .catalog()
            .write(move |tx| {
                journal::begin_intent(tx, intent, now).map_err(|error| journal_refused(0, error))
            })
            .await
            .map_err(catalog_failed);
        match seq {
            Ok(seq) => intents.push((copy.clone(), seq)),
            Err(error) => {
                // nothing was tombstoned yet, so the intents written so far describe work
                // nobody may do: a sweep would delete the bytes of a live object
                abandon_intents(store, &intents, now).await;
                return Err(error);
            }
        }
    }

    // the copies this delete will not touch: a member nobody can prove is reachable keeps
    // its row (unverified) and its bytes in the ledger, because the bytes are still there
    // and a dropped row would turn them into orphans no row names again
    let untouched: Vec<String> = object
        .copies
        .iter()
        .filter(|copy| !reachable(store, copy))
        .map(|copy| copy.member_id.clone())
        .collect();

    // the tombstone: the key stops reading as a file here, whatever the members say
    let tombstone = expectation;
    let name = key.clone();
    // the closure must own its strings: it runs on the blocking pool
    let kept = untouched.clone();
    let outcome = store
        .catalog()
        .write(move |tx| {
            let kept: Vec<&str> = kept.iter().map(String::as_str).collect();
            Ok(objects::commit_delete_keeping(
                tx, &name, &tombstone, &kept, now,
            )?)
        })
        .await;
    let outcome = match outcome {
        Ok(outcome) => outcome,
        Err(error) => {
            // the object is still live (a conditions race, a lock timeout): the delete
            // intents must not outlive this call
            abandon_intents(store, &intents, now).await;
            return Err(commit_failed(error));
        }
    };
    if !outcome.tombstoned {
        // a repeated delete: nothing live, nothing to clean, so the intents written above
        // describe a key that was already gone
        abandon_intents(store, &intents, now).await;
        return Ok(());
    }

    let mut highest_committed = 0_u64;
    for (copy, seq) in &intents {
        if untouched.contains(&copy.member_id) {
            // the row was kept, so there is nothing to delete there and nothing to settle:
            // the intent stays open for the sweep that will one day reach that member
            tracing::warn!(
                key = %key,
                member = %copy.member_id,
                "a copy this delete could not ask about (no store for the member, or a \
                 member that is not provably reachable) was kept; its bytes stay where they \
                 are and its intent stays open"
            );
            finish_best_effort(store, *seq, IntentOutcome::Failed, now).await;
            continue;
        }
        let member = MemberId::new(copy.member_id.clone())
            .ok()
            .and_then(|member| store.member(&member));
        let Some(member) = member else {
            tracing::warn!(
                key = %key,
                member = %copy.member_id,
                "a copy lives on a member this store was not built with; its bytes stay \
                 where they are and its intent stays open"
            );
            finish_best_effort(store, *seq, IntentOutcome::Failed, now).await;
            continue;
        };
        match delete_at_member(member, copy, &cancel).await {
            Ok(()) => {
                commit_intent(store, *seq, now).await?;
                highest_committed = highest_committed.max(*seq);
            }
            Err(error) => {
                // the bytes may still be there: the intent stays open so a sweep (or `pool
                // verify`) meets them, rather than being declared gone
                tracing::warn!(
                    key = %key,
                    member = %copy.member_id,
                    %error,
                    "a copy could not be deleted; its intent stays open"
                );
                finish_best_effort(store, *seq, IntentOutcome::Failed, now).await;
            }
        }
    }

    if highest_committed > 0 {
        store
            .catalog()
            .write(move |tx| bump_watermark(tx, highest_committed, now))
            .await
            .map_err(catalog_failed)?;
    }
    Ok(())
}

/// Close a batch of intents nobody may act on, and say so if one refuses.
async fn abandon_intents(store: &FederatedStore, intents: &[(LocationRow, u64)], now: u64) {
    for (_, seq) in intents {
        finish_best_effort(store, *seq, IntentOutcome::Abandoned, now).await;
    }
}

/// May this delete ask the copy's member anything at all?
///
/// Two answers are no, and neither is a member failure: the pool has no adapter for that
/// member (a stale row), or the member is not provably reachable — offline or detached, the
/// same predicate the read path and the recovery pass use before believing a member. Asking
/// a member that cannot answer costs the caller the request's latency and buys a `404` or a
/// timeout that means nothing.
fn reachable(store: &FederatedStore, copy: &LocationRow) -> bool {
    MemberId::new(copy.member_id.clone())
        .ok()
        .and_then(|member| store.member(&member))
        .is_some_and(|member| member.serves_reads())
}

/// A committed change the catalog refused: a condition is the caller's answer, anything
/// else is the catalog's own trouble.
fn commit_failed(error: StoreError) -> StorageError {
    match error {
        StoreError::Object(object) if object.is_conflict() => StorageError::PreconditionFailed,
        other => catalog_failed(other),
    }
}

/// Delete one copy at its own member, with the etag the catalog recorded for it.
async fn delete_at_member(
    member: &Arc<MemberStore>,
    copy: &LocationRow,
    cancel: &CancellationToken,
) -> Result<(), StorageError> {
    let mut request = DeleteRequest::new(physical_key(&copy.physical_key)?);
    // the recorded etag is the only guard that catches a copy somebody else rewrote; a
    // copy the catalog has no usable etag for is deleted unconditionally, because there
    // is nothing to compare and the key is leaving the catalog either way
    if let Some(recorded) = &copy.member_etag
        && let Ok(etag) = Etag::new(recorded.clone())
        && member
            .capabilities()
            .supports_condition(&WriteCondition::MatchEtag(etag.clone()))
    {
        request.condition = ReadCondition::new(Some(etag), None);
    }
    member.object_store().delete(request, cancel.clone()).await
}

/// Mark a delete intent settled: the member answered, the catalog records it.
async fn commit_intent(store: &FederatedStore, intent: u64, now: u64) -> Result<(), StorageError> {
    store
        .catalog()
        .write(move |tx| {
            // `applied` first: the row records that the member did its part, and the
            // state machine has no shortcut from pending to committed
            journal::finish_intent(tx, intent, IntentOutcome::Applied, now)
                .map_err(|error| journal_refused(intent, error))?;
            journal::finish_intent(tx, intent, IntentOutcome::Committed, now)
                .map_err(|error| journal_refused(intent, error))?;
            Ok(())
        })
        .await
        .map_err(catalog_failed)
}

/// The catalog's expectation for a delete: the pool revision the caller named.
///
/// The seam's delete carries a [`ReadCondition`] (the fs layer builds one from the
/// entry's etag); a delete guarded by `if-none-match` is not a statement about an object,
/// so it is refused rather than reinterpreted.
fn delete_expectation(
    condition: &ReadCondition,
    version: u64,
) -> Result<WriteCondition, StorageError> {
    if condition.if_none_match.is_some() {
        return Err(StorageError::InvalidRequest(
            "a delete cannot be guarded by if-none-match".to_owned(),
        ));
    }
    let Some(etag) = &condition.if_match else {
        return Ok(WriteCondition::Unconditional);
    };
    let named = revision::version_of(etag).ok_or_else(|| {
        StorageError::InvalidRequest(format!(
            "the delete condition carries etag {} which is not a pool revision \
             (\"p<version>\"); a provider etag is not forwarded through the pool",
            etag.as_str()
        ))
    })?;
    if named != version {
        return Err(StorageError::PreconditionFailed);
    }
    Ok(WriteCondition::MatchEtag(etag.clone()))
}

// ---------------------------------------------------------------------------
// the control keys: pinned, no catalog row, no policy
// ---------------------------------------------------------------------------

/// A control key (`.s3drive/…`) is pinned to one member and never moves, so its
/// condition and its revision pass through untouched — exactly as the read path does it,
/// and for the same reason: the exclusive lock's release sends back the etag the provider
/// handed out. No catalog row, no claim, no watermark: these keys are not pool objects.
async fn control_put(
    store: &FederatedStore,
    control: &ControlRoute,
    request: PutRequest,
    cancel: CancellationToken,
) -> Result<PutReport, StorageError> {
    let member = member_or_unavailable(store, &control.member)?;
    if !member.capabilities().supports_condition(&request.condition) {
        return Err(StorageError::Unavailable {
            member: control.member.as_str().to_owned(),
            reason: "the pinned member does not honour the condition this control write carries"
                .to_owned(),
        });
    }
    let mut member_request = request;
    member_request.key = physical_key(&control.physical_key)?;
    let outcome = member.object_store().put(member_request, cancel).await?;
    Ok(PutReport {
        outcome,
        copies_expected: 1,
        copies_present: 1,
        failed_members: Vec::new(),
        degraded: false,
    })
}

/// As [`control_put`], for a delete: one member, its own condition, nothing recorded.
async fn control_delete(
    store: &FederatedStore,
    control: &ControlRoute,
    request: DeleteRequest,
    cancel: CancellationToken,
) -> Result<(), StorageError> {
    let member = member_or_unavailable(store, &control.member)?;
    let mut member_request = request;
    member_request.key = physical_key(&control.physical_key)?;
    member.object_store().delete(member_request, cancel).await
}

// ---------------------------------------------------------------------------
// pieces
// ---------------------------------------------------------------------------

/// One placement question.
#[allow(clippy::too_many_arguments)]
fn choose(
    store: &FederatedStore,
    key: &ObjectKey,
    size: u64,
    path: Option<&str>,
    copies: &ResolvedReplication,
    reason: PlacementReason,
    taken: &[MemberId],
    candidates: &[PlacementCandidate],
    view: &CapacityView,
) -> Result<PlacementDecision, StorageError> {
    let mut request = PlacementRequest::new_object(key, size)
        .with_strategy(store.pool().placement.default_strategy);
    request.path = path;
    request.copies = copies.copies;
    request.domain = copies.failure_domain;
    // a pool write always carries a condition (§11), so a member that cannot honour one is
    // not a candidate — this is what keeps a conditional write off a member that would
    // silently ignore it
    request.require_condition = true;
    request.exclude = taken.to_vec();
    request.reason = reason;

    store
        .placement()
        .choose(&request, candidates)
        .map_err(|error| placement_refused(key, size, error, view.totals.free))
}

/// The members as the chooser sees them: facts, with the ledger's free number.
///
/// The mount's write shape is not a pool fact and the seam carries no such argument, so
/// the documented default (128 MiB parts, 8 MiB single-put) is what a member's ceiling is
/// folded with until the composition root can hand one in.
///
/// `current_copies` is zero because this path only ever asks for a **new** key or an extra
/// copy: an overwrite is not a placement decision (§5.6), so the chooser never needs to
/// know who already holds the object.
fn candidates(
    store: &FederatedStore,
    view: &CapacityView,
    limits: &PoolLimits,
) -> Vec<PlacementCandidate> {
    store
        .members()
        .filter_map(|member| {
            let row = view.member(member.id())?;
            let spec = member.spec();
            Some(PlacementCandidate {
                id: member.id().clone(),
                health: row.health,
                lifecycle: row.lifecycle,
                free: free_of(&row.capacity, limits),
                total: member_total(&row.capacity, limits),
                weight: spec.weight,
                latency_ema_micros: None,
                cost_micros_per_gib_month: None,
                max_object_bytes: member_max_object_bytes(spec, WriteShape::default()),
                multipart: spec.supports_multipart,
                conditional_writes: spec.conditional_writes,
                current_copies: 0,
            })
        })
        .collect()
}

/// The ledger's ceiling and floor for one member.
fn member_limit(view: &CapacityView, limits: &PoolLimits, member: &MemberId) -> MemberLimit {
    let total = view
        .member(member)
        .and_then(|row| member_total(&row.capacity, limits));
    match total {
        Some(total) => MemberLimit::of(total).with_reserve(limits.reserve),
        None => MemberLimit::undeclared().with_reserve(limits.reserve),
    }
}

/// The ledger's claim, in the ledger's own `IMMEDIATE` transaction.
///
/// The claim is the durable promise admission can see: a write that reached a full bucket
/// would otherwise be noticed only after the bytes went out.
async fn reserve(
    store: &FederatedStore,
    key: &ObjectKey,
    target: &CopyTarget,
    size: u64,
    intent: u64,
    limit: MemberLimit,
    now: u64,
) -> Result<ReservationId, StorageError> {
    let object_key = key.as_str().to_owned();
    let member_id = target.member.as_str().to_owned();
    let log_key = object_key.clone();
    store
        .catalog()
        .with_pool(move |catalog| {
            let claim = NewReservation {
                member_id: &member_id,
                object_key: &object_key,
                bytes: size,
                owner: Some(intent),
            };
            catalog
                .reserve(claim, limit, now)
                .map_err(|error| reserve_refused(&log_key, error))
        })
        .await
        .map_err(catalog_failed)?
}

/// A member's store, or the honest refusal.
fn member_or_unavailable<'a>(
    store: &'a FederatedStore,
    id: &MemberId,
) -> Result<&'a Arc<MemberStore>, StorageError> {
    store.member(id).ok_or_else(|| StorageError::Unavailable {
        member: id.as_str().to_owned(),
        reason: "the pool has no store for this member".to_owned(),
    })
}

fn physical_key(raw: &str) -> Result<ObjectKey, StorageError> {
    ObjectKey::new(raw).map_err(|error| {
        StorageError::InvalidRequest(format!(
            "the catalog records a physical key this build cannot use: {error}"
        ))
    })
}

fn etag_of(version: u64) -> Result<Etag, StorageError> {
    Etag::new(revision::etag_text(version)).map_err(|error| {
        StorageError::InvalidRequest(format!("a pool revision is not an etag: {error}"))
    })
}

/// The content digest of the bytes, in the catalog's `algorithm:value` spelling.
///
/// Base64 because that is the value the S3 `x-amz-checksum-sha256` header carries, and
/// [`crate::read`]'s verifier accepts either spelling, so nothing has to agree on a second
/// convention.
fn sha256_entry(data: &[u8]) -> StoredChecksum {
    use sha2::Digest as _;
    let digest = sha2::Sha256::digest(data);
    StoredChecksum {
        algorithm: "sha256".to_owned(),
        value: s3drive_utils::base64_encode(&digest),
    }
}

/// The same digest in the provider type a member's put carries.
fn entry_core(entry: &StoredChecksum) -> Result<Checksum, StorageError> {
    Checksum::new(ChecksumAlgorithm::Sha256, entry.value.clone()).map_err(|error| {
        StorageError::InvalidRequest(format!("a computed checksum is not a checksum: {error}"))
    })
}

/// The host clock, read once per operation.
///
/// A clock before the epoch answers `0`: the catalog reads it as 1970, which is stale
/// rather than fatal, and every consumer of the number is a timestamp.
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

async fn route_or_storage(store: &FederatedStore, key: &ObjectKey) -> Result<Route, StorageError> {
    router::route(store, key).await.map_err(catalog_failed)
}

/// A catalog failure is not a member's fault and not the caller's: it is reported in the
/// provider class with the code saying where it came from, which also keeps it out of the
/// retry ladder (only provider codes that mean "come back" are retryable).
fn catalog_failed(error: StoreError) -> StorageError {
    StorageError::Provider {
        code: Some("catalog".to_owned()),
        message: error.to_string(),
    }
}

/// A journal refusal inside our own commit is an invariant we broke, not a runtime
/// condition: it is reported against the row, with the transition's own words.
fn journal_refused(seq: u64, error: journal::JournalError) -> StoreError {
    match error {
        journal::JournalError::Catalog(error) => StoreError::Catalog(error),
        other => StoreError::Catalog(s3drive_catalog::federation::FederationError::CorruptRow {
            table: "journal",
            id: seq.to_string(),
            reason: other.to_string(),
        }),
    }
}

/// Refusals of the capacity arithmetic: the pool cannot say how much room there is.
fn capacity_refused(key: &ObjectKey, error: &CapacityError) -> StorageError {
    StorageError::InvalidRequest(format!(
        "the pool cannot answer how much room {} has: {error}",
        key.as_str()
    ))
}

/// Refusals of the admission question, with the numbers that decided them.
fn admission_refused(key: &ObjectKey, size: u64, error: &CapacityError) -> StorageError {
    match error {
        CapacityError::NoRoom { member, need, free } => StorageError::InsufficientCapacity {
            member: member.as_str().to_owned(),
            needed: *need,
            free: *free,
        },
        CapacityError::AllMembersFull => StorageError::InsufficientCapacity {
            member: "(the pool)".to_owned(),
            needed: size,
            free: 0,
        },
        CapacityError::MemberOffline(member) => StorageError::Unavailable {
            member: member.as_str().to_owned(),
            reason: "the member is offline and takes no writes".to_owned(),
        },
        CapacityError::MemberNotEligible {
            member,
            health,
            lifecycle,
        } => StorageError::Unavailable {
            member: member.as_str().to_owned(),
            reason: format!("the member is {health} and {lifecycle}, so it takes no new objects"),
        },
        CapacityError::NoLimitDeclared { member } => StorageError::Unavailable {
            member: member.as_str().to_owned(),
            reason: "the member states no capacity total in this mode, so it admits nothing \
                     until one is set"
                .to_owned(),
        },
        CapacityError::ObjectTooLarge {
            bytes,
            max_object_bytes,
        } => StorageError::InvalidRequest(format!(
            "a {bytes}-byte object is over the {max_object_bytes}-byte ceiling for one object, \
             so {} cannot be written at all",
            key.as_str()
        )),
        other => StorageError::InvalidRequest(format!(
            "the pool refused the write of {}: {other}",
            key.as_str()
        )),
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

/// Refusals of the ledger's claim — the same numbers admission uses, at the moment the
/// claim is taken.
fn reserve_refused(key: &str, error: LedgerError) -> StorageError {
    match error {
        LedgerError::NoRoom { member, need, free } => StorageError::InsufficientCapacity {
            member,
            needed: need,
            free,
        },
        other => StorageError::Provider {
            code: Some("catalog".to_owned()),
            message: format!("the ledger refused a claim on {key}: {other}"),
        },
    }
}
