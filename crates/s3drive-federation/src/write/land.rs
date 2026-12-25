//! Landing a put: intent, claim, the member write, the commit, and what to undo.
//!
//! Steps 4 to 8 of the write order the parent module documents, plus the two entry points
//! the seam calls. The [`Plan`] this executes was decided by [`super::plan`].

use std::time::{Duration, Instant};

use s3drive_capacity::{AdmissionRequest, CapacityError, PoolLimits, admit};
use s3drive_catalog::federation::journal::{self, IntentOutcome, NewIntent};
use s3drive_catalog::federation::ledger::{
    LedgerError, MemberLimit, NewReservation, ReservationId,
};
use s3drive_catalog::federation::objects::{
    self, CommitOutcome, CommittedLocation, CommittedPut, ObjectError,
};
use s3drive_catalog::federation::{
    Checksum as StoredChecksum, JournalOp, JournalState, LocationRole, LocationState, counters,
};
use s3drive_core::{Checksum, ChecksumAlgorithm, Etag, ObjectKey, PutOutcome, WriteCondition};
use s3drive_pool::{ErrorKind, HealthOutcome, MemberHealth, MemberId, OnReplicaFailure};
use s3drive_storage::{DeleteRequest, HeadRequest, PutRequest, StorageError, ensure_not_cancelled};
use tokio_util::sync::CancellationToken;

use crate::evidence::{self, Claim, Verdict};
use crate::{
    CapacityView, FederatedStore, MemberStore, StoreError, commit, revision, router::Route,
};

use super::control_put;
use super::plan::{CopyTarget, Plan, create_plan, member_limit, overwrite_plan};
use super::{
    admission_refused, catalog_failed, commit_failed, finish_best_effort, member_or_unavailable,
    now_ms, physical_key, route_or_storage,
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

/// One copy that took the bytes, with the bookkeeping its commit needs.
struct Landed {
    target: CopyTarget,
    intent: u64,
    reservation: ReservationId,
    member_etag: Option<String>,
}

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
    let digest = sha256_digest(&request.data)?;
    let entry = StoredChecksum::from_core(&digest);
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
            store, &plan, target, source, condition, &request, &digest, size, now, view, limits,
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
    let mut committed_seqs: Vec<u64> = Vec::with_capacity(landed.len());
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

        match commit_one(store, copy.intent, put, &copy.target.member, size, now).await {
            Ok(outcome) => {
                version = outcome.version;
                committed += 1;
                committed_seqs.push(copy.intent);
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
    // an overwrite that reached some copies and not others published a revision the
    // copies it did not reach do not hold. The row said they were copies of this object,
    // and after this put it may not say that any more: those bytes are the previous
    // revision's (or nobody's), and nothing under this call can tell them apart — a slice
    // carries no digest. Marking the row `stale` is the honest statement, and it is what
    // keeps the read path from serving them under the revision this put just published.
    if !plan.created && committed > 0 {
        let rewritten: std::collections::BTreeSet<&str> = landed
            .iter()
            .map(|copy| copy.target.member.as_str())
            .collect();
        let left: Vec<String> = plan
            .previous_copies
            .iter()
            .filter(|member| !rewritten.contains(member.as_str()))
            .cloned()
            .collect();
        mark_stale(store, key.as_str(), &left, now).await;
    }

    // the off-machine copy of what just committed: one record for the operation, not
    // one per copy, so a put pays one extra PUT whatever its copy count. Awaited, so
    // the record is in the bucket before this call returns; a refused record is a log
    // line, never a failed write -- the bytes are committed and the local journal is
    // still the record of that.
    store.record_control(&committed_seqs, now).await;
    // and the reads collected since the last flush ride the same moment: one small
    // transaction per operation, never one per read
    store.flush_traffic().await;

    Ok(PutReport {
        outcome: PutOutcome {
            key,
            revision: revision::revision_of(version),
            size,
            checksum: Some(digest),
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
    digest: &Checksum,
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
    member_request.checksum = Some(digest.clone());
    let entry = StoredChecksum::from_core(digest);

    // step 2 for this copy: the chosen member's own room, refused with its numbers
    admit(&AdmissionRequest {
        limits,
        members: &view.members,
        target: Some(&target.member),
        bytes: size,
    })
    .map_err(|error| admission_refused(&request.key, size, &error))?;

    // step 4: the intent, in the transaction that does nothing else
    let intent = begin_intent(store, plan, target, source, &entry, size, now).await?;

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
    let started = Instant::now();
    let answer = member
        .object_store()
        .put(member_request, cancel.clone())
        .await;
    let latency = started.elapsed();

    match answer {
        Ok(outcome) if outcome.size == size => {
            // the member took the bytes: one success on its health record, which is what
            // pays for a recovery after a spell of failures
            store
                .note_call(&target.member, HealthOutcome::Ok { latency }, now)
                .await;
            Ok(Landed {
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
            })
        }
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
                // a provider that refused for space is `full` until somebody clears the
                // flag, and placement must stop choosing it — this is the one health state
                // the error-rate tracker cannot infer, so it is set from the refusal itself
                store
                    .mark_health(&target.member, MemberHealth::Full, now)
                    .await;
            }
            // an error is not a verdict about the bytes. The member may have stored them
            // and lost the answer (a reset connection, a killed process, a timeout that
            // fired after the write landed), and the pool's own rule for that window is
            // §3.5's: look, and roll forward when the bytes are ours. Treating the missing
            // answer as "nothing landed" is what leaves a user's bytes on a member with no
            // catalog row and no ledger entry — invisible in `Free`, unnamed for ever.
            //
            // Only a failure that leaves the outcome open is worth the extra call: a
            // refusal (`412`, a full member, a bad digest) has already decided the bytes,
            // and asking again would cost a round trip to learn what the member just said.
            let decided = if outcome_is_unknown(&error) {
                after_a_lost_answer(member, target, &entry, size, cancel).await
            } else {
                None
            };
            match decided {
                Some(member_etag) => {
                    // the follow-up head was answered: whatever the put's answer was, the
                    // member is up, and this call is a success for its health
                    store
                        .note_call(
                            &target.member,
                            HealthOutcome::Ok {
                                latency: Duration::ZERO,
                            },
                            now,
                        )
                        .await;
                    Ok(Landed {
                        target: CopyTarget {
                            member: target.member.clone(),
                            physical_key: target.physical_key.clone(),
                            role: target.role,
                            recorded_etag: target.recorded_etag.clone(),
                        },
                        intent,
                        reservation,
                        member_etag,
                    })
                }
                None => {
                    if let Some(kind) = fault_of(&error) {
                        // a run of these is what takes a member `degraded` and then
                        // `offline`; the tracker's thresholds decide when
                        store
                            .note_call(
                                &target.member,
                                HealthOutcome::Err {
                                    kind,
                                    at: Instant::now(),
                                },
                                now,
                            )
                            .await;
                    }
                    release(store, &reservation).await;
                    finish_best_effort(store, intent, IntentOutcome::Failed, now).await;
                    Err(error)
                }
            }
        }
    }
}

/// Which failures say something about the member rather than about the request.
///
/// Only the shapes a working member would not produce: an unreachable member, a timeout,
/// a 5xx, a throttle. A precondition, a checksum mismatch, a bad request and a full
/// member are all answers from a member that is up, so they must not move health — the
/// full case is `mark_health`'s, from the refusal itself.
fn fault_of(error: &StorageError) -> Option<ErrorKind> {
    match error {
        StorageError::Unavailable { .. } => Some(ErrorKind::Transport),
        StorageError::Provider { code, .. } if error.is_retryable() => match code.as_deref() {
            Some(code) if is_throttle(code) => Some(ErrorKind::Throttled),
            _ => Some(ErrorKind::Server),
        },
        _ => None,
    }
}

/// Codes that mean "the member asked us to slow down", as opposed to "the member broke".
fn is_throttle(code: &str) -> bool {
    matches!(
        code,
        "SlowDown" | "RequestThrottled" | "Throttling" | "ThrottlingException" | "429"
    )
}

/// Did this put failure leave the bytes undecided?
///
/// The two shapes that do: a member that could not be reached (the answer may have died
/// with the connection), and a provider error that means "come back later" — which is what
/// a timeout is. Everything else is a refusal, and a refusal has decided the bytes.
fn outcome_is_unknown(error: &StorageError) -> bool {
    match error {
        StorageError::Unavailable { .. } => true,
        StorageError::Provider { code: None, .. } => true,
        StorageError::Provider { .. } => error.is_retryable(),
        _ => false,
    }
}

/// Ask the destination what it holds, so a lost answer is decided by the bytes and not by
/// the silence.
///
/// `Some(member_etag)` means the bytes this copy wrote are there and the caller may commit
/// them. `None` means either "they are not there" or "the member could not say": both end
/// the same way at the write path — the claim goes back and the intent is left for the
/// recovery pass, which asks again without a caller waiting on it.
async fn after_a_lost_answer(
    member: &MemberStore,
    target: &CopyTarget,
    digest: &StoredChecksum,
    size: u64,
    cancel: &CancellationToken,
) -> Option<Option<String>> {
    let key = physical_key(&target.physical_key).ok()?;
    let head = member
        .object_store()
        .head(HeadRequest::new(key), cancel.clone())
        .await;
    let claim = Claim {
        size: Some(size),
        checksum: Some(digest),
        recorded_etag: target.recorded_etag.as_deref(),
    };
    match head {
        Ok(metadata) => match evidence::land(&metadata, &claim) {
            Verdict::Ours { member_etag, .. } => {
                tracing::warn!(
                    member = %target.member,
                    "a put answered with an error and the bytes are there; the copy is committed"
                );
                Some(member_etag)
            }
            other => {
                tracing::warn!(
                    member = %target.member,
                    verdict = ?other,
                    "a put answered with an error and the destination is not these bytes"
                );
                None
            }
        },
        Err(StorageError::NotFound { .. }) => None,
        Err(error) => {
            tracing::warn!(
                member = %target.member,
                %error,
                "a put answered with an error and the destination could not be asked; \
                 the intent is left for the recovery pass"
            );
            None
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
            journal::begin_intent(tx, intent, now).map_err(|error| commit::journal_error(0, error))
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
    member: &MemberId,
    size: u64,
    now: u64,
) -> Result<CommitOutcome, StorageError> {
    let member = member.as_str().to_owned();
    let day = s3drive_utils::utc_day(now);
    store
        .catalog()
        .write_immediate(move |tx| {
            // the day's traffic rides in the transaction that already commits the put:
            // no second transaction, and the count can never land without the row or the
            // row without the count
            if let Some(day) = &day {
                counters::add(tx, day, &member, &counters::Traffic::put(size))?;
            }
            let outcome = objects::commit_put(tx, put)?;
            commit::settle_committed(tx, intent, JournalState::Pending, now)?;
            Ok(outcome)
        })
        .await
        .map_err(commit_failed)
}

/// Say what the catalog may no longer claim about a copy: its bytes are not this
/// revision's.
///
/// Best effort and never fatal: the put has already succeeded, and a copy left
/// `unverified` is the same shape a `pool verify` pass fixes later. A member with no row
/// for this key (a copy that was never recorded) is simply not there to mark.
async fn mark_stale(store: &FederatedStore, key: &str, members: &[String], now: u64) {
    if members.is_empty() {
        return;
    }
    let key = key.to_owned();
    let log_key = key.clone();
    let members = members.to_vec();
    let answer = store
        .catalog()
        .write(move |tx| {
            for member in &members {
                match objects::mark_location(tx, &key, member, LocationState::Stale, now) {
                    Ok(()) | Err(ObjectError::LocationNotFound { .. }) => {}
                    Err(error) => return Err(StoreError::from(error)),
                }
            }
            Ok(())
        })
        .await;
    match answer {
        Ok(()) => {}
        Err(error) => tracing::warn!(
            key = %log_key,
            %error,
            "a copy this put could not rewrite was not marked stale; it still reads as a copy \
             of the new revision"
        ),
    }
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

fn etag_of(version: u64) -> Result<Etag, StorageError> {
    Etag::new(revision::etag_text(version)).map_err(|error| {
        StorageError::InvalidRequest(format!("a pool revision is not an etag: {error}"))
    })
}

/// The whole-object digest of the bytes, in the one spelling the project uses.
///
/// Base64 because that is what the S3 `x-amz-checksum-sha256` header carries and
/// therefore what the catalog stores: a producer that spelled it any other way would
/// be handing a second convention to every reader (see `s3drive_core::Checksum`).
fn sha256_digest(data: &[u8]) -> Result<Checksum, StorageError> {
    use sha2::Digest as _;
    Checksum::from_digest(ChecksumAlgorithm::Sha256, &sha2::Sha256::digest(data)).map_err(|error| {
        StorageError::InvalidRequest(format!("a computed checksum is not a checksum: {error}"))
    })
}

/// Refusals of the capacity arithmetic: the pool cannot say how much room there is.
fn capacity_refused(key: &ObjectKey, error: &CapacityError) -> StorageError {
    StorageError::InvalidRequest(format!(
        "the pool cannot answer how much room {} has: {error}",
        key.as_str()
    ))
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
