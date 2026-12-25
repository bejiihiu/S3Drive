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
//! The tombstone is written first ([`s3drive_catalog::federation::objects::commit_delete_keeping`],
//! checked against the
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

mod delete;
mod land;
mod plan;

pub use delete::delete;
pub use land::{PutReport, put, put_report};

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use s3drive_capacity::CapacityError;
use s3drive_catalog::federation::journal::{self, IntentOutcome};
use s3drive_core::ObjectKey;
use s3drive_pool::MemberId;
use s3drive_storage::{DeleteRequest, PutRequest, StorageError};
use tokio_util::sync::CancellationToken;

use crate::{
    FederatedStore, MemberStore, StoreError, router,
    router::{ControlRoute, Route},
};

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
// pieces shared by more than one verb
// ---------------------------------------------------------------------------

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

/// A committed change the catalog refused: a condition is the caller's answer, anything
/// else is the catalog's own trouble.
fn commit_failed(error: StoreError) -> StorageError {
    match error {
        StoreError::Object(object) if object.is_conflict() => StorageError::PreconditionFailed,
        other => catalog_failed(other),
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
