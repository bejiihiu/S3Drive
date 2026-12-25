//! Deleting one object: the tombstone, then every copy at its own member.
//!
//! The tombstone goes first so the key stops reading as a file immediately; the copies
//! follow, one journal row per member, so a crash mid-way leaves a record per member
//! instead of a surprising half-deleted object. The parent module documents what happens
//! to a copy the pool cannot ask about.

use std::sync::Arc;

use s3drive_catalog::federation::journal::{self, IntentOutcome, NewIntent};
use s3drive_catalog::federation::objects;
use s3drive_catalog::federation::{JournalOp, JournalState, LocationRow, counters};
use s3drive_core::{Etag, ReadCondition, WriteCondition};
use s3drive_pool::MemberId;
use s3drive_storage::{DeleteRequest, StorageError, ensure_not_cancelled};
use tokio_util::sync::CancellationToken;

use crate::{FederatedStore, MemberStore, commit, revision, router::ObjectRoute, router::Route};

use super::control_delete;
use super::{
    catalog_failed, commit_failed, finish_best_effort, now_ms, physical_key, route_or_storage,
};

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
                // IMMEDIATE, not deferred: commit_delete checks the pool revision and then
                // writes, so the check has to be the state the write lands on
                .write_immediate(move |tx| {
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
                journal::begin_intent(tx, intent, now)
                    .map_err(|error| commit::journal_error(0, error))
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

    // the copies this delete will not even ask about: a member nobody can prove is
    // reachable keeps its row (unverified) and its bytes in the ledger. The tombstone
    // keeps *every* row, though — a copy that is still there until a member confirms it
    // deleted it has to stay counted, and a member that answers and refuses this delete is
    // exactly that case. The confirmed ones lose their row below, one member at a time.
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
    let all: Vec<String> = object
        .copies
        .iter()
        .map(|copy| copy.member_id.clone())
        .collect();
    let outcome = store
        .catalog()
        // the tombstone validates the condition and then writes; deferred would let a second
        // writer commit inside the window and turn the condition answer into a lock answer
        .write_immediate(move |tx| {
            let keep: Vec<&str> = all.iter().map(String::as_str).collect();
            Ok(objects::commit_delete_keeping(
                tx, &name, &tombstone, &keep, now,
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
    let mut committed_seqs: Vec<u64> = Vec::new();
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
                confirm_deleted(store, &key, &copy.member_id, *seq, now).await?;
                highest_committed = highest_committed.max(*seq);
                committed_seqs.push(*seq);
            }
            // a reachable member that answers "no such object" has confirmed the bytes are
            // not there, which is the delete's whole aim: the row goes
            Err(StorageError::NotFound { .. }) => {
                confirm_deleted(store, &key, &copy.member_id, *seq, now).await?;
                highest_committed = highest_committed.max(*seq);
                committed_seqs.push(*seq);
            }
            Err(error) => {
                // the member answered, and its answer was not "deleted": the bytes are still
                // there, so the row stays (unverified, counted by the ledger) and the attempt
                // is over. A row left open here would name work a second pass cannot do — the
                // same member will refuse the same delete — and an open journal row is what
                // keeps a pool out of read-only use.
                //
                // `Unavailable` is the one exception, because it is not an answer: a member
                // nobody could reach has said nothing, and a pass that can reach it later
                // still owes this delete. That row stays `failed` on purpose.
                tracing::warn!(
                    key = %key,
                    member = %copy.member_id,
                    %error,
                    "a copy could not be deleted; its row stays where the bytes are"
                );
                if matches!(
                    error,
                    StorageError::Unavailable { .. } | StorageError::Cancelled
                ) {
                    finish_best_effort(store, *seq, IntentOutcome::Failed, now).await;
                } else {
                    settle_abandoned(store, *seq, now).await;
                }
            }
        }
    }

    if highest_committed > 0 {
        store
            .catalog()
            .write(move |tx| commit::bump_watermark(tx, highest_committed, now))
            .await
            .map_err(catalog_failed)?;
    }
    // one record for the whole delete, whatever the member count: the record carries a
    // row per member and costs one extra PUT, the same as a put's
    store.record_control(&committed_seqs, now).await;
    store.flush_traffic().await;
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

/// The member confirmed the copy is gone: drop its row and the bytes it accounted for, and
/// settle the intent in the same transaction.
async fn confirm_deleted(
    store: &FederatedStore,
    key: &str,
    member: &str,
    intent: u64,
    now: u64,
) -> Result<(), StorageError> {
    let key = key.to_owned();
    let member = member.to_owned();
    let day = s3drive_utils::utc_day(now);
    store
        .catalog()
        .write(move |tx| {
            if let Some(day) = &day {
                counters::add(tx, day, &member, &counters::Traffic::delete())?;
            }
            objects::commit_deleted_copy(tx, &key, &member)?;
            commit::mark_committed(tx, intent, JournalState::Pending, now)?;
            Ok(())
        })
        .await
        .map_err(catalog_failed)
}

/// The member refused the delete: the bytes are still there, so the row stays and the
/// attempt is finished. Nothing is owed to a second pass — the same member will refuse the
/// same delete — and the row is what says those bytes are still in that bucket.
async fn settle_abandoned(store: &FederatedStore, intent: u64, now: u64) {
    finish_best_effort(store, intent, IntentOutcome::Abandoned, now).await;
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
