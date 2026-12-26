//! The decision table: what one stale intent is worth, per op.
//!
//! `place`/`import`/`replicate` ask the destination and commit what landed, `move` swaps the
//! catalog reference, `delete` writes the tombstone and never touches the bytes. Every
//! branch ends in one catalog transaction, which is what makes a cancellation between two
//! intents leave nothing half-decided. The table itself is the parent module's doc.
//!
//! ## Why these commits are on the deferred door
//!
//! The commits here go through [`crate::CatalogHandle::write`], not `write_immediate`, and
//! this file is the *only* sanctioned exception to the rule that a commit which validates a
//! revision takes the `IMMEDIATE` lock first. A recovery pass is single-writer by
//! construction: it runs inside the process that already holds the pool's exclusive writer
//! lock — a mount before it serves a byte, or the CLI verb that took the lock — so there is
//! no second writer to commit inside its read-then-write window. The `IMMEDIATE` door here
//! would cost a lock acquisition and buy nothing.

use std::time::Instant;

use rusqlite::{Transaction, params};
use s3drive_catalog::federation::journal::{self, IntentOutcome, JournalError};
use s3drive_catalog::federation::objects::{
    self, CommittedLocation, CommittedPut, LocationSwap, ObjectError,
};
use s3drive_catalog::federation::{
    FederationError, JournalOp, JournalRow, LocationRole, LocationState, ObjectOrigin,
};
use s3drive_core::{ObjectKey, UploadId, WriteCondition};
use s3drive_storage::{AbortMultipartRequest, HeadRequest, StorageError};
use tokio_util::sync::CancellationToken;

use crate::evidence::{self, Claim, Verdict};
use crate::health::observe_call;
use crate::{FederatedStore, MemberStore, StoreError, commit};

use super::{Decision, Settle, journal_to_federation, match_etag, member_store};

pub(super) async fn settle(
    store: &FederatedStore,
    row: &JournalRow,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<(Decision, String), Settle> {
    match row.op {
        JournalOp::Place | JournalOp::Import | JournalOp::Replicate => {
            settle_write(store, row, now_ms, cancel).await
        }
        JournalOp::Move => settle_move(store, row, now_ms, cancel).await,
        JournalOp::Delete => settle_delete(store, row, now_ms, cancel).await,
        JournalOp::Detach => Ok((
            Decision::Failed,
            "a detach is settled by the drain lifecycle, not by this pass".to_owned(),
        )),
    }
}

/// The write ops: `place`, `import` and `replicate` all put bytes on a destination and
/// ask it whether they landed.
async fn settle_write(
    store: &FederatedStore,
    row: &JournalRow,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<(Decision, String), Settle> {
    let (Some(dst_member), Some(physical)) = (row.dst_member.clone(), row.dst_physical.clone())
    else {
        return Ok((
            Decision::Failed,
            "the intent names no destination member and physical key".to_owned(),
        ));
    };
    let Some(member) = member_store(store, &dst_member) else {
        touch(store, row.seq, now_ms).await?;
        return Ok((
            Decision::LeftPending,
            format!("the pool has no store for member {dst_member}; the intent stays open"),
        ));
    };
    if !member.serves_reads() {
        touch(store, row.seq, now_ms).await?;
        return Ok((
            Decision::LeftPending,
            format!(
                "member {dst_member} is not provably reachable; a 404 from it would mean \
                 nothing, so the intent stays open and keeps its claim"
            ),
        ));
    }

    let head = match head(store, member.as_ref(), &physical, cancel, now_ms).await? {
        Head::Found(head) => head,
        Head::NotFound => {
            abandon(store, row, now_ms).await?;
            return Ok((
                Decision::Abandoned,
                format!("member {dst_member} is reachable and has no bytes at {physical}"),
            ));
        }
        Head::Unanswered(error) => {
            touch(store, row.seq, now_ms).await?;
            return Ok((
                Decision::Failed,
                format!("member {dst_member} answered {error}; the pass will retry"),
            ));
        }
    };

    // what the catalog already said about this copy: the member etag recorded for that
    // member *and that physical key* is the one thing that tells a same-size destination
    // apart from our bytes when the member reports no digest. A row for the same member at
    // another physical key is a different copy, and its etag says nothing about this one.
    let recorded = recorded_copy(store, &row.object_key, &dst_member, &physical).await?;
    let claim = Claim {
        size: row.bytes,
        checksum: row.checksum.as_ref(),
        recorded_etag: recorded
            .as_ref()
            .and_then(|copy| copy.member_etag.as_deref()),
    };

    let landing = match evidence::land(&head, &claim) {
        Verdict::Ours { size, member_etag } => Landing {
            member: dst_member,
            physical,
            size,
            // we can vouch for the digest only when the member reported one and it matched;
            // a missing member checksum with a recorded intent checksum is "size verified,
            // digest not", which is recorded as unverified rather than claimed as present
            verified: head.checksum.is_some() && row.checksum.is_some(),
            role: if row.op == JournalOp::Replicate {
                LocationRole::Replica
            } else {
                LocationRole::Primary
            },
            member_etag,
        },
        // the destination holds different content of a size this write knows: the previous
        // revision of this object, or a write that lost. Our bytes are provably not there,
        // so there is nothing to commit and nothing to keep asking about — `failed` is not
        // a state a pool may sit in, and a bare 503 during an overwrite is exactly how a
        // pool used to stay out of read-only use until somebody edited the catalog.
        Verdict::Superseded(detail) => {
            mark_recorded_stale(store, row, recorded, now_ms).await?;
            abandon(store, row, now_ms).await?;
            return Ok((
                Decision::Abandoned,
                format!(
                    "{detail}; the bytes are left in place and the copy is not this revision's"
                ),
            ));
        }
        // somebody else's object, or bytes nothing here can identify: not ours, not
        // deletable, and not decidable by this pass. The row stays open and `doctor` shows
        // it — that is the flag this pass leaves behind.
        Verdict::Foreign(detail) | Verdict::Unknown(detail) => {
            touch(store, row.seq, now_ms).await?;
            return Ok((
                Decision::Failed,
                format!("{detail}; those bytes are not ours and were left in place"),
            ));
        }
    };
    let row = row.clone();
    store
        .catalog()
        .write(move |tx| forward_write(tx, &row, &landing, now_ms))
        .await
        .map_err(Settle::Failed)
}

/// The catalog's own row for the destination copy, when it has one.
///
/// "The destination copy" is `(member, physical key)`: a row on the same member under a
/// different physical key is another copy of the same object, and its etag belongs to those
/// bytes.
async fn recorded_copy(
    store: &FederatedStore,
    key: &str,
    member: &str,
    physical: &str,
) -> Result<Option<s3drive_catalog::federation::LocationRow>, Settle> {
    let key = key.to_owned();
    let member = member.to_owned();
    let physical = physical.to_owned();
    let copies = store
        .catalog()
        .read(move |catalog| catalog.read(|conn| objects::locations_of(conn, &key)))
        .await
        .map_err(Settle::Failed)?;
    Ok(copies
        .into_iter()
        .find(|copy| copy.member_id == member && copy.physical_key == physical))
}

/// Say what the catalog may no longer claim about the destination copy.
///
/// A destination holding different content is not a copy of the revision the catalog names,
/// so the row goes `stale`: readers stop being served from it, and `pool verify`/`repair`
/// can find it. Best effort — the row is about to be abandoned either way, and a copy that
/// stays `unverified` is what a verify pass fixes after the fact.
async fn mark_recorded_stale(
    store: &FederatedStore,
    row: &JournalRow,
    recorded: Option<s3drive_catalog::federation::LocationRow>,
    now_ms: u64,
) -> Result<(), Settle> {
    let Some(copy) = recorded else {
        return Ok(());
    };
    if copy.state == LocationState::Stale {
        return Ok(());
    }
    let key = row.object_key.clone();
    let member = copy.member_id;
    let answer = store
        .catalog()
        .write(move |tx| {
            objects::mark_location(tx, &key, &member, LocationState::Stale, now_ms)
                .map_err(StoreError::from)
        })
        .await;
    match answer {
        Ok(()) => Ok(()),
        // the row went away under the pass: nothing to mark
        Err(StoreError::Object(ObjectError::LocationNotFound { .. })) => Ok(()),
        Err(error) => Err(Settle::Failed(error)),
    }
}

/// The destination facts a write intent landed with: what the member said, turned into
/// the arguments of a catalog commit.
struct Landing {
    member: String,
    physical: String,
    size: u64,
    verified: bool,
    role: LocationRole,
    member_etag: Option<String>,
}

fn forward_write(
    tx: &mut Transaction<'_>,
    row: &JournalRow,
    landing: &Landing,
    now_ms: u64,
) -> Result<(Decision, String), StoreError> {
    let member = landing.member.as_str();
    let physical = landing.physical.as_str();
    let existing = objects::object_get(tx, &row.object_key)?;
    let previous = objects::locations_of(tx, &row.object_key)?;

    if previous
        .iter()
        .any(|location| location.member_id == member && location.physical_key == physical)
    {
        // the catalog already has this copy: the crash landed between `commit_put` and
        // the journal's terminal state, and the record is the only thing missing — a row
        // marked `failed` describes an attempt, not the bytes, and the bytes are here
        finish_forward(tx, row, now_ms)?;
        let decision = if row.op == JournalOp::Replicate {
            Decision::Adopted
        } else {
            Decision::Committed
        };
        return Ok((
            decision,
            "the destination copy was already recorded; the intent only needed finishing"
                .to_owned(),
        ));
    }

    let live = existing.as_ref().filter(|object| !object.is_deleted());
    if row.op == JournalOp::Replicate && live.is_none() {
        abandon_in(tx, row, now_ms)?;
        return Ok((
            Decision::Abandoned,
            "the object the replica was for is no longer live; the copy is left in place"
                .to_owned(),
        ));
    }

    let condition = if row.op == JournalOp::Replicate {
        WriteCondition::Unconditional
    } else {
        match row.expected_version {
            Some(version) => match match_etag(version) {
                Some(etag) => WriteCondition::MatchEtag(etag),
                None => {
                    return Ok((
                        Decision::Failed,
                        "the intent names a revision this build cannot spell".to_owned(),
                    ));
                }
            },
            None => WriteCondition::CreateNew,
        }
    };
    let origin = match row.op {
        JournalOp::Import => ObjectOrigin::Imported,
        // place/move/replicate keep an existing object's origin and default a fresh write
        // to `created` — the bytes were put through the pool
        _ => live.map_or(ObjectOrigin::Created, |object| object.origin),
    };
    let copies_expected = live.map_or(1, |object| object.copies_expected).max(1);
    let checksum = row
        .checksum
        .clone()
        .or_else(|| live.and_then(|object| object.checksum.clone()));

    let mut put = CommittedPut::new(row.object_key.clone(), landing.size, origin, now_ms);
    put.checksum = checksum;
    put.copies_expected = copies_expected;
    put.condition = condition;
    put.locations = vec![CommittedLocation {
        member: landing.member.clone(),
        physical_key: landing.physical.clone(),
        key_digest: None,
        endpoint_fingerprint: None,
        member_etag: landing.member_etag.clone(),
        member_size: Some(landing.size),
        role: landing.role,
        state: if landing.verified {
            LocationState::Present
        } else {
            LocationState::Unverified
        },
    }];

    match objects::commit_put(tx, put) {
        Ok(outcome) => {
            finish_forward(tx, row, now_ms)?;
            let decision = if row.op == JournalOp::Replicate || !outcome.bumped {
                Decision::Adopted
            } else {
                Decision::Committed
            };
            let detail = if outcome.bumped {
                format!("rolled forward to revision p{}", outcome.version)
            } else {
                format!(
                    "attached the copy to revision p{} without moving it",
                    outcome.version
                )
            };
            Ok((decision, detail))
        }
        Err(error) if error.is_conflict() => {
            // two intents, one key: the oldest seq committed, this one is a race the
            // revision refuses. It is never retried — retrying would overwrite a
            // revision somebody else just published.
            abandon_in(tx, row, now_ms)?;
            Ok((
                Decision::Abandoned,
                format!(
                    "the catalog refused the commit ({error}); another intent for this key won"
                ),
            ))
        }
        Err(error) => Err(StoreError::from(error)),
    }
}

async fn settle_move(
    store: &FederatedStore,
    row: &JournalRow,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<(Decision, String), Settle> {
    let (Some(dst_member), Some(physical)) = (row.dst_member.clone(), row.dst_physical.clone())
    else {
        return Ok((
            Decision::Failed,
            "the move intent names no destination member and physical key".to_owned(),
        ));
    };
    let Some(src_member) = row.src_member.clone() else {
        touch(store, row.seq, now_ms).await?;
        return Ok((
            Decision::Failed,
            "the move intent names no source member".to_owned(),
        ));
    };
    let Some(member) = member_store(store, &dst_member) else {
        touch(store, row.seq, now_ms).await?;
        return Ok((
            Decision::LeftPending,
            format!("the pool has no store for member {dst_member}; the intent stays open"),
        ));
    };
    if !member.serves_reads() {
        touch(store, row.seq, now_ms).await?;
        return Ok((
            Decision::LeftPending,
            format!("member {dst_member} is not provably reachable; the intent stays open"),
        ));
    }

    let head = match head(store, member.as_ref(), &physical, cancel, now_ms).await? {
        Head::Found(head) => head,
        Head::NotFound => {
            // the mid-write row of the crash matrix: the parts a crashed streamed move left are ours
            // and nothing will complete them, so they are ended before the intent
            // gives up on the move. Best effort — a member that cannot be asked
            // leaves them for the upload sweep, and losing the id would be worse
            end_journaled_upload(store, member.as_ref(), row, now_ms, cancel).await;
            abandon(store, row, now_ms).await?;
            return Ok((
                Decision::Abandoned,
                format!(
                    "member {dst_member} is reachable and has no bytes at {physical}; the \
                     source copy and the catalog are unchanged"
                ),
            ));
        }
        Head::Unanswered(error) => {
            touch(store, row.seq, now_ms).await?;
            return Ok((
                Decision::Failed,
                format!("member {dst_member} answered {error}; the pass will retry"),
            ));
        }
    };
    if let Some(expected) = row.bytes
        && expected != head.size
    {
        touch(store, row.seq, now_ms).await?;
        return Ok((
            Decision::Failed,
            format!(
                "the destination holds {} bytes, the move expected {expected}; left in place",
                head.size
            ),
        ));
    }
    let size = head.size;
    let member_etag = head
        .revision
        .etag
        .as_ref()
        .map(|etag| etag.as_str().to_owned());
    let landing = MoveTo {
        from: src_member,
        to: dst_member,
        physical,
        size,
        member_etag,
    };
    let row = row.clone();
    store
        .catalog()
        .write(move |tx| forward_move(tx, &row, &landing, now_ms))
        .await
        .map_err(Settle::Failed)
}

/// End the multipart upload a rolled-back move left at its destination.
///
/// A streamed move journals its upload id into the intent's `detail`; when the
/// destination holds no completed object, nothing will ever complete that upload, and
/// its parts are ours. NoSuchUpload is the desired end state; any other refusal is a
/// warning, because the row is about to be abandoned and this pass is the last thing
/// that knows the id.
async fn end_journaled_upload(
    store: &FederatedStore,
    member: &MemberStore,
    row: &JournalRow,
    now_ms: u64,
    cancel: &CancellationToken,
) {
    let Some(detail) = journal::IntentDetail::of_row(row).ok().flatten() else {
        return;
    };
    let Some(raw) = detail.upload_id else {
        return;
    };
    let Some(physical) = row.dst_physical.clone() else {
        return;
    };
    let (Ok(upload_id), Ok(key)) = (UploadId::new(raw.clone()), ObjectKey::new(physical)) else {
        tracing::warn!(
            seq = row.seq,
            upload = %raw,
            "the intent names a multipart upload this pass cannot address; its parts are left"
        );
        return;
    };
    let started = Instant::now();
    let answer = member
        .object_store()
        .abort_multipart(AbortMultipartRequest { key, upload_id }, cancel.clone())
        .await;
    observe_call(store, member.id(), started.elapsed(), &answer, now_ms).await;
    match answer {
        Ok(()) | Err(StorageError::NoSuchUpload(_)) | Err(StorageError::Cancelled) => {}
        Err(error) => tracing::warn!(
            seq = row.seq,
            upload = %raw,
            %error,
            "a rolled-back move could not end its multipart upload; the parts are left for a \
             pass that can reach the member"
        ),
    }
}

struct MoveTo {
    from: String,
    to: String,
    physical: String,
    size: u64,
    member_etag: Option<String>,
}

fn forward_move(
    tx: &mut Transaction<'_>,
    row: &JournalRow,
    landing: &MoveTo,
    now_ms: u64,
) -> Result<(Decision, String), StoreError> {
    let existing = objects::object_get(tx, &row.object_key)?;
    let previous = objects::locations_of(tx, &row.object_key)?;

    if previous.iter().any(|location| {
        location.member_id == landing.to && location.physical_key == landing.physical
    }) {
        // the swap already happened; only the journal record is behind
        finish_forward(tx, row, now_ms)?;
        return Ok((
            Decision::Committed,
            "the destination copy is already recorded; the move only needed finishing".to_owned(),
        ));
    }
    let Some(object) = existing.as_ref().filter(|object| !object.is_deleted()) else {
        abandon_in(tx, row, now_ms)?;
        return Ok((
            Decision::Abandoned,
            "the object the move was for is gone; the copy is left in place".to_owned(),
        ));
    };
    if !previous
        .iter()
        .any(|location| location.member_id == landing.from)
    {
        return Ok((
            Decision::Failed,
            "the move has no source copy left to swap; the intent is left open".to_owned(),
        ));
    }

    let swap = LocationSwap {
        key: row.object_key.clone(),
        from: landing.from.clone(),
        to: landing.to.clone(),
        physical_key: landing.physical.clone(),
        key_digest: None,
        endpoint_fingerprint: None,
        member_etag: landing.member_etag.clone(),
        member_size: Some(landing.size),
        expected_version: row.expected_version.unwrap_or(object.version),
        now_ms,
    };
    match objects::swap_location(tx, swap) {
        Ok(()) => {
            finish_forward(tx, row, now_ms)?;
            Ok((
                Decision::Committed,
                "swapped the catalog reference to the destination copy".to_owned(),
            ))
        }
        Err(error) if error.is_conflict() => {
            abandon_in(tx, row, now_ms)?;
            Ok((
                Decision::Abandoned,
                format!("the catalog refused the swap ({error}); another write won the revision"),
            ))
        }
        Err(ObjectError::LocationNotFound { .. }) => Ok((
            Decision::Failed,
            "the move has no source copy left to swap; the intent is left open".to_owned(),
        )),
        Err(error) => Err(StoreError::from(error)),
    }
}

async fn settle_delete(
    store: &FederatedStore,
    row: &JournalRow,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<(Decision, String), Settle> {
    if row.src_physical.is_some() {
        // a delete intent that names a physical key is a single-copy delete (a
        // rebalance drop), not an object delete: the object stays live
        return settle_copy_delete(store, row, now_ms, cancel).await;
    }
    let row = row.clone();
    store
        .catalog()
        .write(move |tx| delete_in(tx, &row, now_ms))
        .await
        .map_err(Settle::Failed)
}

/// A `delete` intent for one copy: settle it from what the member actually holds.
///
/// Recovery never deletes a byte from a member, so it can only act on what the
/// member's own answer proves. A reachable member with no bytes at the physical key
/// settles the drop: the copy is really gone, so its row and the bytes it accounted
/// for leave the catalog in one transaction. A member that still holds the copy
/// settles the other way — the drop never happened, so the intent is abandoned and
/// the row keeps counting those bytes. A member that cannot be asked leaves the row
/// open for a pass that can.
async fn settle_copy_delete(
    store: &FederatedStore,
    row: &JournalRow,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<(Decision, String), Settle> {
    let (Some(member_id), Some(physical)) = (row.src_member.clone(), row.src_physical.clone())
    else {
        return Ok((
            Decision::Failed,
            "the drop intent names no member and physical key".to_owned(),
        ));
    };
    let Some(member) = member_store(store, &member_id) else {
        touch(store, row.seq, now_ms).await?;
        return Ok((
            Decision::LeftPending,
            format!("the pool has no store for member {member_id}; the drop intent stays open"),
        ));
    };
    if !member.serves_reads() {
        touch(store, row.seq, now_ms).await?;
        return Ok((
            Decision::LeftPending,
            format!("member {member_id} is not provably reachable; the drop intent stays open"),
        ));
    }
    match head(store, member.as_ref(), &physical, cancel, now_ms).await? {
        Head::Found(_) => {
            abandon(store, row, now_ms).await?;
            Ok((
                Decision::Abandoned,
                format!(
                    "member {member_id} still holds the copy at {physical}; the drop did not \
                     happen and the location row stays"
                ),
            ))
        }
        Head::NotFound => {
            let row = row.clone();
            let in_tx = member_id.clone();
            store
                .catalog()
                .write(move |tx| -> Result<(), StoreError> {
                    objects::commit_deleted_copy(tx, &row.object_key, &in_tx)?;
                    commit::settle_committed(tx, row.seq, row.state, now_ms)?;
                    Ok(())
                })
                .await
                .map_err(Settle::Failed)?;
            Ok((
                Decision::Committed,
                format!(
                    "member {member_id} is reachable and has no bytes at {physical}; the copy's \
                     row and its ledger bytes are released"
                ),
            ))
        }
        Head::Unanswered(error) => {
            touch(store, row.seq, now_ms).await?;
            Ok((
                Decision::Failed,
                format!("member {member_id} answered {error}; the drop intent stays open"),
            ))
        }
    }
}

fn delete_in(
    tx: &mut Transaction<'_>,
    row: &JournalRow,
    now_ms: u64,
) -> Result<(Decision, String), StoreError> {
    let existing = objects::object_get(tx, &row.object_key)?;
    let live = existing.as_ref().filter(|object| !object.is_deleted());
    if live.is_none() {
        // never written, or already a tombstone: the desired end state, only the journal
        // record is behind
        finish_forward(tx, row, now_ms)?;
        return Ok((
            Decision::Committed,
            "there was nothing live to delete; the record is the desired end state".to_owned(),
        ));
    }

    let condition = match row.expected_version {
        Some(version) => match match_etag(version) {
            Some(etag) => WriteCondition::MatchEtag(etag),
            None => {
                return Ok((
                    Decision::Failed,
                    "the intent names a revision this build cannot spell".to_owned(),
                ));
            }
        },
        None => WriteCondition::Unconditional,
    };
    match objects::commit_delete(tx, &row.object_key, &condition, now_ms) {
        Ok(_) => {
            finish_forward(tx, row, now_ms)?;
            Ok((
                Decision::Committed,
                "tombstoned; any bytes left on the members are reported as orphans, \
                 never deleted here"
                    .to_owned(),
            ))
        }
        Err(error) if error.is_conflict() => {
            abandon_in(tx, row, now_ms)?;
            Ok((
                Decision::Abandoned,
                format!("the catalog refused the delete ({error}); another write won"),
            ))
        }
        Err(error) => Err(StoreError::from(error)),
    }
}

/// What a member said about the destination.
enum Head {
    Found(s3drive_core::ObjectMetadata),
    NotFound,
    /// The member answered an error that is not `404`.
    Unanswered(StorageError),
}

async fn head(
    store: &FederatedStore,
    member: &MemberStore,
    physical: &str,
    cancel: &CancellationToken,
    now_ms: u64,
) -> Result<Head, Settle> {
    let Ok(key) = ObjectKey::new(physical.to_owned()) else {
        return Ok(Head::Unanswered(StorageError::InvalidRequest(
            "the intent names a physical key this build cannot use".to_owned(),
        )));
    };
    let started = Instant::now();
    let answer = member
        .object_store()
        .head(HeadRequest::new(key), cancel.clone())
        .await;
    observe_call(store, member.id(), started.elapsed(), &answer, now_ms).await;
    match answer {
        Ok(metadata) => Ok(Head::Found(metadata)),
        Err(StorageError::Cancelled) => Err(Settle::Cancelled),
        Err(StorageError::NotFound { .. }) => Ok(Head::NotFound),
        Err(error) => Ok(Head::Unanswered(error)),
    }
}

/// Mark the forward path and give the claim back: one shared spelling of "the intent is
/// committed and the watermark is past it", then the claim this pass took.
fn finish_forward(tx: &Transaction<'_>, row: &JournalRow, now_ms: u64) -> Result<(), StoreError> {
    commit::settle_committed(tx, row.seq, row.state, now_ms)?;
    release_claims(tx, row.seq, &row.object_key)
}

fn abandon_in(tx: &Transaction<'_>, row: &JournalRow, now_ms: u64) -> Result<(), StoreError> {
    mark(tx, row.seq, IntentOutcome::Abandoned, now_ms)?;
    release_claims(tx, row.seq, &row.object_key)
}

fn mark(
    tx: &Transaction<'_>,
    seq: u64,
    outcome: IntentOutcome,
    now_ms: u64,
) -> Result<(), StoreError> {
    journal::finish_intent(tx, seq, outcome, now_ms).map_err(journal_to_store)
}

fn release_claims(tx: &Transaction<'_>, seq: u64, key: &str) -> Result<(), StoreError> {
    let seq = i64::try_from(seq)
        .map_err(|_| StoreError::Catalog(FederationError::TimestampOutOfRange { value: seq }))?;
    tx.execute(
        "DELETE FROM reservations WHERE seq = ?1 OR (seq IS NULL AND object_key = ?2)",
        params![seq, key],
    )?;
    Ok(())
}

async fn touch(store: &FederatedStore, seq: u64, now_ms: u64) -> Result<(), Settle> {
    store
        .catalog()
        .write(move |tx| journal::bump_attempts(tx, seq, now_ms).map_err(journal_to_store))
        .await
        .map_err(Settle::Failed)?;
    Ok(())
}

async fn abandon(store: &FederatedStore, row: &JournalRow, now_ms: u64) -> Result<(), Settle> {
    let row = row.clone();
    store
        .catalog()
        .write(move |tx| abandon_in(tx, &row, now_ms))
        .await
        .map_err(Settle::Failed)?;
    Ok(())
}

fn journal_to_store(error: JournalError) -> StoreError {
    StoreError::Catalog(journal_to_federation(error))
}
