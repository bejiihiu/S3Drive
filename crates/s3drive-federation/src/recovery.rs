//! Settling what a crash left behind in the pool's journal.
//!
//! Every write commits in two halves that cannot be made atomic: the bytes land on a
//! member, and then the catalog records where they landed. An intent row written
//! *before* the member call is what makes the gap recoverable, and this pass reads
//! those rows and decides, per row, whether the object landed or not.
//!
//! ## The decision, per stale intent
//!
//! The destination is asked one question — `head(dst_member, dst_physical)` — and the
//! answer is filtered by whether the member is *provably reachable* first. The gate is
//! [`MemberStore::serves_reads`]: the same health-and-lifecycle predicate the read path
//! uses. A member that is `offline` or `detached` cannot tell us the object is gone, so
//! it is not asked and its intent stays open; a `404` is only "nothing landed" when the
//! member that said it is reachable.
//!
//! ```text
//! the pool has no store for the member            -> LeftPending (touch, keep the claim)
//! the member is not provably reachable            -> LeftPending (touch, keep the claim)
//! NotFound from a reachable member                -> Abandoned (roll back, release the claim)
//! Found, size != bytes, or both checksums differ  -> Failed (flag; the bytes are not
//!                                                    ours and are left in place)
//! Found, size == bytes (checksum matches when both are known) -> roll forward:
//!     the copy is already recorded                -> Committed (finish the record)
//!     place / import: commit_put, CreateNew or If-Match(expected)
//!         the revision advanced                   -> Committed
//!         the revision did not move (idempotent)  -> Adopted
//!         ConditionNotMet: another intent won     -> Abandoned (its claim released)
//!     replicate: commit_put, no version move      -> Adopted (the orphan bytes get a name)
//!     move: swap_location, the revision stays     -> Committed
//!     delete: commit_delete (a tombstone)         -> Committed
//! the member answered an error that is not 404    -> Failed (leave the row open, retry later)
//! ```
//!
//! Two open intents for one key are arbitrated by the **catalog revision**, not by the
//! journal: the journal is told not to police ("a second intent for a key in flight
//! inserts fine"), so the oldest `seq` — the first one walked — commits, and the second
//! gets [`ObjectError::ConditionNotMet`] and is abandoned with its claim released.
//!
//! ## What this pass never does
//!
//! It never deletes an object from a member. A move swaps the catalog reference and
//! leaves the old bytes where they are; a delete tombstones the catalog and leaves the
//! old copies where they are. Those bytes then have no location row, so the orphan sweep
//! *reports* them and the CLI decides. Deleting a byte this pass did not itself write is
//! how a recovery pass turns "I do not know these bytes" into "these bytes are gone".
//! The one destructive call is aborting a multipart upload that the catalog owns and the
//! member has already forgotten: that upload cannot be completed, and its parts are ours.
//!
//! ## Orphans
//!
//! A key under a member's prefix that no catalog location names, and that no open intent
//! claims as its `dst_physical`, is an orphan: it is counted and named, never touched. A
//! key an intent *does* claim is not an orphan — the intent pass above adopts it (a
//! forward roll), so by the time the sweep runs it is named and drops out of the set.
//!
//! ## Multipart leftovers
//!
//! A catalog upload the member still knows is reported (it may be resumed); a catalog
//! upload the member does not know is ended, and ending it releases the claim the row
//! held. A member upload the catalog does not know is reported and never aborted blindly.
//!
//! ## The promises
//!
//! - **idempotent**: every decision is taken from rows and a member answer, never from
//!   an in-memory plan, so a second pass finds the terminal rows gone and changes
//!   nothing but timestamps;
//! - **bounded**: a stale scan is a query with a cutoff (`touched_at_ms` outside the
//!   live window, future stamps included); the sweeps page, and stop on a repeated
//!   continuation token or a page cap;
//! - **no timers, no daemon**: one explicit call with a [`CancellationToken`], returning
//!   a report. Cancelling between two intents leaves every settled intent settled and
//!   every untouched intent exactly as it was — a decision is one catalog transaction;
//! - **a dead member costs the remote half, not the mount**: an unreachable member leaves
//!   its intents open (and its bytes and claims intact) rather than failing the pass.

use std::collections::BTreeSet;

use rusqlite::{Transaction, params};
use s3drive_catalog::federation::FederationError;
use s3drive_catalog::federation::journal::{self, IntentOutcome, JournalError};
use s3drive_catalog::federation::multipart;
use s3drive_catalog::federation::objects::{
    self, CommittedLocation, CommittedPut, LocationSwap, ObjectError,
};
use s3drive_catalog::federation::{
    Checksum, JournalOp, JournalRow, JournalState, LocationRole, LocationState, ObjectOrigin,
};
use s3drive_core::{Checksum as CoreChecksum, Etag, ObjectKey, UploadId, WriteCondition};
use s3drive_pool::MemberId;
use s3drive_storage::{
    AbortMultipartRequest, HeadRequest, ListPartsRequest, ListRequest, ListUploadsRequest,
    StorageError,
};
use tokio_util::sync::CancellationToken;

use crate::{FederatedStore, MemberStore, StoreError};

/// A listing page is never bigger than the provider allows.
const LIST_PAGE: u32 = 1000;

/// How many pages one sweep will read before it stops. A member whose listing never
/// ends (a provider that repeats its token) must not hang a recovery pass.
const MAX_LIST_PAGES: usize = 1024;

/// What the pass decided about one intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Decision {
    /// The forward path applied and the object's revision advanced (or it was created,
    /// or a move swapped the copy, or a delete wrote the tombstone).
    Committed,
    /// Bytes that had no location row now have one, and the object's revision did not
    /// move: a replica, an idempotent re-commit, or an orphan a pending intent adopted.
    Adopted,
    /// Nothing landed (or another intent won the revision) and the claim went back.
    Abandoned,
    /// We could not tell: the member is unreachable or the pool has no store for it.
    /// The intent and its claim are untouched for a pass that can ask.
    LeftPending,
    /// The member answered with something that is not `404`, or the destination holds
    /// bytes that are not ours. The row is left open to be retried or looked at.
    Failed,
}

impl Decision {
    /// The label used in a report and in `doctor`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Committed => "committed",
            Self::Adopted => "adopted",
            Self::Abandoned => "abandoned",
            Self::LeftPending => "left_pending",
            Self::Failed => "failed",
        }
    }
}

/// One intent the pass looked at, why it decided what it decided, and where it was
/// about. This is what `doctor` and `pool status` print per row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryItem {
    /// The journal row.
    pub seq: u64,
    /// The federation key the intent names.
    pub key: String,
    /// What kind of work the intent describes.
    pub op: JournalOp,
    /// The member the decision was about, when the op names one.
    pub member: Option<String>,
    /// What the pass decided.
    pub decision: Decision,
    /// One line of why, safe to print.
    pub detail: String,
}

/// A key that sits on a member and no catalog row names.
///
/// Reported, never deleted: the pass does not know whose bytes these are, and the only
/// component allowed to act on an orphan is the CLI verb (which has a human behind it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrphanKey {
    /// The member holding the bytes.
    pub member: String,
    /// The key as the member stores it.
    pub physical_key: String,
    /// The size the member reported.
    pub size: u64,
}

/// What happened to one multipart leftover.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UploadOutcome {
    /// The upload was ended and its claim released.
    Ended,
    /// The upload was left alone and named.
    Reported,
}

/// One multipart upload the pass considered, and what it did about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadItem {
    /// The member that owns the upload (or is believed to).
    pub member: String,
    /// The catalog's (or the encoded) upload key, `fed1:<member>:<raw>`.
    pub upload_key: String,
    /// Ended or reported.
    pub outcome: UploadOutcome,
    /// One line of why.
    pub reason: String,
}

/// Everything one pass did: the counts a status line shows, plus the per-item detail a
/// `doctor` run needs. `cancelled` is set when the pass stopped early on its token; the
/// counts and items then describe exactly the work that happened before it stopped.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Intents the stale scan returned and the pass walked.
    pub intents_seen: usize,
    /// Intents rolled forward to a new (or created) revision.
    pub committed: usize,
    /// Intents that attached bytes to an object without moving its revision.
    pub adopted: usize,
    /// Intents rolled back (nothing landed, or they lost the revision).
    pub abandoned: usize,
    /// Intents left open because their member could not be asked.
    pub left_pending: usize,
    /// Intents the member answered with something other than `404`.
    pub failed: usize,
    /// Member keys no catalog row names and no open intent claims.
    pub orphans: usize,
    /// Multipart uploads this pass ended.
    pub uploads_ended: usize,
    /// Multipart uploads this pass named but did not end.
    pub uploads_reported: usize,
    /// The token fired before the pass finished.
    pub cancelled: bool,
    /// One entry per intent walked.
    pub items: Vec<RecoveryItem>,
    /// Every orphan key found, in discovery order.
    pub orphan_keys: Vec<OrphanKey>,
    /// Every multipart upload considered.
    pub uploads: Vec<UploadItem>,
}

impl RecoveryReport {
    /// Did the pass change or find nothing at all?
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.committed == 0
            && self.adopted == 0
            && self.abandoned == 0
            && self.left_pending == 0
            && self.failed == 0
            && self.orphans == 0
            && self.uploads_ended == 0
            && self.uploads_reported == 0
    }

    fn record(&mut self, decision: Decision) {
        match decision {
            Decision::Committed => self.committed += 1,
            Decision::Adopted => self.adopted += 1,
            Decision::Abandoned => self.abandoned += 1,
            Decision::LeftPending => self.left_pending += 1,
            Decision::Failed => self.failed += 1,
        }
    }
}

/// Why one intent could not be settled this pass. The report counts it as `failed`; the
/// pass keeps walking, because one bad row must not stop the rest of the journal.
enum Settle {
    /// The caller is going away.
    Cancelled,
    /// The catalog could not answer or commit for this row.
    Failed(StoreError),
}

/// Walk every stale intent, settle what can be settled, and report what was left.
///
/// `stale_before_ms` is normally `now_ms - 60_000` (the freshness the mount's own
/// recovery pass uses); a row stamped in the future is stale too. The pass reads no
/// clock — the caller supplies `now_ms`.
///
/// Cancellation is reported through [`RecoveryReport::cancelled`], not an error: each
/// intent is settled in one catalog transaction, so stopping between two of them leaves
/// every settled intent settled and every untouched intent exactly as it was. The only
/// error this call returns is the one that stops it before it can walk at all — the
/// stale query itself failing.
///
/// # Errors
///
/// [`StoreError`] when the catalog cannot answer the stale scan. A per-intent failure is
/// counted as [`Decision::Failed`] and does not fail the pass.
pub async fn recover(
    store: &FederatedStore,
    stale_before_ms: u64,
    now_ms: u64,
    cancel: CancellationToken,
) -> Result<RecoveryReport, StoreError> {
    let mut report = RecoveryReport::default();
    let open = open_intents(store, stale_before_ms, now_ms).await?;

    // every destination an open intent claims: a key here is not an orphan, it belongs
    // to an intent even if that intent is not settled yet (a live writer's bytes must
    // not be reported as lost)
    let mut claimed: BTreeSet<(String, String)> = BTreeSet::new();
    for row in &open {
        if let (Some(member), Some(physical)) = (&row.dst_member, &row.dst_physical) {
            claimed.insert((member.clone(), physical.clone()));
        }
    }

    for row in open {
        if cancel.is_cancelled() {
            report.cancelled = true;
            return Ok(report);
        }
        report.intents_seen += 1;
        let item = settle(store, &row, now_ms, &cancel).await;
        match item {
            Ok((decision, detail)) => {
                report.record(decision);
                report.items.push(item_of(&row, decision, detail));
            }
            Err(Settle::Cancelled) => {
                report.cancelled = true;
                return Ok(report);
            }
            Err(Settle::Failed(error)) => {
                report.record(Decision::Failed);
                report
                    .items
                    .push(item_of(&row, Decision::Failed, error.to_string()));
            }
        }
    }

    if cancel.is_cancelled() {
        report.cancelled = true;
        return Ok(report);
    }
    sweep_orphans(store, &claimed, &mut report, &cancel).await?;
    if report.cancelled {
        return Ok(report);
    }
    sweep_uploads(store, stale_before_ms, now_ms, &mut report, &cancel).await?;

    Ok(report)
}

fn item_of(row: &JournalRow, decision: Decision, detail: String) -> RecoveryItem {
    RecoveryItem {
        seq: row.seq,
        key: row.object_key.clone(),
        op: row.op,
        member: row.dst_member.clone().or_else(|| row.src_member.clone()),
        decision,
        detail,
    }
}

// ---------------------------------------------------------------------------
// the stale scan
// ---------------------------------------------------------------------------

async fn open_intents(
    store: &FederatedStore,
    stale_before_ms: u64,
    now_ms: u64,
) -> Result<Vec<JournalRow>, StoreError> {
    store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| {
                journal::open_intents(conn, stale_before_ms, now_ms).map_err(journal_to_federation)
            })
        })
        .await
}

// ---------------------------------------------------------------------------
// one intent
// ---------------------------------------------------------------------------

async fn settle(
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
        JournalOp::Delete => settle_delete(store, row, now_ms).await,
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

    let head = match head(member, &physical, cancel).await? {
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

    if let Some(expected) = row.bytes
        && expected != head.size
    {
        touch(store, row.seq, now_ms).await?;
        return Ok((
            Decision::Failed,
            format!(
                "the destination holds {} bytes, the intent expected {expected}; those bytes \
                 are not ours and were left in place",
                head.size
            ),
        ));
    }
    let checksum_ok = match (&row.checksum, &head.checksum) {
        (Some(wanted), Some(got)) => Some(same_checksum(wanted, got)),
        _ => None,
    };
    if checksum_ok == Some(false) {
        touch(store, row.seq, now_ms).await?;
        return Ok((
            Decision::Failed,
            "the destination holds bytes whose checksum is not the intent's; left in place"
                .to_owned(),
        ));
    }
    // we can vouch for the digest only when the member reported one and it matched; a
    // missing member checksum with a recorded intent checksum is "size verified, digest
    // not", which is recorded as unverified rather than claimed as present
    let verified = checksum_ok == Some(true) || row.checksum.is_none();
    let role = if row.op == JournalOp::Replicate {
        LocationRole::Replica
    } else {
        LocationRole::Primary
    };
    let size = head.size;
    let member_etag = head
        .revision
        .etag
        .as_ref()
        .map(|etag| etag.as_str().to_owned());
    let landing = Landing {
        member: dst_member,
        physical,
        size,
        verified,
        role,
        member_etag,
    };
    let row = row.clone();
    store
        .catalog()
        .write(move |tx| forward_write(tx, &row, &landing, now_ms))
        .await
        .map_err(Settle::Failed)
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

/// The forward half of a write intent, inside one transaction: the object row, the copy,
/// the revision, the ledger and the journal all move together or not at all.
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
        // the journal's terminal state
        if row.state == JournalState::Failed {
            return Ok((
                Decision::Failed,
                "the journal marks this attempt failed; recovery does not commit a failed attempt"
                    .to_owned(),
            ));
        }
        finish_forward(tx, row, now_ms)?;
        bump_seq(tx, row.seq, now_ms)?;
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
    if row.state == JournalState::Failed {
        return Ok((
            Decision::Failed,
            "the journal marks this attempt failed; a retry writes a new intent".to_owned(),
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
            bump_seq(tx, row.seq, now_ms)?;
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

/// A move: the destination holds our bytes, so swap the catalog reference. The revision
/// does not move, and the source bytes are left where they are (the sweep reports them).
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

    let head = match head(member, &physical, cancel).await? {
        Head::Found(head) => head,
        Head::NotFound => {
            // §3.5's mid-write row: the parts a crashed streamed move left are ours
            // and nothing will complete them, so they are ended before the intent
            // gives up on the move. Best effort — a member that cannot be asked
            // leaves them for the upload sweep, and losing the id would be worse
            end_journaled_upload(member, row, cancel).await;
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
async fn end_journaled_upload(member: &MemberStore, row: &JournalRow, cancel: &CancellationToken) {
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
    let answer = member
        .object_store()
        .abort_multipart(AbortMultipartRequest { key, upload_id }, cancel.clone())
        .await;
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

/// Where a move intent lands: the source copy, the destination facts the member reported.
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
        if row.state == JournalState::Failed {
            return Ok((
                Decision::Failed,
                "the journal marks this attempt failed; recovery does not commit a failed attempt"
                    .to_owned(),
            ));
        }
        finish_forward(tx, row, now_ms)?;
        bump_seq(tx, row.seq, now_ms)?;
        return Ok((
            Decision::Committed,
            "the destination copy is already recorded; the move only needed finishing".to_owned(),
        ));
    }
    if row.state == JournalState::Failed {
        return Ok((
            Decision::Failed,
            "the journal marks this attempt failed; a retry writes a new intent".to_owned(),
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
            bump_seq(tx, row.seq, now_ms)?;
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

/// A delete: the catalog is the authority, so finish the tombstone. The bytes on the
/// members are *not* deleted here — they become orphans and the sweep reports them.
async fn settle_delete(
    store: &FederatedStore,
    row: &JournalRow,
    now_ms: u64,
) -> Result<(Decision, String), Settle> {
    let row = row.clone();
    store
        .catalog()
        .write(move |tx| delete_in(tx, &row, now_ms))
        .await
        .map_err(Settle::Failed)
}

fn delete_in(
    tx: &mut Transaction<'_>,
    row: &JournalRow,
    now_ms: u64,
) -> Result<(Decision, String), StoreError> {
    if row.state == JournalState::Failed {
        return Ok((
            Decision::Failed,
            "the journal marks this attempt failed; a retry writes a new intent".to_owned(),
        ));
    }
    let existing = objects::object_get(tx, &row.object_key)?;
    let live = existing.as_ref().filter(|object| !object.is_deleted());
    if live.is_none() {
        // never written, or already a tombstone: the desired end state, only the journal
        // record is behind
        finish_forward(tx, row, now_ms)?;
        bump_seq(tx, row.seq, now_ms)?;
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
            bump_seq(tx, row.seq, now_ms)?;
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

// ---------------------------------------------------------------------------
// the head question
// ---------------------------------------------------------------------------

/// What a member said about the destination.
enum Head {
    Found(s3drive_core::ObjectMetadata),
    NotFound,
    /// The member answered an error that is not `404`.
    Unanswered(StorageError),
}

async fn head(
    member: &MemberStore,
    physical: &str,
    cancel: &CancellationToken,
) -> Result<Head, Settle> {
    let Ok(key) = ObjectKey::new(physical.to_owned()) else {
        return Ok(Head::Unanswered(StorageError::InvalidRequest(
            "the intent names a physical key this build cannot use".to_owned(),
        )));
    };
    match member
        .object_store()
        .head(HeadRequest::new(key), cancel.clone())
        .await
    {
        Ok(metadata) => Ok(Head::Found(metadata)),
        Err(StorageError::Cancelled) => Err(Settle::Cancelled),
        Err(StorageError::NotFound { .. }) => Ok(Head::NotFound),
        Err(error) => Ok(Head::Unanswered(error)),
    }
}

// ---------------------------------------------------------------------------
// journal bookkeeping
// ---------------------------------------------------------------------------

/// Mark the forward path: `applied` if the row is still `pending` (the table has no
/// `pending -> committed` edge on purpose), then `committed`, and give the claim back.
fn finish_forward(tx: &Transaction<'_>, row: &JournalRow, now_ms: u64) -> Result<(), StoreError> {
    if row.state == JournalState::Pending {
        mark(tx, row.seq, IntentOutcome::Applied, now_ms)?;
    }
    mark(tx, row.seq, IntentOutcome::Committed, now_ms)?;
    release_claims(tx, row.seq, &row.object_key)
}

/// Mark an abandoned intent and give its claim back.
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

/// The claim an intent took is `reservations` rows carrying its `seq`; a crashed upload's
/// part claims are the rows with no owner but the same key. Both belong to this attempt
/// and go together.
fn release_claims(tx: &Transaction<'_>, seq: u64, key: &str) -> Result<(), StoreError> {
    let seq = i64::try_from(seq)
        .map_err(|_| StoreError::Catalog(FederationError::TimestampOutOfRange { value: seq }))?;
    tx.execute(
        "DELETE FROM reservations WHERE seq = ?1 OR (seq IS NULL AND object_key = ?2)",
        params![seq, key],
    )?;
    Ok(())
}

/// `pool_state.seq` is the last committed journal seq — the snapshot watermark. A commit
/// moves it forward, never back, so a record past it is always one somebody committed.
fn bump_seq(tx: &Transaction<'_>, seq: u64, now_ms: u64) -> Result<(), StoreError> {
    let seq = i64::try_from(seq)
        .map_err(|_| StoreError::Catalog(FederationError::TimestampOutOfRange { value: seq }))?;
    let now = i64::try_from(now_ms)
        .map_err(|_| StoreError::Catalog(FederationError::TimestampOutOfRange { value: now_ms }))?;
    tx.execute(
        "UPDATE pool_state SET seq = max(seq, ?1), updated_at_ms = ?2 WHERE id = 1",
        params![seq, now],
    )?;
    Ok(())
}

/// Touch an intent recovery could not settle: the attempt count and the timestamp are
/// the only signal of "this was looked at and is still open".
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

/// A journal refusal inside this pass means the row is not in the state the pass's own
/// snapshot put it in — an inconsistent journal, not a caller mistake. It is reported
/// through the catalog's error channel and the pass keeps walking.
fn journal_to_store(error: JournalError) -> StoreError {
    StoreError::Catalog(journal_to_federation(error))
}

/// A journal refusal inside this pass means the row is not in the state the pass's own
/// snapshot put it in — an inconsistent journal, not a caller mistake.
fn journal_to_federation(error: JournalError) -> FederationError {
    match error {
        JournalError::Catalog(inner) => inner,
        other => FederationError::CorruptRow {
            table: "journal",
            id: "recovery".to_owned(),
            reason: format!("the pass found a row it does not settle: {other}"),
        },
    }
}

// ---------------------------------------------------------------------------
// the orphan sweep
// ---------------------------------------------------------------------------

async fn sweep_orphans(
    store: &FederatedStore,
    claimed: &BTreeSet<(String, String)>,
    report: &mut RecoveryReport,
    cancel: &CancellationToken,
) -> Result<(), StoreError> {
    for member in store.members() {
        if cancel.is_cancelled() {
            report.cancelled = true;
            return Ok(());
        }
        if !member.serves_reads() {
            continue;
        }
        let member_id = member.id().as_str().to_owned();
        let named = named_physical(store, &member_id).await?;
        let prefix = member.spec().prefix.clone();
        let listed = match list_keys(member, &prefix, cancel).await {
            Ok(listed) => listed,
            Err(SweepStop::Cancelled) => {
                report.cancelled = true;
                return Ok(());
            }
            // a member that cannot list cannot be swept; report nothing rather than
            // invent an empty listing
            Err(SweepStop::Unavailable) => continue,
        };
        for (key, size) in listed {
            if store.pool().is_reserved(&key) {
                continue;
            }
            if named.contains(&key) {
                continue;
            }
            if claimed.contains(&(member_id.clone(), key.clone())) {
                continue;
            }
            report.orphans += 1;
            report.orphan_keys.push(OrphanKey {
                member: member_id.clone(),
                physical_key: key,
                size,
            });
        }
    }
    Ok(())
}

/// Every physical key the catalog names on one member.
async fn named_physical(
    store: &FederatedStore,
    member_id: &str,
) -> Result<BTreeSet<String>, StoreError> {
    let member_id = member_id.to_owned();
    store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| {
                let mut statement =
                    conn.prepare("SELECT physical_key FROM locations WHERE member_id = ?1")?;
                let rows =
                    statement.query_map(params![member_id], |row| row.get::<_, String>(0))?;
                let mut keys = BTreeSet::new();
                for row in rows {
                    keys.insert(row?);
                }
                Ok(keys)
            })
        })
        .await
}

/// Why a sweep stopped reading a member's listing.
enum SweepStop {
    Cancelled,
    Unavailable,
}

async fn list_keys(
    member: &MemberStore,
    prefix: &str,
    cancel: &CancellationToken,
) -> Result<Vec<(String, u64)>, SweepStop> {
    let mut keys = Vec::new();
    let mut token: Option<String> = None;
    for _page in 0..MAX_LIST_PAGES {
        if cancel.is_cancelled() {
            return Err(SweepStop::Cancelled);
        }
        let mut request = ListRequest::new(prefix.to_owned());
        request.max_keys = LIST_PAGE;
        request.continuation_token = token.clone();
        let page = match member
            .object_store()
            .list_page(request, cancel.clone())
            .await
        {
            Ok(page) => page,
            Err(StorageError::Cancelled) => return Err(SweepStop::Cancelled),
            Err(_) => return Err(SweepStop::Unavailable),
        };
        for entry in page.entries {
            keys.push((entry.key.as_str().to_owned(), entry.size));
        }
        match page.next_continuation_token {
            Some(next) if !next.is_empty() && Some(next.clone()) != token => token = Some(next),
            _ => break,
        }
    }
    Ok(keys)
}

// ---------------------------------------------------------------------------
// the multipart sweep
// ---------------------------------------------------------------------------

async fn sweep_uploads(
    store: &FederatedStore,
    stale_before_ms: u64,
    now_ms: u64,
    report: &mut RecoveryReport,
    cancel: &CancellationToken,
) -> Result<(), StoreError> {
    for row in stale_uploads(store, stale_before_ms, now_ms).await? {
        if cancel.is_cancelled() {
            report.cancelled = true;
            return Ok(());
        }
        let Some(member) = member_store(store, &row.member_id) else {
            continue;
        };
        if !member.serves_reads() {
            // cannot ask, so cannot tell; the upload stays for a pass that can
            continue;
        }
        let Ok((_member, raw)) = multipart::decode_upload_id(&row.upload_key) else {
            continue;
        };
        let (Ok(upload_id), Ok(physical)) =
            (UploadId::new(raw), ObjectKey::new(row.physical_key.clone()))
        else {
            continue;
        };
        let request = ListPartsRequest::new(physical, upload_id);
        match member
            .object_store()
            .list_parts(request, cancel.clone())
            .await
        {
            Ok(_) => {
                report.uploads_reported += 1;
                report.uploads.push(UploadItem {
                    member: row.member_id.clone(),
                    upload_key: row.upload_key.clone(),
                    outcome: UploadOutcome::Reported,
                    reason: "the member still knows this upload; it may be resumed".to_owned(),
                });
            }
            Err(StorageError::Cancelled) => {
                report.cancelled = true;
                return Ok(());
            }
            Err(StorageError::NoSuchUpload(_)) => {
                end_upload(store, &row.upload_key, &row.object_key).await?;
                report.uploads_ended += 1;
                report.uploads.push(UploadItem {
                    member: row.member_id.clone(),
                    upload_key: row.upload_key.clone(),
                    outcome: UploadOutcome::Ended,
                    reason: "the catalog knew the upload and the member does not; the row and \
                             its claim are gone"
                        .to_owned(),
                });
            }
            Err(error) => {
                report.uploads_reported += 1;
                report.uploads.push(UploadItem {
                    member: row.member_id.clone(),
                    upload_key: row.upload_key.clone(),
                    outcome: UploadOutcome::Reported,
                    reason: format!("the member answered {error}; the upload is left"),
                });
            }
        }
    }

    // the other direction: a member's upload the catalog does not know. Reported, never
    // aborted — it may be a live upload from a process this pass never saw.
    for member in store.members() {
        if cancel.is_cancelled() {
            report.cancelled = true;
            return Ok(());
        }
        if !member.serves_reads() {
            continue;
        }
        let member_id = member.id().as_str().to_owned();
        let known = known_uploads(store, &member_id).await?;
        let prefix = member.spec().prefix.clone();
        let uploads = match list_uploads(member, &prefix, cancel).await {
            Ok(uploads) => uploads,
            Err(SweepStop::Cancelled) => {
                report.cancelled = true;
                return Ok(());
            }
            Err(SweepStop::Unavailable) => continue,
        };
        for (key, raw) in uploads {
            if store.pool().is_reserved(&key) {
                continue;
            }
            let Ok(encoded) = multipart::encode_upload_id(&member_id, &raw) else {
                continue;
            };
            if known.contains(&encoded) {
                continue;
            }
            report.uploads_reported += 1;
            report.uploads.push(UploadItem {
                member: member_id.clone(),
                upload_key: encoded,
                outcome: UploadOutcome::Reported,
                reason: "the member holds an upload the catalog does not know; never aborted \
                         blindly"
                    .to_owned(),
            });
        }
    }
    Ok(())
}

async fn stale_uploads(
    store: &FederatedStore,
    stale_before_ms: u64,
    now_ms: u64,
) -> Result<Vec<s3drive_catalog::federation::MultipartRow>, StoreError> {
    store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| multipart::stale_uploads(conn, stale_before_ms, now_ms))
        })
        .await
}

async fn known_uploads(
    store: &FederatedStore,
    member_id: &str,
) -> Result<BTreeSet<String>, StoreError> {
    let member_id = member_id.to_owned();
    store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| {
                let mut statement =
                    conn.prepare("SELECT upload_key FROM multipart WHERE member_id = ?1")?;
                let rows =
                    statement.query_map(params![member_id], |row| row.get::<_, String>(0))?;
                let mut keys = BTreeSet::new();
                for row in rows {
                    keys.insert(row?);
                }
                Ok(keys)
            })
        })
        .await
}

/// End one upload: forget the row (which drops the claim it held) and release any part
/// reservation that belonged to no journal row.
async fn end_upload(
    store: &FederatedStore,
    upload_key: &str,
    object_key: &str,
) -> Result<(), StoreError> {
    let upload_key = upload_key.to_owned();
    let object_key = object_key.to_owned();
    store
        .catalog()
        .write(move |tx| {
            multipart::multipart_end(tx, &upload_key).map_err(StoreError::from)?;
            tx.execute(
                "DELETE FROM reservations WHERE object_key = ?1 AND seq IS NULL",
                params![object_key],
            )?;
            Ok(())
        })
        .await
}

async fn list_uploads(
    member: &MemberStore,
    prefix: &str,
    cancel: &CancellationToken,
) -> Result<Vec<(String, String)>, SweepStop> {
    let mut uploads = Vec::new();
    let mut key_marker: Option<String> = None;
    let mut upload_marker: Option<String> = None;
    for _page in 0..MAX_LIST_PAGES {
        if cancel.is_cancelled() {
            return Err(SweepStop::Cancelled);
        }
        let mut request = ListUploadsRequest {
            prefix: Some(prefix.to_owned()),
            ..ListUploadsRequest::default()
        };
        request.key_marker = key_marker.clone();
        request.upload_id_marker = upload_marker.clone();
        let page = match member
            .object_store()
            .list_uploads(request, cancel.clone())
            .await
        {
            Ok(page) => page,
            Err(StorageError::Cancelled) => return Err(SweepStop::Cancelled),
            Err(_) => return Err(SweepStop::Unavailable),
        };
        for upload in &page.uploads {
            uploads.push((
                upload.key.as_str().to_owned(),
                upload.upload_id.as_str().to_owned(),
            ));
        }
        let next = (
            page.next_key_marker.clone(),
            page.next_upload_id_marker.clone(),
        );
        if !page.is_truncated || (next.0.is_none() && next.1.is_none()) {
            break;
        }
        if next.0 == key_marker && next.1 == upload_marker {
            break;
        }
        key_marker = next.0;
        upload_marker = next.1;
    }
    Ok(uploads)
}

// ---------------------------------------------------------------------------
// small helpers
// ---------------------------------------------------------------------------

fn member_store<'a>(store: &'a FederatedStore, member: &str) -> Option<&'a MemberStore> {
    MemberId::new(member.to_owned())
        .ok()
        .and_then(|id| store.member(&id))
        .map(|member| member.as_ref())
}

/// Does the member's checksum describe the same bytes the intent recorded?
fn same_checksum(wanted: &Checksum, got: &CoreChecksum) -> bool {
    let algorithm = got.clone().algorithm();
    s3drive_core::algorithm_of_tag(&wanted.algorithm) == Some(algorithm)
        && wanted.value == got.value()
}

/// The pool revision as an etag (`"pN"`). A literal this build builds is always legal,
/// but the caller treats a failure as "this intent cannot be settled" rather than
/// panicking on a value a real journal row could only hold by corruption.
fn match_etag(version: u64) -> Option<Etag> {
    Etag::new(format!("\"p{version}\"")).ok()
}
