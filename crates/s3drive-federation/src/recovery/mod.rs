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
//! What the answer *means* is the evidence check's question (`evidence::land`), and the write
//! path asks it the same way when a member loses its answer mid-put. One decision, two callers:
//!
//! ```text
//! the pool has no store for the member            -> LeftPending (touch, keep the claim)
//! the member is not provably reachable            -> LeftPending (touch, keep the claim)
//! NotFound from a reachable member                -> Abandoned (roll back, release the claim)
//! Found, the digest is the intent's               -> roll forward (the size recorded is the
//!                                                    size the intent sent, never the member's
//!                                                    number: a hash beats a size claim)
//! Found, the digest is not the intent's           -> Abandoned (our bytes are provably not
//!                                                    there; the copy is marked `stale` and
//!                                                    the bytes stay in place)
//! Found, another size, nothing to compare         -> Failed (flag; those bytes are somebody's
//!                                                    and are left in place)
//! Found, same size, no digest, and the catalog
//!   recorded a member etag for that copy          -> Failed (the bytes may be the previous
//!                                                    revision of the same size)
//! Found, same size, no digest, no recorded etag   -> roll forward, `unverified`
//! the member answered an error that is not 404    -> Failed (leave the row open, retry later)
//! ```
//!
//! Rolling forward is the same in both directions:
//!
//! ```text
//!     the copy is already recorded                -> Committed (finish the record)
//!     place / import: commit_put, CreateNew or If-Match(expected)
//!         the revision advanced                   -> Committed
//!         the revision did not move (idempotent)  -> Adopted
//!         ConditionNotMet: another intent won     -> Abandoned (its claim released)
//!     replicate: commit_put, no version move      -> Adopted (the orphan bytes get a name)
//!     move: swap_location, the revision stays     -> Committed
//!     delete: commit_delete (a tombstone)         -> Committed
//! ```
//!
//! `failed` is not a trap. The write path marks a row `failed` when a member answers with an
//! error, and an error is not a verdict about the bytes: the write may have landed and lost
//! its answer. This pass therefore settles a `failed` row exactly like a `pending` one — it
//! commits it when the bytes are provably ours (the journal has the edge `failed -> applied`
//! for that) and abandons it when they are not — because a row a pool can never close is a
//! row that keeps a read-only mount refused (`mount-pool.md`).
//!
//! Two open intents for one key are arbitrated by the **catalog revision**, not by the
//! journal: the journal is told not to police ("a second intent for a key in flight
//! inserts fine"), so the oldest `seq` — the first one walked — commits, and the second
//! gets [`s3drive_catalog::federation::objects::ObjectError::ConditionNotMet`] and is
//! abandoned with its claim released.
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
//! ## Reservations that outlive their writer
//!
//! Before anything else the pass asks the ledger to expire claims nobody has touched
//! for [`s3drive_catalog::federation::ledger::RESERVATION_TTL_MS`] — a reservation is
//! room the ledger will not admit against, so a claim an orphan left behind would
//! shrink `Free` for as long as the pool exists. The count is in the report
//! ([`RecoveryReport::reservations_expired`]); a claim stamped in the future survives,
//! which is the ledger's own rule, not a second one here.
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

mod replay;
mod settle;
mod sweep;

pub use replay::{ReplayReport, replay};

use std::collections::BTreeSet;

use s3drive_catalog::federation::journal::{self, JournalError};
use s3drive_catalog::federation::{FederationError, JournalOp, JournalRow};
use s3drive_core::Etag;
use s3drive_pool::MemberId;
use tokio_util::sync::CancellationToken;

use crate::{FederatedStore, MemberStore, StoreError};

use settle::settle;
use sweep::{sweep_orphans, sweep_uploads};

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
    /// bytes nothing here can identify. The row is left open to be retried or looked at.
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
    /// Reservations this pass released because nobody had touched them for the
    /// ledger's TTL: claims an orphan left behind, which would otherwise shrink `Free`
    /// for as long as the pool exists.
    pub reservations_expired: u32,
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
            && self.reservations_expired == 0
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
pub(super) enum Settle {
    /// The caller is going away.
    Cancelled,
    /// The catalog could not answer or commit for this row.
    Failed(StoreError),
}

// ---------------------------------------------------------------------------
// the pass
// ---------------------------------------------------------------------------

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
    // claims nobody has touched for the ledger's TTL go before the walk: a reservation
    // is room the ledger will not admit against, and one whose writer is never coming
    // back would otherwise hold that room for as long as the pool exists. The expiry is
    // its own short call because the ledger opens an IMMEDIATE transaction; a catalog
    // that refuses it is a log line, not a reason to skip settling the journal.
    let expiry = store
        .catalog()
        .with_pool(move |catalog| catalog.expire(now_ms))
        .await;
    match expiry {
        Ok(Ok(released)) => report.reservations_expired = released,
        Ok(Err(error)) => {
            tracing::warn!(%error, "the ledger refused to expire the stale reservations");
        }
        Err(error) => {
            tracing::warn!(%error, "the stale reservation sweep did not run");
        }
    }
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
    sweep_orphans(store, &claimed, now_ms, &mut report, &cancel).await?;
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
// pieces shared with the two halves
// ---------------------------------------------------------------------------

pub(super) fn member_store<'a>(store: &'a FederatedStore, member: &str) -> Option<&'a MemberStore> {
    MemberId::new(member.to_owned())
        .ok()
        .and_then(|id| store.member(&id))
        .map(|member| member.as_ref())
}

/// The pool revision as an etag (`"pN"`). A literal this build builds is always legal,
/// but the caller treats a failure as "this intent cannot be settled" rather than
/// panicking on a value a real journal row could only hold by corruption.
pub(super) fn match_etag(version: u64) -> Option<Etag> {
    Etag::new(format!("\"p{version}\"")).ok()
}

/// A journal refusal inside this pass means the row is not in the state the pass's own
/// snapshot put it in — an inconsistent journal, not a caller mistake.
pub(super) fn journal_to_federation(error: JournalError) -> FederationError {
    match error {
        JournalError::Catalog(inner) => inner,
        other => FederationError::CorruptRow {
            table: "journal",
            id: "recovery".to_owned(),
            reason: format!("the pass found a row it does not settle: {other}"),
        },
    }
}
