//! Crash recovery: settle what the piece journal and the chunk transactions
//! left open when the process died, and bring the control records in line.
//!
//! The matrix is design §5.4. Recovery never deletes chunk bytes: an aborted
//! transaction leaves its chunks unreferenced for GC with grace, and a piece
//! intent only ever writes/removes catalog rows after asking the member what is
//! really there.
//!
//! ## Order
//!
//! 1. **Piece intents** ([`recovery::pieces`]): every `piece_journal` row that
//!    is non-terminal and outside the live window (older than
//!    `stale_before_ms` or stamped in the future). `write_piece`/`repair_piece`
//!    check the destination: absent rolls back, matching bytes adopt the piece,
//!    different bytes flag the intent `failed` without touching the foreign
//!    object. `move_piece` finishes the swap or rolls back. `delete_piece`
//!    confirms absence or retries the conditional delete; a different etag is
//!    flagged, never deleted.
//! 2. **Chunk transactions** ([`recovery::txns`]): every non-terminal
//!    `chunk_transactions` row. `prepare`/`generate`/`upload`/`verify` roll
//!    back (an open multipart upload is left for fs recovery). `commit` is
//!    decided by the head: our generation + sha rolls forward through
//!    `commit_generation`, a head still at base/absent rolls back, a foreign
//!    head at the new generation is a lost conflict.
//! 3. **Control reconcile** ([`recovery::control`]): control transaction
//!    records that sit behind their local row are driven to `complete` or
//!    `aborted`, and `file-commit`/`file-delete` journal records the local
//!    commits still owe are appended at the next chain seq.
//!
//! A second pass sees no open intents, no open transactions and a control plane
//! in line, so it changes nothing (`RecoveryReport::changes == 0`).

use std::collections::BTreeMap;
use std::sync::Arc;

use s3drive_catalog::pool::{PoolCatalog, model::PieceOp};
use s3drive_storage::ObjectStore;
use tokio_util::sync::CancellationToken;

use crate::control::ChunkControlPlane;
use crate::errors::{ControlError, TxnError};
use crate::records::{TxnKind, TxnState};

pub mod control;
pub mod pieces;
pub mod txns;

/// How long an open piece intent is considered in flight before recovery
/// touches it, when the caller does not say otherwise.
pub const DEFAULT_STALE_MS: u64 = 60_000;

/// Default cap on piece intents one recovery pass settles.
pub const DEFAULT_MAX_INTENTS: usize = 10_000;

/// Default cap on chunk transactions one recovery pass settles.
pub const DEFAULT_MAX_TXNS: usize = 1_000;

/// Everything one recovery pass needs: the clock, the live window, and the
/// member adapters it asks about piece bytes.
///
/// Recovery lives in the transaction crate and the crate does not depend on
/// `s3drive-fleet`; the caller (ChunkStore / CLI) hands the member stores in by
/// id. A member that is not in the map is treated as unreachable: its intents
/// stay `LeftPending` for the next pass.
#[derive(Clone)]
pub struct RecoveryOptions {
    /// Recovery clock, ms since the Unix epoch.
    pub now_ms: u64,
    /// Cutoff of the live window: an open intent touched before this (or after
    /// `now_ms`, a future stamp) is stale.
    pub stale_before_ms: u64,
    /// Member adapters by member id.
    pub members: BTreeMap<String, Arc<dyn ObjectStore>>,
    /// Optional endpoint fingerprints by member id; recovered piece rows carry
    /// `recovered` when a member has no entry here.
    pub fingerprints: BTreeMap<String, String>,
    /// How many open piece intents one pass visits.
    pub max_intents: usize,
    /// How many open chunk transactions one pass visits.
    pub max_txns: usize,
}

impl RecoveryOptions {
    /// Options for a recovery run at `now_ms` with the design's default 60 s
    /// stale window.
    #[must_use]
    pub fn new(now_ms: u64) -> Self {
        Self {
            now_ms,
            stale_before_ms: now_ms.saturating_sub(DEFAULT_STALE_MS),
            members: BTreeMap::new(),
            fingerprints: BTreeMap::new(),
            max_intents: DEFAULT_MAX_INTENTS,
            max_txns: DEFAULT_MAX_TXNS,
        }
    }

    /// Set the stale cutoff explicitly (mount passes `now - stale`).
    #[must_use]
    pub fn with_stale_before(mut self, stale_before_ms: u64) -> Self {
        self.stale_before_ms = stale_before_ms;
        self
    }

    /// Register one member adapter.
    #[must_use]
    pub fn with_member(mut self, member: impl Into<String>, store: Arc<dyn ObjectStore>) -> Self {
        self.members.insert(member.into(), store);
        self
    }

    /// Register the endpoint fingerprint recovered piece rows carry for a
    /// member.
    #[must_use]
    pub fn with_fingerprint(
        mut self,
        member: impl Into<String>,
        fingerprint: impl Into<String>,
    ) -> Self {
        self.fingerprints.insert(member.into(), fingerprint.into());
        self
    }

    /// Cap how many intents and transactions one pass visits.
    #[must_use]
    pub fn with_limits(mut self, max_intents: usize, max_txns: usize) -> Self {
        self.max_intents = max_intents.max(1);
        self.max_txns = max_txns.max(1);
        self
    }

    pub(crate) fn member(&self, id: &str) -> Option<&Arc<dyn ObjectStore>> {
        self.members.get(id)
    }

    pub(crate) fn fingerprint(&self, member: &str) -> String {
        self.fingerprints
            .get(member)
            .cloned()
            .unwrap_or_else(|| "recovered".to_owned())
    }

    pub(crate) fn now_i64(&self) -> Result<i64, TxnError> {
        i64::try_from(self.now_ms).map_err(|_| TxnError::OutOfRange {
            field: "now_ms",
            value: self.now_ms,
        })
    }
}

/// What recovery did with one open piece intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntentRecoveryOutcome {
    /// Rolled forward: the piece row/delete was applied and the intent is
    /// `committed`.
    Settled,
    /// The bytes were already on the member; recovery adopted them and
    /// committed the piece row.
    Adopted,
    /// Rolled back: the intent is `abandoned` and its reservation released.
    RolledBack,
    /// Flagged `failed`: foreign bytes or a moved etag, never overwritten or
    /// deleted.
    Flagged,
    /// The member was unreachable (or absent from the options); left as is for
    /// the next pass.
    LeftPending,
}

/// One piece intent's recovery record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntentRecovery {
    /// `piece_journal.seq`.
    pub seq: u64,
    /// Which piece operation the intent carried; absent when the row was too
    /// corrupt to read.
    pub op: Option<PieceOp>,
    /// The chunk id (hex).
    pub chunk_id: String,
    /// Piece index (0 for raw, shard number for EC).
    pub piece_index: u8,
    /// What recovery decided.
    pub outcome: IntentRecoveryOutcome,
    /// A short reason for the report.
    pub note: String,
}

/// What recovery did with one open chunk transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnRecoveryOutcome {
    /// Head named our generation: the local commit was applied forward.
    RolledForward,
    /// Rolled back: the transaction is `aborted` and nothing was published.
    RolledBack,
    /// A foreign head already holds the new generation: the local transaction
    /// was aborted and the conflict reported.
    ConflictLost,
    /// The head could not be read; the transaction stays for the next pass.
    LeftPending,
    /// An open multipart upload owns the transaction; fs recovery continues it.
    LeftForFs,
    /// The catalog row is corrupt or in an unexpected shape; reported, not
    /// touched.
    Flagged,
}

/// One chunk transaction's recovery record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnRecovery {
    /// Transaction id.
    pub txn_id: String,
    /// Put, multipart, delete or copy; absent when the row was too corrupt to
    /// read.
    pub kind: Option<TxnKind>,
    /// The state the row held when recovery found it.
    pub state: TxnState,
    /// What recovery decided.
    pub outcome: TxnRecoveryOutcome,
    /// A short reason for the report.
    pub note: String,
}

/// The summary of one recovery pass.
///
/// `rolled_forward` counts settled intents and transactions (including the ones
/// whose bytes were adopted); `adopted` is the subset that found the bytes
/// already on the member. `changes` counts every catalog or control write the
/// pass made — zero on a second pass over the same state.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RecoveryReport {
    /// Every piece intent recovery looked at.
    pub intents: Vec<IntentRecovery>,
    /// Every chunk transaction recovery looked at.
    pub txns: Vec<TxnRecovery>,
    /// Settled forward: piece committed, head rolled forward.
    pub rolled_forward: u32,
    /// Rolled back: abandoned intent, aborted transaction.
    pub rolled_back: u32,
    /// Failed/flagged: foreign bytes, moved etag, corrupt row.
    pub flagged: u32,
    /// Left for a later pass: unreachable member, unreachable head.
    pub left_pending: u32,
    /// Open multipart uploads left for fs recovery.
    pub left_for_fs: u32,
    /// Transactions that lost the head race to a foreign writer.
    pub conflicts_lost: u32,
    /// Settled pieces whose bytes were already on the member.
    pub adopted: u32,
    /// Journal records that still could not be written (Behind).
    pub journal_behind: u32,
    /// Total catalog + control mutations performed by this pass.
    pub changes: u32,
}

impl RecoveryReport {
    /// Record one intent outcome and bump its counter.
    pub(crate) fn note_intent(&mut self, entry: IntentRecovery) {
        match entry.outcome {
            IntentRecoveryOutcome::Settled => self.rolled_forward += 1,
            IntentRecoveryOutcome::Adopted => {
                self.rolled_forward += 1;
                self.adopted += 1;
            }
            IntentRecoveryOutcome::RolledBack => self.rolled_back += 1,
            IntentRecoveryOutcome::Flagged => self.flagged += 1,
            IntentRecoveryOutcome::LeftPending => self.left_pending += 1,
        }
        self.intents.push(entry);
    }

    /// Record one transaction outcome and bump its counter.
    pub(crate) fn note_txn(&mut self, entry: TxnRecovery) {
        match entry.outcome {
            TxnRecoveryOutcome::RolledForward => self.rolled_forward += 1,
            TxnRecoveryOutcome::RolledBack => self.rolled_back += 1,
            TxnRecoveryOutcome::ConflictLost => self.conflicts_lost += 1,
            TxnRecoveryOutcome::LeftPending => self.left_pending += 1,
            TxnRecoveryOutcome::LeftForFs => self.left_for_fs += 1,
            TxnRecoveryOutcome::Flagged => self.flagged += 1,
        }
        self.txns.push(entry);
    }
}

/// Run one recovery pass over `catalog` with the control plane `plane`.
///
/// The caller must hold the pool's exclusive lock: recovery settles rows a live
/// writer could still be using. `cancel` is checked before every member or
/// control call; a cancelled pass answers
/// [`TxnError::Control`] carrying [`ControlError::Cancelled`].
///
/// # Errors
///
/// Cancellation, a fatal control-plane refusal (tampered chain, stale epoch,
/// corrupt manifest/record the pass cannot classify) or a catalog failure.
/// Unreachable members and heads are not errors: they stay in the report as
/// `LeftPending`.
pub async fn recover(
    catalog: &mut PoolCatalog,
    plane: &ChunkControlPlane,
    opts: &RecoveryOptions,
    cancel: CancellationToken,
) -> Result<RecoveryReport, TxnError> {
    ensure_cancel(&cancel)?;
    let mut report = RecoveryReport::default();
    pieces::recover_piece_intents(catalog, opts, &mut report, &cancel).await?;
    ensure_cancel(&cancel)?;
    txns::recover_transactions(catalog, plane, opts, &mut report, &cancel).await?;
    ensure_cancel(&cancel)?;
    control::reconcile_control(catalog, plane, opts, &mut report, &cancel).await?;
    Ok(report)
}

/// Fail fast when the caller's token already fired.
pub(crate) fn ensure_cancel(cancel: &CancellationToken) -> Result<(), TxnError> {
    if cancel.is_cancelled() {
        Err(TxnError::Control(ControlError::Cancelled))
    } else {
        Ok(())
    }
}

/// Map the catalog's transaction kind onto the control record vocabulary.
pub(crate) fn kind_of(kind: s3drive_catalog::pool::TxnKind) -> TxnKind {
    use s3drive_catalog::pool::TxnKind as Catalog;
    match kind {
        Catalog::Put => TxnKind::Put,
        Catalog::Multipart => TxnKind::Multipart,
        Catalog::Delete => TxnKind::Delete,
        Catalog::Copy => TxnKind::Copy,
    }
}

/// Map the catalog's transaction state onto the control record vocabulary.
pub(crate) fn state_of(state: s3drive_catalog::pool::TxnState) -> TxnState {
    use s3drive_catalog::pool::TxnState as Catalog;
    match state {
        Catalog::Prepare => TxnState::Prepare,
        Catalog::Generate => TxnState::Generate,
        Catalog::Upload => TxnState::Upload,
        Catalog::Verify => TxnState::Verify,
        Catalog::Commit => TxnState::Commit,
        Catalog::Complete => TxnState::Complete,
        Catalog::Aborted => TxnState::Aborted,
    }
}

/// True when a control-plane failure means "come back later" rather than a
/// broken plane.
pub(crate) fn is_transport(error: &ControlError) -> bool {
    matches!(error, ControlError::Storage(_) | ControlError::Cancelled)
}
