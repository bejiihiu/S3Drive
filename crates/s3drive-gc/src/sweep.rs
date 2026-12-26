//! The sweep phase: due candidates, a re-check under an immediate snapshot,
//! conditional piece deletes through [`PieceDeleter`], and the guarded chunk
//! row removal.
//!
//! # One candidate at a time
//!
//! For every due candidate the sweep opens one `BEGIN IMMEDIATE` transaction,
//! recomputes the reachability set and reads the chunk's piece rows inside it.
//! A candidate that is reachable again is unmarked (`protected_again`) and
//! skipped; the rest go through their pieces one by one.
//!
//! # Every piece delete has a paper trail
//!
//! Before the member is asked to delete a piece, a `delete_piece` intent is
//! written (or a pending one for the same piece reused) in its own immediate
//! transaction; a missing etag is a defer, never an unconditional delete. After
//! the member confirms (deleted or already absent) the intent is finished
//! `committed` and [`piece_delete_confirmed`] drops the row — the ledger delta
//! happens in that same transaction. A piece commit never moves `pool_state.seq`
//! (that watermark is the control-journal seq, one bump per file commit). A crash
//! between the member delete and this confirmation leaves a pending intent that
//! recovery settles by HEADing the object (design §5.4).
//!
//! # The chunk row goes last
//!
//! Only when every piece row of the chunk is gone does the sweep call
//! [`delete_swept_chunk`]; that call refuses if a piece is left (a delete of the
//! `chunks` row would cascade them without the ledger delta) or the chunk
//! became reachable (\`Referenced\`). \`bytes_freed\` counts the logical chunk
//! size of the rows actually removed.

use std::sync::PoisonError;

use s3drive_capacity::shard_size_for;
use s3drive_catalog::pool::gc::{
    MAX_GC_BATCH, SweptChunk, candidate_get, delete_swept_chunk, due_candidates, refresh_candidate,
    unmark_candidate,
};
use s3drive_catalog::pool::journal::{
    IntentOutcome, NewPieceIntent, begin_piece_intent, finish_piece_intent,
    open_piece_intents_for_chunk, piece_intent_at,
};
use s3drive_catalog::pool::model::{
    ChunkEncoding, ChunkId, ChunkRow, PieceIntentState, PieceOp, PieceRow,
};
use s3drive_catalog::pool::reach::gc_reachable;
use s3drive_catalog::pool::{chunk_get, piece_delete_confirmed, pieces_of_chunk};
use s3drive_storage::{BoxFuture, ConditionalWriteSupport};
use tokio_util::sync::CancellationToken;

use crate::{GcCtx, GcError, GcReport};

/// A piece object the sweep wants the chunk store to delete: one member object,
/// guarded by the etag the catalog recorded for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceDeleteRequest {
    /// The chunk the piece belongs to.
    pub chunk_id: ChunkId,
    /// Piece index: 0 for raw pieces, the shard number 0..=5 for EC.
    pub piece_index: u8,
    /// The member holding the object.
    pub member_id: String,
    /// The physical key on that member.
    pub physical_key: String,
    /// The etag the catalog recorded; the delete must be conditional on it.
    pub etag: String,
}

/// Why a piece delete did not happen now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeferReason {
    /// The member (or its adapter) cannot delete under an `If-Match` condition.
    /// The sweep never falls back to an unconditional delete.
    NoConditionalDelete,
    /// The member could not be reached; the bytes may or may not still be there.
    Unavailable(String),
    /// The member said "try again later" (throttle, transient provider error).
    Transient(String),
}

/// What the chunk store answered for one conditional piece delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PieceDeleteOutcome {
    /// The member deleted the object.
    Deleted,
    /// The member answered 404: the object was already gone. Success.
    NotFound,
    /// The condition did not hold (412/409): the object is not the one the
    /// catalog recorded. Nothing was deleted.
    Changed,
    /// The delete did not happen now; leave the candidate for a later pass.
    Deferred(DeferReason),
    /// The caller's token fired while the call was in flight.
    Cancelled,
    /// A hard failure worth reporting; the candidate is retried later.
    Failed(String),
}

/// The chunk store half of the sweep: conditionally delete one piece object.
///
/// Implementations map storage answers onto [`PieceDeleteOutcome`]: a successful
/// delete is [`PieceDeleteOutcome::Deleted`], a 404 is
/// [`PieceDeleteOutcome::NotFound`], a failed condition (412/409) is
/// [`PieceDeleteOutcome::Changed`], an unreachable member is
/// [`PieceDeleteOutcome::Deferred`] with [`DeferReason::Unavailable`], a member
/// that cannot do conditional deletes is [`PieceDeleteOutcome::Deferred`] with
/// [`DeferReason::NoConditionalDelete`], cancellation is
/// [`PieceDeleteOutcome::Cancelled`], anything else is
/// [`PieceDeleteOutcome::Failed`]. An implementation must never issue an
/// unconditional delete here.
pub trait PieceDeleter: Send + Sync {
    /// Ask the member holding `request.physical_key` to delete it if its etag
    /// still equals `request.etag`.
    fn delete_piece<'a>(
        &'a self,
        request: &'a PieceDeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, PieceDeleteOutcome>;

    /// Whether `member_id`'s adapter confirms `DeleteObject` under
    /// `If-Match` (the same axis as
    /// [`ObjectStore::conditional_delete`](s3drive_storage::ObjectStore::conditional_delete)).
    ///
    /// The safe default is `Unknown`: the sweep then defers the candidate
    /// with [`DeferReason::NoConditionalDelete`] and never calls
    /// [`Self::delete_piece`], rather than risk an unconditional delete. A
    /// real implementation overrides this and answers per member from its
    /// adapter's [`ObjectStore::conditional_delete`](s3drive_storage::ObjectStore::conditional_delete).
    fn conditional_delete_support(&self, _member_id: &str) -> ConditionalWriteSupport {
        ConditionalWriteSupport::Unknown
    }
}

/// Budgets for one sweep run.
///
/// Every run is bounded: at most `max_candidates` due candidates are looked at
/// (one `due_candidates` batch, ≤ [`MAX_GC_BATCH`]) and at most `max_pieces`
/// piece deletes are attempted. Work left over stays due for the next run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcLimits {
    /// Most due candidates this run examines, `1..=MAX_GC_BATCH`.
    pub max_candidates: u32,
    /// Most piece deletes this run attempts; a run that hits it stops before
    /// the next piece.
    pub max_pieces: u32,
}

impl Default for GcLimits {
    fn default() -> Self {
        Self {
            max_candidates: MAX_GC_BATCH,
            max_pieces: 10_000,
        }
    }
}

impl GcLimits {
    /// Refuse limits the sweep cannot honour.
    ///
    /// # Errors
    ///
    /// [`GcError::InvalidLimits`] for `max_candidates` outside `1..=MAX_GC_BATCH`
    /// or `max_pieces == 0`.
    pub fn validate(&self) -> Result<(), GcError> {
        if self.max_candidates == 0 || self.max_candidates > MAX_GC_BATCH {
            return Err(GcError::InvalidLimits {
                reason: format!(
                    "max_candidates {} is outside 1..={MAX_GC_BATCH}",
                    self.max_candidates
                ),
            });
        }
        if self.max_pieces == 0 {
            return Err(GcError::InvalidLimits {
                reason: "max_pieces is zero".to_owned(),
            });
        }
        Ok(())
    }
}

/// One candidate's preparation from the immediate re-check snapshot.
enum Prepared {
    /// The candidate vanished (or its chunk row did): nothing to do.
    Skip,
    /// Reachable again: already unmarked in the same transaction.
    Protected,
    /// Unreachable and still a candidate: the chunk row and its piece rows.
    Go {
        chunk: ChunkRow,
        pieces: Vec<PieceRow>,
    },
}

/// How the piece loop of one candidate ended.
enum CandidateEnd {
    /// Every piece row is confirmed gone; the chunk row may go.
    Done,
    /// Something did not settle; refresh the candidate and count a defer.
    Deferred,
}

/// Sweep the due candidates and then the orphan control metadata.
///
/// A candidate is due when `marked_at_ms <= now_ms - grace_ms` (the catalog's
/// [`due_candidates`]). Each one is re-checked inside an `IMMEDIATE` snapshot
/// before any piece is touched. The run is bounded by `limits` and stops
/// cleanly on `cancel`: a token that fires mid-run lets the current candidate
/// finish its transaction boundary and returns the report of what was already
/// done; a token that already fired at entry is [`GcError::Cancelled`].
///
/// The orphan metadata pass runs last and its counts land in the same
/// [`GcReport`]; if it gets cancelled the report keeps the chunk counts and the
/// orphan fields stay zero.
///
/// # Errors
///
/// [`GcError::InvalidLimits`], [`GcError::Cancelled`] at entry, catalog
/// refusals, and control-plane/storage failures from the orphan pass.
pub async fn sweep(
    ctx: &GcCtx<'_>,
    now_ms: u64,
    grace_ms: u64,
    limits: &GcLimits,
    cancel: &CancellationToken,
) -> Result<GcReport, GcError> {
    limits.validate()?;
    if cancel.is_cancelled() {
        return Err(GcError::Cancelled);
    }
    let mut report = GcReport::default();
    let due = {
        let guard = ctx.catalog.lock().unwrap_or_else(PoisonError::into_inner);
        guard.read_with(|conn| {
            due_candidates(conn, now_ms, grace_ms, limits.max_candidates).map_err(GcError::from)
        })?
    };

    let mut pieces_attempted: u64 = 0;
    'candidates: for candidate in due {
        if cancel.is_cancelled() {
            break;
        }
        let prepared = {
            let mut guard = ctx.catalog.lock().unwrap_or_else(PoisonError::into_inner);
            guard.write_immediate(|tx| -> Result<Prepared, GcError> {
                let reachable = gc_reachable(tx)?;
                if candidate_get(tx, &candidate.chunk_id)?.is_none() {
                    return Ok(Prepared::Skip);
                }
                if reachable.contains(&candidate.chunk_id) {
                    unmark_candidate(tx, &candidate.chunk_id)?;
                    return Ok(Prepared::Protected);
                }
                let Some(chunk) = chunk_get(tx, &candidate.chunk_id)? else {
                    // chunk row gone but candidate left: a hand-edited file; unmark
                    unmark_candidate(tx, &candidate.chunk_id)?;
                    return Ok(Prepared::Skip);
                };
                let pieces = pieces_of_chunk(tx, &candidate.chunk_id)?;
                Ok(Prepared::Go { chunk, pieces })
            })?
        };
        let (chunk, pieces) = match prepared {
            Prepared::Skip => continue,
            Prepared::Protected => {
                report.protected_again += 1;
                continue;
            }
            Prepared::Go { chunk, pieces } => (chunk, pieces),
        };

        let mut ending = CandidateEnd::Done;
        for piece in &pieces {
            if cancel.is_cancelled() {
                break 'candidates;
            }
            if pieces_attempted >= u64::from(limits.max_pieces) {
                // budget spent: leave the candidate due for the next run
                break 'candidates;
            }
            let Some(etag) = piece.member_etag.clone() else {
                // no recorded etag: never delete blindly, just defer
                ending = CandidateEnd::Deferred;
                break;
            };
            if !ctx
                .pieces
                .conditional_delete_support(&piece.member_id)
                .is_confirmed()
            {
                // the member cannot delete under If-Match: never fall back to
                // an unconditional delete, leave the candidate for a member
                // that can (or for a probe to confirm)
                ending = CandidateEnd::Deferred;
                break;
            }
            pieces_attempted += 1;

            let seq = {
                let mut guard = ctx.catalog.lock().unwrap_or_else(PoisonError::into_inner);
                guard.write_immediate(|tx| -> Result<u64, GcError> {
                    begin_or_reuse_delete_intent(tx, &chunk, piece, &etag, now_ms)
                })?
            };
            let request = PieceDeleteRequest {
                chunk_id: chunk.id.clone(),
                piece_index: piece.piece_index,
                member_id: piece.member_id.clone(),
                physical_key: piece.physical_key.clone(),
                etag,
            };
            match ctx.pieces.delete_piece(&request, cancel.clone()).await {
                PieceDeleteOutcome::Deleted | PieceDeleteOutcome::NotFound => {
                    let mut guard = ctx.catalog.lock().unwrap_or_else(PoisonError::into_inner);
                    guard.write_immediate(|tx| -> Result<(), GcError> {
                        finish_intent_committed(tx, seq, now_ms)?;
                        piece_delete_confirmed(tx, &chunk.id, piece.piece_index, &piece.member_id)?;
                        Ok(())
                    })?;
                    report.swept_pieces += 1;
                }
                PieceDeleteOutcome::Deferred(_) => {
                    // leave the intent pending: recovery HEADs the object if we die
                    ending = CandidateEnd::Deferred;
                    break;
                }
                PieceDeleteOutcome::Changed => {
                    let mut guard = ctx.catalog.lock().unwrap_or_else(PoisonError::into_inner);
                    guard.write_immediate(|tx| -> Result<(), GcError> {
                        finish_intent_failed(tx, seq, now_ms)
                    })?;
                    ending = CandidateEnd::Deferred;
                    break;
                }
                PieceDeleteOutcome::Failed(_) => {
                    let mut guard = ctx.catalog.lock().unwrap_or_else(PoisonError::into_inner);
                    guard.write_immediate(|tx| -> Result<(), GcError> {
                        finish_intent_failed(tx, seq, now_ms)
                    })?;
                    report.errors += 1;
                    ending = CandidateEnd::Deferred;
                    break;
                }
                PieceDeleteOutcome::Cancelled => break 'candidates,
            }
        }

        match ending {
            CandidateEnd::Deferred => {
                let mut guard = ctx.catalog.lock().unwrap_or_else(PoisonError::into_inner);
                guard.write_immediate(|tx| -> Result<(), GcError> {
                    refresh_candidate(tx, &chunk.id, now_ms)?;
                    Ok(())
                })?;
                report.deferred += 1;
            }
            CandidateEnd::Done => {
                let ended = {
                    let mut guard = ctx.catalog.lock().unwrap_or_else(PoisonError::into_inner);
                    guard.write_immediate(|tx| -> Result<SweptChunk, GcError> {
                        let ended = delete_swept_chunk(tx, &chunk.id)?;
                        match ended {
                            SweptChunk::Referenced => {
                                unmark_candidate(tx, &chunk.id)?;
                            }
                            SweptChunk::PiecesRemain { .. } => {
                                refresh_candidate(tx, &chunk.id, now_ms)?;
                            }
                            SweptChunk::Deleted | SweptChunk::Missing => {}
                        }
                        Ok(ended)
                    })?
                };
                match ended {
                    SweptChunk::Deleted => {
                        report.swept_chunks += 1;
                        report.bytes_freed += chunk.size;
                    }
                    SweptChunk::Referenced => report.protected_again += 1,
                    SweptChunk::PiecesRemain { .. } => report.deferred += 1,
                    SweptChunk::Missing => {}
                }
            }
        }
    }

    if !cancel.is_cancelled() {
        match crate::orphans::sweep_orphan_metadata(ctx, now_ms, grace_ms, cancel).await {
            Ok((manifests, heads)) => {
                report.orphan_manifests = manifests;
                report.orphan_heads = heads;
            }
            Err(GcError::Cancelled) => {}
            Err(error) => return Err(error),
        }
    }
    crate::observe::swept(report.swept_chunks, report.bytes_freed);
    Ok(report)
}

// ---------------------------------------------------------------------------
// intent bookkeeping
// ---------------------------------------------------------------------------

/// Reuse the open `delete_piece` intent for this exact piece when one is left
/// (a deferred member, a crash between the member delete and the confirmation),
/// otherwise write a fresh one. Either way the source is the piece row's member,
/// physical key and recorded etag.
fn begin_or_reuse_delete_intent(
    tx: &mut rusqlite::Transaction<'_>,
    chunk: &ChunkRow,
    piece: &PieceRow,
    etag: &str,
    now_ms: u64,
) -> Result<u64, GcError> {
    let open = open_piece_intents_for_chunk(tx, &chunk.id)?;
    let mut reuse: Option<u64> = None;
    for row in &open {
        if row.op != PieceOp::DeletePiece
            || row.piece_index != piece.piece_index
            || row.src_member.as_deref() != Some(piece.member_id.as_str())
            || row.src_physical.as_deref() != Some(piece.physical_key.as_str())
        {
            continue;
        }
        if row.src_etag.as_deref() == Some(etag) && reuse.is_none() {
            reuse = Some(row.seq);
        } else if matches!(
            row.state,
            PieceIntentState::Pending | PieceIntentState::Applied | PieceIntentState::Failed
        ) {
            // an old attempt at the same key under another etag: recovery would
            // HEAD the object with the wrong condition, so give it up
            finish_piece_intent(tx, row.seq, IntentOutcome::Abandoned, now_ms)?;
        }
    }
    if let Some(seq) = reuse {
        return Ok(seq);
    }
    let bytes = match chunk.encoding {
        ChunkEncoding::Raw => chunk.size,
        ChunkEncoding::Ec42 => u64::from(shard_size_for(chunk.size)),
    };
    let intent = NewPieceIntent::new(
        PieceOp::DeletePiece,
        chunk.id.clone(),
        piece.piece_index,
        bytes,
        piece.checksum.clone(),
    )
    .source(piece.member_id.clone())
    .source_physical(piece.physical_key.clone())
    .source_etag(etag);
    let seq = begin_piece_intent(tx, intent, now_ms)?;
    Ok(seq)
}

/// Finish a delete intent as committed, walking the legal edges of the journal
/// FSM: `pending|failed -> applied -> committed`. Piece intents leave
/// `pool_state.seq` alone (the watermark belongs to file commits).
fn finish_intent_committed(
    tx: &rusqlite::Transaction<'_>,
    seq: u64,
    now_ms: u64,
) -> Result<(), GcError> {
    let state = intent_state(tx, seq)?;
    if state.is_terminal() {
        return Ok(());
    }
    if matches!(state, PieceIntentState::Pending | PieceIntentState::Failed) {
        finish_piece_intent(tx, seq, IntentOutcome::Applied, now_ms)?;
    }
    finish_piece_intent(tx, seq, IntentOutcome::Committed, now_ms)?;
    Ok(())
}

/// Finish a delete intent as `failed` (the member said no or changed under the
/// condition). Already-failed or terminal rows stay as they are.
fn finish_intent_failed(
    tx: &rusqlite::Transaction<'_>,
    seq: u64,
    now_ms: u64,
) -> Result<(), GcError> {
    let state = intent_state(tx, seq)?;
    match state {
        PieceIntentState::Pending | PieceIntentState::Applied => {
            finish_piece_intent(tx, seq, IntentOutcome::Failed, now_ms)?;
        }
        PieceIntentState::Failed | PieceIntentState::Committed | PieceIntentState::Abandoned => {}
    }
    Ok(())
}

fn intent_state(tx: &rusqlite::Transaction<'_>, seq: u64) -> Result<PieceIntentState, GcError> {
    let row = piece_intent_at(tx, seq)?;
    Ok(row.map_or(PieceIntentState::Committed, |row| row.state))
}
