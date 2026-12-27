//! Piece-intent recovery: ask the member what is really at the destination or
//! source, then settle the catalog row and the intent.
//!
//! Nothing here deletes a destination object. A foreign object is left alone
//! and the intent is flagged `failed`; a delete only ever runs under the etag
//! recorded at intent time, and an intent without that etag is refused by the
//! catalog before it can reach this code.
//!
//! By role: `probe` reads the member and derives the piece provenance,
//! `write`/`move`/`delete` decide one piece operation each, `settle` moves the
//! intent's state and releases reservations.

use s3drive_catalog::pool::PoolCatalog;
use s3drive_catalog::pool::journal::piece_intent_at;
use s3drive_catalog::pool::model::{PieceIntentRow, PieceOp};
use tokio_util::sync::CancellationToken;

use super::{
    IntentRecovery, IntentRecoveryOutcome, RecoveryOptions, RecoveryReport, ensure_cancel,
};
use crate::errors::TxnError;

mod delete;
mod move_piece;
mod probe;
mod settle;
mod write;

use delete::recover_delete;
use move_piece::recover_move;
use write::recover_write;

/// What one catalog step decided.
struct Applied {
    outcome: IntentRecoveryOutcome,
    note: String,
    changes: u32,
}

/// Settle every open piece intent that sits outside the live window.
pub(super) async fn recover_piece_intents(
    catalog: &mut PoolCatalog,
    opts: &RecoveryOptions,
    report: &mut RecoveryReport,
    cancel: &CancellationToken,
) -> Result<(), TxnError> {
    let seqs = open_intent_seqs(catalog, opts)?;
    for seq in seqs {
        ensure_cancel(cancel)?;
        let row = match catalog.read_with(|conn| piece_intent_at(conn, seq)) {
            Ok(Some(row)) => row,
            Ok(None) => continue,
            Err(error) => {
                // a row this build cannot read must not wedge recovery forever:
                // flag it and carry on with the next seq
                report.note_intent(IntentRecovery {
                    seq,
                    op: None,
                    chunk_id: String::new(),
                    piece_index: 0,
                    outcome: IntentRecoveryOutcome::Flagged,
                    note: format!("unreadable intent row: {error}"),
                });
                continue;
            }
        };
        let applied = recover_one(catalog, opts, &row, cancel).await?;
        report.changes = report.changes.saturating_add(applied.changes);
        report.note_intent(IntentRecovery {
            seq: row.seq,
            op: Some(row.op),
            chunk_id: row.chunk_id.to_string(),
            piece_index: row.piece_index,
            outcome: applied.outcome,
            note: applied.note,
        });
    }
    Ok(())
}

/// The non-terminal intents outside the live window, oldest first.
fn open_intent_seqs(catalog: &PoolCatalog, opts: &RecoveryOptions) -> Result<Vec<u64>, TxnError> {
    let stale = i64::try_from(opts.stale_before_ms).map_err(|_| TxnError::OutOfRange {
        field: "stale_before_ms",
        value: opts.stale_before_ms,
    })?;
    let now = opts.now_i64()?;
    let limit = i64::try_from(opts.max_intents.max(1)).unwrap_or(i64::MAX);
    catalog.read_with(|conn| -> Result<Vec<u64>, TxnError> {
        let mut statement = conn.prepare(
            "SELECT seq FROM piece_journal
                  WHERE state NOT IN ('committed', 'abandoned')
                    AND (touched_at_ms < ?1 OR touched_at_ms > ?2)
                  ORDER BY seq ASC
                  LIMIT ?3",
        )?;
        let mut rows = statement.query(rusqlite::params![stale, now, limit])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(row.get::<_, i64>(0)? as u64);
        }
        Ok(out)
    })
}

/// Decide and apply one intent.
async fn recover_one(
    catalog: &mut PoolCatalog,
    opts: &RecoveryOptions,
    row: &PieceIntentRow,
    cancel: &CancellationToken,
) -> Result<Applied, TxnError> {
    match row.op {
        PieceOp::WritePiece | PieceOp::RepairPiece => {
            recover_write(catalog, opts, row, cancel).await
        }
        PieceOp::MovePiece => recover_move(catalog, opts, row, cancel).await,
        PieceOp::DeletePiece => recover_delete(catalog, opts, row, cancel).await,
    }
}

fn pending(note: String) -> Applied {
    Applied {
        outcome: IntentRecoveryOutcome::LeftPending,
        note,
        changes: 0,
    }
}
