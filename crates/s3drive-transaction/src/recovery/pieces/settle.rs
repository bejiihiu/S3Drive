//! Settling one piece intent's catalog state: the intent moves, reservations
//! release, and the report entry gets its `Applied` outcome.

use rusqlite::Transaction;
use s3drive_catalog::pool::PoolCatalog;
use s3drive_catalog::pool::journal::{IntentOutcome, finish_piece_intent};
use s3drive_catalog::pool::ledger::release_for_piece;
use s3drive_catalog::pool::model::{PieceIntentRow, PieceIntentState};

use super::Applied;
use crate::errors::TxnError;
use crate::recovery::{IntentRecoveryOutcome, RecoveryOptions};

pub(super) fn rollback_destination(
    tx: &Transaction<'_>,
    row: &PieceIntentRow,
    member: &str,
    now: i64,
    note: &str,
) -> Result<Applied, TxnError> {
    release_for_piece(tx, &row.chunk_id, row.piece_index, member)?;
    let changed = settle_abandoned(tx, row, now)?;
    Ok(Applied {
        outcome: IntentRecoveryOutcome::RolledBack,
        note: note.to_owned(),
        changes: u32::from(changed),
    })
}

pub(super) fn flag_without_release(
    catalog: &mut PoolCatalog,
    opts: &RecoveryOptions,
    row: &PieceIntentRow,
    note: &str,
) -> Result<Applied, TxnError> {
    let now = opts.now_i64()?;
    catalog.write_immediate(|tx| flag_no_release(tx, row, now, note))
}

pub(super) fn flag_no_release(
    tx: &Transaction<'_>,
    row: &PieceIntentRow,
    now: i64,
    note: &str,
) -> Result<Applied, TxnError> {
    let changed = settle_failed(tx, row, now)?;
    Ok(Applied {
        outcome: IntentRecoveryOutcome::Flagged,
        note: note.to_owned(),
        changes: u32::from(changed),
    })
}

pub(super) fn flag_with_release(
    tx: &Transaction<'_>,
    row: &PieceIntentRow,
    member: Option<&str>,
    now: i64,
    note: &str,
) -> Result<Applied, TxnError> {
    if let Some(member) = member {
        release_for_piece(tx, &row.chunk_id, row.piece_index, member)?;
    }
    let changed = settle_failed(tx, row, now)?;
    Ok(Applied {
        outcome: IntentRecoveryOutcome::Flagged,
        note: note.to_owned(),
        changes: u32::from(changed),
    })
}

pub(super) fn settle_committed(
    tx: &Transaction<'_>,
    row: &PieceIntentRow,
    now: i64,
) -> Result<bool, TxnError> {
    let now_ms = u64::try_from(now).unwrap_or(0);
    match row.state {
        PieceIntentState::Pending => {
            finish_piece_intent(tx, row.seq, IntentOutcome::Applied, now_ms)?;
            finish_piece_intent(tx, row.seq, IntentOutcome::Committed, now_ms)?;
            Ok(true)
        }
        PieceIntentState::Applied => {
            finish_piece_intent(tx, row.seq, IntentOutcome::Committed, now_ms)?;
            Ok(true)
        }
        PieceIntentState::Failed => {
            finish_piece_intent(tx, row.seq, IntentOutcome::Applied, now_ms)?;
            finish_piece_intent(tx, row.seq, IntentOutcome::Committed, now_ms)?;
            Ok(true)
        }
        PieceIntentState::Committed | PieceIntentState::Abandoned => Ok(false),
    }
}

pub(super) fn settle_abandoned(
    tx: &Transaction<'_>,
    row: &PieceIntentRow,
    now: i64,
) -> Result<bool, TxnError> {
    if row.state.is_terminal() {
        return Ok(false);
    }
    finish_piece_intent(
        tx,
        row.seq,
        IntentOutcome::Abandoned,
        u64::try_from(now).unwrap_or(0),
    )?;
    Ok(true)
}

pub(super) fn settle_failed(
    tx: &Transaction<'_>,
    row: &PieceIntentRow,
    now: i64,
) -> Result<bool, TxnError> {
    match row.state {
        PieceIntentState::Pending | PieceIntentState::Applied => {
            finish_piece_intent(
                tx,
                row.seq,
                IntentOutcome::Failed,
                u64::try_from(now).unwrap_or(0),
            )?;
            Ok(true)
        }
        PieceIntentState::Failed | PieceIntentState::Committed | PieceIntentState::Abandoned => {
            Ok(false)
        }
    }
}
