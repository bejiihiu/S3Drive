//! `write_piece`/`repair_piece` recovery: adopt the destination bytes when they
//! match the intent, roll back when absent, flag foreign bytes.

use rusqlite::Transaction;
use s3drive_catalog::pool::ledger::release_for_piece;
use s3drive_catalog::pool::model::{PieceIntentRow, PieceState};
use s3drive_catalog::pool::{NewPiece, PoolCatalog, chunk_get, piece_upsert, pieces_of_chunk};
use tokio_util::sync::CancellationToken;

use super::probe::{Probe, derived_provenance, probe_piece, role_for};
use super::settle::{
    flag_with_release, flag_without_release, rollback_destination, settle_abandoned,
    settle_committed, settle_failed,
};
use super::{Applied, pending};
use crate::errors::TxnError;
use crate::recovery::{IntentRecoveryOutcome, RecoveryOptions, ensure_cancel};

pub(super) async fn recover_write(
    catalog: &mut PoolCatalog,
    opts: &RecoveryOptions,
    row: &PieceIntentRow,
    cancel: &CancellationToken,
) -> Result<Applied, TxnError> {
    let (Some(member), Some(physical)) = (row.dst_member.as_deref(), row.dst_physical.as_deref())
    else {
        return flag_without_release(catalog, opts, row, "intent names no destination");
    };
    let Some(store) = opts.member(member) else {
        return Ok(pending(format!("member {member} is not available")));
    };
    ensure_cancel(cancel)?;
    let probe = probe_piece(
        store,
        physical,
        row.bytes,
        &row.checksum.to_string(),
        row.op,
        cancel,
    )
    .await?;
    match probe {
        Probe::Unreachable(reason) => Ok(pending(reason)),
        Probe::Absent => {
            ensure_cancel(cancel)?;
            let now = opts.now_i64()?;
            let applied = catalog.write_immediate(|tx| {
                rollback_destination(tx, row, member, now, "destination absent; rolled back")
            })?;
            Ok(applied)
        }
        Probe::Present {
            etag: _,
            matches: false,
        } => {
            ensure_cancel(cancel)?;
            let now = opts.now_i64()?;
            let applied = catalog.write_immediate(|tx| {
                flag_with_release(
                    tx,
                    row,
                    Some(member),
                    now,
                    "destination holds different bytes",
                )
            })?;
            Ok(applied)
        }
        Probe::Present {
            etag,
            matches: true,
        } => {
            ensure_cancel(cancel)?;
            let now = opts.now_i64()?;
            let applied = catalog.write_immediate(|tx| {
                settle_piece(tx, opts, row, member, physical, etag, row.bytes, now, true)
            })?;
            Ok(applied)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn settle_piece(
    tx: &mut Transaction<'_>,
    opts: &RecoveryOptions,
    row: &PieceIntentRow,
    member: &str,
    physical: &str,
    etag: Option<String>,
    size: u64,
    now: i64,
    adopted: bool,
) -> Result<Applied, TxnError> {
    let Some(chunk) = chunk_get(tx, &row.chunk_id)? else {
        release_for_piece(tx, &row.chunk_id, row.piece_index, member)?;
        let changed = settle_abandoned(tx, row, now)?;
        return Ok(Applied {
            outcome: IntentRecoveryOutcome::RolledBack,
            note: "chunk row is gone; abandoned".to_owned(),
            changes: u32::from(changed),
        });
    };
    let rows = pieces_of_chunk(tx, &row.chunk_id)?;
    let role = match role_for(&chunk, &rows, row.piece_index, member) {
        Some(role) => role,
        None => {
            release_for_piece(tx, &row.chunk_id, row.piece_index, member)?;
            let changed = settle_failed(tx, row, now)?;
            return Ok(Applied {
                outcome: IntentRecoveryOutcome::Flagged,
                note: format!("piece slot {} is already held", row.piece_index),
                changes: u32::from(changed),
            });
        }
    };
    let provenance = match derived_provenance(tx, &chunk, row.piece_index, member, opts) {
        Ok(provenance) => provenance,
        Err(error @ TxnError::Chunks(s3drive_catalog::pool::ChunksError::UnknownMember(_))) => {
            release_for_piece(tx, &row.chunk_id, row.piece_index, member)?;
            let changed = settle_failed(tx, row, now)?;
            return Ok(Applied {
                outcome: IntentRecoveryOutcome::Flagged,
                note: format!("piece row refused: {error}"),
                changes: u32::from(changed),
            });
        }
        Err(error) => return Err(error),
    };
    let piece = NewPiece {
        chunk_id: row.chunk_id.clone(),
        piece_index: row.piece_index,
        role,
        member_id: member.to_owned(),
        physical_key: physical.to_owned(),
        key_digest: provenance.key_digest,
        endpoint_fingerprint: provenance.endpoint_fingerprint,
        checksum: row.checksum.clone(),
        member_etag: etag,
        member_size: Some(size),
        state: PieceState::Present,
        verified_at_ms: Some(u64::try_from(now).unwrap_or(0)),
        written_at_ms: u64::try_from(now).unwrap_or(0),
    };
    match piece_upsert(tx, piece) {
        Ok(()) => {}
        Err(
            error @ (s3drive_catalog::pool::ChunksError::PieceExists { .. }
            | s3drive_catalog::pool::ChunksError::InvalidPiece { .. }
            | s3drive_catalog::pool::ChunksError::InvalidProvenance { .. }
            | s3drive_catalog::pool::ChunksError::UnknownMember(_)),
        ) => {
            release_for_piece(tx, &row.chunk_id, row.piece_index, member)?;
            let changed = settle_failed(tx, row, now)?;
            return Ok(Applied {
                outcome: IntentRecoveryOutcome::Flagged,
                note: format!("piece row refused: {error}"),
                changes: u32::from(changed),
            });
        }
        Err(error) => return Err(error.into()),
    }
    release_for_piece(tx, &row.chunk_id, row.piece_index, member)?;
    let _changed = settle_committed(tx, row, now)?;
    Ok(Applied {
        outcome: if adopted {
            IntentRecoveryOutcome::Adopted
        } else {
            IntentRecoveryOutcome::Settled
        },
        note: if adopted {
            "member already holds the piece; adopted into the catalog".to_owned()
        } else {
            "piece committed into the catalog".to_owned()
        },
        changes: 1,
    })
}
