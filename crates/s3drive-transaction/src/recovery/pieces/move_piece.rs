//! `move_piece` recovery: finish the swap when the destination already holds
//! our bytes (deleting the source under its etag), roll back when the
//! destination is absent, flag a moved source etag or foreign destination.

use rusqlite::Transaction;
use s3drive_catalog::pool::ledger::release_for_piece;
use s3drive_catalog::pool::model::{PieceIntentRow, PieceState};
use s3drive_catalog::pool::{
    NewPiece, PieceSwap, PoolCatalog, chunk_get, piece_swap_member, piece_upsert, pieces_of_chunk,
};
use s3drive_storage::StorageError;
use tokio_util::sync::CancellationToken;

use super::probe::{
    HeadProbe, Probe, delete_request, derived_provenance, head_piece, probe_piece, role_for,
};
use super::settle::{
    flag_with_release, flag_without_release, rollback_destination, settle_committed, settle_failed,
};
use super::{Applied, pending};
use crate::errors::{ControlError, TxnError};
use crate::recovery::{IntentRecoveryOutcome, RecoveryOptions, ensure_cancel};

pub(super) async fn recover_move(
    catalog: &mut PoolCatalog,
    opts: &RecoveryOptions,
    row: &PieceIntentRow,
    cancel: &CancellationToken,
) -> Result<Applied, TxnError> {
    let (Some(src_member), Some(src_physical), Some(src_etag)) = (
        row.src_member.as_deref(),
        row.src_physical.as_deref(),
        row.src_etag.as_deref(),
    ) else {
        return flag_without_release(catalog, opts, row, "move intent names no source or etag");
    };
    let (Some(dst_member), Some(dst_physical)) =
        (row.dst_member.as_deref(), row.dst_physical.as_deref())
    else {
        return flag_without_release(catalog, opts, row, "move intent names no destination");
    };
    let Some(dst_store) = opts.member(dst_member) else {
        return Ok(pending(format!("member {dst_member} is not available")));
    };
    ensure_cancel(cancel)?;
    let dst_probe = probe_piece(
        dst_store,
        dst_physical,
        row.bytes,
        &row.checksum.to_string(),
        row.op,
        cancel,
    )
    .await?;
    let (dst_etag, dst_size) = match dst_probe {
        Probe::Unreachable(reason) => return Ok(pending(reason)),
        Probe::Absent => {
            ensure_cancel(cancel)?;
            let now = opts.now_i64()?;
            return catalog.write_immediate(|tx| {
                rollback_destination(
                    tx,
                    row,
                    dst_member,
                    now,
                    "destination absent; rolled back, source untouched",
                )
            });
        }
        Probe::Present { matches: false, .. } => {
            ensure_cancel(cancel)?;
            let now = opts.now_i64()?;
            return catalog.write_immediate(|tx| {
                flag_with_release(
                    tx,
                    row,
                    Some(dst_member),
                    now,
                    "destination holds different bytes",
                )
            });
        }
        Probe::Present {
            etag,
            matches: true,
        } => (etag, row.bytes),
    };

    let Some(src_store) = opts.member(src_member) else {
        return Ok(pending(format!("member {src_member} is not available")));
    };
    ensure_cancel(cancel)?;
    let src_head = head_piece(src_store, src_physical, row.op, cancel).await?;
    let source_gone = match src_head {
        HeadProbe::Unreachable(reason) => return Ok(pending(reason)),
        HeadProbe::Absent => true,
        HeadProbe::Present { etag } => {
            if etag.as_deref() != Some(src_etag) {
                let now = opts.now_i64()?;
                return catalog.write_immediate(|tx| {
                    flag_with_release(
                        tx,
                        row,
                        Some(dst_member),
                        now,
                        "source etag moved; destination kept, source not deleted",
                    )
                });
            }
            // matching etag: the source delete is conditional on it
            ensure_cancel(cancel)?;
            let request = delete_request(src_physical, src_etag, row.op)?;
            match src_store.delete(request, cancel.clone()).await {
                Ok(()) => false,
                Err(StorageError::NotFound { .. }) => true,
                Err(StorageError::PreconditionFailed | StorageError::ConditionalConflict) => {
                    let now = opts.now_i64()?;
                    return catalog.write_immediate(|tx| {
                        flag_with_release(
                            tx,
                            row,
                            Some(dst_member),
                            now,
                            "source delete condition failed; destination kept",
                        )
                    });
                }
                Err(StorageError::Cancelled) if cancel.is_cancelled() => {
                    return Err(ControlError::Cancelled.into());
                }
                Err(error) => return Ok(pending(format!("source delete failed: {error}"))),
            }
        }
    };
    ensure_cancel(cancel)?;
    let now = opts.now_i64()?;
    catalog.write_immediate(|tx| {
        settle_move(
            tx,
            opts,
            row,
            src_member,
            dst_member,
            dst_physical,
            dst_etag,
            dst_size,
            now,
            source_gone,
        )
    })
}

#[allow(clippy::too_many_arguments)]
fn settle_move(
    tx: &mut Transaction<'_>,
    opts: &RecoveryOptions,
    row: &PieceIntentRow,
    src_member: &str,
    dst_member: &str,
    dst_physical: &str,
    dst_etag: Option<String>,
    dst_size: u64,
    now: i64,
    source_gone: bool,
) -> Result<Applied, TxnError> {
    let Some(chunk) = chunk_get(tx, &row.chunk_id)? else {
        release_for_piece(tx, &row.chunk_id, row.piece_index, dst_member)?;
        release_for_piece(tx, &row.chunk_id, row.piece_index, src_member)?;
        let changed = super::settle::settle_abandoned(tx, row, now)?;
        return Ok(Applied {
            outcome: IntentRecoveryOutcome::RolledBack,
            note: "chunk row is gone; abandoned".to_owned(),
            changes: u32::from(changed),
        });
    };
    let rows = pieces_of_chunk(tx, &row.chunk_id)?;
    let source_row = rows
        .iter()
        .find(|piece| piece.piece_index == row.piece_index && piece.member_id == src_member)
        .cloned();
    let provenance = match derived_provenance(tx, &chunk, row.piece_index, dst_member, opts) {
        Ok(provenance) => provenance,
        Err(error @ TxnError::Chunks(s3drive_catalog::pool::ChunksError::UnknownMember(_))) => {
            release_for_piece(tx, &row.chunk_id, row.piece_index, dst_member)?;
            let changed = settle_failed(tx, row, now)?;
            return Ok(Applied {
                outcome: IntentRecoveryOutcome::Flagged,
                note: format!("piece row refused: {error}"),
                changes: u32::from(changed),
            });
        }
        Err(error) => return Err(error),
    };
    let swap_result = if let Some(source) = source_row {
        let swap = PieceSwap {
            chunk_id: row.chunk_id.clone(),
            piece_index: row.piece_index,
            from_member: src_member.to_owned(),
            to_member: dst_member.to_owned(),
            physical_key: dst_physical.to_owned(),
            key_digest: provenance.key_digest,
            endpoint_fingerprint: provenance.endpoint_fingerprint,
            checksum: row.checksum.clone(),
            member_etag: dst_etag,
            member_size: Some(dst_size),
            now_ms: u64::try_from(now).unwrap_or(0),
        };
        let _ = source;
        piece_swap_member(tx, swap)
    } else {
        let Some(role) = role_for(&chunk, &rows, row.piece_index, dst_member) else {
            release_for_piece(tx, &row.chunk_id, row.piece_index, dst_member)?;
            let changed = settle_failed(tx, row, now)?;
            return Ok(Applied {
                outcome: IntentRecoveryOutcome::Flagged,
                note: format!("piece slot {} is already held", row.piece_index),
                changes: u32::from(changed),
            });
        };
        let piece = NewPiece {
            chunk_id: row.chunk_id.clone(),
            piece_index: row.piece_index,
            role,
            member_id: dst_member.to_owned(),
            physical_key: dst_physical.to_owned(),
            key_digest: provenance.key_digest,
            endpoint_fingerprint: provenance.endpoint_fingerprint,
            checksum: row.checksum.clone(),
            member_etag: dst_etag,
            member_size: Some(dst_size),
            state: PieceState::Present,
            verified_at_ms: Some(u64::try_from(now).unwrap_or(0)),
            written_at_ms: u64::try_from(now).unwrap_or(0),
        };
        piece_upsert(tx, piece).map_err(|error| match error {
            s3drive_catalog::pool::ChunksError::PieceExists { .. }
            | s3drive_catalog::pool::ChunksError::InvalidPiece { .. } => error,
            other => other,
        })
    };
    if let Err(error) = swap_result {
        if matches!(
            error,
            s3drive_catalog::pool::ChunksError::PieceExists { .. }
                | s3drive_catalog::pool::ChunksError::InvalidPiece { .. }
                | s3drive_catalog::pool::ChunksError::InvalidProvenance { .. }
                | s3drive_catalog::pool::ChunksError::UnknownMember(_)
                | s3drive_catalog::pool::ChunksError::ChunkNotFound(_)
                | s3drive_catalog::pool::ChunksError::PieceNotFound { .. }
        ) {
            release_for_piece(tx, &row.chunk_id, row.piece_index, dst_member)?;
            let changed = settle_failed(tx, row, now)?;
            return Ok(Applied {
                outcome: IntentRecoveryOutcome::Flagged,
                note: format!("piece swap refused: {error}"),
                changes: u32::from(changed),
            });
        }
        return Err(error.into());
    }
    release_for_piece(tx, &row.chunk_id, row.piece_index, dst_member)?;
    release_for_piece(tx, &row.chunk_id, row.piece_index, src_member)?;
    let _changed = settle_committed(tx, row, now)?;
    Ok(Applied {
        outcome: IntentRecoveryOutcome::Settled,
        note: if source_gone {
            "source already gone; destination committed".to_owned()
        } else {
            "source deleted under its etag; move committed".to_owned()
        },
        changes: 1,
    })
}
