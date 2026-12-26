//! Piece-intent recovery (design §5.4 A): ask the member what is really at the
//! destination or source, then settle the catalog row and the intent.
//!
//! Nothing here deletes a destination object. A foreign object is left alone
//! and the intent is flagged `failed`; a delete only ever runs under the etag
//! recorded at intent time, and an intent without that etag is refused by the
//! catalog before it can reach this code.

use rusqlite::{OptionalExtension as _, Transaction};
use s3drive_catalog::pool::journal::{IntentOutcome, finish_piece_intent, piece_intent_at};
use s3drive_catalog::pool::ledger::release_for_piece;
use s3drive_catalog::pool::model::{
    ChunkEncoding, ChunkRow, PieceIntentRow, PieceIntentState, PieceOp, PieceRole, PieceState,
};
use s3drive_catalog::pool::{
    NewPiece, PieceSwap, PoolCatalog, chunk_get, piece_delete_confirmed, piece_swap_member,
    piece_upsert, pieces_of_chunk,
};
use s3drive_core::{ByteRange, Etag, ObjectKey, ReadCondition};
use s3drive_storage::{DeleteRequest, GetRangeRequest, HeadRequest, ObjectStore, StorageError};
use tokio_util::sync::CancellationToken;

use super::{
    IntentRecovery, IntentRecoveryOutcome, RecoveryOptions, RecoveryReport, ensure_cancel,
};
use crate::errors::{ControlError, TxnError};

/// One piece lookup answered by a member.
enum Probe {
    Absent,
    Present { etag: Option<String>, matches: bool },
    Unreachable(String),
}

/// One head lookup answered by a member.
enum HeadProbe {
    Absent,
    Present { etag: Option<String> },
    Unreachable(String),
}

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

async fn recover_write(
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

async fn recover_move(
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

async fn recover_delete(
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
        return flag_without_release(catalog, opts, row, "delete intent names no source or etag");
    };
    let Some(store) = opts.member(src_member) else {
        return Ok(pending(format!("member {src_member} is not available")));
    };
    ensure_cancel(cancel)?;
    match head_piece(store, src_physical, row.op, cancel).await? {
        HeadProbe::Unreachable(reason) => Ok(pending(reason)),
        HeadProbe::Absent => {
            ensure_cancel(cancel)?;
            let now = opts.now_i64()?;
            catalog.write_immediate(|tx| {
                confirm_delete(tx, row, src_member, now, "source already absent")
            })
        }
        HeadProbe::Present { etag } => {
            if etag.as_deref() != Some(src_etag) {
                let now = opts.now_i64()?;
                return catalog.write_immediate(|tx| {
                    flag_no_release(tx, row, now, "source etag moved; not deleted")
                });
            }
            ensure_cancel(cancel)?;
            let request = delete_request(src_physical, src_etag, row.op)?;
            match store.delete(request, cancel.clone()).await {
                Ok(()) => {
                    let now = opts.now_i64()?;
                    catalog.write_immediate(|tx| {
                        confirm_delete(tx, row, src_member, now, "source deleted")
                    })
                }
                Err(StorageError::NotFound { .. }) => {
                    let now = opts.now_i64()?;
                    catalog.write_immediate(|tx| {
                        confirm_delete(tx, row, src_member, now, "source already absent")
                    })
                }
                Err(StorageError::PreconditionFailed | StorageError::ConditionalConflict) => {
                    let now = opts.now_i64()?;
                    catalog.write_immediate(|tx| {
                        flag_no_release(tx, row, now, "conditional source delete refused")
                    })
                }
                Err(StorageError::Cancelled) if cancel.is_cancelled() => {
                    Err(ControlError::Cancelled.into())
                }
                Err(error) => Ok(pending(format!("source delete failed: {error}"))),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// catalog steps
// ---------------------------------------------------------------------------

fn pending(note: String) -> Applied {
    Applied {
        outcome: IntentRecoveryOutcome::LeftPending,
        note,
        changes: 0,
    }
}

fn rollback_destination(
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

fn flag_without_release(
    catalog: &mut PoolCatalog,
    opts: &RecoveryOptions,
    row: &PieceIntentRow,
    note: &str,
) -> Result<Applied, TxnError> {
    let now = opts.now_i64()?;
    catalog.write_immediate(|tx| flag_no_release(tx, row, now, note))
}

fn flag_no_release(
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

fn flag_with_release(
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
        let changed = settle_abandoned(tx, row, now)?;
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

fn confirm_delete(
    tx: &mut Transaction<'_>,
    row: &PieceIntentRow,
    member: &str,
    now: i64,
    note: &str,
) -> Result<Applied, TxnError> {
    piece_delete_confirmed(tx, &row.chunk_id, row.piece_index, member)?;
    let _changed = settle_committed(tx, row, now)?;
    Ok(Applied {
        outcome: IntentRecoveryOutcome::Settled,
        note: note.to_owned(),
        changes: 1,
    })
}

// ---------------------------------------------------------------------------
// intent state moves
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// members
// ---------------------------------------------------------------------------

async fn probe_piece(
    store: &std::sync::Arc<dyn ObjectStore>,
    key: &str,
    expected_bytes: u64,
    expected_checksum: &str,
    op: PieceOp,
    cancel: &CancellationToken,
) -> Result<Probe, TxnError> {
    let object_key = ObjectKey::new(key.to_owned()).map_err(|error| TxnError::InvalidIntent {
        op,
        reason: format!("physical key is unusable: {error}"),
    })?;
    let len = expected_bytes.saturating_add(1);
    let range = ByteRange::from_start_len(0, len).map_err(|error| TxnError::InvalidIntent {
        op,
        reason: format!("piece size {expected_bytes} is unusable: {error}"),
    })?;
    let request = GetRangeRequest::new(object_key, range);
    match store.get_range(request, cancel.clone()).await {
        Ok(outcome) => {
            let etag = outcome
                .revision
                .etag
                .as_ref()
                .map(|etag| etag.as_str().to_owned());
            let matches = outcome.data.len() as u64 == expected_bytes
                && outcome
                    .total_size
                    .is_none_or(|total| total == expected_bytes)
                && sha256_wire(&outcome.data) == expected_checksum;
            Ok(Probe::Present { etag, matches })
        }
        Err(StorageError::NotFound { .. }) => Ok(Probe::Absent),
        Err(StorageError::Cancelled) if cancel.is_cancelled() => {
            Err(ControlError::Cancelled.into())
        }
        Err(error) => Ok(Probe::Unreachable(error.to_string())),
    }
}

async fn head_piece(
    store: &std::sync::Arc<dyn ObjectStore>,
    key: &str,
    op: PieceOp,
    cancel: &CancellationToken,
) -> Result<HeadProbe, TxnError> {
    let object_key = ObjectKey::new(key.to_owned()).map_err(|error| TxnError::InvalidIntent {
        op,
        reason: format!("physical key is unusable: {error}"),
    })?;
    match store
        .head(HeadRequest::new(object_key), cancel.clone())
        .await
    {
        Ok(meta) => Ok(HeadProbe::Present {
            etag: meta
                .revision
                .etag
                .as_ref()
                .map(|etag| etag.as_str().to_owned()),
        }),
        Err(StorageError::NotFound { .. }) => Ok(HeadProbe::Absent),
        Err(StorageError::Cancelled) if cancel.is_cancelled() => {
            Err(ControlError::Cancelled.into())
        }
        Err(error) => Ok(HeadProbe::Unreachable(error.to_string())),
    }
}

fn delete_request(key: &str, etag: &str, op: PieceOp) -> Result<DeleteRequest, TxnError> {
    let object_key = ObjectKey::new(key.to_owned()).map_err(|error| TxnError::InvalidIntent {
        op,
        reason: format!("source physical key is unusable: {error}"),
    })?;
    let etag = Etag::new(etag.to_owned()).map_err(|error| TxnError::InvalidIntent {
        op,
        reason: format!("source etag is unusable: {error}"),
    })?;
    let mut request = DeleteRequest::new(object_key);
    request.condition = ReadCondition::new(Some(etag), None);
    Ok(request)
}

// ---------------------------------------------------------------------------
// small helpers
// ---------------------------------------------------------------------------

/// Which role a new destination row takes: the existing row's role when the
/// same member already holds the slot, otherwise the next free raw slot, or
/// `shard` for EC. `None` means the chunk cannot take another piece there.
fn role_for(
    chunk: &ChunkRow,
    rows: &[s3drive_catalog::pool::model::PieceRow],
    piece_index: u8,
    member: &str,
) -> Option<PieceRole> {
    match chunk.encoding {
        s3drive_catalog::pool::model::ChunkEncoding::Ec42 => Some(PieceRole::Shard),
        s3drive_catalog::pool::model::ChunkEncoding::Raw => {
            if piece_index != 0 {
                return None;
            }
            if let Some(existing) = rows
                .iter()
                .find(|piece| piece.piece_index == piece_index && piece.member_id == member)
            {
                return Some(existing.role);
            }
            if rows.iter().any(|piece| piece.role == PieceRole::Primary) {
                if chunk.copies >= 2 && !rows.iter().any(|piece| piece.role == PieceRole::Replica) {
                    Some(PieceRole::Replica)
                } else {
                    None
                }
            } else {
                Some(PieceRole::Primary)
            }
        }
    }
}

/// The canonical provenance a recovered piece row has to carry: the key digest
/// derives from the member prefix, pool name, chunk and shard; the endpoint
/// fingerprint comes from the options when the caller supplied one and is
/// otherwise derived from the member's catalog row.
struct Provenance {
    key_digest: String,
    endpoint_fingerprint: String,
}

fn derived_provenance(
    tx: &Transaction<'_>,
    chunk: &ChunkRow,
    piece_index: u8,
    member: &str,
    opts: &RecoveryOptions,
) -> Result<Provenance, TxnError> {
    let row: Option<(String, String, String)> = tx
        .query_row(
            "SELECT prefix, endpoint, bucket FROM members WHERE id = ?1",
            rusqlite::params![member],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((prefix, endpoint, bucket)) = row else {
        return Err(TxnError::Chunks(
            s3drive_catalog::pool::ChunksError::UnknownMember(member.to_owned()),
        ));
    };
    let name: Option<String> = tx
        .query_row("SELECT name FROM pool_state WHERE id = 1", [], |row| {
            row.get(0)
        })
        .optional()?;
    let Some(name) = name else {
        return Err(TxnError::Catalog(
            s3drive_catalog::pool::FederationError::CorruptRow {
                table: "pool_state",
                id: "1".to_owned(),
                reason: "the row is missing".to_owned(),
            },
        ));
    };
    let shard = match chunk.encoding {
        ChunkEncoding::Raw => None,
        ChunkEncoding::Ec42 => Some(piece_index),
    };
    let key_digest = s3drive_pool::piece_key_digest(&prefix, &name, chunk.id.as_str(), shard);
    let endpoint_fingerprint = opts.fingerprints.get(member).cloned().unwrap_or_else(|| {
        s3drive_pool::member_endpoint_fingerprint(member, &endpoint, &bucket, &prefix)
    });
    Ok(Provenance {
        key_digest,
        endpoint_fingerprint,
    })
}

/// The catalog's wire checksum spelling of `bytes`.
fn sha256_wire(bytes: &[u8]) -> String {
    let digest: [u8; 32] = {
        use sha2::{Digest as _, Sha256};
        Sha256::digest(bytes).into()
    };
    format!("sha256:{}", s3drive_core::encoding::base64_encode(&digest))
}

#[allow(dead_code)]
fn _chunk_id_type_used(_: &s3drive_catalog::pool::ChunkId) {}
