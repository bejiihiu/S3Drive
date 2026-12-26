//! Chunk-transaction recovery (design §5.4 B): decide each non-terminal
//! `chunk_transactions` row from the control head and the local file row.
//!
//! `prepare`/`generate`/`upload`/`verify` roll back locally (pieces stay for GC
//! with grace; an open multipart upload is left for fs recovery). `commit` is
//! the interesting one: the head was published before the local commit, so a
//! head naming our generation and manifest rolls the local commit forward
//! through the replay-safe [`commit_transaction`]; a head still at base/absent
//! rolls back; a foreign head on the new generation is a lost conflict.

use rusqlite::Transaction;
use s3drive_catalog::pool::gc::{SweptChunk, delete_swept_chunk};
use s3drive_catalog::pool::ledger::release_for_chunk;
use s3drive_catalog::pool::model::ChunkTxnRow;
use s3drive_catalog::pool::uploads::upload_get;
use s3drive_catalog::pool::{
    FileRef as CatalogFileRef, FileState, FileTombstone, GenerationCommit, PoolCatalog,
    UploadState, file_get, generation_get, tombstone_file,
};
use s3drive_core::Etag;
use s3drive_manifest::{FileRef, HEAD_FORMAT_VERSION, HeadRecord};
use tokio_util::sync::CancellationToken;

use super::{
    RecoveryOptions, RecoveryReport, TxnRecovery, TxnRecoveryOutcome, ensure_cancel, is_transport,
    kind_of, state_of,
};
use crate::commit::{
    TxnComplete, abort_txn_tx, advance_txn, commit_transaction, mark_txn_commit_in, open_txn_ids,
    txn_chunks, txn_get, txn_state,
};
use crate::control::ChunkControlPlane;
use crate::errors::{ControlError, TxnError};
use crate::publish::refs_from_manifest;
use crate::records::{TxnKind, TxnState};

/// Settle every open transaction row (oldest first, capped by the options).
pub(super) async fn recover_transactions(
    catalog: &mut PoolCatalog,
    plane: &ChunkControlPlane,
    opts: &RecoveryOptions,
    report: &mut RecoveryReport,
    cancel: &CancellationToken,
) -> Result<(), TxnError> {
    let ids = catalog.read_with(|conn| open_txn_ids(conn, opts.max_txns))?;
    for id in ids {
        ensure_cancel(cancel)?;
        let row = match catalog.read_with(|conn| txn_get(conn, &id)) {
            Ok(Some(row)) => row,
            Ok(None) => continue,
            Err(error) => {
                report.note_txn(TxnRecovery {
                    txn_id: id,
                    kind: None,
                    state: TxnState::Prepare,
                    outcome: TxnRecoveryOutcome::Flagged,
                    note: format!("unreadable transaction row: {error}"),
                });
                continue;
            }
        };
        if row.state.is_terminal() {
            continue;
        }
        let (outcome, note, changes) = decide_txn(catalog, plane, opts, &row, cancel).await?;
        report.changes = report.changes.saturating_add(changes);
        report.note_txn(TxnRecovery {
            txn_id: row.id.clone(),
            kind: Some(kind_of(row.kind)),
            state: state_of(row.state),
            outcome,
            note,
        });
    }
    Ok(())
}

async fn decide_txn(
    catalog: &mut PoolCatalog,
    plane: &ChunkControlPlane,
    opts: &RecoveryOptions,
    row: &ChunkTxnRow,
    cancel: &CancellationToken,
) -> Result<(TxnRecoveryOutcome, String, u32), TxnError> {
    let state = state_of(row.state);
    match state {
        TxnState::Prepare | TxnState::Generate | TxnState::Upload | TxnState::Verify => {
            if kind_of(row.kind) == TxnKind::Multipart && upload_is_open(catalog, row)? {
                return Ok((
                    TxnRecoveryOutcome::LeftForFs,
                    "multipart upload is still open; left for fs recovery".to_owned(),
                    0,
                ));
            }
            let changes = rollback_local(catalog, opts, row)?;
            Ok((
                TxnRecoveryOutcome::RolledBack,
                format!("rolled back from {}", state.as_str()),
                changes,
            ))
        }
        TxnState::Commit => {
            if kind_of(row.kind) == TxnKind::Delete {
                recover_delete_commit(catalog, plane, opts, row, cancel).await
            } else {
                recover_commit(catalog, plane, opts, row, cancel).await
            }
        }
        TxnState::Complete | TxnState::Aborted => Ok((
            TxnRecoveryOutcome::Flagged,
            "terminal row seen by the open scan".to_owned(),
            0,
        )),
    }
}

fn upload_is_open(catalog: &PoolCatalog, row: &ChunkTxnRow) -> Result<bool, TxnError> {
    let Some(upload_id) = row.upload_id.as_deref() else {
        return Ok(false);
    };
    let upload: Option<s3drive_catalog::pool::model::ChunkUploadRow> =
        catalog.read_with(|conn| upload_get(conn, upload_id))?;
    Ok(upload.is_some_and(|upload| upload.state == UploadState::Open))
}

/// Roll one open transaction back locally: `aborted`, reservations released,
/// ready=0 chunks with no pieces and no references removed.
fn rollback_local(
    catalog: &mut PoolCatalog,
    opts: &RecoveryOptions,
    row: &ChunkTxnRow,
) -> Result<u32, TxnError> {
    let now = opts.now_ms;
    catalog.write_immediate(|tx| -> Result<u32, TxnError> {
        let mut changes = 0;
        if abort_txn_tx(tx, &row.id, now)? {
            changes += 1;
        }
        let chunks = txn_chunks(tx, &row.id)?;
        for chunk in &chunks {
            release_for_chunk(tx, &chunk.chunk_id)?;
        }
        for chunk in &chunks {
            if cleanup_unready_chunk(tx, &chunk.chunk_id)? {
                changes += 1;
            }
        }
        Ok(changes)
    })
}

/// Remove one unready chunk row that has no pieces and is not referenced; any
/// other shape is left for GC.
fn cleanup_unready_chunk(
    tx: &Transaction<'_>,
    chunk_id: &s3drive_catalog::pool::ChunkId,
) -> Result<bool, TxnError> {
    let Some(chunk) = s3drive_catalog::pool::chunk_get(tx, chunk_id)? else {
        return Ok(false);
    };
    if chunk.ready {
        return Ok(false);
    }
    if !s3drive_catalog::pool::pieces_of_chunk(tx, chunk_id)?.is_empty() {
        return Ok(false);
    }
    Ok(matches!(
        delete_swept_chunk(tx, chunk_id)?,
        SweptChunk::Deleted
    ))
}

async fn recover_commit(
    catalog: &mut PoolCatalog,
    plane: &ChunkControlPlane,
    opts: &RecoveryOptions,
    row: &ChunkTxnRow,
    cancel: &CancellationToken,
) -> Result<(TxnRecoveryOutcome, String, u32), TxnError> {
    let file_ref = parse_file_ref(row)?;
    ensure_cancel(cancel)?;
    let head = match plane.read_head(&file_ref, cancel.clone()).await {
        Ok(head) => head,
        Err(error) if is_transport(&error) => {
            if cancel.is_cancelled() {
                return Err(ControlError::Cancelled.into());
            }
            return Ok((
                TxnRecoveryOutcome::LeftPending,
                format!("head unreachable: {error}"),
                0,
            ));
        }
        Err(error) => return Err(error.into()),
    };
    let Some((head, etag)) = head else {
        let changes = rollback_local(catalog, opts, row)?;
        return Ok((
            TxnRecoveryOutcome::RolledBack,
            "head is absent; rolled back".to_owned(),
            changes,
        ));
    };

    let sha_matches = match row.manifest_sha256.as_deref() {
        Some(sha) => sha == head.manifest_sha256,
        None => row.manifest_key.as_deref() == Some(head.manifest_key.as_str()),
    };
    let ours = head.generation == row.new_generation && !head.deleted && sha_matches;
    if ours {
        return roll_forward(catalog, plane, opts, row, &head, &etag, cancel).await;
    }

    if head.generation >= row.new_generation {
        let changes = abort_conflict(catalog, opts, row)?;
        return Ok((
            TxnRecoveryOutcome::ConflictLost,
            format!(
                "head names generation {} ({} or different manifest); local transaction aborted",
                head.generation,
                if head.deleted { "deleted" } else { "foreign" }
            ),
            changes,
        ));
    }

    let changes = rollback_local(catalog, opts, row)?;
    Ok((
        TxnRecoveryOutcome::RolledBack,
        format!("head still at generation {}; rolled back", head.generation),
        changes,
    ))
}

async fn roll_forward(
    catalog: &mut PoolCatalog,
    plane: &ChunkControlPlane,
    opts: &RecoveryOptions,
    row: &ChunkTxnRow,
    head: &HeadRecord,
    etag: &Etag,
    cancel: &CancellationToken,
) -> Result<(TxnRecoveryOutcome, String, u32), TxnError> {
    let file_ref = parse_file_ref(row)?;
    ensure_cancel(cancel)?;
    let manifest = match plane
        .get_manifest(
            &file_ref,
            row.new_generation,
            &head.manifest_sha256,
            cancel.clone(),
        )
        .await
    {
        Ok(manifest) => manifest,
        Err(error) if is_transport(&error) => {
            if cancel.is_cancelled() {
                return Err(ControlError::Cancelled.into());
            }
            return Ok((
                TxnRecoveryOutcome::LeftPending,
                format!("manifest unreachable: {error}"),
                0,
            ));
        }
        Err(error) => return Err(error.into()),
    };
    let manifest_key = row
        .manifest_key
        .clone()
        .unwrap_or_else(|| plane.manifest_key(&file_ref, row.new_generation));
    let refs = refs_from_manifest(&manifest)?;
    let mut changes = 0;

    // the row left at verify (a crash before the commit-state short write)
    // still has to pass through commit before complete
    if state_of(row.state) == TxnState::Verify {
        mark_txn_commit_in(
            catalog,
            &row.id,
            &manifest_key,
            &head.manifest_sha256,
            manifest.size,
            opts.now_ms,
        )?;
        changes += 1;
    }

    let commit = GenerationCommit {
        file_key: row.file_key.clone(),
        file_ref: CatalogFileRef::parse(row.file_ref.as_str())?,
        base_generation: row.base_generation,
        manifest_key,
        manifest_sha256: head.manifest_sha256.clone(),
        size: manifest.size,
        chunk_size: manifest.chunk_size,
        head_etag: Some(etag.as_str().to_owned()),
        refs,
        now_ms: opts.now_ms,
    };
    let complete = TxnComplete {
        txn_id: &row.id,
        control_etag: Some(etag.as_str()),
        now_ms: opts.now_ms,
    };
    let outcome = commit_transaction(catalog, commit, &complete)?;
    if !outcome.replayed {
        changes += 1;
    }
    Ok((
        TxnRecoveryOutcome::RolledForward,
        format!(
            "head names generation {}; local commit {}",
            row.new_generation,
            if outcome.replayed {
                "already applied"
            } else {
                "applied"
            }
        ),
        changes.max(1),
    ))
}

/// Abort a lost-conflict transaction locally (a foreign head holds the slot).
fn abort_conflict(
    catalog: &mut PoolCatalog,
    opts: &RecoveryOptions,
    row: &ChunkTxnRow,
) -> Result<u32, TxnError> {
    let now = opts.now_ms;
    catalog.write_immediate(|tx| -> Result<u32, TxnError> {
        let mut changes = 0;
        if abort_txn_tx(tx, &row.id, now)? {
            changes += 1;
        }
        for chunk in txn_chunks(tx, &row.id)? {
            release_for_chunk(tx, &chunk.chunk_id)?;
        }
        Ok(changes)
    })
}

/// A delete transaction whose local tombstone is written but the delete head
/// may not be: re-publish the deleted head under `If-Match`, or apply the local
/// tombstone when the head already names it.
async fn recover_delete_commit(
    catalog: &mut PoolCatalog,
    plane: &ChunkControlPlane,
    opts: &RecoveryOptions,
    row: &ChunkTxnRow,
    cancel: &CancellationToken,
) -> Result<(TxnRecoveryOutcome, String, u32), TxnError> {
    let file_ref = parse_file_ref(row)?;
    let file = catalog.read_with(|conn| file_get(conn, &row.file_key))?;
    let Some(file) = file else {
        let changes = rollback_local(catalog, opts, row)?;
        return Ok((
            TxnRecoveryOutcome::RolledBack,
            "delete transaction has no file row; rolled back".to_owned(),
            changes,
        ));
    };
    let locally_deleted = file.state == FileState::Deleted && file.generation == row.new_generation;

    ensure_cancel(cancel)?;
    let head = match plane.read_head(&file_ref, cancel.clone()).await {
        Ok(head) => head,
        Err(error) if is_transport(&error) => {
            if cancel.is_cancelled() {
                return Err(ControlError::Cancelled.into());
            }
            return Ok((
                TxnRecoveryOutcome::LeftPending,
                format!("head unreachable: {error}"),
                0,
            ));
        }
        Err(error) => return Err(error.into()),
    };

    let head_is_our_delete = |head: &HeadRecord| {
        head.generation == row.new_generation
            && head.deleted
            && file.manifest_sha256.as_deref() == Some(head.manifest_sha256.as_str())
    };

    if !locally_deleted {
        // the head got out first: if it is our delete, apply the tombstone now
        if let Some((head, etag)) = &head
            && head_is_our_delete(head)
        {
            let tombstone = FileTombstone {
                file_key: row.file_key.clone(),
                base_generation: row.base_generation,
                head_etag: Some(etag.as_str().to_owned()),
                now_ms: opts.now_ms,
            };
            let now = opts.now_ms;
            let changed = catalog.write_immediate(|tx| -> Result<bool, TxnError> {
                tombstone_file(tx, tombstone)?;
                complete_txn(tx, &row.id, now)
            })?;
            return Ok((
                TxnRecoveryOutcome::RolledForward,
                "delete head was published; local tombstone applied".to_owned(),
                u32::from(changed),
            ));
        }
        let changes = rollback_local(catalog, opts, row)?;
        return Ok((
            TxnRecoveryOutcome::RolledBack,
            "delete was not applied locally; rolled back".to_owned(),
            changes,
        ));
    }

    // local tombstone is there: head either already our delete or still at base
    let prev = match &head {
        Some((head, etag)) if head_is_our_delete(head) => {
            let now = opts.now_ms;
            let changed = catalog.write_immediate(|tx| complete_txn(tx, &row.id, now))?;
            return Ok((
                TxnRecoveryOutcome::RolledForward,
                "delete head already published; transaction completed".to_owned(),
                u32::from(changed),
            ));
        }
        Some((head, _)) if head.generation > row.new_generation => {
            let changes = abort_conflict(catalog, opts, row)?;
            return Ok((
                TxnRecoveryOutcome::ConflictLost,
                format!(
                    "head moved past generation {}; conflict lost",
                    head.generation
                ),
                changes,
            ));
        }
        Some((head, etag)) if head.generation == row.new_generation => {
            let changes = abort_conflict(catalog, opts, row)?;
            return Ok((
                TxnRecoveryOutcome::ConflictLost,
                "head at the new generation is a different delete; conflict lost".to_owned(),
                changes,
            ));
        }
        Some((_, etag)) => Some(etag.clone()),
        None => None,
    };

    let (manifest_key, manifest_sha256) =
        match catalog.read_with(|conn| generation_get(conn, &row.file_key, row.base_generation))? {
            Some(generation) => (
                generation.manifest_key,
                file.manifest_sha256
                    .clone()
                    .unwrap_or(generation.manifest_sha256),
            ),
            None => (
                String::new(),
                file.manifest_sha256.clone().unwrap_or_default(),
            ),
        };
    let record = HeadRecord {
        format: HEAD_FORMAT_VERSION,
        epoch: plane.epoch().to_owned(),
        file_ref,
        generation: row.new_generation,
        manifest_key,
        manifest_sha256,
        size: file.size,
        chunk_size: file.chunk_size,
        deleted: true,
        committed_at_ms: opts.now_i64()?,
    };
    ensure_cancel(cancel)?;
    let published = plane
        .publish_head(&record, prev.as_ref(), cancel.clone())
        .await;
    if let Err(error) = published {
        if is_transport(&error) {
            if cancel.is_cancelled() {
                return Err(ControlError::Cancelled.into());
            }
            return Ok((
                TxnRecoveryOutcome::LeftPending,
                format!("delete head unreachable: {error}"),
                0,
            ));
        }
        if matches!(error, ControlError::PreconditionFailed { .. }) {
            let seen = plane.read_head(&record.file_ref, cancel.clone()).await;
            match seen {
                Ok(Some((head, _))) if head_is_our_delete(&head) => {}
                Ok(_) => {
                    let changes = abort_conflict(catalog, opts, row)?;
                    return Ok((
                        TxnRecoveryOutcome::ConflictLost,
                        "delete head lost the race to another writer".to_owned(),
                        changes,
                    ));
                }
                Err(error) if is_transport(&error) => {
                    return Ok((
                        TxnRecoveryOutcome::LeftPending,
                        format!("head re-read unreachable: {error}"),
                        0,
                    ));
                }
                Err(error) => return Err(error.into()),
            }
        } else {
            return Err(error.into());
        }
    }
    let now = opts.now_ms;
    let changed = catalog.write_immediate(|tx| complete_txn(tx, &row.id, now))?;
    Ok((
        TxnRecoveryOutcome::RolledForward,
        "delete head re-published under If-Match; transaction completed".to_owned(),
        u32::from(changed),
    ))
}

/// Move a `commit` row to `complete`; `false` when it was already terminal.
fn complete_txn(tx: &Transaction<'_>, txn_id: &str, now_ms: u64) -> Result<bool, TxnError> {
    let Some(state) = txn_state(tx, txn_id)? else {
        return Ok(false);
    };
    if state.is_terminal() {
        return Ok(false);
    }
    advance_txn(tx, txn_id, TxnState::Complete, now_ms)?;
    Ok(true)
}

fn parse_file_ref(row: &ChunkTxnRow) -> Result<FileRef, TxnError> {
    FileRef::parse(row.file_ref.as_str()).map_err(|error| TxnError::InvalidRequest {
        reason: format!("transaction {} file_ref is unusable: {error}", row.id),
    })
}
