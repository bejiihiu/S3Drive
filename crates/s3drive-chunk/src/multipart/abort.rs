//! `abort_multipart` and the shared upload-cleanup path used by abort, a
//! refused complete and the stale sweep.
//!
//! Abort is idempotent and tolerant: an unknown, already aborted or already
//! completed upload answers `Ok` (the seam asks for no `NoSuchUpload` dance
//! here; fs consistency treats `NoSuchUpload` as success anyway). An open
//! upload is torn down: chunk reservations released, the multipart transaction
//! aborted locally and on the control plane (best effort), the upload row
//! marked `aborted` and deleted (parts/chunks cascade), and the spool
//! directory removed without following reparse points. Chunks already written
//! stay in `chunks`/`chunk_pieces`; nothing references them now, so GC collects
//! them after its grace period.

use s3drive_catalog::pool::ledger::release_for_chunk;
use s3drive_catalog::pool::uploads::{delete_upload, set_upload_state, upload_chunks, upload_get};
use s3drive_catalog::pool::{ChunkUploadRow, UploadState};
use s3drive_storage::{AbortMultipartRequest, StorageError, ensure_not_cancelled};
use s3drive_transaction::{TxnState, TxnStateTransition, abort_txn_tx};
use tokio_util::sync::CancellationToken;

use crate::errors::ChunkError;
use crate::store::convert;

use super::super::ChunkStore;
use super::{lock_multipart, txn_for_upload, upload_error, validate_upload_id};

/// Abort an in-progress upload. Unknown / finished uploads are a no-op.
pub(crate) async fn abort_multipart(
    store: &ChunkStore,
    request: AbortMultipartRequest,
    cancel: CancellationToken,
) -> Result<(), StorageError> {
    ensure_not_cancelled(&cancel)?;
    let upload_id = request.upload_id.as_str().to_owned();
    validate_upload_id(&upload_id)?;
    let _guard = lock_multipart(store, &cancel).await?;
    let row = super::load_upload(store, &upload_id)?;
    let Some(row) = row else {
        return Ok(());
    };
    if row.file_key != request.key.as_str() {
        return Err(StorageError::InvalidRequest(format!(
            "upload {upload_id} belongs to another key"
        )));
    }
    if row.state != UploadState::Open {
        return Ok(());
    }
    let now_ms = convert::now_ms();
    cleanup_upload(store, &row, now_ms, true, true, &cancel)
        .await
        .map_err(convert::storage_error)
}

/// Tear down one upload's rows and spool.
///
/// `abort_txn` aborts the local `chunk_transactions` row; `abort_control`
/// advances the control-plane transaction record to `aborted` (best effort —
/// a transport failure there is left to recovery). Chunk reservations linked
/// to the upload's finalized chunks are released; the upload row is marked
/// `aborted` (when still open) and deleted, which cascades its parts and
/// finalized-chunk rows. The spool directory removal is best effort: a
/// leftover directory is removed by the next sweep.
pub(crate) async fn cleanup_upload(
    store: &ChunkStore,
    row: &ChunkUploadRow,
    now_ms: u64,
    abort_txn: bool,
    abort_control: bool,
    cancel: &CancellationToken,
) -> Result<(), ChunkError> {
    let upload_id = row.upload_id.clone();
    let txn_id = txn_for_upload(store, &upload_id).map_err(ChunkError::Storage)?;
    let txn_for_tx = txn_id.clone();
    let upload_for_tx = upload_id.clone();
    store.catalog_write(move |tx| -> Result<(), ChunkError> {
        let chunks = upload_chunks(tx, &upload_for_tx)?;
        for chunk in &chunks {
            release_for_chunk(tx, &chunk.chunk_id)?;
        }
        if abort_txn && let Some(id) = txn_for_tx.as_deref() {
            let _ = abort_txn_tx(tx, id, now_ms)?;
        }
        if let Some(current) = upload_get(tx, &upload_for_tx)?
            && current.state == UploadState::Open
        {
            let _ = set_upload_state(tx, &upload_for_tx, UploadState::Aborted, now_ms)
                .map_err(|error| ChunkError::Storage(upload_error(error)))?;
        }
        let _ = delete_upload(tx, &upload_for_tx)?;
        Ok(())
    })?;
    let _ = store.spool.remove_upload_dir(&upload_id);
    if abort_control && let Some(id) = txn_id.as_deref() {
        abort_control_record(store, id, now_ms, cancel).await;
    }
    Ok(())
}

/// Advance the control-plane transaction record to `aborted`, best effort.
async fn abort_control_record(
    store: &ChunkStore,
    txn_id: &str,
    now_ms: u64,
    cancel: &CancellationToken,
) {
    if cancel.is_cancelled() {
        return;
    }
    let Ok(Some((mut record, etag))) = store.plane.read_txn(txn_id, cancel.clone()).await else {
        return;
    };
    if record.state.is_terminal() {
        return;
    }
    if let Ok(next) = record.state.advance(TxnState::Aborted) {
        record.state = next;
        record.updated_at_ms = convert::now_i64(now_ms);
        let _ = store
            .plane
            .write_txn(&record, Some(&etag), cancel.clone())
            .await;
    }
}
