//! `create_multipart`: open a multipart upload for a logical key.
//!
//! No write condition lives here (design §5.14: the condition is evaluated on
//! complete). What the upload pins at creation is the base generation and the
//! base revision etag of the file as it stands now; complete compares both
//! against the file before it publishes anything.
//!
//! The `chunk_uploads` row and the `chunk_transactions` row (kind `multipart`,
//! state `prepare`) are written in one catalog transaction; the control-plane
//! `TxnRecord` is then written `CreateNew`, and the spool directory is created
//! (empty; the state file appears with the first part). A control or spool
//! failure rolls the local rows back so no half-open upload is left behind.

use s3drive_catalog::pool::uploads::{NewUpload, create_upload};
use s3drive_catalog::pool::{ChunkUploadRow, FileRef as CatalogFileRef, file_get};
use s3drive_core::{ChecksumAlgorithm, UploadId};
use s3drive_manifest::FileRef;
use s3drive_storage::{
    CreateMultipartOutcome, CreateMultipartRequest, StorageError, ensure_not_cancelled,
};
use s3drive_transaction::{
    TXN_FORMAT_VERSION, TxnKind, TxnRecord, TxnStart, TxnState, begin_txn, new_txn_id,
};
use tokio_util::sync::CancellationToken;

use crate::errors::ChunkError;
use crate::store::convert;

use super::super::ChunkStore;
use super::super::store::conditions;
use super::{catalog_protection, check_file_key, upload_error, validate_upload_id};

/// Open one multipart upload and return its id (`chk1:<uuid v7>`).
pub(crate) async fn create_multipart(
    store: &ChunkStore,
    request: CreateMultipartRequest,
    cancel: CancellationToken,
) -> Result<CreateMultipartOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    if let Some(algorithm) = request.checksum_algorithm
        && algorithm != ChecksumAlgorithm::Sha256
    {
        return Err(StorageError::InvalidRequest(format!(
            "the chunk store only supports SHA-256 multipart checksums, not {algorithm}"
        )));
    }
    let key = request.key;
    let file_key = key.as_str().to_owned();
    check_file_key(&file_key)?;
    let now_ms = convert::now_ms();
    let file_ref = FileRef::of_key(&file_key);

    // The pinned base: the file as it stands now (the condition stays on complete).
    let row = store.read_file(&file_key).map_err(convert::storage_error)?;
    let base_generation = row.as_ref().map_or(0, |row| row.generation);
    let base_etag = match row.as_ref() {
        Some(file) if !file.is_deleted() => conditions::revision_text(file)
            .map_err(convert::storage_error)?
            .map(|text| format!("\"{text}\"")),
        _ => None,
    };
    let new_generation = base_generation
        .checked_add(1)
        .ok_or_else(|| StorageError::provider(None, "the generation counter is at its ceiling"))?;

    let logical_path = store.paths.as_ref().and_then(|paths| paths.path_of(&key));
    let protection = store.policy.protection_for(logical_path.as_deref());
    let chunk_size = store.policy.chunk_size;

    let new_upload = NewUpload {
        file_key: file_key.clone(),
        file_ref: CatalogFileRef::of_key(&file_key),
        base_generation,
        base_etag,
        chunk_size,
        protection: catalog_protection(protection),
        // the spool directory is derived from the upload id alone; no path is
        // stored in the row
        spool_dir: None,
    };
    let key_for_tx = file_key.clone();
    let (upload_row, txn_id) = store
        .catalog_write(move |tx| -> Result<(ChunkUploadRow, String), ChunkError> {
            let current = file_get(tx, &key_for_tx)?;
            let current_generation = current.as_ref().map_or(0, |row| row.generation);
            if current_generation != base_generation {
                return Err(ChunkError::Storage(StorageError::PreconditionFailed));
            }
            let upload = create_upload(tx, new_upload, now_ms)
                .map_err(|error| ChunkError::Storage(upload_error(error)))?;
            let start = TxnStart::new(
                TxnKind::Multipart,
                key_for_tx.clone(),
                base_generation,
                chunk_size,
                0,
                now_ms,
            )
            .with_id(new_txn_id())
            .multipart(upload.upload_id.clone());
            begin_txn(tx, &start)?;
            Ok((upload, start.id))
        })
        .map_err(convert::storage_error)?;
    validate_upload_id(&upload_row.upload_id)?;

    let control = TxnRecord {
        format: TXN_FORMAT_VERSION,
        id: txn_id.clone(),
        kind: TxnKind::Multipart,
        file_ref: file_ref.clone(),
        file_key: file_key.clone(),
        base_generation,
        new_generation,
        state: TxnState::Prepare,
        manifest_sha256: None,
        size: 0,
        updated_at_ms: convert::now_i64(now_ms),
    };
    let control_etag = match store.plane.write_txn(&control, None, cancel.clone()).await {
        Ok(etag) => etag,
        Err(error) => {
            let _ = rollback_create(store, &upload_row.upload_id, &txn_id, now_ms);
            return Err(convert::control(error));
        }
    };
    if let Err(error) = store.spool.create_upload_dir(&upload_row.upload_id) {
        let _ = rollback_create(store, &upload_row.upload_id, &txn_id, now_ms);
        let mut aborted = control.clone();
        aborted.state = TxnState::Aborted;
        aborted.updated_at_ms = convert::now_i64(now_ms);
        let _ = store
            .plane
            .write_txn(&aborted, Some(&control_etag), cancel.clone())
            .await;
        return Err(convert::storage_error(error));
    }

    let upload_id = UploadId::new(upload_row.upload_id.clone())
        .map_err(|error| StorageError::InvalidRequest(error.to_string()))?;
    Ok(CreateMultipartOutcome { upload_id })
}

/// Delete the catalog rows of a failed create (transaction aborted, upload
/// row gone with its parts/chunks). Best effort: the caller returns the
/// original failure.
fn rollback_create(
    store: &ChunkStore,
    upload_id: &str,
    txn_id: &str,
    now_ms: u64,
) -> Result<(), ChunkError> {
    store.catalog_write(|tx| -> Result<(), ChunkError> {
        let _ = s3drive_transaction::abort_txn_tx(tx, txn_id, now_ms)?;
        let _ = s3drive_catalog::pool::uploads::delete_upload(tx, upload_id)?;
        Ok(())
    })
}
