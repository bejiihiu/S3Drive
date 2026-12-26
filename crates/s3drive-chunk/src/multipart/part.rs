//! `upload_part`: receive one part into the spool and fold the contiguous
//! prefix into chunks (design §5.3.4).
//!
//! Parts may arrive in any order. Each part is hashed (SHA-256, verified
//! against the request checksum when one is sent), written atomically under
//! `<spool>/<sanitized upload id>/<part:05>.part`, and recorded in
//! `chunk_upload_parts` with the deterministic synthetic etag the fs resume
//! compares (`p-<hex16>`). A part already folded into the stream answers
//! idempotently with its recorded etag/checksum (a resume may re-send it); a
//! pending part number may be replaced (Amazon overwrites a re-sent part).
//!
//! After the part row is recorded the contiguous prefix is finalized: every
//! complete chunk is planned, written through the piece writer and recorded in
//! `chunk_upload_chunks` + `chunk_txn_chunks`. A failed finalize keeps the
//! upload open with the part in place (the repo rule: a part failure keeps the
//! upload; complete failure aborts it).

use s3drive_catalog::pool::uploads::{NewUploadPart, part_get, part_upsert, synthetic_part_etag};
use s3drive_catalog::pool::{Checksum as CatalogChecksum, MAX_UPLOAD_PARTS};
use s3drive_core::{Checksum, ChecksumAlgorithm};
use s3drive_storage::{StorageError, UploadPartOutcome, UploadPartRequest, ensure_not_cancelled};
use sha2::{Digest as _, Sha256};
use tokio_util::sync::CancellationToken;

use crate::errors::ChunkError;
use crate::store::convert;

use super::super::ChunkStore;
use super::finalize::finalize_prefix;
use super::{
    MAX_PART_BYTES, catalog_error, lock_multipart, part_etag, require_upload, upload_error,
    validate_upload_id,
};

/// Receive one part of an open upload.
pub(crate) async fn upload_part(
    store: &ChunkStore,
    request: UploadPartRequest,
    cancel: CancellationToken,
) -> Result<UploadPartOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    let upload_id = request.upload_id.as_str().to_owned();
    validate_upload_id(&upload_id)?;
    let part_number = request.part_number.get();
    if part_number == 0 || part_number > MAX_UPLOAD_PARTS {
        return Err(StorageError::InvalidRequest(format!(
            "part number {part_number} is outside 1..={MAX_UPLOAD_PARTS}"
        )));
    }
    let data = request.data;
    if data.is_empty() {
        return Err(StorageError::InvalidRequest(format!(
            "part {part_number} is empty; parts are 1..={MAX_PART_BYTES} bytes"
        )));
    }
    if data.len() as u64 > MAX_PART_BYTES {
        return Err(StorageError::InvalidRequest(format!(
            "part {part_number} is {} bytes, the store accepts at most {MAX_PART_BYTES}",
            data.len()
        )));
    }
    let digest: [u8; 32] = Sha256::digest(&data).into();
    let computed = Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest)
        .map_err(|error| StorageError::InvalidRequest(error.to_string()))?;
    if let Some(expected) = &request.checksum {
        if expected.clone().algorithm() != ChecksumAlgorithm::Sha256 {
            return Err(StorageError::InvalidRequest(format!(
                "the chunk store only supports SHA-256 part checksums, not {}",
                expected.clone().algorithm()
            )));
        }
        if expected != &computed {
            return Err(StorageError::ChecksumMismatch {
                expected: expected.to_string(),
                actual: computed.to_string(),
            });
        }
    }

    let _guard = lock_multipart(store, &cancel).await?;
    let key = request.key;
    let row = require_upload(store, &upload_id, &key)?;
    if row.state != s3drive_catalog::pool::UploadState::Open {
        return Err(StorageError::NoSuchUpload(upload_id));
    }
    let state = store
        .spool
        .reconcile(&upload_id, row.chunks_finalized, row.chunk_size)
        .map_err(convert::storage_error)?;
    if part_number <= state.absorbed_parts {
        // already folded into the stream: answer with the recorded facts and
        // touch nothing (a resume re-sending an old part is a no-op)
        let existing = store
            .catalog_read(|conn| part_get(conn, &upload_id, part_number))
            .map_err(catalog_error)?;
        let Some(existing) = existing else {
            return Err(StorageError::provider(
                Some("chunk".to_owned()),
                format!("part {part_number} was consumed by the upload but has no part row"),
            ));
        };
        let checksum = existing
            .checksum
            .to_core()
            .map_err(|error| StorageError::InvalidRequest(error.to_string()))?;
        return Ok(UploadPartOutcome {
            etag: part_etag(&existing.etag)?,
            checksum: Some(checksum),
        });
    }

    let now_ms = convert::now_ms();
    store
        .spool
        .write_part(&upload_id, part_number, &data)
        .map_err(convert::storage_error)?;
    let catalog_checksum = CatalogChecksum::from_core(&computed);
    let etag_text = synthetic_part_etag(&catalog_checksum);
    let size = data.len() as u64;
    let upload_for_tx = upload_id.clone();
    let etag_for_tx = etag_text.clone();
    let checksum_for_tx = catalog_checksum.clone();
    let recorded = store.catalog_write(|tx| -> Result<(), ChunkError> {
        part_upsert(
            tx,
            NewUploadPart {
                upload_id: &upload_for_tx,
                part_number,
                etag: etag_for_tx,
                size,
                checksum: checksum_for_tx,
            },
            now_ms,
        )
        .map_err(|error| ChunkError::Storage(upload_error(error)))?;
        Ok(())
    });
    if let Err(error) = recorded {
        let _ = store.spool.remove_part(&upload_id, part_number);
        return Err(convert::storage_error(error));
    }

    finalize_prefix(store, &row, &cancel).await?;
    Ok(UploadPartOutcome {
        etag: part_etag(&etag_text)?,
        checksum: Some(computed),
    })
}
