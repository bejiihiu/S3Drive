//! Multipart on the seam: the six `ObjectStore` lifecycle methods backed by
//! the chunk engine (design §5.3.4, §5.14).
//!
//! An upload is a `chunk_uploads` row (`upload_id = "chk1:<uuid v7>"`) plus a
//! `chunk_transactions` row of kind `multipart`, opened together at
//! `create_multipart`. Parts arrive in any order and land in the local spool
//! (`00001.part`); the contiguous prefix is folded into a tail file and every
//! complete chunk goes through the same piece writer as a whole-object put
//! (catalog row, pieces, verify, ready). Chunks are recorded in
//! `chunk_upload_chunks` and pinned through `chunk_txn_chunks` so GC sees what
//! an open upload already wrote.
//!
//! The write condition lives only on `complete_multipart` (the seam's design:
//! `create_multipart` has no condition): complete re-checks the condition
//! against the current file revision, validates the base generation and the
//! control head, finalizes the last short chunk, builds the manifest and runs
//! the T20 publish protocol. A refused complete forgets the upload and its
//! spool, leaves already-written chunks to GC and returns a typed refusal; a
//! complete that already succeeded answers idempotently with the committed
//! revision.
//!
//! Listings come from the catalog: `list_parts` pages `chunk_upload_parts`,
//! `list_uploads` pages open `chunk_uploads` with the RFC 3339 `initiated`
//! string, delimiter grouping and key/upload markers done here.
//!
//! The spool is a local directory derived from the upload id only (closed
//! parser, no colon, reparse-safe through `s3drive_utils::safe_fs`). Stale
//! uploads are swept by [`ChunkStore::sweep_stale_uploads`] (also called from
//! [`ChunkStore::recover`]): an upload untouched since `stale_before_ms` (or
//! stamped in the future) is aborted, its rows and spool removed.

mod abort;
mod complete;
mod create;
mod finalize;
mod listing;
mod part;
mod stale;

pub use stale::StaleUploadSweep;

pub(crate) use abort::abort_multipart;
pub(crate) use complete::complete_multipart;
pub(crate) use create::create_multipart;
pub(crate) use listing::{list_parts, list_uploads};
pub(crate) use part::upload_part;

use s3drive_catalog::pool::uploads::{UploadError, upload_get};
use s3drive_catalog::pool::{
    ChunkUploadRow, FederationError, Protection as CatalogProtection, validate_file_key,
};
use s3drive_core::{Etag, ObjectKey};
use s3drive_manifest::Protection;
use s3drive_storage::StorageError;
use tokio_util::sync::CancellationToken;

use super::ChunkStore;
use super::store::convert;

/// Largest part the store accepts: the S3 ceiling of 5 GiB. The fs layer cuts
/// at its own configurable `part_size` (128 MiB by default) and never reaches
/// this, but a hostile caller must not be able to ask for an unbounded spool
/// file.
pub(crate) const MAX_PART_BYTES: u64 = 5 * 1024 * 1024 * 1024;

/// Manifest protection for a catalog upload row's protection.
pub(crate) fn manifest_protection(protection: CatalogProtection) -> Protection {
    match protection {
        CatalogProtection::Single => Protection::Single,
        CatalogProtection::Mirror2 => Protection::Mirror2,
        CatalogProtection::Ec42 => Protection::Ec42,
    }
}

/// Catalog role of a manifest protection.
pub(crate) fn catalog_protection(protection: Protection) -> CatalogProtection {
    match protection {
        Protection::Single => CatalogProtection::Single,
        Protection::Mirror2 => CatalogProtection::Mirror2,
        Protection::Ec42 => CatalogProtection::Ec42,
    }
}

/// Refuse an upload id that is not the canonical `chk1:<uuid v7>` spelling.
pub(crate) fn validate_upload_id(upload_id: &str) -> Result<(), StorageError> {
    crate::spool::Spool::dir_name(upload_id)
        .map(|_| ())
        .map_err(convert::storage_error)
}

/// Map a catalog upload refusal onto the seam's own error vocabulary.
pub(crate) fn upload_error(error: UploadError) -> StorageError {
    match error {
        UploadError::Catalog(inner) => catalog_error(inner),
        UploadError::UnknownUpload { upload_id } | UploadError::UploadNotOpen { upload_id, .. } => {
            StorageError::NoSuchUpload(upload_id)
        }
        other => StorageError::InvalidRequest(other.to_string()),
    }
}

/// Map a catalog refusal: bad keys/checksums are the caller's request, the
/// rest keeps the store's usual catalog mapping.
pub(crate) fn catalog_error(error: FederationError) -> StorageError {
    match &error {
        FederationError::InvalidKey { .. } | FederationError::InvalidChecksum { .. } => {
            StorageError::InvalidRequest(error.to_string())
        }
        _ => convert::catalog(error),
    }
}

/// Check the logical key against the catalog's closed key rules up front.
pub(crate) fn check_file_key(file_key: &str) -> Result<(), StorageError> {
    validate_file_key(file_key).map_err(catalog_error)
}

/// Read one upload row, `None` when the catalog does not hold it.
pub(crate) fn load_upload(
    store: &ChunkStore,
    upload_id: &str,
) -> Result<Option<ChunkUploadRow>, StorageError> {
    store
        .catalog_read(|conn| upload_get(conn, upload_id))
        .map_err(catalog_error)
}

/// The upload row for `key`, refusing unknown ids and another key's upload.
pub(crate) fn require_upload(
    store: &ChunkStore,
    upload_id: &str,
    key: &ObjectKey,
) -> Result<ChunkUploadRow, StorageError> {
    validate_upload_id(upload_id)?;
    let row = load_upload(store, upload_id)?
        .ok_or_else(|| StorageError::NoSuchUpload(upload_id.to_owned()))?;
    if row.file_key != key.as_str() {
        return Err(StorageError::InvalidRequest(format!(
            "upload {upload_id} belongs to another key"
        )));
    }
    Ok(row)
}

/// The multipart transaction id that belongs to an upload, when the catalog
/// holds one.
pub(crate) fn txn_for_upload(
    store: &ChunkStore,
    upload_id: &str,
) -> Result<Option<String>, StorageError> {
    use rusqlite::OptionalExtension;
    store
        .catalog_read(|conn| -> Result<Option<String>, FederationError> {
            let mut statement = conn.prepare(
                "SELECT id FROM chunk_transactions
                  WHERE upload_id = ?1 AND kind = 'multipart'
                  ORDER BY created_at_ms DESC, id DESC LIMIT 1",
            )?;
            let id = statement
                .query_row(rusqlite::params![upload_id], |row| row.get::<_, String>(0))
                .optional()?;
            Ok(id)
        })
        .map_err(catalog_error)
}

/// Acquire the store's multipart critical section, honouring cancellation
/// while waiting for another upload's finalize/complete/abort to finish.
pub(crate) async fn lock_multipart<'a>(
    store: &'a ChunkStore,
    cancel: &CancellationToken,
) -> Result<tokio::sync::MutexGuard<'a, ()>, StorageError> {
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled);
    }
    tokio::select! {
        guard = store.multipart_lock.lock() => Ok(guard),
        _ = cancel.cancelled() => Err(StorageError::Cancelled),
    }
}

/// The synthetic part etag as the seam's `Etag` (stored bare, compared without
/// quotes by the fs resume).
pub(crate) fn part_etag(raw: &str) -> Result<Etag, StorageError> {
    Etag::new(raw.to_owned()).map_err(|error| StorageError::InvalidRequest(error.to_string()))
}
