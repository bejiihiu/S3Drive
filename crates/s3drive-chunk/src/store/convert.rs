//! One place that turns the crate's refusal vocabulary into the seam's
//! [`StorageError`], so every `ObjectStore` method maps conflicts, integrity
//! and availability the same way the filesystem layer above expects.

use s3drive_catalog::pool::FilesError;
use s3drive_storage::StorageError;
use s3drive_transaction::{ControlError, TxnError};

use crate::errors::ChunkError;

/// Map a chunk refusal onto the storage seam.
pub(crate) fn storage_error(error: ChunkError) -> StorageError {
    match error {
        ChunkError::Storage(error) => error,
        ChunkError::Cancelled => StorageError::Cancelled,
        ChunkError::Integrity {
            expected, actual, ..
        } => StorageError::ChecksumMismatch { expected, actual },
        ChunkError::Unavailable { reason, .. } => StorageError::Unavailable {
            member: "(pool)".to_owned(),
            reason,
        },
        ChunkError::Unrecoverable {
            chunk,
            available,
            needed,
        } => StorageError::Unavailable {
            member: "(pool)".to_owned(),
            reason: format!(
                "chunk {chunk} is unrecoverable: {available} piece(s) available, {needed} needed"
            ),
        },
        ChunkError::Conflict { .. } => StorageError::PreconditionFailed,
        ChunkError::InvalidPolicy(message)
        | ChunkError::Chunking(message)
        | ChunkError::Config(message)
        | ChunkError::InvalidRequest(message)
        | ChunkError::Unsupported(message) => StorageError::InvalidRequest(message),
        ChunkError::InvalidRange { .. } => StorageError::InvalidRequest(error.to_string()),
        ChunkError::TooLarge { .. } | ChunkError::Limit { .. } => {
            StorageError::InvalidRequest(error.to_string())
        }
        ChunkError::Txn(error) => txn_storage(error),
        ChunkError::Control(error) => control_storage(error),
        ChunkError::Files(error) => files_storage(error),
        other => StorageError::provider(Some("chunk".to_owned()), other.to_string()),
    }
}

/// Map a transaction refusal; conflicts are the caller's precondition failure,
/// cancellation stays cancellation, transport storage errors stay as they are.
///
/// `ActiveTxnExists` is another writer holding the one active slot for the
/// same `(file_key, new_generation)`: a concurrent write from the same base
/// generation, so on the storage seam it is the same precondition failure as
/// `Conflict`/`PreconditionFailed`, not an opaque catalog provider error.
fn txn_storage(error: TxnError) -> StorageError {
    match error {
        TxnError::Conflict { .. }
        | TxnError::PreconditionFailed { .. }
        | TxnError::Aborted { .. }
        | TxnError::ActiveTxnExists { .. } => StorageError::PreconditionFailed,
        TxnError::Storage(error) => error,
        TxnError::Control(error) => control_storage(error),
        TxnError::Files(error) => files_storage(error),
        other => StorageError::provider(Some("catalog".to_owned()), other.to_string()),
    }
}

fn control_storage(error: ControlError) -> StorageError {
    match error {
        ControlError::Storage(error) => error,
        ControlError::Cancelled => StorageError::Cancelled,
        ControlError::PreconditionFailed { .. } => StorageError::PreconditionFailed,
        other => StorageError::provider(Some("control".to_owned()), other.to_string()),
    }
}

fn files_storage(error: FilesError) -> StorageError {
    match error {
        FilesError::VersionConflict { .. } => StorageError::PreconditionFailed,
        other => StorageError::provider(Some("catalog".to_owned()), other.to_string()),
    }
}

/// Map a control-plane error on its own.
pub(crate) fn control(error: ControlError) -> StorageError {
    control_storage(error)
}

/// Map a catalog error on its own.
pub(crate) fn catalog(error: s3drive_catalog::pool::CatalogError) -> StorageError {
    storage_error(ChunkError::Catalog(error))
}

/// Map a manifest refusal on its own.
pub(crate) fn manifest(error: s3drive_manifest::ManifestError) -> StorageError {
    storage_error(ChunkError::Manifest(error))
}

/// The host clock, read once per operation (same convention as the federation
/// write path: the seam carries no time, the store holds no clock).
pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

/// A millisecond stamp as the control records' `i64`; a clock past `i64::MAX`
/// saturates rather than failing a write over a timestamp.
pub(crate) fn now_i64(ms: u64) -> i64 {
    i64::try_from(ms).unwrap_or(i64::MAX)
}

/// A catalog time as a host `SystemTime`, `None` when the clock cannot
/// represent it.
pub(crate) fn system_time(ms: u64) -> Option<std::time::SystemTime> {
    std::time::SystemTime::UNIX_EPOCH.checked_add(std::time::Duration::from_millis(ms))
}
