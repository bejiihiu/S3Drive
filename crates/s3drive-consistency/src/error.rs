//! Errors for the consistency layer.
//!
//! metadata and storage failures keep their own types attached, so callers
//! can tell "sqlite said no" from "the bucket said no" without parsing text.
//! local filesystem failures during preservation get the path in the
//! variant: the path is the whole point of a preserve failure.

use std::path::PathBuf;

use s3drive_metadata::MetadataError;
use s3drive_storage::StorageError;

/// Convenience alias for fallible consistency operations.
pub type Result<T> = std::result::Result<T, ConsistencyError>;

/// Everything that can go wrong during recovery, conflict resolution or
/// orphan collection.
#[derive(Debug, thiserror::Error)]
pub enum ConsistencyError {
    /// The metadata store failed.
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    /// The object store failed.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// Preserving the local revision before a conflict decision failed.
    #[error("could not preserve local file {path:?}: {source}")]
    Preserve {
        /// File that could not be copied into the conflict area.
        path: PathBuf,
        /// Underlying io failure.
        #[source]
        source: std::io::Error,
    },
    /// Deleting released staging bytes failed. The journal row is left
    /// non-`cleaned` (or the registry row kept) so the next pass retries
    /// instead of assuming the file is gone.
    #[error("could not remove staging file {path:?}: {source}")]
    Cleanup {
        /// File that could not be deleted.
        path: PathBuf,
        /// Underlying io failure.
        #[source]
        source: std::io::Error,
    },
    /// The conflict area itself could not be created or written.
    #[error("conflict area {path:?} is unusable: {source}")]
    ConflictArea {
        /// Path inside the conflict area that failed.
        path: PathBuf,
        /// Underlying io failure.
        #[source]
        source: std::io::Error,
    },
    /// A stored conflict record cannot be interpreted.
    #[error("conflict record {path:?} is malformed: {reason}")]
    CorruptConflict {
        /// The record file.
        path: PathBuf,
        /// What was wrong with it.
        reason: String,
    },
    /// Recovery found a journal state it has no action for. That is a
    /// programming error (a new state landed without its recovery arm), so
    /// it fails loudly instead of silently leaving the op unfinished.
    #[error("journal operation {id} is in state {state}; recovery has no action for it")]
    UnexpectedState {
        /// The operation id.
        id: uuid::Uuid,
        /// Its state.
        state: s3drive_metadata::JournalState,
    },
    /// The caller's cancellation token fired between steps.
    #[error("consistency operation cancelled")]
    Cancelled,
}
