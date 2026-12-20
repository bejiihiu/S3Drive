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
    /// A core value type rejected its input (an object key a journal row
    /// carried, say).
    #[error(transparent)]
    Core(#[from] s3drive_core::CoreError),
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
    /// Walking the staging root or removing a swept file failed for a reason
    /// other than "already gone".
    #[error("could not sweep staging root {path:?}: {source}")]
    Sweep {
        /// Directory or file that failed.
        path: PathBuf,
        /// Underlying io failure.
        #[source]
        source: std::io::Error,
    },
    /// The provider handed back an identifier this crate cannot use. Not
    /// something to guess around: an upload we cannot name is an upload we
    /// cannot abort.
    #[error("provider gave an unusable {what} {value:?}: {reason}")]
    InvalidProviderValue {
        /// Which identifier.
        what: &'static str,
        /// The value, verbatim.
        value: String,
        /// Why it was rejected.
        reason: String,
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
    /// `StagedPolicy::Discard` was asked to settle an operation whose upload
    /// may already be in the bucket. Dropping the local copy then would leave
    /// the index and the bucket disagreeing with nobody to notice, so the
    /// policy is refused instead of applied: run the pass with `Resume` and
    /// let the normal commit path finish it.
    #[error(
        "discard is refused for journal operation {id} in state {state}: the upload may already have landed"
    )]
    DiscardForbidden {
        /// The operation the policy was about to settle.
        id: uuid::Uuid,
        /// Its state.
        state: s3drive_metadata::JournalState,
    },
    /// The caller's cancellation token fired between steps.
    #[error("consistency operation cancelled")]
    Cancelled,
}
