//! Everything the garbage collector can refuse.
//!
//! The collector sits on top of the catalog, the control plane and the member
//! transports, so its error carries theirs instead of re-spelling them. The two
//! refusals that are its own are a cancelled pass and a set of limits it cannot
//! honour.

use s3drive_catalog::pool::gc::GcError as CandidateError;
use s3drive_catalog::pool::journal::JournalError;
use s3drive_catalog::pool::snapshots::SnapshotError;
use s3drive_catalog::pool::{ChunksError, FederationError, FilesError};
use s3drive_storage::StorageError;
use s3drive_transaction::ControlError;

/// Why a GC pass or sweep stopped.
#[derive(Debug, thiserror::Error)]
pub enum GcError {
    /// The catalog itself refused: sqlite trouble, a broken row, a key it cannot hold.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// A candidate-table statement refused (`mark_candidate`, `due_candidates`, ...).
    #[error(transparent)]
    Candidates(#[from] CandidateError),
    /// A piece statement refused (`piece_delete_confirmed`, the ledger delta).
    #[error(transparent)]
    Chunks(#[from] ChunksError),
    /// A piece-intent statement refused.
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// A file/generation statement refused.
    #[error(transparent)]
    Files(#[from] FilesError),
    /// A snapshot statement refused.
    #[error(transparent)]
    Snapshots(#[from] SnapshotError),
    /// The control plane refused a listing or control-object call.
    #[error(transparent)]
    Control(#[from] ControlError),
    /// A member store refused a control-object call.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// The caller's token fired before the pass finished.
    #[error("garbage collection was cancelled")]
    Cancelled,
    /// A limit the sweep cannot honour (`max_candidates` outside 1..=MAX_GC_BATCH,
    /// `max_pieces` zero).
    #[error("invalid GC limit: {reason}")]
    InvalidLimits {
        /// What was wrong, in one clause.
        reason: String,
    },
}

impl From<rusqlite::Error> for GcError {
    fn from(error: rusqlite::Error) -> Self {
        FederationError::from(error).into()
    }
}
