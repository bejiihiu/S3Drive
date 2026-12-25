//! Typed failures for discovery, the catalog mirror and restoration.

use s3drive_core::CoreError;
use s3drive_metadata::MetadataError;
use s3drive_namespace::MappingError;
use s3drive_storage::StorageError;

/// Convenience alias for the fallible operations here.
pub type Result<T> = std::result::Result<T, CatalogError>;

/// Everything that can go wrong discovering or restoring a namespace.
#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    /// The bucket refused a call (a listing, a catalog write, a read).
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// The pool catalog refused a read (a broken row, a closed connection).
    #[error(transparent)]
    Federation(#[from] crate::federation::FederationError),
    /// The local index refused a write, or sqlite failed.
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    /// A key did not map to a path (native) or a path to a key.
    #[error(transparent)]
    Mapping(#[from] MappingError),
    /// A value the core types refused (a key with control characters, ...).
    #[error(transparent)]
    Core(#[from] CoreError),
    /// A catalog object is not the JSON this build wrote.
    #[error("catalog json error: {0}")]
    Json(#[from] serde_json::Error),
    /// A catalog record is JSON, but not a record this build can use.
    #[error("catalog record {id:?} is unusable: {reason}")]
    BadRecord {
        /// The record's key or id, whichever was readable.
        id: String,
        /// What was wrong with it.
        reason: String,
    },
    /// The catalog exists for managed mounts only: a native tree *is* its
    /// keys, so there is nothing to mirror and nothing to restore.
    #[error(
        "the catalog belongs to managed mounts; this mount maps keys to paths 1:1 and needs no \
         catalog (run `namespace rebuild` instead)"
    )]
    NotManaged,
    /// Restoration writes into an empty index. A non-empty one is somebody's
    /// tree already, and merging two trees is not a restore.
    #[error(
        "the local index already holds {entries} entries; restoration writes into an empty index \
         (unmount, move index.db aside, then restore)"
    )]
    IndexNotEmpty {
        /// How many entries the index holds now, root included.
        entries: usize,
    },
    /// The snapshot and the per-entry records describe different trees.
    #[error("the catalog disagrees with itself: {reason}")]
    Inconsistent {
        /// What did not line up, in plain words.
        reason: String,
    },
    /// The caller cancelled the pass.
    #[error("cancelled")]
    Cancelled,
    /// The engine has no catalog wired in (a native mount, or a build that
    /// did not ask for one).
    #[error("no catalog is wired into this engine")]
    NotWired,
    /// A listing task died instead of returning (a panic in the store).
    #[error("a discovery worker failed: {0}")]
    Worker(String),
    /// A provider answered a page with the continuation token it was given:
    /// following it would list the same page forever.
    #[error("listing {prefix:?} returned the same continuation token twice; the pass stopped")]
    StuckListing {
        /// The key prefix being listed when it happened.
        prefix: String,
    },
}

impl CatalogError {
    /// Was this the caller's own cancellation?
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        matches!(
            self,
            Self::Cancelled | Self::Storage(StorageError::Cancelled)
        )
    }
}
