//! Errors the file engine reports.
//!
//! the point of this type is that a caller (the WinFsp adapter) can tell a
//! *conflict* from a *failure* from a *bug* without string matching: a
//! conflict means "your local bytes are safe, somebody else moved the
//! object", which is a decision the user gets to make, not a retry.

use std::path::PathBuf;

use s3drive_cache::CacheError;
use s3drive_core::CoreError;
use s3drive_metadata::MetadataError;
use s3drive_namespace::{EntryId, IndexError, Revision};
use s3drive_storage::StorageError;

/// Convenience alias for fallible engine operations.
pub type Result<T> = std::result::Result<T, FsError>;

/// Everything that can go wrong driving the engine.
#[derive(Debug, thiserror::Error)]
pub enum FsError {
    /// A namespace rule was violated (validation, collision, wrong state).
    #[error(transparent)]
    Index(#[from] IndexError),
    /// The metadata store failed; the sqlite/index error is preserved.
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    /// The object store failed before the engine could classify it.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// The block cache failed.
    #[error(transparent)]
    Cache(#[from] CacheError),
    /// The conflict area could not be read or written: no copy of the local
    /// bytes exists, so a commit is refused rather than guessed at.
    #[error(transparent)]
    ConflictArea(Box<s3drive_consistency::ConsistencyError>),
    /// A core value type rejected its input.
    #[error(transparent)]
    Core(#[from] CoreError),
    /// A local staging file operation failed without a known path.
    #[error("local io error: {0}")]
    Io(#[from] std::io::Error),
    /// A local staging file operation failed on a known path.
    #[error("local staging error on {path:?}: {source}")]
    Staging {
        /// Staging path the operation touched.
        path: PathBuf,
        /// Underlying io failure.
        #[source]
        source: std::io::Error,
    },
    /// A staging file no longer holds the bytes its registry row claims: it
    /// was truncated from outside (a cleaner, a bad sector). adopting it
    /// would stretch the file back to the recorded size and upload the gap as
    /// zeros, so the file is refused instead and left where it is.
    #[error(
        "staging file {path:?} holds {actual} bytes but the registry says {expected}: \
         the local copy lost bytes and is not used"
    )]
    StagingCorrupt {
        /// Staging path that lost bytes.
        path: PathBuf,
        /// Size the registry recorded after the last sync.
        expected: u64,
        /// Size the file really has now.
        actual: u64,
    },
    /// The engine configuration cannot be used as given.
    #[error("invalid engine configuration: {0}")]
    InvalidConfig(String),
    /// The entry is a directory; the call needs a file.
    #[error("entry {id} is a directory, not a file")]
    NotAFile {
        /// The offending entry id.
        id: EntryId,
    },
    /// The entry is a file; the call needs a directory.
    #[error("entry {id} is a file, not a directory")]
    NotADirectory {
        /// The offending entry id.
        id: EntryId,
    },
    /// The entry is marked for deletion. the handles that already have it keep
    /// working; a new one is refused until the marking is taken back.
    #[error("entry {id} is pending deletion")]
    DeletePending {
        /// The entry that is going away.
        id: EntryId,
    },
    /// The object an entry names is no longer in the bucket. the entry itself
    /// is still in the index (nothing here deletes it), but opening it would
    /// hand the caller an empty file where their data used to be, so the
    /// answer is a typed not-found instead.
    #[error("entry {id} names an object that is no longer in the bucket")]
    NotFound {
        /// The entry whose object vanished.
        id: EntryId,
    },
    /// The handle was already closed.
    #[error("file handle is closed")]
    HandleClosed,
    /// A write was attempted on a read-only handle.
    #[error("entry {id} is not open for writing")]
    NotWritable {
        /// The entry the handle refers to.
        id: EntryId,
    },
    /// `offset + len` does not fit the file offset space.
    #[error("write of {len} bytes at offset {offset} overflows the file offset space")]
    WriteOverflow {
        /// Requested offset.
        offset: u64,
        /// Requested length.
        len: usize,
    },
    /// The remote object moved under a write. local bytes are preserved in
    /// staging and the journal stays open: nothing is overwritten silently.
    /// When the mount has a conflict area, the bytes are also copied there and
    /// `copies` names both files.
    #[error(
        "commit conflict on entry {entry}: the object no longer matches base revision {base:?}; \
         local changes are kept in staging and in the conflict area"
    )]
    Conflict {
        /// The entry being committed.
        entry: EntryId,
        /// The revision the write was based on.
        base: Revision,
        /// The record and the copy, when the mount catalogues conflicts.
        copies: Option<Box<ConflictCopies>>,
    },
    /// The commit needs a conditional write and the provider never confirmed
    /// conditional writes. Opting into unconditional commits is explicit
    /// config, never a silent fallback.
    #[error(
        "{operation} needs conditional writes, but the provider never confirmed them \
         (capabilities.conditional_writes is not Confirmed)"
    )]
    ConditionalWritesUnavailable {
        /// What was being attempted (`commit`, `delete`).
        operation: &'static str,
    },
    /// The commit does not fit one put and the provider never confirmed a
    /// multipart upload. Sending it anyway means the whole file goes out
    /// before the endpoint refuses it, so the shape is refused while nothing
    /// has left the machine.
    #[error(
        "a {size}-byte commit needs a multipart upload, but the provider never confirmed multipart \
         (capabilities.multipart is not Confirmed); without one only commits up to {threshold} bytes \
         can land -- run `s3drive probe --mount <name> --write` to measure and record the profile, \
         or state multipart = \"confirmed\" by hand if you know the endpoint supports it"
    )]
    MultipartUnavailable {
        /// Size of the commit that was refused.
        size: u64,
        /// Largest commit the engine sends as a single put.
        threshold: u64,
    },
    /// The commit would need more parts than a provider numbers. Parts stop at
    /// 10 000, so a file above `part_size * 10000` cannot be assembled at all:
    /// starting the upload anyway sends 10 000 parts (a quarter of a terabyte at
    /// the default cut) before failing on the next number, and the upload that
    /// is kept for a resume fails the same way on every attempt.
    #[error(
        "a {size}-byte commit cut into {part_size}-byte parts needs more than {max} parts, which is \
         the provider's last part number; raise multipart.part_size to at least {needed} bytes or \
         commit a smaller file -- nothing was uploaded"
    )]
    TooManyParts {
        /// Size of the commit that was refused.
        size: u64,
        /// Bytes per part the commit would have been cut into.
        part_size: u64,
        /// The provider's last part number.
        max: u32,
        /// Smallest part size that would fit this file.
        needed: u64,
    },
    /// The operation was cancelled through the engine's token.
    #[error("operation cancelled")]
    Cancelled,
    /// A store call did not answer within the engine's per-call deadline.
    /// the operation is not rolled back: staging and the journal are exactly
    /// where they were, so recovery resumes it once the store is back.
    #[error("store call {operation} did not answer within {limit:?}")]
    Timeout {
        /// What was being sent (`put`, `delete`, `complete_multipart`, ...).
        operation: &'static str,
        /// The deadline that expired.
        limit: std::time::Duration,
    },
    /// Something the engine deliberately does not do yet, said out loud.
    #[error("unsupported: {0}")]
    Unsupported(String),
}

impl FsError {
    /// True for precondition/conditional failures on a write.
    #[must_use]
    pub fn is_conflict(&self) -> bool {
        matches!(self, Self::Conflict { .. })
    }
}

/// Where a catalogued conflict put the two files a person may need to look
/// at: the JSON that says what happened, and the copy of the local bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictCopies {
    /// The JSON record in the conflict area.
    pub record: PathBuf,
    /// The copy of the bytes the user wrote.
    pub preserved: PathBuf,
}

impl From<s3drive_consistency::ConsistencyError> for FsError {
    fn from(error: s3drive_consistency::ConsistencyError) -> Self {
        // boxed: the consistency error carries paths, and FsError is already
        // the widest `Err` of every engine call
        Self::ConflictArea(Box::new(error))
    }
}

/// Attach the staging path to an io failure so the message says which local
/// file broke.
pub(crate) fn staging_io(path: &std::path::Path, source: std::io::Error) -> FsError {
    FsError::Staging {
        path: path.to_path_buf(),
        source,
    }
}

/// Map a storage failure onto the engine's vocabulary, keeping conflicts
/// typed so the caller can offer the user a choice.
pub(crate) fn classify_commit(entry: EntryId, base: Revision, error: StorageError) -> FsError {
    match error {
        StorageError::PreconditionFailed | StorageError::ConditionalConflict => FsError::Conflict {
            entry,
            base,
            copies: None,
        },
        other => FsError::Storage(other),
    }
}
