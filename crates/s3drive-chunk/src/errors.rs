//! Errors of the chunk engine.
//!
//! The pure helpers in this crate (policy, chunking, digests, planning) all
//! return [`ChunkError`], so the piece writer/reader and the transaction code
//! never have to invent a second error vocabulary for the same refusals.
//! Variants the transaction layer owns (`Conflict`, `PieceCollision`,
//! `Cancelled`, `Storage`) are already declared here as the crate's shared
//! vocabulary.

use s3drive_core::CoreError;
use s3drive_erasure::ErasureError;
use s3drive_manifest::{ChunkId, ManifestError};
use s3drive_storage::StorageError;

/// Everything a chunk operation can refuse.
#[derive(Debug, thiserror::Error)]
pub enum ChunkError {
    /// A [`crate::ChunkPolicy`] or one of its values (chunk size profile,
    /// limits, rule paths) is not acceptable.
    #[error("invalid chunk policy: {0}")]
    InvalidPolicy(String),

    /// The chunk geometry or input bytes cannot be split or checked the way
    /// the request asks.
    #[error("chunking refused: {0}")]
    Chunking(String),

    /// Bytes on hand do not match the digest, size or anchor a manifest or
    /// catalog row promised.
    #[error("integrity check failed for {what}: expected {expected}, got {actual}")]
    Integrity {
        /// What was checked (block, chunk, anchor, piece).
        what: String,
        /// What the record promised.
        expected: String,
        /// What the bytes actually produced.
        actual: String,
    },

    /// A size crossed a hard ceiling (chunk size, ...).
    #[error("{what} of {bytes} bytes exceeds the {limit}-byte limit")]
    TooLarge {
        /// What was too big.
        what: &'static str,
        /// The size that was refused.
        bytes: u64,
        /// The ceiling.
        limit: u64,
    },

    /// A bounded count is over its cap.
    #[error("{what} {found} exceeds the limit {limit}")]
    Limit {
        /// What hit the cap.
        what: &'static str,
        /// The cap.
        limit: usize,
        /// The value that was too big.
        found: usize,
    },

    /// A keyed dedup id already names different content (or different size)
    /// in this pool.
    #[error("dedup chunk id {0} already refers to different content")]
    DedupCollision(ChunkId),

    /// A manifest may name each chunk id once; the plan produced a repeated
    /// id (the same content twice under pool dedup, or a corrupt base).
    #[error("chunk id {0} appears more than once in the generation")]
    DuplicateChunk(ChunkId),

    /// Base generation is stale: someone committed underneath this write.
    #[error("generation conflict on {file}: base {base}, current {current}")]
    Conflict {
        /// Logical file key the write was for.
        file: String,
        /// Generation the write was planned against.
        base: u64,
        /// Generation currently committed.
        current: u64,
    },

    /// A piece key already exists on a member with different bytes; immutable
    /// pieces are never overwritten.
    #[error("piece {key} on member {member} already exists with different bytes")]
    PieceCollision {
        /// Member that holds the key.
        member: String,
        /// Physical piece key.
        key: String,
    },

    /// A request or feature this build does not implement.
    #[error("unsupported: {0}")]
    Unsupported(String),

    /// The caller asked to stop.
    #[error("operation cancelled")]
    Cancelled,

    /// Local reader/stream failure while splitting or hashing.
    #[error("local i/o: {0}")]
    Io(#[from] std::io::Error),

    /// A core value type refused the input (checksum wire shape and friends).
    #[error(transparent)]
    Core(#[from] CoreError),

    /// Manifest or head format refusal.
    #[error(transparent)]
    Manifest(#[from] ManifestError),

    /// Erasure-coding refusal.
    #[error(transparent)]
    Erasure(#[from] ErasureError),

    /// Member adapter refusal.
    #[error(transparent)]
    Storage(#[from] StorageError),
}

impl ChunkError {
    /// Whether the failure means "stop", not "the input was bad".
    pub fn is_cancelled(&self) -> bool {
        matches!(
            self,
            Self::Cancelled | Self::Storage(StorageError::Cancelled)
        )
    }
}
