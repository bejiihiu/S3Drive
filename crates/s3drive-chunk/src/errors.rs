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
    /// A policy or builder knob is not acceptable. Builder refusals (missing
    /// control store, chain key, confirmed conditional writes, wrong schema)
    /// use this variant too.
    #[error("invalid chunk policy: {0}")]
    InvalidPolicy(String),

    /// The store cannot be built from what the caller handed in.
    #[error("chunk store refused: {0}")]
    Config(String),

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

    /// A request this build refuses as malformed (bad upload id, bad part list).
    #[error("invalid request: {0}")]
    InvalidRequest(String),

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

    /// No copy answered with usable bytes: every candidate was unreachable,
    /// refused the request, or came back short/long/broken at the transport
    /// level, and no integrity mismatch was seen (otherwise `Integrity`).
    #[error("no usable copy of {what}: {reason}")]
    Unavailable {
        /// What was being read (chunk, block or range).
        what: String,
        /// Short summary of why the attempts failed.
        reason: String,
    },

    /// Fewer pieces still hold bytes than the read quorum needs: one for a raw
    /// chunk, four shards for ec-4-2. No member coming back can rebuild it.
    #[error("chunk {chunk} is unrecoverable: {available} pieces available, {needed} needed")]
    Unrecoverable {
        /// Chunk id, 64 lowercase hex characters.
        chunk: String,
        /// Pieces that still hold bytes (present, unverified or stale).
        available: u8,
        /// Pieces the read quorum needs.
        needed: u8,
    },

    /// The requested range lies outside the chunk (offset past its size).
    #[error("range offset {offset} length {len} is outside a {size}-byte chunk")]
    InvalidRange {
        /// Requested start offset.
        offset: u64,
        /// Requested length.
        len: u64,
        /// Chunk size in bytes.
        size: u64,
    },

    /// The pool catalog itself refused (sqlite, a corrupt row, a bad key).
    #[error(transparent)]
    Catalog(#[from] s3drive_catalog::pool::FederationError),

    /// A chunk or piece statement refused.
    #[error(transparent)]
    Chunks(#[from] s3drive_catalog::pool::ChunksError),

    /// A file/generation statement refused.
    #[error(transparent)]
    Files(#[from] s3drive_catalog::pool::FilesError),

    /// The piece journal refused.
    #[error(transparent)]
    Journal(#[from] s3drive_catalog::pool::journal::JournalError),

    /// The capacity ledger refused.
    #[error(transparent)]
    Ledger(#[from] s3drive_catalog::pool::ledger::LedgerError),

    /// A GC candidate statement refused.
    #[error(transparent)]
    Gc(#[from] s3drive_catalog::pool::gc::GcError),

    /// The control plane refused.
    #[error(transparent)]
    Control(#[from] s3drive_transaction::ControlError),

    /// The chunk transaction protocol refused.
    #[error(transparent)]
    Txn(#[from] s3drive_transaction::TxnError),

    /// The member fleet refused.
    #[error(transparent)]
    Fleet(#[from] s3drive_fleet::FleetError),

    /// Piece placement refused.
    #[error(transparent)]
    Placement(#[from] s3drive_pool::PlacementError),

    /// Capacity admission or ledger arithmetic refused.
    #[error(transparent)]
    Capacity(#[from] s3drive_capacity::CapacityError),

    /// A piece-protocol refusal with no narrower variant here.
    #[error("chunk operation refused: {0}")]
    Operation(String),
}

impl From<rusqlite::Error> for ChunkError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(s3drive_catalog::pool::FederationError::from(error))
    }
}

impl From<crate::piece_write::PieceWriteError> for ChunkError {
    fn from(error: crate::piece_write::PieceWriteError) -> Self {
        use crate::piece_write::PieceWriteError as Piece;
        match error {
            Piece::Chunk(error) => error,
            Piece::Storage(error) => Self::Storage(error),
            Piece::Catalog(error) => Self::Catalog(error),
            Piece::Chunks(error) => Self::Chunks(error),
            Piece::Journal(error) => Self::Journal(error),
            Piece::Ledger(error) => Self::Ledger(error),
            Piece::Txn(error) => Self::Txn(error),
            Piece::Placement(error) => Self::Placement(error),
            Piece::Capacity(error) => Self::Capacity(error),
            Piece::Gc(error) => Self::Gc(error),
            Piece::MissingMember { member } => {
                Self::Fleet(s3drive_fleet::FleetError::MissingMember(member))
            }
            other => Self::Operation(other.to_string()),
        }
    }
}

impl ChunkError {
    /// Whether the failure means "stop", not "the input was bad".
    pub fn is_cancelled(&self) -> bool {
        matches!(
            self,
            Self::Cancelled
                | Self::Storage(StorageError::Cancelled)
                | Self::Control(s3drive_transaction::ControlError::Cancelled)
                | Self::Txn(s3drive_transaction::TxnError::Control(
                    s3drive_transaction::ControlError::Cancelled
                ))
                | Self::Txn(s3drive_transaction::TxnError::Storage(
                    StorageError::Cancelled
                ))
        )
    }
}
