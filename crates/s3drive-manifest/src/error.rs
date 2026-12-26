//! Errors shared by manifest/head parsing, validation and encoding.

use crate::ids::ChunkId;

/// Everything that can go wrong while building, checking, encoding or decoding
/// a manifest or a head record.
#[derive(Debug, thiserror::Error)]
pub enum ManifestError {
    /// The record names a format version newer than this build understands.
    #[error("format {found} is newer than the supported format {supported}")]
    FormatTooNew {
        /// Version found in the record.
        found: u32,
        /// Highest version this build supports.
        supported: u32,
    },
    /// The input is larger than the caller's byte cap (checked before parsing).
    #[error("{bytes} bytes exceed the limit of {limit} bytes")]
    TooLarge {
        /// Size of the input or encoded record.
        bytes: usize,
        /// Cap the caller allowed.
        limit: usize,
    },
    /// The bytes parse, but not in the one canonical encoding this format allows.
    #[error("manifest bytes are not in canonical CBOR form")]
    NonCanonical,
    /// Input is not valid CBOR/JSON or does not have the expected shape.
    #[error("malformed record: {0}")]
    Malformed(String),
    /// Chunk indices must run 0, 1, 2, ... in array order.
    #[error("chunk indices are not contiguous: expected {expected}, found {found}")]
    ChunksNotContiguous {
        /// Index the array position demands.
        expected: u64,
        /// Index stored in the chunk.
        found: u64,
    },
    /// Declared file size and the sum of chunk sizes disagree.
    #[error("declared size {declared} does not match the chunk sizes total {summed}")]
    SizeMismatch {
        /// `Manifest::size`.
        declared: u64,
        /// Sum of `ManifestChunk::size`.
        summed: u64,
    },
    /// A chunk checksum is not SHA-256 with a 32-byte digest.
    #[error("chunk {chunk_index} has an invalid checksum: {reason}")]
    BadChecksumShape {
        /// Position of the offending chunk.
        chunk_index: u64,
        /// What exactly is wrong.
        reason: String,
    },
    /// A chunk's block-digest anchor is not SHA-256 with a 32-byte digest.
    #[error("chunk {chunk_index} has an invalid block digest: {reason}")]
    BadBlockDigest {
        /// Position of the offending chunk.
        chunk_index: u64,
        /// What exactly is wrong.
        reason: String,
    },
    /// The same chunk id is referenced twice in one manifest.
    #[error("chunk {0} is referenced more than once")]
    DuplicateChunk(ChunkId),
    /// `enc` is reserved for a future format and must be null in format 1.
    #[error("encryption fields are not supported by manifest format 1")]
    UnsupportedEncryption,
    /// An identifier or record field is not in its allowed shape.
    #[error("invalid {what}: {value}")]
    InvalidId {
        /// Field name.
        what: &'static str,
        /// A short, safe-to-print preview of the bad value.
        value: String,
    },
    /// A bounded value is outside its allowed range.
    #[error("{what} {found} exceeds the limit {limit}")]
    Limit {
        /// What hit the cap.
        what: &'static str,
        /// The cap.
        limit: u64,
        /// The value that was too big.
        found: u64,
    },
}
