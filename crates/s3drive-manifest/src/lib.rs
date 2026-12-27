//! Chunk manifest and head record format: the pure contract every pool store
//! speaks (design: canonical CBOR manifest, strict JSON head, closed ids).
//!
//! What lives here and nowhere else:
//!
//! - the constants that bound a manifest: format versions, the 1 MiB block,
//!   the chunk size profiles and the chunk-count ceiling;
//! - closed identifiers ([`ChunkId`], [`FileRef`]) that parse only one exact
//!   shape, so a path or key from the outside never becomes a bucket key;
//! - the [`Manifest`] value: the canonical CBOR bytes, their SHA-256, and the
//!   validation every producer and consumer agrees on;
//! - the [`HeadRecord`]: the strict JSON pointer to a generation.
//!
//! The manifest carries content only — no locations, no member names. Where
//! pieces live is the catalog's business, so rebalancing never rewrites a
//! manifest or a file revision.
//!
//! # Canonical CBOR
//!
//! The struct field order on the wire is RFC 8949 §4.2.1 map-key order
//! (bytewise lexicographic of the encoded keys; every key here is a short text
//! string, so that is length first, then bytes). ciborium 0.2.2 already writes
//! shortest integer widths and definite lengths; [`Manifest::decode`] parses,
//! re-encodes and refuses any byte difference as [`ManifestError::NonCanonical`].
//! A schema change means `format = 2` and a reader that refuses it, never a
//! silent reinterpretation of v1 bytes.

#![warn(missing_docs)]

mod cbor;
mod error;
mod head;
mod ids;

use std::collections::HashSet;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use thiserror::Error;

pub use error::ManifestError;
pub use head::HeadRecord;
pub use ids::{ChunkId, FileRef};

/// Manifest format version written and read by this build.
pub const MANIFEST_FORMAT_VERSION: u32 = 1;

/// Head record format version written and read by this build.
pub const HEAD_FORMAT_VERSION: u32 = 1;

/// Verified block size inside a chunk: 1 MiB.
pub const BLOCK_SIZE: u32 = 1 << 20;

/// Hard ceiling on chunks in one manifest.
pub const MAX_CHUNKS_PER_FILE: u32 = 1_048_576;

/// Hard ceiling on a single chunk's size: 64 MiB.
pub const MAX_CHUNK_SIZE: u64 = 64 << 20;

/// Chunk size profiles allowed for a file, in bytes (4, 8, 16, 32, 64 MiB).
pub const ALLOWED_CHUNK_SIZES: [u64; 5] = [4 << 20, 8 << 20, 16 << 20, 32 << 20, 64 << 20];

/// Algorithm tag for SHA-256 inside [`Digest32`]. Format 1 knows only this one.
pub const DIGEST_ALG_SHA256: u8 = 1;

/// How a chunk is stored on disk.
///
/// Wire form is a CBOR tag: 0 for `Raw`, 1 for `Ec42`; the `k=4, m=2` geometry
/// of the erasure code is implied by the format and not stored per chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ChunkEncoding {
    /// The chunk is one raw piece (or mirrored copies of the same bytes).
    #[serde(rename = "raw")]
    Raw,
    /// The chunk is systematic Reed-Solomon 4+2: six shards, any four restore it.
    #[serde(rename = "ec-4-2")]
    Ec42,
}

impl ChunkEncoding {
    /// The catalog and config spelling: `raw` or `ec-4-2`.
    pub const fn as_str(self) -> &'static str {
        match self {
            ChunkEncoding::Raw => "raw",
            ChunkEncoding::Ec42 => "ec-4-2",
        }
    }

    /// Parse the catalog spelling (`raw` or `ec-4-2`) back into a value.
    #[must_use]
    pub fn from_db(value: &str) -> Option<Self> {
        match value {
            "raw" => Some(Self::Raw),
            "ec-4-2" => Some(Self::Ec42),
            _ => None,
        }
    }
}

/// Durability mode of a pool or a rule. One vocabulary, re-exported by the
/// capacity, pool and config crates; it never appears in a manifest.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
pub enum Protection {
    /// One raw piece per chunk.
    #[default]
    #[serde(rename = "single")]
    Single,
    /// Two raw pieces per chunk in distinct failure domains.
    #[serde(rename = "mirror-2")]
    Mirror2,
    /// Six erasure-coded shards per chunk in distinct failure domains.
    #[serde(rename = "ec-4-2")]
    Ec42,
}

impl Protection {
    /// The label used in config, catalog rows and refusal messages.
    pub const fn as_str(self) -> &'static str {
        match self {
            Protection::Single => "single",
            Protection::Mirror2 => "mirror-2",
            Protection::Ec42 => "ec-4-2",
        }
    }

    /// How many pieces one chunk is stored as: 1, 2 or 6.
    pub const fn piece_count(self) -> u8 {
        match self {
            Protection::Single => 1,
            Protection::Mirror2 => 2,
            Protection::Ec42 => 6,
        }
    }

    /// [`Protection::piece_count`] under the name the capacity crate uses.
    pub const fn pieces(self) -> u8 {
        self.piece_count()
    }

    /// How many distinct declared failure domains the pieces need: one each.
    pub const fn required_domains(self) -> u8 {
        self.piece_count()
    }

    /// Whether the pieces are EC shards rather than whole raw chunks.
    pub const fn is_ec(self) -> bool {
        matches!(self, Protection::Ec42)
    }

    /// Parse the catalog spelling (`single`, `mirror-2` or `ec-4-2`) back into
    /// a value.
    #[must_use]
    pub fn from_db(value: &str) -> Option<Self> {
        match value {
            "single" => Some(Self::Single),
            "mirror-2" => Some(Self::Mirror2),
            "ec-4-2" => Some(Self::Ec42),
            _ => None,
        }
    }
}

impl fmt::Display for Protection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why a protection label was refused.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("protection must be one of \"single\", \"mirror-2\" or \"ec-4-2\", got {raw:?}")]
pub struct InvalidProtection {
    /// The label as written.
    pub raw: String,
}

impl FromStr for Protection {
    type Err = InvalidProtection;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim() {
            "single" => Ok(Protection::Single),
            "mirror-2" => Ok(Protection::Mirror2),
            "ec-4-2" => Ok(Protection::Ec42),
            _ => Err(InvalidProtection {
                raw: raw.to_owned(),
            }),
        }
    }
}

/// A digest with its algorithm tag. Format 1 only writes SHA-256
/// ([`DIGEST_ALG_SHA256`]); in CBOR it is `[alg, bstr(32)]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Digest32 {
    /// Algorithm tag; 1 is SHA-256.
    pub alg: u8,
    /// The 32 digest bytes.
    pub bytes: [u8; 32],
}

impl Digest32 {
    /// A SHA-256 digest (algorithm tag 1).
    pub fn sha256(bytes: [u8; 32]) -> Self {
        Self {
            alg: DIGEST_ALG_SHA256,
            bytes,
        }
    }

    /// Lowercase hex of the digest bytes (display/catalog form, not the wire form).
    pub fn to_hex(&self) -> String {
        ids::hex32_to_string(&self.bytes)
    }
}

/// The manifest's `blocks_digest` anchor for a chunk: `sha256(concat(block_digests))`.
///
/// The catalog keeps the actual per-1-MiB block digests; a manifest only
/// anchors them with this value. Compare the result with
/// [`ManifestChunk::blocks_digest`].
pub fn blocks_digest_anchor(block_digests: &[[u8; 32]]) -> Digest32 {
    let mut hasher = Sha256::new();
    for digest in block_digests {
        hasher.update(digest);
    }
    let anchor: [u8; 32] = hasher.finalize().into();
    Digest32::sha256(anchor)
}

/// Reserved encryption fields for a future manifest format.
///
/// Format 1 requires `Manifest::enc` to be `None`; a non-null value is
/// refused with [`ManifestError::UnsupportedEncryption`]. The fields are
/// declared now so the shape is fixed before encryption exists: no key
/// material, only an algorithm tag, a per-chunk nonce and a key id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncFields {
    /// Encryption algorithm tag (reserved).
    pub alg: u32,
    /// Per-chunk nonce (reserved; must never repeat for one key).
    pub nonce: Vec<u8>,
    /// Key identifier (reserved; never key material).
    pub key_id: Vec<u8>,
}

/// One chunk referenced by a manifest. Content and integrity only; no location.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestChunk {
    /// Position in the file; indices are contiguous starting at 0.
    pub index: u64,
    /// Chunk identity.
    pub id: ChunkId,
    /// Chunk size in bytes: 1..=64 MiB, equal to `chunk_size` for every chunk
    /// except the last.
    pub size: u32,
    /// SHA-256 of the chunk's stored bytes (algorithm tag 1, 32 bytes).
    pub checksum: Digest32,
    /// How the chunk is stored.
    pub encoding: ChunkEncoding,
    /// Anchor over the chunk's per-1-MiB block digests; see [`blocks_digest_anchor`].
    pub blocks_digest: Digest32,
}

impl ManifestChunk {
    /// True when `block_digests` is the catalog's per-1-MiB digest list for
    /// this chunk: exactly `ceil(size / BLOCK_SIZE)` entries and its
    /// [`blocks_digest_anchor`] equals `self.blocks_digest`.
    ///
    /// A manifest only carries the anchor; the list lives in `chunks.block_digests`.
    pub fn matches_block_digests(&self, block_digests: &[[u8; 32]]) -> bool {
        let expected = u64::from(self.size).div_ceil(u64::from(BLOCK_SIZE)) as usize;
        block_digests.len() == expected && blocks_digest_anchor(block_digests) == self.blocks_digest
    }
}

/// The immutable content description of one file generation.
///
/// A zero-byte file is `size: 0` with `chunks: []`. Any other file has one
/// chunk per `chunk_size` slice, the last one possibly shorter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    /// Format version; this build reads version 1.
    pub format: u32,
    /// `blake3(file_key)` name of the file.
    pub file_ref: FileRef,
    /// Generation this manifest belongs to; starts at 1 and only grows.
    pub generation: u64,
    /// Generation this one was derived from; absent for the first generation
    /// and always strictly below `generation`.
    pub parent_generation: Option<u64>,
    /// Logical file size in bytes; equals the sum of chunk sizes.
    pub size: u64,
    /// Chunk size profile; one of [`ALLOWED_CHUNK_SIZES`].
    pub chunk_size: u64,
    /// Verified block size; must equal [`BLOCK_SIZE`].
    pub block_size: u32,
    /// Chunks in file order.
    pub chunks: Vec<ManifestChunk>,
    /// Creation time, milliseconds since the Unix epoch.
    pub created_at_ms: i64,
    /// Reserved encryption fields; must be `None` in format 1.
    pub enc: Option<EncFields>,
}

impl Manifest {
    /// Validate, then encode as canonical CBOR.
    ///
    /// # Errors
    ///
    /// Any validation refusal, [`ManifestError::TooLarge`] when the encoded
    /// bytes exceed `max_bytes`, or a serialization/IO failure as `Malformed`.
    pub fn encode(&self, max_bytes: usize) -> Result<Vec<u8>, ManifestError> {
        cbor::encode(self, max_bytes)
    }

    /// Strict decode: byte cap, format probe, strict parse, canonical bytes
    /// (parse → re-encode → compare), then full validation.
    ///
    /// # Errors
    ///
    /// [`ManifestError::TooLarge`] before parsing, [`ManifestError::FormatTooNew`]
    /// for a future version, [`ManifestError::Malformed`] for bad CBOR or a bad
    /// shape, [`ManifestError::NonCanonical`] when the bytes are not byte-identical
    /// to their canonical re-encoding, and the validation errors below.
    pub fn decode(bytes: &[u8], max_bytes: usize) -> Result<Self, ManifestError> {
        cbor::decode(bytes, max_bytes)
    }

    /// Lowercase hex SHA-256 of the canonical encoded bytes (`manifest_sha256`).
    ///
    /// # Errors
    ///
    /// Whatever [`Manifest::encode`] refuses for an invalid manifest.
    pub fn sha256_hex(&self) -> Result<String, ManifestError> {
        let bytes = self.encode(usize::MAX)?;
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        Ok(ids::hex32_to_string(&digest))
    }

    /// Check every invariant a manifest must satisfy before it is written or trusted.
    ///
    /// # Errors
    ///
    /// - [`ManifestError::FormatTooNew`] / [`ManifestError::Malformed`] for a bad format;
    /// - [`ManifestError::UnsupportedEncryption`] when `enc` is set in format 1;
    /// - [`ManifestError::Malformed`] for `generation` 0, a parent not older
    ///   than the generation, a wrong `block_size`, an unknown `chunk_size`
    ///   profile, a zero-size chunk, or chunk sizes that do not match the
    ///   profile (all but the last equal to `chunk_size`, last at most that);
    /// - [`ManifestError::Limit`] for a chunk over [`MAX_CHUNK_SIZE`] or more
    ///   than [`MAX_CHUNKS_PER_FILE`] chunks;
    /// - [`ManifestError::ChunksNotContiguous`] when indices are not 0, 1, 2, ...;
    /// - [`ManifestError::DuplicateChunk`] when a chunk id repeats;
    /// - [`ManifestError::BadChecksumShape`] / [`ManifestError::BadBlockDigest`]
    ///   when a digest is not SHA-256 (tag 1);
    /// - [`ManifestError::SizeMismatch`] when `size` differs from the sum of
    ///   chunk sizes (a zero-byte file must have no chunks).
    pub fn validate(&self) -> Result<(), ManifestError> {
        cbor::check_format(self.format)?;
        if self.enc.is_some() {
            return Err(ManifestError::UnsupportedEncryption);
        }
        if self.generation == 0 {
            return Err(ManifestError::Malformed(
                "generation must be at least 1".to_owned(),
            ));
        }
        if let Some(parent) = self.parent_generation
            && parent >= self.generation
        {
            return Err(ManifestError::Malformed(format!(
                "parent_generation {parent} must be below generation {}",
                self.generation
            )));
        }
        if self.block_size != BLOCK_SIZE {
            return Err(ManifestError::Malformed(format!(
                "block_size must be {BLOCK_SIZE}, got {}",
                self.block_size
            )));
        }
        if !ALLOWED_CHUNK_SIZES.contains(&self.chunk_size) {
            return Err(ManifestError::Malformed(format!(
                "chunk_size {} is not one of the allowed profiles ({ALLOWED_CHUNK_SIZES:?})",
                self.chunk_size
            )));
        }
        let chunk_count = self.chunks.len();
        if chunk_count > MAX_CHUNKS_PER_FILE as usize {
            return Err(ManifestError::Limit {
                what: "chunks per file",
                limit: u64::from(MAX_CHUNKS_PER_FILE),
                found: chunk_count as u64,
            });
        }
        if chunk_count == 0 {
            if self.size != 0 {
                return Err(ManifestError::SizeMismatch {
                    declared: self.size,
                    summed: 0,
                });
            }
            return Ok(());
        }

        let mut seen = HashSet::with_capacity(chunk_count.min(1024));
        let mut total = 0_u64;
        let last_position = chunk_count - 1;
        for (position, chunk) in self.chunks.iter().enumerate() {
            let expected_index = position as u64;
            if chunk.index != expected_index {
                return Err(ManifestError::ChunksNotContiguous {
                    expected: expected_index,
                    found: chunk.index,
                });
            }
            let actual = u64::from(chunk.size);
            if chunk.size == 0 {
                return Err(ManifestError::Malformed(format!(
                    "chunk {expected_index} has zero size"
                )));
            }
            if actual > MAX_CHUNK_SIZE {
                return Err(ManifestError::Limit {
                    what: "chunk size",
                    limit: MAX_CHUNK_SIZE,
                    found: actual,
                });
            }
            if position < last_position {
                if actual != self.chunk_size {
                    return Err(ManifestError::Malformed(format!(
                        "chunk {expected_index} is {actual} bytes; only the last chunk may be shorter than chunk_size {}",
                        self.chunk_size
                    )));
                }
            } else if actual > self.chunk_size {
                return Err(ManifestError::Malformed(format!(
                    "last chunk {expected_index} is {actual} bytes, larger than chunk_size {}",
                    self.chunk_size
                )));
            }
            if chunk.checksum.alg != DIGEST_ALG_SHA256 {
                return Err(ManifestError::BadChecksumShape {
                    chunk_index: expected_index,
                    reason: format!(
                        "algorithm tag {} is not SHA-256 ({DIGEST_ALG_SHA256})",
                        chunk.checksum.alg
                    ),
                });
            }
            if chunk.blocks_digest.alg != DIGEST_ALG_SHA256 {
                return Err(ManifestError::BadBlockDigest {
                    chunk_index: expected_index,
                    reason: format!(
                        "anchor algorithm tag {} is not SHA-256 ({DIGEST_ALG_SHA256})",
                        chunk.blocks_digest.alg
                    ),
                });
            }
            if !seen.insert(chunk.id.clone()) {
                return Err(ManifestError::DuplicateChunk(chunk.id.clone()));
            }
            total = total
                .checked_add(actual)
                .ok_or(ManifestError::SizeMismatch {
                    declared: self.size,
                    summed: u64::MAX,
                })?;
        }
        if total != self.size {
            return Err(ManifestError::SizeMismatch {
                declared: self.size,
                summed: total,
            });
        }
        Ok(())
    }
}
