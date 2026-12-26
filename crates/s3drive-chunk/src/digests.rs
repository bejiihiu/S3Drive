//! SHA-256 digests of chunks, 1 MiB blocks, the anchor and EC shards.
//!
//! One convention from design §5.13: SHA-256 is the integrity convention.
//! For a chunk the engine keeps:
//!
//! - the content digest ([`Digest32`] in manifests, its wire form
//!   [`s3drive_core::Checksum`] `SHA256:<base64>` in catalog rows and checks);
//! - one digest per verified 1 MiB block ([`BLOCK_SIZE`]) in
//!   `chunks.block_digests`, the last block possibly shorter;
//! - the manifest anchor `blocks_digest = sha256(concat(block_digests))`
//!   ([`s3drive_manifest::blocks_digest_anchor`]);
//! - for EC 4+2, one digest per shard (the catalog stores each piece's
//!   checksum; the caller drops shards that fail their digest before
//!   reconstructing — see `s3drive-erasure`).
//!
//! A chunk is never empty: a zero-byte file has no chunks at all, so every
//! digest request on zero bytes is refused with [`ChunkError::Chunking`].
//! Content over [`MAX_CHUNK_SIZE`] (64 MiB) is refused with
//! [`ChunkError::TooLarge`], on slices before any hashing and on streams as
//! soon as the running total crosses the cap.

use std::io::{ErrorKind, Read};

use s3drive_core::{Checksum, ChecksumAlgorithm};
use s3drive_erasure::ShardSet;
use s3drive_manifest::{
    BLOCK_SIZE, ChunkEncoding, ChunkId, DIGEST_ALG_SHA256, Digest32, MAX_CHUNK_SIZE, ManifestChunk,
    blocks_digest_anchor,
};
use sha2::{Digest as _, Sha256};

use crate::errors::ChunkError;

/// Size of one verified block, in bytes (1 MiB).
const BLOCK_BYTES: usize = BLOCK_SIZE as usize;

/// Raw SHA-256 of one contiguous buffer.
fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

/// Lowercase hex of a digest, for the expected/actual strings of an error.
fn hex32(bytes: &[u8; 32]) -> String {
    Digest32::sha256(*bytes).to_hex()
}

/// How many 1 MiB blocks a chunk of `size` bytes has: `ceil(size / 1 MiB)`.
///
/// Zero for a zero-byte size (a chunk cannot be empty; the answer is only
/// useful to reject it).
pub fn block_count(size: u32) -> usize {
    usize::try_from(u64::from(size).div_ceil(u64::from(BLOCK_SIZE))).unwrap_or(usize::MAX)
}

/// Every digest one chunk carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkDigests {
    /// Chunk length in bytes, 1..=64 MiB.
    pub size: u32,
    /// SHA-256 of the whole chunk, algorithm tag 1 (the manifest form).
    pub checksum: Digest32,
    /// The same digest in the provider/catalog wire form `SHA256:<base64>`.
    pub checksum_wire: Checksum,
    /// One SHA-256 digest per 1 MiB block; the last block may be shorter.
    /// `len() == ceil(size / 1 MiB)`.
    pub block_digests: Vec<[u8; 32]>,
    /// Anchor over `block_digests`: `sha256(concat(block_digests))`, the value
    /// the manifest stores as `ManifestChunk::blocks_digest`.
    pub blocks_digest: Digest32,
}

impl ChunkDigests {
    /// The manifest record for this chunk: index, id and encoding are the
    /// planner's or writer's choices, everything content-derived comes from
    /// `self`.
    pub fn manifest_chunk(
        &self,
        index: u64,
        id: ChunkId,
        encoding: ChunkEncoding,
    ) -> ManifestChunk {
        ManifestChunk {
            index,
            id,
            size: self.size,
            checksum: self.checksum,
            encoding,
            blocks_digest: self.blocks_digest,
        }
    }

    /// How many block digests this chunk has.
    pub fn block_count(&self) -> usize {
        self.block_digests.len()
    }

    /// The digest of block `index`, `None` past the end.
    pub fn block_digest(&self, index: usize) -> Option<&[u8; 32]> {
        self.block_digests.get(index)
    }

    /// Re-hash `content` and compare it with every value recorded here.
    ///
    /// # Errors
    ///
    /// [`ChunkError::Integrity`] for a size, content-checksum, block-digest or
    /// anchor mismatch; [`ChunkError::TooLarge`] for content over 64 MiB;
    /// [`ChunkError::Chunking`] if a zero-byte record is checked against zero
    /// bytes.
    pub fn verify_content(&self, content: &[u8]) -> Result<(), ChunkError> {
        if content.len() as u64 > MAX_CHUNK_SIZE {
            return Err(ChunkError::TooLarge {
                what: "chunk",
                bytes: content.len() as u64,
                limit: MAX_CHUNK_SIZE,
            });
        }
        if self.size == 0 {
            return Err(ChunkError::Integrity {
                what: "chunk size".to_owned(),
                expected: "at least 1 byte".to_owned(),
                actual: "0".to_owned(),
            });
        }
        if content.len() != self.size as usize {
            return Err(ChunkError::Integrity {
                what: "chunk size".to_owned(),
                expected: self.size.to_string(),
                actual: content.len().to_string(),
            });
        }
        let actual = compute_chunk_digests(content)?;
        if actual.checksum != self.checksum {
            return Err(ChunkError::Integrity {
                what: "chunk checksum".to_owned(),
                expected: self.checksum.to_hex(),
                actual: actual.checksum.to_hex(),
            });
        }
        if actual.block_digests != self.block_digests {
            return Err(ChunkError::Integrity {
                what: "chunk block digests".to_owned(),
                expected: format_block_digests(&self.block_digests),
                actual: format_block_digests(&actual.block_digests),
            });
        }
        if actual.blocks_digest != self.blocks_digest {
            return Err(ChunkError::Integrity {
                what: "blocks_digest anchor".to_owned(),
                expected: self.blocks_digest.to_hex(),
                actual: actual.blocks_digest.to_hex(),
            });
        }
        Ok(())
    }
}

/// Join block digests as lowercase hex for an error message.
fn format_block_digests(digests: &[[u8; 32]]) -> String {
    digests.iter().map(hex32).collect::<Vec<_>>().join(",")
}

/// Incremental SHA-256 over the whole chunk and over each 1 MiB block at
/// once, with the 64 MiB ceiling enforced as the total grows.
struct DigestsBuilder {
    content: Sha256,
    block: Sha256,
    in_block: usize,
    blocks: Vec<[u8; 32]>,
    total: u64,
}

impl DigestsBuilder {
    fn new() -> Self {
        Self {
            content: Sha256::new(),
            block: Sha256::new(),
            in_block: 0,
            blocks: Vec::new(),
            total: 0,
        }
    }

    fn update(&mut self, mut data: &[u8]) -> Result<(), ChunkError> {
        let total = self
            .total
            .checked_add(data.len() as u64)
            .ok_or(ChunkError::TooLarge {
                what: "chunk",
                bytes: u64::MAX,
                limit: MAX_CHUNK_SIZE,
            })?;
        if total > MAX_CHUNK_SIZE {
            return Err(ChunkError::TooLarge {
                what: "chunk",
                bytes: total,
                limit: MAX_CHUNK_SIZE,
            });
        }
        self.total = total;
        self.content.update(data);
        while !data.is_empty() {
            let room = BLOCK_BYTES - self.in_block;
            let take = room.min(data.len());
            self.block.update(&data[..take]);
            self.in_block += take;
            data = &data[take..];
            if self.in_block == BLOCK_BYTES {
                self.flush_block();
            }
        }
        Ok(())
    }

    fn flush_block(&mut self) {
        let digest: [u8; 32] = self.block.finalize_reset().into();
        self.blocks.push(digest);
        self.in_block = 0;
    }

    fn finish(mut self) -> Result<ChunkDigests, ChunkError> {
        if self.total == 0 {
            return Err(ChunkError::Chunking(
                "chunk is empty; a zero-byte file has no chunks".to_owned(),
            ));
        }
        if self.in_block > 0 {
            self.flush_block();
        }
        // total is bounded by MAX_CHUNK_SIZE (64 MiB), so it fits in u32.
        let size = self.total as u32;
        let digest_bytes: [u8; 32] = self.content.finalize().into();
        let checksum = Digest32::sha256(digest_bytes);
        let checksum_wire = Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest_bytes)?;
        let blocks_digest = blocks_digest_anchor(&self.blocks);
        Ok(ChunkDigests {
            size,
            checksum,
            checksum_wire,
            block_digests: self.blocks,
            blocks_digest,
        })
    }
}

/// Hash one chunk slice: content SHA-256, per-1 MiB block digests and the
/// anchor.
///
/// # Errors
///
/// - [`ChunkError::Chunking`] for zero bytes (a chunk is never empty);
/// - [`ChunkError::TooLarge`] for more than [`MAX_CHUNK_SIZE`] bytes,
///   refused before hashing anything.
pub fn compute_chunk_digests(content: &[u8]) -> Result<ChunkDigests, ChunkError> {
    if content.len() as u64 > MAX_CHUNK_SIZE {
        return Err(ChunkError::TooLarge {
            what: "chunk",
            bytes: content.len() as u64,
            limit: MAX_CHUNK_SIZE,
        });
    }
    let mut builder = DigestsBuilder::new();
    builder.update(content)?;
    builder.finish()
}

/// Stream one chunk from `reader` and hash it in one pass without buffering
/// the whole chunk (64 KiB scratch buffer).
///
/// The 64 MiB ceiling is checked while reading, so an oversized stream is
/// refused as soon as the running total crosses it.
///
/// # Errors
///
/// - [`ChunkError::Chunking`] when the stream yields zero bytes;
/// - [`ChunkError::TooLarge`] when it yields more than [`MAX_CHUNK_SIZE`];
/// - [`ChunkError::Io`] when the reader fails (interrupted reads are
///   retried).
pub fn compute_chunk_digests_stream<R: Read>(mut reader: R) -> Result<ChunkDigests, ChunkError> {
    let mut builder = DigestsBuilder::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(read) => builder.update(&buf[..read])?,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(ChunkError::Io(error)),
        }
    }
    builder.finish()
}

/// The per-1 MiB block digests of a chunk slice: the list stored in
/// `chunks.block_digests` (32 bytes per block, concatenated).
///
/// # Errors
///
/// Same refusals as [`compute_chunk_digests`].
pub fn compute_block_digests(content: &[u8]) -> Result<Vec<[u8; 32]>, ChunkError> {
    Ok(compute_chunk_digests(content)?.block_digests)
}

/// Check that `data` hashes to `expected` (SHA-256).
///
/// # Errors
///
/// [`ChunkError::Integrity`] with both digests in hex.
pub fn verify_block_digest(data: &[u8], expected: &[u8; 32]) -> Result<(), ChunkError> {
    let actual = sha256_bytes(data);
    if &actual != expected {
        return Err(ChunkError::Integrity {
            what: "block digest".to_owned(),
            expected: hex32(expected),
            actual: hex32(&actual),
        });
    }
    Ok(())
}

/// Verify one persisted 1 MiB block against the chunk's block-digest list.
///
/// Checks the geometry before hashing: `chunk_size` is 1..=64 MiB, the list
/// has exactly `ceil(chunk_size / 1 MiB)` entries, `block_index` is in that
/// range, and `block` has the block's exact expected length (1 MiB for every
/// block except the last, which is shorter). Then hashes and compares.
///
/// # Errors
///
/// [`ChunkError::Integrity`] naming the block index for geometry or digest
/// mismatches; [`ChunkError::Chunking`] for a `chunk_size` outside
/// 1..=64 MiB.
pub fn verify_block(
    chunk_size: u32,
    block_index: usize,
    block: &[u8],
    block_digests: &[[u8; 32]],
) -> Result<(), ChunkError> {
    if chunk_size == 0 || u64::from(chunk_size) > MAX_CHUNK_SIZE {
        return Err(ChunkError::Chunking(format!(
            "chunk size {chunk_size} is outside 1..={MAX_CHUNK_SIZE}"
        )));
    }
    let expected_count = block_count(chunk_size);
    if block_digests.len() != expected_count {
        return Err(ChunkError::Integrity {
            what: "block digest count".to_owned(),
            expected: expected_count.to_string(),
            actual: block_digests.len().to_string(),
        });
    }
    let Some(expected_digest) = block_digests.get(block_index) else {
        return Err(ChunkError::Integrity {
            what: "block index".to_owned(),
            expected: format!("0..{expected_count}"),
            actual: block_index.to_string(),
        });
    };
    let offset = (block_index as u64).saturating_mul(u64::from(BLOCK_SIZE));
    let remaining = u64::from(chunk_size).saturating_sub(offset);
    let expected_len = remaining.min(u64::from(BLOCK_SIZE)) as usize;
    if block.len() != expected_len {
        return Err(ChunkError::Integrity {
            what: format!("block {block_index} length"),
            expected: expected_len.to_string(),
            actual: block.len().to_string(),
        });
    }
    let actual_digest = sha256_bytes(block);
    if &actual_digest != expected_digest {
        return Err(ChunkError::Integrity {
            what: format!("block {block_index} digest"),
            expected: hex32(expected_digest),
            actual: hex32(&actual_digest),
        });
    }
    Ok(())
}

/// Check that `anchor` is the `sha256(concat(block_digests))` of `block_digests`.
///
/// # Errors
///
/// [`ChunkError::Integrity`] for a non-SHA-256 anchor tag or a mismatch.
pub fn verify_anchor(anchor: &Digest32, block_digests: &[[u8; 32]]) -> Result<(), ChunkError> {
    if anchor.alg != DIGEST_ALG_SHA256 {
        return Err(ChunkError::Integrity {
            what: "blocks_digest algorithm".to_owned(),
            expected: format!("{DIGEST_ALG_SHA256} (SHA-256)"),
            actual: anchor.alg.to_string(),
        });
    }
    let actual = blocks_digest_anchor(block_digests);
    if actual != *anchor {
        return Err(ChunkError::Integrity {
            what: "blocks_digest anchor".to_owned(),
            expected: anchor.to_hex(),
            actual: actual.to_hex(),
        });
    }
    Ok(())
}

/// Verify `content` against a manifest chunk and the catalog's block-digest
/// list for it: size, content checksum, every block digest and the anchor.
///
/// # Errors
///
/// [`ChunkError::Integrity`] naming the first disagreement;
/// [`ChunkError::TooLarge`] for content over 64 MiB.
pub fn verify_manifest_chunk(
    content: &[u8],
    chunk: &ManifestChunk,
    block_digests: &[[u8; 32]],
) -> Result<(), ChunkError> {
    if chunk.size == 0 {
        return Err(ChunkError::Integrity {
            what: format!("chunk {} size", chunk.index),
            expected: "at least 1 byte".to_owned(),
            actual: "0".to_owned(),
        });
    }
    if content.len() != chunk.size as usize {
        return Err(ChunkError::Integrity {
            what: format!("chunk {} size", chunk.index),
            expected: chunk.size.to_string(),
            actual: content.len().to_string(),
        });
    }
    if u64::from(chunk.size) > MAX_CHUNK_SIZE {
        return Err(ChunkError::TooLarge {
            what: "chunk",
            bytes: u64::from(chunk.size),
            limit: MAX_CHUNK_SIZE,
        });
    }
    let actual = compute_chunk_digests(content)?;
    if actual.checksum != chunk.checksum {
        return Err(ChunkError::Integrity {
            what: format!("chunk {} checksum", chunk.index),
            expected: chunk.checksum.to_hex(),
            actual: actual.checksum.to_hex(),
        });
    }
    let expected_count = block_count(chunk.size);
    if block_digests.len() != expected_count {
        return Err(ChunkError::Integrity {
            what: format!("chunk {} block digest count", chunk.index),
            expected: expected_count.to_string(),
            actual: block_digests.len().to_string(),
        });
    }
    for (index, (expected, produced)) in block_digests.iter().zip(&actual.block_digests).enumerate()
    {
        if expected != produced {
            return Err(ChunkError::Integrity {
                what: format!("chunk {} block {index} digest", chunk.index),
                expected: hex32(expected),
                actual: hex32(produced),
            });
        }
    }
    if actual.blocks_digest != chunk.blocks_digest {
        return Err(ChunkError::Integrity {
            what: format!("chunk {} blocks_digest anchor", chunk.index),
            expected: chunk.blocks_digest.to_hex(),
            actual: actual.blocks_digest.to_hex(),
        });
    }
    Ok(())
}

/// Turn a SHA-256 [`Digest32`] into the `SHA256:<base64>` wire checksum.
///
/// # Errors
///
/// [`ChunkError::Unsupported`] for a digest whose algorithm tag is not
/// SHA-256, [`ChunkError::Core`] if the width is somehow wrong.
pub fn checksum_wire(digest: &Digest32) -> Result<Checksum, ChunkError> {
    if digest.alg != DIGEST_ALG_SHA256 {
        return Err(ChunkError::Unsupported(format!(
            "digest algorithm {} is not SHA-256",
            digest.alg
        )));
    }
    Ok(Checksum::from_digest(
        ChecksumAlgorithm::Sha256,
        &digest.bytes,
    )?)
}

/// Turn a wire [`Checksum`] back into a SHA-256 [`Digest32`].
///
/// # Errors
///
/// [`ChunkError::Unsupported`] for an algorithm other than SHA-256;
/// [`ChunkError::Integrity`] when the value is not the wire form of a 32-byte
/// SHA-256 digest.
pub fn digest_of_wire(checksum: &Checksum) -> Result<Digest32, ChunkError> {
    let algorithm = checksum.clone().algorithm();
    if algorithm != ChecksumAlgorithm::Sha256 {
        return Err(ChunkError::Unsupported(format!(
            "checksum algorithm {algorithm} is not SHA-256"
        )));
    }
    let refuse = || ChunkError::Integrity {
        what: "checksum wire form".to_owned(),
        expected: "base64 of a 32-byte SHA256 digest".to_owned(),
        actual: checksum.to_string(),
    };
    let bytes = checksum.digest().ok_or_else(refuse)?;
    let bytes: [u8; 32] = bytes.as_slice().try_into().map_err(|_| refuse())?;
    Ok(Digest32::sha256(bytes))
}

/// SHA-256 wire checksum of one stored piece: a raw chunk or one EC shard
/// (`chunk_pieces.checksum` is `SHA256:<base64>` of the stored piece bytes).
///
/// # Errors
///
/// [`ChunkError::Core`] only if the SHA-256 width invariant breaks.
pub fn piece_checksum(piece: &[u8]) -> Result<Checksum, ChunkError> {
    Ok(Checksum::from_digest(
        ChecksumAlgorithm::Sha256,
        &sha256_bytes(piece),
    )?)
}

/// Verify stored piece bytes against their recorded wire checksum.
///
/// # Errors
///
/// [`ChunkError::Integrity`] naming both checksums in wire form.
pub fn verify_piece_checksum(piece: &[u8], expected: &Checksum) -> Result<(), ChunkError> {
    let actual = piece_checksum(piece)?;
    if &actual != expected {
        return Err(ChunkError::Integrity {
            what: "piece checksum".to_owned(),
            expected: expected.to_string(),
            actual: actual.to_string(),
        });
    }
    Ok(())
}

/// SHA-256 digest of one shard's bytes.
pub fn shard_digest(shard: &[u8]) -> Digest32 {
    Digest32::sha256(sha256_bytes(shard))
}

/// Per-shard digests of an already encoded 4+2 set: indexes 0..4 are data
/// shards, 4 and 5 parity (the same order `s3drive-erasure` uses).
pub fn shard_digests_of(set: &ShardSet) -> [Digest32; 6] {
    std::array::from_fn(|index| shard_digest(&set.shards[index]))
}

/// Encode `content` with 4+2 Reed-Solomon and return the six shard digests.
///
/// The caller keeps these (or `piece_checksum` of each shard) next to the
/// piece rows and drops any shard that fails its digest before calling
/// `s3drive_erasure::reconstruct`.
///
/// # Errors
///
/// - [`ChunkError::Chunking`] for zero bytes;
/// - [`ChunkError::TooLarge`] above [`MAX_CHUNK_SIZE`];
/// - [`ChunkError::Erasure`] if the codec refuses.
pub fn ec_shard_digests(content: &[u8]) -> Result<[Digest32; 6], ChunkError> {
    if content.is_empty() {
        return Err(ChunkError::Chunking(
            "chunk is empty; a zero-byte file has no chunks".to_owned(),
        ));
    }
    if content.len() as u64 > MAX_CHUNK_SIZE {
        return Err(ChunkError::TooLarge {
            what: "chunk",
            bytes: content.len() as u64,
            limit: MAX_CHUNK_SIZE,
        });
    }
    let set = s3drive_erasure::encode(content)?;
    Ok(shard_digests_of(&set))
}
