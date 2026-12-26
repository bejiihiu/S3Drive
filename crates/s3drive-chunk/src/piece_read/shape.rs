//! Validated geometry of one chunk row, as the reader needs it.
//!
//! A [`ChunkRow`] comes from the catalog and promises a closed shape: a size
//! within 1..=64 MiB, a 1 MiB block size, exactly `ceil(size / 1 MiB)` block
//! digests and a closed encoding. The reader re-checks that promise before
//! touching a member, because a corrupt or hand-built row must become a typed
//! refusal rather than an index panic.
//!
//! This module also owns the two pure mappings the EC read path needs: which
//! data shard(s) one 1 MiB content block touches, and the file-range ↔
//! chunk-range intersection helper for the store layer above.

use s3drive_catalog::pool::{ChunkEncoding as RowEncoding, ChunkRow};
use s3drive_manifest::{BLOCK_SIZE, ChunkId, MAX_CHUNK_SIZE};

use crate::digests::block_count;
use crate::errors::ChunkError;

/// Amount of data shards in ec-4-2.
#[allow(dead_code)]
const DATA_SHARDS: u64 = 4;

/// A chunk row parsed into what the read path needs.
#[derive(Debug)]
pub(crate) struct ChunkShape {
    /// Closed manifest-form chunk id (also the block cache key's first half).
    pub(crate) id: ChunkId,
    /// Logical content size in bytes; `0` only for a synthetic empty chunk.
    pub(crate) size: u32,
    /// How the bytes are stored on members.
    pub(crate) encoding: RowEncoding,
    /// One SHA-256 digest per 1 MiB block; empty for a zero-size chunk.
    pub(crate) digests: Vec<[u8; 32]>,
}

/// One slice of a content block that lives in a data shard of an EC chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) struct EcSlice {
    /// Data shard index `0..=3`.
    pub(crate) shard: u8,
    /// Byte offset inside that shard object.
    pub(crate) shard_offset: u64,
    /// Bytes to read from the shard.
    pub(crate) len: usize,
    /// Where those bytes land in the block buffer.
    pub(crate) out_offset: usize,
}

impl ChunkShape {
    /// Check the row's geometry and split its block digest blob into digests.
    ///
    /// # Errors
    ///
    /// - [`ChunkError::Manifest`] for an id that is not 64 lowercase hex;
    /// - [`ChunkError::TooLarge`] for a chunk over 64 MiB;
    /// - [`ChunkError::Integrity`] for a non-1 MiB block size or a digest blob
    ///   whose length does not match the chunk size.
    pub(crate) fn parse(chunk: &ChunkRow) -> Result<Self, ChunkError> {
        let id = ChunkId::parse(chunk.id.as_str())?;
        if chunk.block_size != BLOCK_SIZE {
            return Err(ChunkError::Integrity {
                what: "block size".to_owned(),
                expected: BLOCK_SIZE.to_string(),
                actual: chunk.block_size.to_string(),
            });
        }
        if chunk.size > MAX_CHUNK_SIZE {
            return Err(ChunkError::TooLarge {
                what: "chunk",
                bytes: chunk.size,
                limit: MAX_CHUNK_SIZE,
            });
        }
        if chunk.size == 0 {
            if !chunk.block_digests.is_empty() {
                return Err(ChunkError::Integrity {
                    what: "block digests of an empty chunk".to_owned(),
                    expected: "0 bytes".to_owned(),
                    actual: format!("{} bytes", chunk.block_digests.len()),
                });
            }
            return Ok(Self {
                id,
                size: 0,
                encoding: chunk.encoding,
                digests: Vec::new(),
            });
        }
        let size = u32::try_from(chunk.size).map_err(|_| ChunkError::TooLarge {
            what: "chunk",
            bytes: chunk.size,
            limit: MAX_CHUNK_SIZE,
        })?;
        let expected_blocks = block_count(size);
        let expected_bytes = expected_blocks.saturating_mul(32);
        if chunk.block_digests.len() != expected_bytes {
            return Err(ChunkError::Integrity {
                what: "block digest bytes".to_owned(),
                expected: format!("{expected_bytes} ({expected_blocks} blocks)"),
                actual: format!("{} bytes", chunk.block_digests.len()),
            });
        }
        let mut digests = Vec::with_capacity(expected_blocks);
        let (pairs, _) = chunk.block_digests.as_chunks::<32>();
        for pair in pairs {
            digests.push(*pair);
        }
        Ok(Self {
            id,
            size,
            encoding: chunk.encoding,
            digests,
        })
    }

    /// Number of 1 MiB blocks in the chunk.
    pub(crate) fn block_count(&self) -> usize {
        self.digests.len()
    }

    /// Length of block `block_index` in bytes (the last one may be shorter);
    /// `None` past the end.
    pub(crate) fn block_len(&self, block_index: usize) -> Option<usize> {
        let block_bytes = BLOCK_SIZE as usize;
        let start = block_index.checked_mul(block_bytes)?;
        let size = self.size as usize;
        if start >= size {
            return None;
        }
        Some((size - start).min(block_bytes))
    }

    /// Byte range of block `block_index` inside the chunk content:
    /// `(start, len)`, or `None` past the last block.
    pub(crate) fn block_range(&self, block_index: usize) -> Option<(u64, usize)> {
        let len = self.block_len(block_index)?;
        let start = (block_index as u64).checked_mul(u64::from(BLOCK_SIZE))?;
        Some((start, len))
    }

    /// Digest of block `block_index`, if it exists.
    pub(crate) fn block_digest(&self, block_index: usize) -> Option<&[u8; 32]> {
        self.digests.get(block_index)
    }

    /// Shard size of an EC chunk (`ceil(size / 4)` rounded up to even, at
    /// least 2 bytes), as one owner `s3drive-erasure` defines it.
    #[allow(dead_code)]
    pub(crate) fn shard_size(&self) -> Result<u32, ChunkError> {
        Ok(s3drive_erasure::shard_size_for(u64::from(self.size))?)
    }

    /// Split content block `block_index` into the data-shard slices it lives
    /// in.
    ///
    /// Full chunks have shard sizes of 1/2/4/8/16 MiB, so a block normally
    /// sits in one data shard (one GET). A short last chunk can have an
    /// arbitrary even shard size and its blocks may straddle data shards;
    /// this mapping handles both without assuming alignment.
    ///
    /// # Errors
    ///
    /// [`ChunkError::Integrity`] when the block index is out of range or the
    /// slices do not cover the block exactly.
    #[allow(dead_code)]
    pub(crate) fn ec_slices(&self, block_index: usize) -> Result<Vec<EcSlice>, ChunkError> {
        let Some((block_start, block_len)) = self.block_range(block_index) else {
            return Err(ChunkError::Integrity {
                what: "block index".to_owned(),
                expected: format!("0..{}", self.block_count()),
                actual: block_index.to_string(),
            });
        };
        let block_end = block_start.saturating_add(block_len as u64);
        let shard_size = u64::from(self.shard_size()?);
        let mut slices = Vec::new();
        let mut covered = 0_usize;
        for shard in 0..DATA_SHARDS {
            let shard_start = shard.saturating_mul(shard_size);
            let shard_end = shard_start.saturating_add(shard_size);
            let from = block_start.max(shard_start);
            let to = block_end.min(shard_end);
            if from >= to {
                continue;
            }
            let len = (to - from) as usize;
            slices.push(EcSlice {
                shard: u8::try_from(shard).unwrap_or(u8::MAX),
                shard_offset: from - shard_start,
                len,
                out_offset: (from - block_start) as usize,
            });
            covered += len;
        }
        if covered != block_len {
            return Err(ChunkError::Integrity {
                what: "ec block mapping".to_owned(),
                expected: block_len.to_string(),
                actual: covered.to_string(),
            });
        }
        Ok(slices)
    }
}

/// Intersect a file-level half-open range `[range_start, range_end)` with one
/// chunk that starts at `chunk_start` and is `chunk_len` bytes long.
///
/// Returns the chunk-local `(offset, len)` to hand to
/// [`crate::PieceReader::read_range`], or `None` when the range doesn't touch
/// this chunk. The store layer stitches chunks with this; the reader itself
/// only knows one chunk.
pub fn chunk_range(
    chunk_start: u64,
    chunk_len: u32,
    range_start: u64,
    range_end: u64,
) -> Option<(u64, u64)> {
    if range_end <= range_start {
        return None;
    }
    let chunk_end = chunk_start.checked_add(u64::from(chunk_len))?;
    let start = range_start.max(chunk_start);
    let end = range_end.min(chunk_end);
    if start >= end {
        return None;
    }
    Some((start - chunk_start, end - start))
}
