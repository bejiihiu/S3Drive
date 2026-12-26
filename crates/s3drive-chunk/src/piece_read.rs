//! Piece reader: verified 1 MiB block reads of one chunk, raw or ec-4-2.
//!
//! The reader sits below the chunk store and above the member adapters. It
//! owns the rules of design §5.2 step 5 and §5.13 for one chunk:
//!
//! - every served block is verified against `chunks.block_digests` — there is
//!   no path that returns unverified bytes, and a block enters the cache only
//!   after it verified;
//! - raw chunks try their pieces in [`s3drive_replication::pieces::read_order`]
//!   (reachable before unreachable, verified before unverified, primary before
//!   replica, health, latency, member), falling back to the next copy on a
//!   length/size/digest/transport failure;
//! - ec-4-2 chunks read the needed slice of the data shard directly when it
//!   is available (one bounded GET for a normal block), and fall back to
//!   reconstructing the chunk from any four shards whose checksums verify
//!   before the Reed-Solomon decoder sees them;
//! - the in-process [`BlockCache`] is consulted first (key
//!   `(ChunkId, block_index)`), and `read_range` over several blocks fetches
//!   them concurrently, bounded by `read_concurrency`.
//!
//! Zero-byte rules: `read_range(chunk, 0, _)` on a zero-size chunk or any
//! zero-length request returns empty bytes with no member call (never 416);
//! a range that reaches past the chunk's end is clipped to the end (short only
//! at EOF), and a range starting past the chunk is
//! [`ChunkError::InvalidRange`].
//!
//! Failure classification: all candidates broken at the integrity level →
//! [`ChunkError::Integrity`]; candidates exist but none could be used and no
//! integrity failure was seen → [`ChunkError::Unavailable`]; nothing holds
//! bytes (or fewer than four EC shards exist when reconstruction is needed) →
//! [`ChunkError::Unrecoverable`]. Cancellation is checked before work, between
//! candidates and between blocks and surfaces as [`ChunkError::Cancelled`].
//!
//! This module reads inside one chunk only; stitching chunks of a file is the
//! store's job. [`chunk_range`] is the intersection helper for that layer.

mod ec;
mod fetch;
mod shape;

use std::sync::Arc;

use bytes::Bytes;
use futures_util::StreamExt as _;
use s3drive_catalog::pool::{ChunkEncoding as RowEncoding, ChunkRow, PieceRole, PieceRow};
use s3drive_fleet::Fleet;
use s3drive_manifest::BLOCK_SIZE;
use s3drive_pool::{MemberId, MemberLifecycle};
use s3drive_replication::MemberHealthMap;
use s3drive_replication::ec::SHARDS;
use s3drive_replication::pieces::read_order;
use s3drive_storage::ObjectStore;
use tokio_util::sync::CancellationToken;

use crate::cache::{BlockCache, CacheStats};
use crate::errors::ChunkError;

pub use shape::chunk_range;

/// Resolves a member id to its adapter for the read path.
///
/// Production passes [`Fleet`] (which implements this); tests pass a small map
/// of member ids to fake stores. A member that is detached, unknown or
/// otherwise unusable answers `None` and its pieces are skipped as
/// unavailable.
pub trait ReadMembers: Send + Sync {
    /// Adapter of `member`, when the member can be asked for bytes.
    fn store(&self, member: &MemberId) -> Option<Arc<dyn ObjectStore>>;
}

impl ReadMembers for Fleet {
    fn store(&self, member: &MemberId) -> Option<Arc<dyn ObjectStore>> {
        let member = self.member(member)?;
        if member.lifecycle() == MemberLifecycle::Detached {
            return None;
        }
        Some(Arc::clone(member.store()))
    }
}

/// Optional latency lookup for piece ordering: microseconds per member.
///
/// The reader never measures latency itself; a caller with recent samples
/// passes a hook and `read_order` uses it as the tie-break after health.
pub type LatencyFn = dyn Fn(&MemberId) -> Option<u32> + Send + Sync;

/// The name design §3.1 uses for the reader; same type.
pub type ChunkReader = PieceReader;

/// Callback for a confirmed integrity failure of one piece copy.
///
/// The reader holds no catalog: the store hands in a sink that records the
/// copy as stale so degraded status, GC and repair can see it. Called only
/// when the member answered bytes that failed the expected length, total
/// size, block digest or piece checksum — never on transport failures, 404 or
/// cancellation.
pub trait PieceHealth: Send + Sync {
    /// Record the copy behind `row` as corrupt.
    fn mark_stale(&self, row: &PieceRow);
}

/// Facing of the chunk engine: reads verified blocks/ranges of one chunk from
/// its pieces, through the optional block cache.
pub struct PieceReader {
    members: Arc<dyn ReadMembers>,
    cache: Arc<BlockCache>,
    read_concurrency: usize,
    health: Option<Arc<dyn PieceHealth>>,
}

impl PieceReader {
    /// Build a reader over member adapters and a block cache.
    ///
    /// `read_concurrency` bounds how many blocks of one multi-block
    /// `read_range` are in flight at once; values below 1 are treated as 1
    /// (the policy already validates the real range).
    pub fn new(
        members: Arc<dyn ReadMembers>,
        cache: Arc<BlockCache>,
        read_concurrency: usize,
    ) -> Self {
        Self {
            members,
            cache,
            read_concurrency: read_concurrency.max(1),
            health: None,
        }
    }

    /// Attach a health sink notified when a copy is proven corrupt.
    #[must_use]
    pub fn with_health(mut self, health: Arc<dyn PieceHealth>) -> Self {
        self.health = Some(health);
        self
    }

    /// Notify the health sink that `row`'s bytes failed verification.
    pub(super) fn note_corrupt(&self, row: &PieceRow) {
        if let Some(health) = &self.health {
            health.mark_stale(row);
        }
    }

    /// The block cache this reader fills (shared with the store for stats).
    pub fn cache(&self) -> &Arc<BlockCache> {
        &self.cache
    }

    /// Snapshot of the block cache counters.
    pub fn cache_stats(&self) -> CacheStats {
        self.cache.stats()
    }

    /// Configured concurrent block fetches per multi-block range.
    pub fn read_concurrency(&self) -> usize {
        self.read_concurrency
    }

    /// A reader over the same members and the same block cache with another
    /// block concurrency bound. The store uses it to keep the total in-flight
    /// fetches across several chunks within one `read_concurrency` budget.
    #[must_use]
    pub fn with_concurrency(&self, read_concurrency: usize) -> Self {
        Self {
            members: Arc::clone(&self.members),
            cache: Arc::clone(&self.cache),
            read_concurrency: read_concurrency.max(1),
            health: self.health.clone(),
        }
    }

    fn store_for(&self, member: &MemberId) -> Option<Arc<dyn ObjectStore>> {
        self.members.store(member)
    }

    /// Read one verified 1 MiB block (the last block may be shorter) of a
    /// chunk.
    ///
    /// A cache hit returns immediately with one member call count of zero;
    /// a miss fetches through the chunk's encoding (raw copy ladder or EC
    /// direct/reconstruct), verifies the block against
    /// `chunks.block_digests[block_index]` and only then inserts it into the
    /// cache.
    ///
    /// # Errors
    ///
    /// - [`ChunkError::Cancelled`] before any member call or between copies;
    /// - [`ChunkError::Integrity`] for a bad chunk row, a block index out of
    ///   range, or every copy failing verification;
    /// - [`ChunkError::Unavailable`] when copies exist but none could be
    ///   fetched and nothing was corrupt;
    /// - [`ChunkError::Unrecoverable`] when no piece holds bytes;
    /// - Cargo's shared errors (`Manifest`, `Erasure`, `Storage`) as
    ///   appropriate.
    pub async fn read_block(
        &self,
        chunk: &ChunkRow,
        pieces: &[PieceRow],
        health: &MemberHealthMap,
        latency: Option<&LatencyFn>,
        block_index: usize,
        cancel: CancellationToken,
    ) -> Result<Bytes, ChunkError> {
        check_cancel(&cancel)?;
        let shape = shape::ChunkShape::parse(chunk)?;
        if shape.block_len(block_index).is_none() {
            return Err(ChunkError::Integrity {
                what: "block index".to_owned(),
                expected: format!("0..{}", shape.block_count()),
                actual: block_index.to_string(),
            });
        }
        let ordered = ordered_pieces(chunk, pieces, health, latency);
        self.block_cached(&shape, chunk, &ordered, block_index, &cancel)
            .await
    }

    /// Read `len` bytes starting at `offset` inside one chunk.
    ///
    /// The result is clipped to the chunk's end: fewer bytes are returned only
    /// at EOF. `len == 0` or an offset exactly at the chunk's end returns
    /// empty bytes without touching a member or the cache; an offset past the
    /// chunk's end is [`ChunkError::InvalidRange`]. A zero-size chunk behaves
    /// like an empty object: offset 0 returns empty bytes (never 416), any
    /// positive offset is invalid.
    ///
    /// Blocks are read whole (1 MiB, cache-keyed) and sliced; a range across
    /// several blocks fetches them concurrently, bounded by
    /// [`Self::read_concurrency`], and reassembles them in order.
    ///
    /// # Errors
    ///
    /// As [`Self::read_block`], plus [`ChunkError::InvalidRange`] for an
    /// offset past the chunk's end.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_range(
        &self,
        chunk: &ChunkRow,
        pieces: &[PieceRow],
        health: &MemberHealthMap,
        latency: Option<&LatencyFn>,
        offset: u64,
        len: u64,
        cancel: CancellationToken,
    ) -> Result<Bytes, ChunkError> {
        check_cancel(&cancel)?;
        let shape = shape::ChunkShape::parse(chunk)?;
        if shape.size == 0 {
            if offset > 0 {
                return Err(ChunkError::InvalidRange {
                    offset,
                    len,
                    size: 0,
                });
            }
            return Ok(Bytes::new());
        }
        let size = u64::from(shape.size);
        if offset > size {
            return Err(ChunkError::InvalidRange { offset, len, size });
        }
        if len == 0 {
            return Ok(Bytes::new());
        }
        // offset <= size and size <= 64 MiB: `size - offset` cannot overflow,
        // and `offset + take` stays inside the chunk.
        let take = len.min(size - offset);
        if take == 0 {
            return Ok(Bytes::new());
        }
        let block_bytes = u64::from(BLOCK_SIZE);
        let first_block = (offset / block_bytes) as usize;
        let last_block = ((offset + take - 1) / block_bytes) as usize;
        let ordered = ordered_pieces(chunk, pieces, health, latency);

        if first_block == last_block {
            let block = self
                .block_cached(&shape, chunk, &ordered, first_block, &cancel)
                .await?;
            let start = (offset % block_bytes) as usize;
            let end = start.saturating_add(take as usize);
            if end > block.len() {
                return Err(ChunkError::Integrity {
                    what: format!("block {first_block} length"),
                    expected: format!("at least {end} bytes"),
                    actual: block.len().to_string(),
                });
            }
            return Ok(block.slice(start..end));
        }

        let child = cancel.child_token();
        let concurrency = self.read_concurrency;
        let blocks: Vec<usize> = (first_block..=last_block).collect();
        let child_ref = &child;
        let shape_ref = &shape;
        let ordered_ref = &ordered;
        let fetch_one = move |index: usize| async move {
            let block = self
                .block_cached(shape_ref, chunk, ordered_ref, index, child_ref)
                .await?;
            Ok::<(usize, Bytes), ChunkError>((index, block))
        };
        let mut stream = futures_util::stream::iter(blocks.iter().copied().map(fetch_one))
            .buffer_unordered(concurrency);
        let mut fetched: Vec<(usize, Bytes)> = Vec::with_capacity(blocks.len());
        while let Some(result) = stream.next().await {
            match result {
                Ok(pair) => fetched.push(pair),
                Err(error) => {
                    child.cancel();
                    return Err(error);
                }
            }
        }
        fetched.sort_by_key(|(index, _)| *index);

        let range_end = offset + take;
        let mut out = Vec::with_capacity(take as usize);
        for (index, block) in fetched {
            let block_start = block_bytes * index as u64;
            let from = offset.max(block_start);
            let to = range_end.min(block_start + block.len() as u64);
            if from >= to {
                continue;
            }
            let start = (from - block_start) as usize;
            let end = (to - block_start) as usize;
            out.extend_from_slice(&block[start..end]);
        }
        if out.len() != take as usize {
            return Err(ChunkError::Integrity {
                what: "range assembly".to_owned(),
                expected: take.to_string(),
                actual: out.len().to_string(),
            });
        }
        Ok(Bytes::from(out))
    }

    /// Read the whole chunk (all blocks, reassembled in order).
    ///
    /// # Errors
    ///
    /// As [`Self::read_range`].
    pub async fn read_chunk(
        &self,
        chunk: &ChunkRow,
        pieces: &[PieceRow],
        health: &MemberHealthMap,
        latency: Option<&LatencyFn>,
        cancel: CancellationToken,
    ) -> Result<Bytes, ChunkError> {
        self.read_range(chunk, pieces, health, latency, 0, chunk.size, cancel)
            .await
    }

    /// Cache lookup, fetch, verify, store — the one place a block becomes
    /// readable.
    async fn block_cached(
        &self,
        shape: &shape::ChunkShape,
        chunk: &ChunkRow,
        ordered: &[PieceRow],
        block_index: usize,
        cancel: &CancellationToken,
    ) -> Result<Bytes, ChunkError> {
        check_cancel(cancel)?;
        let Some(expected_len) = shape.block_len(block_index) else {
            return Err(ChunkError::Integrity {
                what: "block index".to_owned(),
                expected: format!("0..{}", shape.block_count()),
                actual: block_index.to_string(),
            });
        };
        if let Some(cached) = self.cache.get(&shape.id, block_index)
            && cached.len() == expected_len
        {
            return Ok(cached);
        }
        let data = match shape.encoding {
            RowEncoding::Raw => {
                fetch::fetch_raw_block(self, shape, ordered, block_index, cancel).await?
            }
            RowEncoding::Ec42 => {
                ec::fetch_ec_block(self, shape, chunk, ordered, block_index, cancel).await?
            }
        };
        if let Some(digest) = shape.block_digest(block_index) {
            self.cache
                .insert_verified(&shape.id, block_index, data.clone(), digest)?;
        }
        Ok(data)
    }
}

/// Build the health map the replication reader expects from a live fleet:
/// every member the fleet holds, with the health it currently reports.
pub fn fleet_health_map(fleet: &Fleet) -> MemberHealthMap {
    let mut health = MemberHealthMap::new();
    for member in fleet.members() {
        health.set(member.id(), member.health());
    }
    health
}

/// Filter pieces to the chunk/encoding in question and put them in
/// `read_order` (best copy first). A missing row is excluded by `read_order`;
/// rows of another chunk or of the wrong role are excluded here so a corrupt
/// row can never point the reader at someone else's object.
fn ordered_pieces(
    chunk: &ChunkRow,
    pieces: &[PieceRow],
    health: &MemberHealthMap,
    latency: Option<&LatencyFn>,
) -> Vec<PieceRow> {
    let rows: Vec<PieceRow> = pieces
        .iter()
        .filter(|row| row.chunk_id == chunk.id && role_matches(chunk.encoding, row))
        .cloned()
        .collect();
    let order = read_order(&rows, health, &|member| {
        latency.and_then(|measure| measure(member))
    });
    order
        .into_iter()
        .filter_map(|index| rows.get(index).cloned())
        .collect()
}

/// Does a piece row belong to a chunk of this encoding?
fn role_matches(encoding: RowEncoding, row: &PieceRow) -> bool {
    match encoding {
        RowEncoding::Raw => row.role != PieceRole::Shard && row.piece_index == 0,
        RowEncoding::Ec42 => row.role == PieceRole::Shard && row.piece_index < SHARDS,
    }
}

/// Fail fast on a cancelled token before starting work.
fn check_cancel(cancel: &CancellationToken) -> Result<(), ChunkError> {
    if cancel.is_cancelled() {
        Err(ChunkError::Cancelled)
    } else {
        Ok(())
    }
}
