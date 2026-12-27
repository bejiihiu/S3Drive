//! Bounded in-process cache of verified chunk blocks.
//!
//! The `ChunkBlockCache`: one 1 MiB block of a chunk,
//! keyed by `(ChunkId, block_index)`. A chunk id is immutable content identity
//! (copy-on-write always writes a new id), so a cached block never needs
//! invalidation — a hit is the same bytes the chunk digest promised.
//!
//! The budget is bytes, not entries: a full 1 MiB block and a shorter last
//! block compete for the same budget. `0` disables the cache completely (no
//! lookups, no inserts, no counters). An entry larger than the whole budget is
//! simply not cached rather than evicting everything and still not fitting.
//!
//! Every insert goes through [`BlockCache::insert_verified`] and re-checks the
//! block digest, so the cache can never hold bytes that did not verify — the
//! reader verifies before calling, and the cache does not take that on trust.
//! The lock is a plain `Mutex` held for a hash map/queue update only; it is
//! never held across an await, and there are no background tasks or timers.
//!
//! Single-flight is deliberately not implemented here: two concurrent misses
//! for the same block each fetch it, bounded by the reader's
//! `read_concurrency`. The fs layer has its own single-flight cache; this one
//! stays a small, lock-cheap block store.

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, PoisonError};

use bytes::Bytes;
use s3drive_manifest::ChunkId;

use crate::digests::verify_block_digest;
use crate::errors::ChunkError;

/// Point-in-time copy of the block cache counters and occupancy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheStats {
    /// Lookups served from the cache.
    pub hits: u64,
    /// Lookups that had nothing for the key.
    pub misses: u64,
    /// Entries dropped to stay within the byte budget.
    pub evictions: u64,
    /// Bytes currently held by cached blocks.
    pub bytes: usize,
    /// Number of cached blocks.
    pub entries: usize,
    /// Configured byte budget (`0` when the cache is off).
    pub capacity_bytes: usize,
}

/// Byte-bounded LRU cache of verified chunk blocks.
///
/// Thread-safe: all state lives behind one `Mutex`, snapshots are taken under
/// it, and no method awaits. Cloning the `Arc` around it is how readers share
/// one cache.
#[derive(Debug)]
pub struct BlockCache {
    capacity_bytes: usize,
    inner: Mutex<Inner>,
}

/// The cache's long-standing name; same type as [`BlockCache`].
pub type ChunkBlockCache = BlockCache;

/// One key is one block of one immutable chunk.
type Key = (ChunkId, usize);

#[derive(Debug)]
struct Entry {
    data: Bytes,
    /// Last-access stamp; entries in `order` whose stamp no longer matches
    /// are stale leftovers and get skipped on eviction.
    tick: u64,
}

#[derive(Debug, Default)]
struct Inner {
    entries: HashMap<Key, Entry>,
    /// FIFO with lazy re-insertion on hit: the front that still matches its
    /// entry's tick is the least recently used block.
    order: VecDeque<(Key, u64)>,
    tick: u64,
    bytes: usize,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl BlockCache {
    /// Create a cache with a byte budget. `0` disables it.
    pub fn new(capacity_bytes: usize) -> Self {
        Self {
            capacity_bytes,
            inner: Mutex::new(Inner::default()),
        }
    }

    /// The configured byte budget.
    pub fn capacity_bytes(&self) -> usize {
        self.capacity_bytes
    }

    /// Is the cache switched on (budget above zero)?
    pub fn enabled(&self) -> bool {
        self.capacity_bytes > 0
    }

    /// Look a block up. A disabled cache never reports a hit or a miss.
    pub fn get(&self, chunk: &ChunkId, block_index: usize) -> Option<Bytes> {
        if self.capacity_bytes == 0 {
            return None;
        }
        let mut inner = lock(&self.inner);
        let key = (chunk.clone(), block_index);
        if !inner.entries.contains_key(&key) {
            inner.misses += 1;
            drop(inner);
            crate::observe::block_cache_miss();
            return None;
        }
        inner.tick = inner.tick.wrapping_add(1);
        let tick = inner.tick;
        let data = {
            let entry = inner.entries.get_mut(&key)?;
            entry.tick = tick;
            entry.data.clone()
        };
        inner.order.push_back((key, tick));
        inner.hits += 1;
        drop(inner);
        crate::observe::block_cache_hit();
        Some(data)
    }

    /// Verify `data` against `expected_digest` and store it under
    /// `(chunk, block_index)`.
    ///
    /// Returns `Ok(false)` when the cache is disabled or the buffer is larger
    /// than the whole budget (nothing was stored). Returns
    /// [`ChunkError::Integrity`] when the digest does not match, leaving the
    /// cache exactly as it was.
    ///
    /// # Errors
    ///
    /// [`ChunkError::Integrity`] when `data` does not hash to
    /// `expected_digest`.
    pub fn insert_verified(
        &self,
        chunk: &ChunkId,
        block_index: usize,
        data: Bytes,
        expected_digest: &[u8; 32],
    ) -> Result<bool, ChunkError> {
        if self.capacity_bytes == 0 {
            return Ok(false);
        }
        verify_block_digest(&data, expected_digest)?;
        if data.len() > self.capacity_bytes {
            return Ok(false);
        }

        let mut inner = lock(&self.inner);
        let key = (chunk.clone(), block_index);
        if let Some(old) = inner.entries.remove(&key) {
            inner.bytes = inner.bytes.saturating_sub(old.data.len());
        }
        inner.tick = inner.tick.wrapping_add(1);
        let tick = inner.tick;
        inner.bytes += data.len();
        inner.entries.insert(key.clone(), Entry { data, tick });
        inner.order.push_back((key, tick));
        evict(&mut inner, self.capacity_bytes);
        Ok(true)
    }

    /// Bytes currently held.
    pub fn bytes(&self) -> usize {
        lock(&self.inner).bytes
    }

    /// Number of cached blocks.
    pub fn len(&self) -> usize {
        lock(&self.inner).entries.len()
    }

    /// True when no block is cached.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Snapshot of the counters and occupancy.
    pub fn stats(&self) -> CacheStats {
        let inner = lock(&self.inner);
        CacheStats {
            hits: inner.hits,
            misses: inner.misses,
            evictions: inner.evictions,
            bytes: inner.bytes,
            entries: inner.entries.len(),
            capacity_bytes: self.capacity_bytes,
        }
    }
}

fn lock(inner: &Mutex<Inner>) -> std::sync::MutexGuard<'_, Inner> {
    inner.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Drop least recently used entries until the byte budget holds.
fn evict(inner: &mut Inner, capacity_bytes: usize) {
    while inner.bytes > capacity_bytes {
        let Some((key, tick)) = inner.order.pop_front() else {
            break;
        };
        let alive = inner
            .entries
            .get(&key)
            .is_some_and(|entry| entry.tick == tick);
        if !alive {
            continue;
        }
        if let Some(removed) = inner.entries.remove(&key) {
            inner.bytes = inner.bytes.saturating_sub(removed.data.len());
            inner.evictions += 1;
        }
    }
}
