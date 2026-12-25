//! The two-layer engine tying L1, L2 and the fetcher together.
//!
//! Read path: L1 (verified, revision-checked) -> L2 (hash-verified,
//! promoted into L1) -> single-flight network fetch. Concurrent requests
//! for the same block coalesce onto one leader fetch; followers wait on a
//! watch channel and get the same bytes or the same failure (see the
//! `flight` module). If the leader is cancelled the whole flight fails --
//! the next caller simply becomes a new leader, so no correctness is lost,
//! just a wasted fetch.
//!
//! Eviction happens on insert and on explicit request only (`evict_now`).
//! There are no background threads and no timers: moka's maintenance runs
//! lazily on access, L2 eviction runs when a store pushes over budget.
//!
//! The disk layer is an optimisation, so no read depends on it: a block
//! directory the host refuses costs the L2 (see the `l2` module), a store that
//! fails costs a cached copy, and a lookup that fails is a miss. The exception
//! is the group of calls that needs a disk to mean anything -- `put_block` for
//! durability, and the dirty/pinned flags -- which refuse typed instead of
//! answering `false` that a caller would read as "not here".
//!
//! Read-ahead in aggressive mode is inline (awaited before the fetching
//! call returns) rather than a detached warm-up task -- deterministic and
//! bounded by construction, at the price of latency on that read.
//! Fire-and-forget warming belongs to the explicit `prefetch` API (see the
//! `prefetch` module), which the caller drives and can cancel.

use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use s3drive_core::{ByteRange, FileId, Revision};
use tokio::sync::{Mutex, Semaphore};
use tokio_util::sync::CancellationToken;

use crate::config::{CacheConfig, CacheMode};
use crate::disk::PinReport;
use crate::error::CacheError;
use crate::fetcher::{BlockFetchError, BlockFetcher, FetchRequest};
use crate::flight::{Flights, fetch_single_flight};
use crate::key::BlockKey;
use crate::l2::L2;
use crate::metrics::{CacheMetrics, CacheStats};

pub use crate::prefetch::PrefetchReport;

/// Where a served block came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockSource {
    Memory,
    Disk,
    Network,
}

/// One served block: identity, payload and provenance.
#[derive(Debug, Clone)]
pub struct BlockData {
    pub key: BlockKey,
    pub data: Bytes,
    pub source: BlockSource,
}

#[derive(Debug, Clone)]
pub(crate) struct CachedBlock {
    data: Bytes,
    blake3_hex: String,
}

/// The cache. Share it as `Arc<CacheEngine>` across filesystem handles.
pub struct CacheEngine {
    config: CacheConfig,
    pub(crate) l2: L2,
    pub(crate) l1: moka::future::Cache<BlockKey, CachedBlock>,
    fetcher: Arc<dyn BlockFetcher>,
    pub(crate) inflight: Mutex<Flights>,
    pub(crate) prefetch_semaphore: Arc<Semaphore>,
    /// Permits for blocks of one range: a range is assembled from independent
    /// blocks, and this is how many may be on the wire at once. Read-ahead runs
    /// inside the permit its block already holds, so it never takes a second
    /// one (a limit of 1 would deadlock on itself). See the `range` module.
    pub(crate) range_semaphore: Arc<Semaphore>,
    pub(crate) metrics: Arc<CacheMetrics>,
}

impl CacheEngine {
    /// Open (creating if needed) the cache rooted at `root`. The disk index
    /// is rebuilt by scanning sidecars -- see the disk module for the debt
    /// note on that scan.
    ///
    /// An unusable `root` does not fail the open: the engine comes up with L1
    /// and the network only, logs one warn and reports it through
    /// [`CacheEngine::l2_available`]. The cache is an optimisation, so losing
    /// it must cost throughput, not the volume.
    pub async fn open(
        root: impl Into<PathBuf>,
        config: CacheConfig,
        fetcher: Arc<dyn BlockFetcher>,
    ) -> Result<Self, CacheError> {
        config.validate()?;
        let metrics = Arc::new(CacheMetrics::default());
        let l2 = L2::open(root, &config, Arc::clone(&metrics)).await;
        let l1 = moka::future::Cache::builder()
            .weigher(|_key: &BlockKey, value: &CachedBlock| -> u32 {
                u32::try_from(value.data.len()).unwrap_or(u32::MAX)
            })
            .max_capacity(config.effective_l1_capacity())
            .build();
        let permits = config.prefetch_concurrency.max(1);
        let range_permits = config.fetch_concurrency.max(1);
        Ok(Self {
            config,
            l2,
            l1,
            fetcher,
            inflight: Mutex::new(Flights::new()),
            prefetch_semaphore: Arc::new(Semaphore::new(permits)),
            range_semaphore: Arc::new(Semaphore::new(range_permits)),
            metrics,
        })
    }

    pub fn config(&self) -> &CacheConfig {
        &self.config
    }

    pub fn mode(&self) -> CacheMode {
        self.config.mode
    }

    /// Whether the disk layer is in play. `false` means the cache opened
    /// degraded -- the block directory could not be opened, so reads are
    /// served from L1 and the network and nothing read-through is persisted.
    /// See the `l2` module for what still works and what refuses.
    pub fn l2_available(&self) -> bool {
        self.l2.available()
    }

    /// The disk layer, for tests that assert on the L2 directly. Production
    /// code asks [`CacheEngine::l2_available`] and `stats`.
    #[cfg(test)]
    pub(crate) fn disk(&self) -> &crate::disk::DiskCache {
        self.l2
            .disk()
            .expect("this test cache was opened with a working root")
    }

    fn ensure_not_cancelled(token: &CancellationToken) -> Result<(), CacheError> {
        if token.is_cancelled() {
            Err(CacheError::Cancelled)
        } else {
            Ok(())
        }
    }

    async fn store_l1(&self, key: &BlockKey, data: Bytes) {
        let blake3_hex = blake3::hash(&data).to_hex().to_string();
        self.l1
            .insert(key.clone(), CachedBlock { data, blake3_hex })
            .await;
    }

    /// Store fetched bytes per mode policy: L1 always, L2 when the mode
    /// read-through persists. Infallible on purpose -- the bytes are already in
    /// hand, and a cache that cannot keep a copy of them has no business
    /// failing the read that fetched them.
    async fn store_fetched(&self, key: &BlockKey, data: &Bytes) {
        if matches!(
            self.config.mode,
            CacheMode::Standard | CacheMode::AggressivePrefetch
        ) {
            self.persist_fetched(key, data).await;
        }
        self.store_l1(key, data.clone()).await;
    }

    /// Best-effort L2 write on the read path. A refused store is counted as a
    /// write failure and logged once: it costs the cache a block, never the
    /// caller a byte. A full volume, a read-only directory and a budget below
    /// one block all land here.
    async fn persist_fetched(&self, key: &BlockKey, data: &Bytes) {
        let Some(disk) = self.l2.disk() else {
            return;
        };
        let pinned = disk.peek(key).is_some_and(|(_, pinned, _)| pinned);
        if let Err(error) = disk.put(key, data, false, pinned).await {
            self.metrics.write_failure();
            self.l2.fault("store", key, &error);
            return;
        }
        if let Err(error) = disk.evict_to_budget().await {
            self.l2.fault("evict", key, &error);
        }
    }

    async fn fetch_once(
        &self,
        request: &FetchRequest,
        token: &CancellationToken,
    ) -> Result<Bytes, BlockFetchError> {
        self.metrics.fetch();
        if token.is_cancelled() {
            return Err(BlockFetchError::Cancelled);
        }
        // one attempt, always: the retry budget belongs to the store behind
        // the fetcher (see the crate docs), and a second loop here would
        // multiply attempts instead of replacing them.
        self.fetcher.fetch_block(request, token.clone()).await
    }

    /// Leader work for one flight: fetch (with retry), validate size, store
    /// per mode, then aggressive read-ahead. Failures are not cached.
    pub(crate) async fn fetch_and_store(
        &self,
        key: &BlockKey,
        token: &CancellationToken,
        allow_read_ahead: bool,
    ) -> Result<Bytes, CacheError> {
        let data = self.fetch_and_store_once(key, token).await?;
        if allow_read_ahead && self.config.mode == CacheMode::AggressivePrefetch {
            self.read_ahead(key, token).await;
        }
        Ok(data)
    }

    /// Fetch one block and store it per mode, without triggering read-ahead.
    /// Broken out of `fetch_and_store` so `read_ahead` can call it without
    /// an async recursion (read-ahead must never recurse into itself).
    async fn fetch_and_store_once(
        &self,
        key: &BlockKey,
        token: &CancellationToken,
    ) -> Result<Bytes, CacheError> {
        let range = self.config.block_range(key.block_index())?;
        let expected = range.len().unwrap_or(self.config.block_size);
        let request = FetchRequest::new(key.file_id(), key.revision(), range, key.block_index());
        let data = self.fetch_once(&request, token).await?;
        // A body longer than the range is never legitimate. A shorter one is
        // not judged here: the last block of a file is short by definition,
        // and only the fetcher sees the object's total size, which is what
        // separates that from a body that was cut (see `StoreBlockFetcher`).
        if data.len() as u64 > expected {
            return Err(CacheError::InvalidFetchSize {
                expected,
                got: data.len(),
            });
        }
        self.store_fetched(key, &data).await;
        Ok(data)
    }

    async fn read_ahead(&self, key: &BlockKey, token: &CancellationToken) {
        for step in 1..=u64::from(self.config.read_ahead_blocks) {
            if token.is_cancelled() {
                return;
            }
            let Some(next_index) = key.block_index().checked_add(step) else {
                return;
            };
            let neighbour = BlockKey::new(key.file_id(), key.revision(), next_index);
            if self.peek_contains(&neighbour).await {
                continue;
            }
            // Best-effort by definition: a neighbour past EOF, a transient
            // blip, whatever -- the requested block is already served and
            // read-ahead must never fail the read that triggered it.
            let _ = self.fetch_and_store_once(&neighbour, token).await;
        }
    }

    async fn peek_contains(&self, key: &BlockKey) -> bool {
        if self.l1.get(key).await.is_some() {
            return true;
        }
        self.l2.disk().is_some_and(|disk| disk.contains(key))
    }

    /// One L2 lookup. "Not cached here" is the only answer a read path can act
    /// on, so a missing disk layer, an index miss and a block directory that
    /// stopped working all come back the same way: `None`. The network can
    /// still serve the block, and a cache lookup has no business failing a
    /// read.
    async fn block_from_disk(&self, key: &BlockKey) -> Option<Bytes> {
        let disk = self.l2.disk()?;
        match disk.get(key).await {
            Ok(block) => block,
            Err(error) => {
                self.l2.fault("load", key, &error);
                None
            }
        }
    }

    /// Serve one complete block. Revision is part of the key, and the
    /// cached copy is re-checked against it before handing out -- stale
    /// bytes under a newer revision are unreachable by construction.
    pub async fn get_block(
        &self,
        key: &BlockKey,
        token: &CancellationToken,
    ) -> Result<BlockData, CacheError> {
        Self::ensure_not_cancelled(token)?;
        if let Some(cached) = self.l1.get(key).await {
            let verified = blake3::hash(&cached.data).to_hex().to_string() == cached.blake3_hex;
            // Revision equality is guaranteed by key identity: moka returns exactly what was put
            // under this (file_id, revision, block_index) key, so a stale revision can never
            // surface as current. The BLAKE3 re-verify below is the integrity guard.
            if verified {
                self.metrics.hit();
                if let Some(disk) = self.l2.disk() {
                    disk.touch(key);
                }
                return Ok(BlockData {
                    key: key.clone(),
                    data: cached.data,
                    source: BlockSource::Memory,
                });
            }
            self.metrics.hash_failure();
            self.l1.invalidate(key).await;
        }
        if let Some(data) = self.block_from_disk(key).await {
            self.metrics.l2_hit();
            self.store_l1(key, data.clone()).await;
            return Ok(BlockData {
                key: key.clone(),
                data,
                source: BlockSource::Disk,
            });
        }
        self.metrics.miss();
        if self.config.mode == CacheMode::Offline {
            self.metrics.offline_miss();
            return Err(CacheError::OfflineMiss { key: key.clone() });
        }
        // Re-check L1/L2 inside the flight?? No: fetch_and_store is the
        // single writer; a racing caller that just missed both layers joins
        // this flight instead of starting a second fetch.
        let data = fetch_single_flight(self, key, token).await?;
        Ok(BlockData {
            key: key.clone(),
            data,
            source: BlockSource::Network,
        })
    }

    /// Assemble an arbitrary bounded range from blocks. Open-ended ranges
    /// are rejected (assembly needs an end); bytes past EOF simply shorten
    /// the answer, like a read at EOF.
    ///
    /// The blocks are fetched concurrently and spliced in order; see the
    /// `range` module for the concurrency limit, the RAM bound and why the
    /// order is the contract.
    pub async fn get_range(
        &self,
        file_id: FileId,
        revision: &Revision,
        range: ByteRange,
        token: &CancellationToken,
    ) -> Result<Bytes, CacheError> {
        Self::ensure_not_cancelled(token)?;
        self.assemble_range(file_id, revision, range, token).await
    }

    /// Store a block directly -- the staging path for dirty data. Always
    /// persists to L2 (dirty user data must survive a crash regardless of
    /// mode; minimal/offline restrict read-through storage, not writes the
    /// caller explicitly staged). Length must fit one block and the disk
    /// budget as a single entry.
    ///
    /// Unlike a read, this refuses when the cache has no disk layer: the whole
    /// point of the call is durability, and a silent success would claim bytes
    /// that a crash would lose.
    pub async fn put_block(
        &self,
        key: &BlockKey,
        data: Bytes,
        dirty: bool,
    ) -> Result<(), CacheError> {
        if data.len() as u64 > self.config.block_size {
            return Err(CacheError::BlockTooLarge {
                key: key.clone(),
                len: data.len(),
                limit: self.config.block_size,
            });
        }
        let disk = self.l2.disk().ok_or_else(|| self.l2.unavailable())?;
        let pinned = disk.peek(key).is_some_and(|(_, pinned, _)| pinned);
        disk.put(key, &data, dirty, pinned).await?;
        disk.evict_to_budget().await?;
        self.store_l1(key, data).await;
        Ok(())
    }

    /// Mark a cached block dirty (staged but not yet uploaded). Eviction
    /// never touches dirty blocks. Promotes an L1-only block to disk so
    /// the dirty bytes are durable. Returns whether the block was found.
    pub async fn mark_dirty(&self, key: &BlockKey) -> Result<bool, CacheError> {
        let disk = self.l2.disk().ok_or_else(|| self.l2.unavailable())?;
        if disk.set_flags(key, Some(true), None).await? {
            return Ok(true);
        }
        match self.l1.get(key).await {
            Some(cached) => {
                disk.put(key, &cached.data, true, false).await?;
                disk.evict_to_budget().await?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Clear the dirty flag (the block was uploaded/flushed). The block
    /// becomes evictable again; it is not removed here.
    ///
    /// Like [`CacheEngine::mark_dirty`], this refuses with the cache's own
    /// "no disk layer" error when the engine opened degraded: a flag lives on
    /// disk, so `Ok(false)` from here means exactly one thing -- the block is
    /// not in the disk layer -- and never "the disk is missing".
    pub async fn mark_clean(&self, key: &BlockKey) -> Result<bool, CacheError> {
        let disk = self.l2.disk().ok_or_else(|| self.l2.unavailable())?;
        disk.set_flags(key, Some(false), None).await
    }

    /// Pin a block: eviction never touches it, even under budget pressure.
    /// Promotes L1-only blocks to disk, same reasoning as `mark_dirty`.
    pub async fn pin(&self, key: &BlockKey) -> Result<bool, CacheError> {
        let disk = self.l2.disk().ok_or_else(|| self.l2.unavailable())?;
        if disk.set_flags(key, None, Some(true)).await? {
            return Ok(true);
        }
        match self.l1.get(key).await {
            Some(cached) => {
                disk.put(key, &cached.data, false, true).await?;
                disk.evict_to_budget().await?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Remove the pin. The block becomes evictable again.
    ///
    /// Refuses like [`CacheEngine::pin`] when there is no disk layer, so the
    /// pair agrees: `Ok(false)` is "no such block on disk", and a degraded
    /// cache says so with an error instead of a quiet "nothing to do".
    pub async fn unpin(&self, key: &BlockKey) -> Result<bool, CacheError> {
        let disk = self.l2.disk().ok_or_else(|| self.l2.unavailable())?;
        disk.set_flags(key, None, Some(false)).await
    }

    pub fn is_dirty(&self, key: &BlockKey) -> bool {
        self.l2
            .disk()
            .is_some_and(|disk| disk.peek(key).is_some_and(|(dirty, _, _)| dirty))
    }

    pub fn is_pinned(&self, key: &BlockKey) -> bool {
        self.l2
            .disk()
            .is_some_and(|disk| disk.peek(key).is_some_and(|(_, pinned, _)| pinned))
    }

    /// Disk bytes the pinned flag holds right now. A cache with no disk layer
    /// holds nothing.
    pub fn pinned_bytes(&self) -> u64 {
        self.l2.disk().map_or(0, |disk| disk.pinned_bytes())
    }

    /// Pin every block of `file_id` the disk layer holds, whatever revision it
    /// was minted for. This is the call behind a mount's `pins` list and the
    /// online half of `s3drive cache pin`: pinning is per file on purpose,
    /// because "keep this photo" is a statement about a file, not about one
    /// 256 KiB slice of it.
    ///
    /// Blocks that are not on disk are not fetched here -- warming is
    /// [`CacheEngine::prefetch`]'s job, and the two are separate so a caller
    /// can decide to pin what is already there without paying for the rest.
    /// Refuses like [`CacheEngine::pin`] when the engine opened degraded.
    pub async fn pin_blocks_of(&self, file_id: FileId) -> Result<PinReport, CacheError> {
        let disk = self.l2.disk().ok_or_else(|| self.l2.unavailable())?;
        let mut report = PinReport::default();
        for key in disk.keys_of_file(file_id) {
            let Some((dirty, pinned, len)) = disk.peek(&key) else {
                continue;
            };
            report.blocks += 1;
            report.bytes += len;
            if pinned {
                report.unchanged += 1;
                continue;
            }
            if dirty {
                // staged bytes are protected by the dirty flag; a pin would
                // outlive the flush that is meant to free them
                report.skipped_dirty += 1;
                continue;
            }
            if self.pin(&key).await? {
                report.changed += 1;
            } else {
                report.unchanged += 1;
            }
        }
        Ok(report)
    }

    /// Remove the pin from every block of `file_id`, then evict once: the
    /// bytes the pins were holding become candidates again in the same call,
    /// so "unpin" actually gives the disk back instead of only promising to.
    ///
    /// Refuses like [`CacheEngine::unpin`] when there is no disk layer.
    pub async fn unpin_blocks_of(&self, file_id: FileId) -> Result<PinReport, CacheError> {
        let disk = self.l2.disk().ok_or_else(|| self.l2.unavailable())?;
        let mut report = PinReport::default();
        for key in disk.keys_of_file(file_id) {
            let Some((_, pinned, len)) = disk.peek(&key) else {
                continue;
            };
            report.blocks += 1;
            report.bytes += len;
            if !pinned || !self.unpin(&key).await? {
                report.unchanged += 1;
                continue;
            }
            report.changed += 1;
        }
        if report.changed > 0 {
            disk.evict_to_budget().await?;
        }
        Ok(report)
    }

    /// Whether the block is in L1 or L2 right now. No fetch, no promotion.
    pub async fn contains_block(&self, key: &BlockKey) -> bool {
        self.peek_contains(key).await
    }

    /// Invalidate one key in both layers, unconditionally (the caller is
    /// telling us this revision/block is gone). Returns whether anything
    /// was present. Distinct from eviction: protection flags do not stop
    /// an explicit invalidate.
    pub async fn invalidate(&self, key: &BlockKey) -> Result<bool, CacheError> {
        let had_l1 = self.l1.get(key).await.is_some();
        if had_l1 {
            self.l1.invalidate(key).await;
        }
        let had_disk = match self.l2.disk() {
            Some(disk) => disk.remove(key).await?,
            None => false,
        };
        Ok(had_l1 || had_disk)
    }

    /// Run L2 eviction now (also runs automatically on every insert that
    /// pushes over budget). Returns how many blocks were evicted; a cache with
    /// no disk layer has nothing to evict.
    pub async fn evict_now(&self) -> Result<usize, CacheError> {
        match self.l2.disk() {
            Some(disk) => disk.evict_to_budget().await,
            None => Ok(0),
        }
    }

    /// Warm the given blocks with bounded concurrency. See the `prefetch`
    /// module for the windowing and cancellation policy.
    pub async fn prefetch(
        self: &Arc<Self>,
        keys: Vec<BlockKey>,
        token: &CancellationToken,
    ) -> PrefetchReport {
        crate::prefetch::prefetch(self, keys, token).await
    }

    /// Snapshot counters and sizes. Runs moka maintenance first so the L1
    /// size estimate is honest, and republishes the pinned byte total -- the
    /// one cache number a person decides, so it has to show up on the surface
    /// a scraper reads, not only in a struct somebody has to go looking for.
    pub async fn stats(&self) -> CacheStats {
        self.l1.run_pending_tasks().await;
        let (l2_bytes, l2_entries, pinned_bytes) = match self.l2.disk() {
            Some(disk) => (disk.total_bytes(), disk.entry_count(), disk.pinned_bytes()),
            None => (0, 0, 0),
        };
        self.metrics.observe_pinned(pinned_bytes);
        self.metrics.snapshot(
            self.l1.weighted_size(),
            l2_bytes,
            l2_entries,
            pinned_bytes,
            self.config.mode,
            self.l2.available(),
        )
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use s3drive_core::{Etag, FileId, Revision};
    use tokio::sync::Notify;

    use super::*;
    use crate::fetcher::BoxFuture;

    fn rev(value: &str) -> Revision {
        Revision::from_etag(Etag::new(value).unwrap())
    }

    fn file(seed: u8) -> FileId {
        FileId::from_uuid(uuid::Uuid::from_bytes([seed; 16]))
    }

    /// Fetches immediately for every file except `slow`, whose first call
    /// parks until `release` fires -- a stand-in for one block's network
    /// round trip with a handshake instead of a sleep.
    struct GatedFetcher {
        slow: FileId,
        started: Notify,
        release: Notify,
        calls: AtomicUsize,
        block_size: u64,
    }

    impl BlockFetcher for GatedFetcher {
        fn fetch_block<'a>(
            &'a self,
            request: &'a FetchRequest,
            _token: CancellationToken,
        ) -> BoxFuture<'a, Result<Bytes, BlockFetchError>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                if request.file_id() == self.slow {
                    self.started.notify_one();
                    self.release.notified().await;
                }
                Ok(Bytes::from(vec![0x5a; self.block_size as usize]))
            })
        }
    }

    async fn open_engine(block_size: u64, fetcher: Arc<GatedFetcher>) -> (CacheEngine, PathBuf) {
        let root = std::env::temp_dir().join(format!("s3drive-engine-test-{}", FileId::new_v7()));
        let config = CacheConfig::new(
            block_size,
            8 * block_size,
            8 * block_size,
            CacheMode::Standard,
        )
        .unwrap();
        let engine = CacheEngine::open(&root, config, fetcher).await.unwrap();
        (engine, root)
    }

    /// The single-flight map must not be held while a follower waits: a miss
    /// on an unrelated key is not supposed to queue behind somebody else's
    /// network fetch.
    ///
    /// Ordering is explicit, no sleeps: the test takes the map lock first, so
    /// the follower and then the unrelated caller queue in that exact order
    /// behind it (tokio's mutex is FIFO). Once the lock is released the
    /// follower is served first -- and whatever it does next decides whether
    /// the unrelated key can proceed while the slow flight is still open.
    #[tokio::test]
    async fn a_waiting_follower_does_not_block_an_unrelated_key() {
        let block_size = 16;
        let slow_file = file(1);
        let fetcher = Arc::new(GatedFetcher {
            slow: slow_file,
            started: Notify::new(),
            release: Notify::new(),
            calls: AtomicUsize::new(0),
            block_size,
        });
        let (engine, root) = open_engine(block_size, Arc::clone(&fetcher)).await;
        let engine = Arc::new(engine);
        let token = CancellationToken::new();

        let slow_key = BlockKey::new(slow_file, rev("\"v1\""), 0);
        let other_key = BlockKey::new(file(2), rev("\"v1\""), 0);

        // leader: parks inside the fetcher, holding no cache lock
        let leader = {
            let engine = Arc::clone(&engine);
            let key = slow_key.clone();
            let token = token.clone();
            tokio::spawn(async move { engine.get_block(&key, &token).await })
        };
        fetcher.started.notified().await;

        // queue the followers in a known order behind the lock we hold
        let held = engine.inflight.lock().await;
        let follower = {
            let engine = Arc::clone(&engine);
            let key = slow_key.clone();
            let token = token.clone();
            tokio::spawn(async move { engine.get_block(&key, &token).await })
        };
        tokio::task::yield_now().await;
        let other = {
            let engine = Arc::clone(&engine);
            let key = other_key.clone();
            let token = token.clone();
            tokio::spawn(async move { engine.get_block(&key, &token).await })
        };
        tokio::task::yield_now().await;
        drop(held);

        let other_block = tokio::time::timeout(Duration::from_secs(5), other)
            .await
            .expect("a miss on another key must not wait for the slow flight")
            .unwrap()
            .unwrap();
        assert_eq!(other_block.source, BlockSource::Network);

        // the slow flight still has to finish and serve its follower
        fetcher.release.notify_one();
        assert_eq!(leader.await.unwrap().unwrap().source, BlockSource::Network);
        assert_eq!(
            follower.await.unwrap().unwrap().source,
            BlockSource::Network
        );

        let _ = tokio::fs::remove_dir_all(&root).await;
    }

    /// A fetcher that answers only once `parties` calls are in flight at the
    /// same time, and remembers the high-water mark. No sleeps: a wave is a
    /// barrier, so "eight blocks in two waves of four" is a fact, not a race.
    struct WaveFetcher {
        block_size: u64,
        barrier: tokio::sync::Barrier,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        calls: AtomicUsize,
    }

    impl WaveFetcher {
        fn new(parties: usize, block_size: u64) -> Self {
            Self {
                block_size,
                barrier: tokio::sync::Barrier::new(parties),
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl BlockFetcher for WaveFetcher {
        fn fetch_block<'a>(
            &'a self,
            request: &'a FetchRequest,
            _token: CancellationToken,
        ) -> BoxFuture<'a, Result<Bytes, BlockFetchError>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                self.max_in_flight.fetch_max(now, Ordering::SeqCst);
                self.barrier.wait().await;
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                // every byte of a block says which block it is, so the
                // assembled range proves the order too
                Ok(Bytes::from(vec![
                    request.block_index() as u8;
                    self.block_size as usize
                ]))
            })
        }
    }

    /// Eight blocks under a limit of four: two waves, in block order, and
    /// nothing beyond the limit ever on the wire. The barrier makes the waves
    /// real -- a serial range read would never release it, which the timeout
    /// reports as a failure instead of a hung test.
    #[tokio::test]
    async fn a_range_fetches_its_blocks_in_parallel_waves() {
        let block_size = 16u64;
        let limit = 4usize;
        let blocks = 8u64;
        let fetcher = Arc::new(WaveFetcher::new(limit, block_size));
        let root = std::env::temp_dir().join(format!("s3drive-range-test-{}", FileId::new_v7()));
        let config = CacheConfig::new(
            block_size,
            64 * block_size,
            64 * block_size,
            CacheMode::Minimal,
        )
        .unwrap()
        .with_fetch_concurrency(limit)
        .unwrap();
        let engine = CacheEngine::open(&root, config, Arc::clone(&fetcher) as _)
            .await
            .unwrap();
        let range = ByteRange::new(0, blocks * block_size - 1).unwrap();

        let bytes = tokio::time::timeout(
            Duration::from_secs(10),
            engine.get_range(file(9), &rev("\"v1\""), range, &CancellationToken::new()),
        )
        .await
        .expect("a range must fetch its blocks concurrently")
        .unwrap();

        assert_eq!(bytes.len() as u64, blocks * block_size);
        for (index, chunk) in bytes.chunks(block_size as usize).enumerate() {
            assert!(
                chunk.iter().all(|byte| *byte == index as u8),
                "block {index} is not in place"
            );
        }
        assert_eq!(
            fetcher.calls.load(Ordering::SeqCst),
            blocks as usize,
            "one fetch per block, single-flight intact"
        );
        assert_eq!(
            fetcher.max_in_flight.load(Ordering::SeqCst),
            limit,
            "the semaphore is what bounds the wire"
        );
        let _ = tokio::fs::remove_dir_all(&root).await;
    }
}
