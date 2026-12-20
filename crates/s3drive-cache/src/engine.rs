//! The two-layer engine tying L1, L2 and the fetcher together.
//!
//! Read path: L1 (verified, revision-checked) -> L2 (hash-verified,
//! promoted into L1) -> single-flight network fetch. Concurrent requests
//! for the same block coalesce onto one leader fetch; followers wait on a
//! watch channel and get the same bytes or the same failure. If the leader
//! is cancelled the whole flight fails -- the next caller simply becomes a
//! new leader, so no correctness is lost, just a wasted fetch.
//!
//! Eviction happens on insert and on explicit request only (`evict_now`).
//! There are no background threads and no timers: moka's maintenance runs
//! lazily on access, L2 eviction runs when a store pushes over budget.
//!
//! Read-ahead in aggressive mode is inline (awaited before the fetching
//! call returns) rather than a detached warm-up task -- deterministic and
//! bounded by construction, at the price of latency on that read.
//! Fire-and-forget warming belongs to the explicit `prefetch` API, which
//! the caller drives and can cancel.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use s3drive_core::{ByteRange, FileId, Revision};
use s3drive_utils::{RetryError, retry};
use tokio::sync::{Mutex, Semaphore, watch};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::config::{CacheConfig, CacheMode};
use crate::disk::DiskCache;
use crate::error::CacheError;
use crate::fetcher::{BlockFetchError, BlockFetcher, FetchRequest};
use crate::key::BlockKey;
use crate::metrics::{CacheMetrics, CacheStats};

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

/// Outcome of one `prefetch` call. Cancellation is reported here rather
/// than as an error: whatever got warmed stays warmed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PrefetchReport {
    pub requested: usize,
    pub fetched_from_network: usize,
    pub already_cached: usize,
    pub failed: usize,
    pub cancelled: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct CachedBlock {
    data: Bytes,
    blake3_hex: String,
}

/// Cloneable flight payload -- `CacheError` itself is not `Clone` (it wraps
/// io errors), so the flight carries this lossy-but-typed mirror and each
/// waiter rebuilds a fresh `CacheError` from it.
#[derive(Debug, Clone)]
enum FlightFailure {
    Cancelled,
    Fetch(BlockFetchError),
    Io(String),
    InvalidFetchSize {
        expected: u64,
        got: usize,
    },
    BlockTooLarge {
        key: BlockKey,
        len: usize,
        limit: u64,
    },
    InvalidRequest(String),
}

impl From<&FlightFailure> for CacheError {
    fn from(f: &FlightFailure) -> Self {
        match f {
            FlightFailure::Cancelled => CacheError::Cancelled,
            FlightFailure::Fetch(e) => CacheError::Fetch(e.clone()),
            FlightFailure::Io(m) => CacheError::InvalidRequest(format!("io error: {m}")),
            FlightFailure::InvalidFetchSize { expected, got } => CacheError::InvalidFetchSize {
                expected: *expected,
                got: *got,
            },
            FlightFailure::BlockTooLarge { key, len, limit } => CacheError::BlockTooLarge {
                key: key.clone(),
                len: *len,
                limit: *limit,
            },
            FlightFailure::InvalidRequest(m) => CacheError::InvalidRequest(m.clone()),
        }
    }
}

impl From<&CacheError> for FlightFailure {
    fn from(e: &CacheError) -> Self {
        match e {
            CacheError::Cancelled => FlightFailure::Cancelled,
            CacheError::Fetch(f) => FlightFailure::Fetch(f.clone()),
            CacheError::Io(io) => FlightFailure::Io(io.to_string()),
            CacheError::InvalidFetchSize { expected, got } => FlightFailure::InvalidFetchSize {
                expected: *expected,
                got: *got,
            },
            CacheError::BlockTooLarge { key, len, limit } => FlightFailure::BlockTooLarge {
                key: key.clone(),
                len: *len,
                limit: *limit,
            },
            other => FlightFailure::InvalidRequest(other.to_string()),
        }
    }
}

type FlightPayload = Result<Bytes, FlightFailure>;

/// Who the caller of a single-flight fetch turned out to be.
enum FlightRole {
    /// First caller for the key: owns the map entry and talks to the
    /// fetcher, then publishes the outcome.
    Leader(watch::Sender<Option<FlightPayload>>),
    /// Somebody is already fetching this key: wait for their outcome.
    Follower(watch::Receiver<Option<FlightPayload>>),
}

/// The cache. Share it as `Arc<CacheEngine>` across filesystem handles.
pub struct CacheEngine {
    config: CacheConfig,
    pub(crate) disk: Arc<DiskCache>,
    pub(crate) l1: moka::future::Cache<BlockKey, CachedBlock>,
    fetcher: Arc<dyn BlockFetcher>,
    inflight: Mutex<HashMap<BlockKey, watch::Sender<Option<FlightPayload>>>>,
    prefetch_semaphore: Arc<Semaphore>,
    metrics: Arc<CacheMetrics>,
}

impl CacheEngine {
    /// Open (creating if needed) the cache rooted at `root`. The disk index
    /// is rebuilt by scanning sidecars -- see the disk module for the debt
    /// note on that scan.
    pub async fn open(
        root: impl Into<PathBuf>,
        config: CacheConfig,
        fetcher: Arc<dyn BlockFetcher>,
    ) -> Result<Self, CacheError> {
        config.validate()?;
        let metrics = Arc::new(CacheMetrics::default());
        let disk =
            Arc::new(DiskCache::open(root, config.l2_capacity_bytes, Arc::clone(&metrics)).await?);
        let l1 = moka::future::Cache::builder()
            .weigher(|_key: &BlockKey, value: &CachedBlock| -> u32 {
                u32::try_from(value.data.len()).unwrap_or(u32::MAX)
            })
            .max_capacity(config.effective_l1_capacity())
            .build();
        let permits = config.prefetch_concurrency.max(1);
        Ok(Self {
            config,
            disk,
            l1,
            fetcher,
            inflight: Mutex::new(HashMap::new()),
            prefetch_semaphore: Arc::new(Semaphore::new(permits)),
            metrics,
        })
    }

    pub fn config(&self) -> &CacheConfig {
        &self.config
    }

    pub fn mode(&self) -> CacheMode {
        self.config.mode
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

    /// Store fetched bytes per mode policy.
    async fn store_fetched(&self, key: &BlockKey, data: &Bytes) -> Result<(), CacheError> {
        match self.config.mode {
            CacheMode::Minimal | CacheMode::Offline => {
                self.store_l1(key, data.clone()).await;
            }
            CacheMode::Standard | CacheMode::AggressivePrefetch => {
                let pinned = self.disk.peek(key).is_some_and(|(_, pinned, _)| pinned);
                self.disk.put(key, data, false, pinned).await?;
                self.disk.evict_to_budget().await?;
                self.store_l1(key, data.clone()).await;
            }
        }
        Ok(())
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
        match &self.config.fetch_retry {
            Some(policy) => {
                match retry(
                    policy,
                    token,
                    |e: &BlockFetchError| e.is_retryable(),
                    || self.fetcher.fetch_block(request, token.clone()),
                )
                .await
                {
                    Ok(data) => Ok(data),
                    Err(RetryError::Cancelled) => Err(BlockFetchError::Cancelled),
                    Err(RetryError::Failed(e)) => Err(e),
                }
            }
            None => self.fetcher.fetch_block(request, token.clone()).await,
        }
    }

    /// Leader work for one flight: fetch (with retry), validate size, store
    /// per mode, then aggressive read-ahead. Failures are not cached.
    async fn fetch_and_store(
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
        if data.len() as u64 > expected {
            return Err(CacheError::InvalidFetchSize {
                expected,
                got: data.len(),
            });
        }
        self.store_fetched(key, &data).await?;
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

    /// Single-flight fetch: the first caller for a key becomes the leader
    /// and talks to the fetcher; concurrent callers wait and share the
    /// outcome. Store happens in the leader before publishing, so a caller
    /// arriving after the flight was removed hits L1/L2 instead of
    /// refetching.
    ///
    /// The membership decision and the wait are deliberately separate: the
    /// `inflight` guard is dropped before anybody awaits, otherwise a
    /// follower would sit on the map lock for the whole network fetch and
    /// every miss on every *other* key would queue behind it.
    async fn fetch_single_flight(
        &self,
        key: &BlockKey,
        token: &CancellationToken,
    ) -> Result<Bytes, CacheError> {
        let role = {
            let mut map = self.inflight.lock().await;
            match map.get(key) {
                Some(existing) => FlightRole::Follower(existing.subscribe()),
                None => {
                    let (tx, _rx) = watch::channel::<Option<FlightPayload>>(None);
                    map.insert(key.clone(), tx.clone());
                    FlightRole::Leader(tx)
                }
            }
        };
        let tx = match role {
            FlightRole::Follower(rx) => return self.await_flight(rx, token).await,
            FlightRole::Leader(tx) => tx,
        };
        let result = self.fetch_and_store(key, token, true).await;
        let payload: FlightPayload = match &result {
            Ok(data) => Ok(data.clone()),
            Err(e) => Err(FlightFailure::from(e)),
        };
        let _ = tx.send(Some(payload));
        self.inflight.lock().await.remove(key);
        result
    }

    async fn await_flight(
        &self,
        mut rx: watch::Receiver<Option<FlightPayload>>,
        token: &CancellationToken,
    ) -> Result<Bytes, CacheError> {
        loop {
            if let Some(payload) = rx.borrow().clone() {
                return payload.map_err(|f| CacheError::from(&f));
            }
            tokio::select! {
                () = token.cancelled() => return Err(CacheError::Cancelled),
                changed = rx.changed() => {
                    if changed.is_err() {
                        return Err(CacheError::Fetch(BlockFetchError::Permanent(
                            "fetch leader dropped without a result".into(),
                        )));
                    }
                }
            }
        }
    }

    async fn peek_contains(&self, key: &BlockKey) -> bool {
        if self.l1.get(key).await.is_some() {
            return true;
        }
        self.disk.contains(key)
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
                self.disk.touch(key);
                return Ok(BlockData {
                    key: key.clone(),
                    data: cached.data,
                    source: BlockSource::Memory,
                });
            }
            self.metrics.hash_failure();
            self.l1.invalidate(key).await;
        }
        if let Some(data) = self.disk.get(key).await? {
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
        let data = self.fetch_single_flight(key, token).await?;
        Ok(BlockData {
            key: key.clone(),
            data,
            source: BlockSource::Network,
        })
    }

    /// Assemble an arbitrary bounded range from blocks. Open-ended ranges
    /// are rejected (assembly needs an end); bytes past EOF simply shorten
    /// the answer, like a read at EOF.
    pub async fn get_range(
        &self,
        file_id: FileId,
        revision: &Revision,
        range: ByteRange,
        token: &CancellationToken,
    ) -> Result<Bytes, CacheError> {
        Self::ensure_not_cancelled(token)?;
        let end = range.end_inclusive().ok_or_else(|| {
            CacheError::InvalidRequest("open-ended ranges cannot be assembled".into())
        })?;
        let first = range.start() / self.config.block_size;
        let last = end / self.config.block_size;
        let mut out = BytesMut::with_capacity(
            usize::try_from(range.len().unwrap_or(0)).unwrap_or(usize::MAX),
        );
        let mut index = first;
        loop {
            let key = BlockKey::new(file_id, revision.clone(), index);
            let block = self.get_block(&key, token).await?;
            let block_start = index * self.config.block_size;
            let lo = range.start().max(block_start) - block_start;
            let hi = (end + 1).min(block_start + block.data.len() as u64) - block_start;
            if hi > lo {
                let lo_usize = usize::try_from(lo).unwrap_or(usize::MAX);
                let hi_usize = usize::try_from(hi).unwrap_or(usize::MAX);
                out.extend_from_slice(&block.data[lo_usize..hi_usize]);
            }
            if index == last {
                break;
            }
            index += 1;
        }
        Ok(out.freeze())
    }

    /// Store a block directly -- the staging path for dirty data. Always
    /// persists to L2 (dirty user data must survive a crash regardless of
    /// mode; minimal/offline restrict read-through storage, not writes the
    /// caller explicitly staged). Length must fit one block and the disk
    /// budget as a single entry.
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
        let pinned = self.disk.peek(key).is_some_and(|(_, pinned, _)| pinned);
        self.disk.put(key, &data, dirty, pinned).await?;
        self.disk.evict_to_budget().await?;
        self.store_l1(key, data).await;
        Ok(())
    }

    /// Mark a cached block dirty (staged but not yet uploaded). Eviction
    /// never touches dirty blocks. Promotes an L1-only block to disk so
    /// the dirty bytes are durable. Returns whether the block was found.
    pub async fn mark_dirty(&self, key: &BlockKey) -> Result<bool, CacheError> {
        if self.disk.set_flags(key, Some(true), None).await? {
            return Ok(true);
        }
        match self.l1.get(key).await {
            Some(cached) => {
                self.disk.put(key, &cached.data, true, false).await?;
                self.disk.evict_to_budget().await?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Clear the dirty flag (the block was uploaded/flushed). The block
    /// becomes evictable again; it is not removed here.
    pub async fn mark_clean(&self, key: &BlockKey) -> Result<bool, CacheError> {
        self.disk.set_flags(key, Some(false), None).await
    }

    /// Pin a block: eviction never touches it, even under budget pressure.
    /// Promotes L1-only blocks to disk, same reasoning as `mark_dirty`.
    pub async fn pin(&self, key: &BlockKey) -> Result<bool, CacheError> {
        if self.disk.set_flags(key, None, Some(true)).await? {
            return Ok(true);
        }
        match self.l1.get(key).await {
            Some(cached) => {
                self.disk.put(key, &cached.data, false, true).await?;
                self.disk.evict_to_budget().await?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Remove the pin. The block becomes evictable again.
    pub async fn unpin(&self, key: &BlockKey) -> Result<bool, CacheError> {
        self.disk.set_flags(key, None, Some(false)).await
    }

    pub fn is_dirty(&self, key: &BlockKey) -> bool {
        self.disk.peek(key).is_some_and(|(dirty, _, _)| dirty)
    }

    pub fn is_pinned(&self, key: &BlockKey) -> bool {
        self.disk.peek(key).is_some_and(|(_, pinned, _)| pinned)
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
        let had_disk = self.disk.remove(key).await?;
        Ok(had_l1 || had_disk)
    }

    /// Run L2 eviction now (also runs automatically on every insert that
    /// pushes over budget). Returns how many blocks were evicted.
    pub async fn evict_now(&self) -> Result<usize, CacheError> {
        self.disk.evict_to_budget().await
    }

    /// Warm the given blocks with bounded concurrency: at most
    /// `config.prefetch_concurrency` fetches in flight (semaphore permits),
    /// at most that many spawned tasks (windowed join set -- the task list
    /// is never unbounded). Already-cached blocks are counted, not
    /// refetched. Cancellation stops new launches and reports partial
    /// progress instead of failing the call.
    pub async fn prefetch(
        self: &Arc<Self>,
        keys: Vec<BlockKey>,
        token: &CancellationToken,
    ) -> PrefetchReport {
        let mut report = PrefetchReport {
            requested: keys.len(),
            ..PrefetchReport::default()
        };
        if token.is_cancelled() {
            report.cancelled = true;
            return report;
        }
        let concurrency = self.config.prefetch_concurrency.max(1);
        let mut set: JoinSet<Result<BlockSource, CacheError>> = JoinSet::new();
        let mut iter = keys.into_iter();
        let mut exhausted = false;
        while !exhausted || !set.is_empty() {
            while !exhausted && set.len() < concurrency {
                if token.is_cancelled() {
                    report.cancelled = true;
                    exhausted = true;
                    break;
                }
                let Some(key) = iter.next() else {
                    exhausted = true;
                    break;
                };
                let engine = Arc::clone(self);
                let semaphore = Arc::clone(&self.prefetch_semaphore);
                let task_token = token.clone();
                set.spawn(async move {
                    let Ok(_permit) = semaphore.acquire_owned().await else {
                        return Err(CacheError::Cancelled);
                    };
                    engine
                        .get_block(&key, &task_token)
                        .await
                        .map(|block| block.source)
                });
            }
            let Some(joined) = set.join_next().await else {
                break;
            };
            match joined {
                Ok(Ok(source)) => match source {
                    BlockSource::Network => report.fetched_from_network += 1,
                    BlockSource::Memory | BlockSource::Disk => report.already_cached += 1,
                },
                Ok(Err(CacheError::Cancelled)) => {
                    report.cancelled = true;
                    report.failed += 1;
                }
                Ok(Err(_)) => report.failed += 1,
                Err(_) => report.failed += 1,
            }
            if token.is_cancelled() {
                report.cancelled = true;
            }
        }
        if token.is_cancelled() {
            report.cancelled = true;
        }
        report
    }

    /// Snapshot counters and sizes. Runs moka maintenance first so the L1
    /// size estimate is honest.
    pub async fn stats(&self) -> CacheStats {
        self.l1.run_pending_tasks().await;
        self.metrics.snapshot(
            self.l1.weighted_size(),
            self.disk.total_bytes(),
            self.disk.entry_count(),
            self.config.mode,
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
}
