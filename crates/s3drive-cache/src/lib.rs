//! Two-layer block cache for S3Drive.
//!
//! L1 is an in-memory moka cache (byte-weighed, keyed by
//! `(file_id, revision, block_index)` so a stale revision can never be served
//! as current). L2 is a per-block on-disk store with BLAKE3 integrity,
//! atomic `tmp`+`rename` writes, hash-verify-on-read, and a byte budget that
//! is hard for clean blocks and best effort under protection: LRU eviction
//! runs on insert and stops at dirty or pinned blocks, so protected data can
//! hold the total over budget. The bookkeeping of the L2 files --
//! registration, leases, crash recovery -- is `cachegirl`'s job; see the
//! `disk` module for the exact split.
//!
//! Read path: L1 (verified, revision-checked) -> L2 (hash-verified,
//! promoted into L1) -> single-flight network fetch. Concurrent requests for
//! the same block coalesce onto one leader fetch; followers wait on a watch
//! channel and get the same bytes or the same failure.
//!
//! # One retry budget, and it is not ours
//!
//! The fetcher is single-shot: one miss is one `fetch_block` call, with no
//! internal loop and no policy knob in [`CacheConfig`]. Retrying belongs to
//! the store underneath, which owns `s3drive_utils::retry` and the endpoint
//! knowledge that decides what is retryable. A second budget here would
//! multiply the store's attempts instead of replacing them, which is the
//! exact failure mode the centralized policy exists to prevent.
//! [`BlockFetchError`] keeps the transient/permanent classification intact,
//! so the layer that does own the budget can act on it.
//!
//! Write-through of read data depends on [`CacheMode`]: `Minimal` keeps
//! fetched blocks in RAM only, `Standard` persists them to disk too,
//! `AggressivePrefetch` adds read-ahead, and `Offline` never touches the
//! network (a miss yields [`CacheError::OfflineMiss`]).
//!
//! There are no background threads: L2 eviction runs on insert only, moka's
//! maintenance runs lazily on access, and warming is driven by the explicit
//! [`CacheEngine::prefetch`] API which the caller can cancel.
//!
//! All failures are [`CacheError`]; integrity failures are always treated as
//! a miss, never as data.

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

pub mod config;
pub mod disk;
pub mod engine;
pub mod error;
pub mod fetcher;
pub mod key;
pub mod metrics;

mod flight;
mod prefetch;

pub use config::{CacheConfig, CacheMode};
pub use disk::{CacheClearReport, CacheDirReport, clear_cache_dir_clean, inspect_cache_dir};
pub use engine::{BlockData, BlockSource, CacheEngine, PrefetchReport};
pub use error::CacheError;
pub use fetcher::{BlockFetchError, BlockFetcher, FetchRequest};
pub use key::BlockKey;
pub use metrics::CacheStats;

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::fetcher::BoxFuture;
    use super::*;
    use bytes::Bytes;
    use s3drive_core::{ByteRange, FileId, Revision};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_util::sync::CancellationToken;

    fn etag(v: &str) -> s3drive_core::Etag {
        s3drive_core::Etag::new(v).unwrap()
    }

    fn rev(v: &str) -> Revision {
        Revision::from_etag(etag(v))
    }

    fn test_file() -> FileId {
        FileId::from_uuid(uuid::Uuid::from_bytes([7u8; 16]))
    }

    fn test_key(idx: u64) -> BlockKey {
        BlockKey::new(test_file(), rev("\"v1\""), idx)
    }

    struct FakeFetcher {
        calls: AtomicUsize,
        block_size: u64,
    }

    impl FakeFetcher {
        fn new(block_size: u64) -> Arc<Self> {
            Arc::new(Self {
                calls: AtomicUsize::new(0),
                block_size,
            })
        }
    }

    impl BlockFetcher for FakeFetcher {
        fn fetch_block<'a>(
            &'a self,
            _request: &'a FetchRequest,
            _token: CancellationToken,
        ) -> BoxFuture<'a, Result<Bytes, BlockFetchError>> {
            let calls = &self.calls;
            let block_size = self.block_size;
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                // Return exactly one block's worth of deterministic payload.
                Ok(Bytes::from(vec![0x42u8; block_size as usize]))
            })
        }
    }

    async fn open_engine(
        block_size: u64,
        capacity: u64,
        mode: CacheMode,
    ) -> (CacheEngine, Arc<FakeFetcher>) {
        let root = std::env::temp_dir().join(format!("s3drive-cache-test-{}", FileId::new_v7()));
        let config = CacheConfig::new(block_size, capacity, capacity, mode).unwrap();
        let fetcher = FakeFetcher::new(block_size);
        let fetcher_arc = Arc::clone(&fetcher);
        let engine = CacheEngine::open(&root, config, fetcher_arc).await.unwrap();
        (engine, fetcher)
    }

    /// Always transient, never succeeds: the point is how many times the
    /// cache calls it for one miss.
    struct TransientFetcher {
        calls: AtomicUsize,
    }

    impl BlockFetcher for TransientFetcher {
        fn fetch_block<'a>(
            &'a self,
            _request: &'a FetchRequest,
            _token: CancellationToken,
        ) -> BoxFuture<'a, Result<Bytes, BlockFetchError>> {
            let calls = &self.calls;
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(BlockFetchError::Transient("provider wobbled".into()))
            })
        }
    }

    #[tokio::test]
    async fn a_transient_failure_is_one_fetch_attempt() {
        // one retry budget per logical operation, and it belongs to the
        // store below the fetcher. a second loop here multiplies attempts
        // (store budget x cache budget) instead of replacing them, so one
        // miss must reach the fetcher exactly once and hand the typed
        // transient error back up.
        let block_size = 16;
        let root = std::env::temp_dir().join(format!("s3drive-cache-retry-{}", FileId::new_v7()));
        let config = CacheConfig::new(block_size, 64, 64, CacheMode::Standard).unwrap();
        let fetcher = Arc::new(TransientFetcher {
            calls: AtomicUsize::new(0),
        });
        let engine = CacheEngine::open(&root, config, fetcher.clone())
            .await
            .unwrap();

        let err = engine
            .get_block(&test_key(0), &CancellationToken::new())
            .await
            .unwrap_err();
        assert!(
            matches!(err, CacheError::Fetch(BlockFetchError::Transient(_))),
            "the typed failure must survive the cache: {err:?}"
        );
        assert_eq!(
            fetcher.calls.load(Ordering::SeqCst),
            1,
            "one miss is one fetcher call -- the store owns the retry budget"
        );
        let _ = tokio::fs::remove_dir_all(&root).await;
    }

    #[tokio::test]
    async fn single_flight_coalesces_parallel_gets() {
        let block_size = 16;
        let (engine, fetcher) = open_engine(block_size, 64, CacheMode::Standard).await;
        let engine = Arc::new(engine);
        let key = test_key(0);
        let token = CancellationToken::new();

        let mut handles = Vec::new();
        for _ in 0..8 {
            let engine = Arc::clone(&engine);
            let key = key.clone();
            let token = token.clone();
            handles.push(tokio::spawn(
                async move { engine.get_block(&key, &token).await },
            ));
        }
        for handle in handles {
            let result = handle.await.unwrap().unwrap();
            assert_eq!(result.source, BlockSource::Network);
            assert_eq!(result.data.len(), block_size as usize);
        }

        // One leader fetch despite eight concurrent getters.
        assert_eq!(
            fetcher.calls.load(Ordering::SeqCst),
            1,
            "N parallel gets of one block must be 1 fetch"
        );

        // A second get of the same block is an L1 hit, no new fetch.
        engine.get_block(&key, &token).await.unwrap();
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn l2_stays_within_byte_budget() {
        let block_size = 16;
        let capacity = 64; // 4 blocks of 16 bytes
        let (engine, _fetcher) = open_engine(block_size, capacity, CacheMode::Standard).await;

        // Insert 8 clean blocks -- twice the budget -- via put_block.
        for i in 0..8u64 {
            let key = BlockKey::new(test_file(), rev("\"v1\""), i);
            engine
                .put_block(&key, Bytes::from(vec![i as u8; block_size as usize]), false)
                .await
                .unwrap();
        }

        let disk = &engine.disk;
        // Hard budget: insert-driven eviction keeps the tracked size within
        // the limit, tolerating a single block that was already in flight.
        assert!(
            disk.total_bytes() <= capacity + block_size,
            "total_bytes {} must not exceed capacity {} + one block",
            disk.total_bytes(),
            capacity
        );
    }

    #[tokio::test]
    async fn dirty_and_pinned_blocks_are_never_evicted() {
        let block_size = 16;
        let capacity = 48; // 3 blocks
        let (engine, _fetcher) = open_engine(block_size, capacity, CacheMode::Standard).await;

        let clean = BlockKey::new(test_file(), rev("\"v1\""), 0);
        let dirty = BlockKey::new(test_file(), rev("\"v1\""), 1);
        let pinned = BlockKey::new(test_file(), rev("\"v1\""), 2);

        engine
            .put_block(&clean, Bytes::from(vec![1u8; block_size as usize]), false)
            .await
            .unwrap();
        engine
            .put_block(&dirty, Bytes::from(vec![2u8; block_size as usize]), true)
            .await
            .unwrap();
        engine.mark_dirty(&dirty).await.unwrap();
        assert!(engine.is_dirty(&dirty));

        engine
            .put_block(&pinned, Bytes::from(vec![3u8; block_size as usize]), false)
            .await
            .unwrap();
        engine.pin(&pinned).await.unwrap();
        assert!(engine.is_pinned(&pinned));

        // Pressure: add more clean blocks than the budget allows.
        for i in 3..8u64 {
            let key = BlockKey::new(test_file(), rev("\"v1\""), i);
            engine
                .put_block(&key, Bytes::from(vec![i as u8; block_size as usize]), false)
                .await
                .unwrap();
        }

        // Flush moka maintenance so L1 retention cannot mask disk eviction.
        engine.stats().await;

        // Dirty and pinned survive even under budget pressure.
        assert!(
            engine.disk.contains(&dirty),
            "dirty block must not be evicted"
        );
        assert!(
            engine.disk.contains(&pinned),
            "pinned block must not be evicted"
        );
        // Clean blocks get evicted instead.
        assert!(
            !engine.disk.contains(&clean),
            "clean block should be evicted"
        );
    }

    #[tokio::test]
    async fn a_cache_of_only_protected_blocks_stays_over_budget() {
        // the byte budget is hard for clean blocks and best effort under
        // protection: with nothing evictable, the total simply stays over
        // the limit instead of touching staged data.
        let block_size = 16;
        let capacity = 16; // room for exactly one block
        let (engine, _fetcher) = open_engine(block_size, capacity, CacheMode::Standard).await;

        for i in 0..2u64 {
            let key = BlockKey::new(test_file(), rev("\"v1\""), i);
            engine
                .put_block(&key, Bytes::from(vec![i as u8; block_size as usize]), true)
                .await
                .unwrap();
        }

        assert_eq!(
            engine.evict_now().await.unwrap(),
            0,
            "dirty blocks are not eviction candidates, so there is nothing to do"
        );
        assert_eq!(engine.disk.entry_count(), 2);
        assert_eq!(
            engine.disk.total_bytes(),
            capacity * 2,
            "protected data is allowed to hold the cache over budget"
        );
    }

    #[tokio::test]
    async fn evict_now_without_candidates_is_a_no_op() {
        let block_size = 16;
        let (engine, _fetcher) = open_engine(block_size, 64, CacheMode::Standard).await;

        // empty cache: nothing to evict and no error about it
        assert_eq!(engine.evict_now().await.unwrap(), 0);

        // one clean block well under budget: same answer
        let key = test_key(0);
        engine
            .put_block(&key, Bytes::from(vec![1u8; block_size as usize]), false)
            .await
            .unwrap();
        assert_eq!(engine.evict_now().await.unwrap(), 0);
        assert_eq!(engine.disk.entry_count(), 1);
    }

    #[tokio::test]
    async fn offline_mode_never_touches_network() {
        let block_size = 16;
        let (engine, fetcher) = open_engine(block_size, 64, CacheMode::Offline).await;
        let engine = Arc::new(engine);
        let key = test_key(0);
        let token = CancellationToken::new();

        let err = engine.get_block(&key, &token).await.unwrap_err();
        assert!(
            matches!(err, CacheError::OfflineMiss { .. }),
            "offline miss must be typed, got {err:?}"
        );
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 0);

        // Stage data explicitly, then it serves from disk even offline.
        engine
            .put_block(&key, Bytes::from(vec![9u8; block_size as usize]), false)
            .await
            .unwrap();
        let block = engine.get_block(&key, &token).await.unwrap();
        assert_eq!(block.data, Bytes::from(vec![9u8; block_size as usize]));
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn minimal_mode_does_not_persist_read_through() {
        let block_size = 16;
        let (engine, _fetcher) = open_engine(block_size, 64, CacheMode::Minimal).await;
        let key = test_key(0);
        let token = CancellationToken::new();

        let block = engine.get_block(&key, &token).await.unwrap();
        assert_eq!(block.source, BlockSource::Network);
        // Served from L1 on repeat.
        let block = engine.get_block(&key, &token).await.unwrap();
        assert_eq!(block.source, BlockSource::Memory);
        // Nothing landed on disk: read-through does not persist in minimal mode.
        assert_eq!(engine.disk.entry_count(), 0);
    }

    #[tokio::test]
    async fn standard_mode_persists_read_through() {
        let block_size = 16;
        let (engine, _fetcher) = open_engine(block_size, 64, CacheMode::Standard).await;
        let key = test_key(0);
        let token = CancellationToken::new();

        engine.get_block(&key, &token).await.unwrap();
        assert_eq!(engine.disk.entry_count(), 1);
        assert!(engine.contains_block(&key).await);
    }

    #[tokio::test]
    async fn corrupt_disk_block_is_miss_not_garbage() {
        let block_size = 16;
        let (engine, _fetcher) = open_engine(block_size, 64, CacheMode::Standard).await;
        let key = test_key(0);
        let token = CancellationToken::new();

        engine
            .put_block(&key, Bytes::from(vec![7u8; block_size as usize]), false)
            .await
            .unwrap();
        // Force the disk path on the next read so hash verification runs.
        engine.l1.invalidate(&key).await;

        let data_path = engine.disk.data_path(&key);
        tokio::fs::write(&data_path, b"corrupted-corrupted-")
            .await
            .unwrap();

        let stats_before = engine.stats().await.hash_failures;
        let block = engine.get_block(&key, &token).await.unwrap();
        // Corrupt block is never served; the engine falls back to the network
        // and re-caches the fresh bytes.
        assert_eq!(block.source, BlockSource::Network);
        assert!(
            engine.disk.contains(&key),
            "block re-cached after corruption"
        );
        assert!(
            engine.stats().await.hash_failures > stats_before,
            "hash failure counter must bump on a corrupt block"
        );
    }

    #[tokio::test]
    async fn stale_revision_key_is_different_key() {
        let file = test_file();
        let a = BlockKey::new(file, rev("\"v1\""), 3);
        let b = BlockKey::new(file, rev("\"v2\""), 3);
        assert_ne!(a, b);
        assert!(a.matches_revision(&rev("\"v1\"")));
        assert!(!a.matches_revision(&rev("\"v2\"")));
    }

    #[tokio::test]
    async fn get_range_assembles_blocks() {
        let block_size = 4;
        let (engine, _fetcher) = open_engine(block_size, 64, CacheMode::Standard).await;
        let file = test_file();
        let revision = rev("\"v1\"");
        let token = CancellationToken::new();

        // Three blocks: block i holds byte value i+1, each block_size wide.
        for i in 0..3u64 {
            let key = BlockKey::new(file, revision.clone(), i);
            engine
                .put_block(
                    &key,
                    Bytes::from(vec![i as u8 + 1; block_size as usize]),
                    false,
                )
                .await
                .unwrap();
        }

        // bytes 2..7 -> block0[2..4]=[1,1] + block1[0..4]=[2,2,2,2]
        let range = ByteRange::from_start_len(2, 6).unwrap();
        let data = engine
            .get_range(file, &revision, range, &token)
            .await
            .unwrap();
        assert_eq!(data, Bytes::from(vec![1u8, 1, 2, 2, 2, 2]));
    }
}
