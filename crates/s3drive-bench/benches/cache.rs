//! Benchmarks of the block cache: the three paths a read actually takes and
//! the two write-side costs (insert with and without eviction pressure).
//!
//! The point of these numbers is regression detection and design honesty:
//!
//! - an L1 hit is *not* free -- the engine re-hashes the block with BLAKE3
//!   before handing it out, so the 1 MiB number is mostly hash throughput;
//! - an L2 hit pays a real file read plus the same hash verification;
//! - N concurrent gets of one cold block must cost one fetch, and the
//!   single-flight bench asserts that on every iteration rather than trusting
//!   it.
//!
//! Everything runs over [`ZeroFetcher`], so there is no network here at all
//! and the disk work happens under the OS temp directory.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use s3drive_bench::fake::{DelayFetcher, ZeroFetcher};
use s3drive_cache::{BlockKey, BlockSource, CacheConfig, CacheEngine, CacheMode};
use s3drive_core::{ByteRange, Etag, FileId, Revision};
use tokio::runtime::Runtime;
use tokio_util::sync::CancellationToken;

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn cache_root(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!("s3drive-bench-cache-{tag}-{}", FileId::new_v7()))
}

fn revision() -> Revision {
    Revision::from_etag(Etag::new("\"v1\"").unwrap())
}

fn key(index: u64) -> BlockKey {
    BlockKey::new(FileId::new_v7(), revision(), index)
}

fn payload(bytes: u64) -> Bytes {
    Bytes::from(vec![0x5a; usize::try_from(bytes).unwrap()])
}

/// A hit in L1, with the BLAKE3 re-verification the engine does on every hit.
fn l1_hit(c: &mut Criterion) {
    let rt = runtime();
    let mut group = c.benchmark_group("cache_l1_hit");
    for block in [4 * 1024u64, 1 << 20] {
        let root = cache_root("l1");
        let config = CacheConfig::new(block, 8 * block, 8 * block, CacheMode::Standard).unwrap();
        let fetcher = Arc::new(ZeroFetcher::new());
        let engine = rt
            .block_on(CacheEngine::open(&root, config, fetcher.clone()))
            .unwrap();
        let token = CancellationToken::new();
        let seed = key(0);
        rt.block_on(engine.put_block(&seed, payload(block), false))
            .unwrap();
        let first = rt.block_on(engine.get_block(&seed, &token)).unwrap();
        assert_eq!(first.source, BlockSource::Memory, "seed must be an L1 hit");

        group.throughput(Throughput::Bytes(block));
        group.bench_with_input(
            BenchmarkId::from_parameter(format!("{block}B")),
            &block,
            |b, _| {
                b.iter(|| rt.block_on(engine.get_block(&seed, &token)).unwrap());
            },
        );
        assert_eq!(fetcher.calls(), 0, "an L1 hit never reaches the fetcher");
        drop(engine);
        let _ = std::fs::remove_dir_all(&root);
    }
    group.finish();
}

/// A hit in L2: file read, BLAKE3 check, promotion into L1.
///
/// There is no public way to drop a single block from L1, and a moka cache
/// configured tiny still admits the odd oversized entry -- so the honest way
/// to measure the disk path is to make L1 *provably* empty: seed blocks
/// through one engine, drop it, and read every key exactly once through a
/// freshly opened engine (empty L1, disk layer rebuilt from the files). Each
/// read is asserted to come from disk; the reopen is outside the timed span.
fn l2_hit(c: &mut Criterion) {
    const POOL: usize = 64;
    let rt = runtime();
    let mut group = c.benchmark_group("cache_l2_hit");
    for block in [4 * 1024u64, 1 << 20] {
        let root = cache_root("l2");
        let config = CacheConfig::new(
            block,
            8 * block,
            u64::try_from(POOL).unwrap() * block,
            CacheMode::Standard,
        )
        .unwrap();
        let fetcher = Arc::new(ZeroFetcher::new());
        let pool: Vec<BlockKey> = (0..u64::try_from(POOL).unwrap()).map(key).collect();
        {
            let engine = rt
                .block_on(CacheEngine::open(&root, config.clone(), fetcher.clone()))
                .unwrap();
            for seed in &pool {
                rt.block_on(engine.put_block(seed, payload(block), false))
                    .unwrap();
            }
        }

        group.throughput(Throughput::Bytes(block));
        group.bench_with_input(
            BenchmarkId::from_parameter(format!("{block}B")),
            &block,
            |b, _| {
                let token = CancellationToken::new();
                b.iter_custom(|iters| {
                    let mut total = Duration::ZERO;
                    let mut done = 0u64;
                    while done < iters {
                        let engine = rt
                            .block_on(CacheEngine::open(&root, config.clone(), fetcher.clone()))
                            .unwrap();
                        let take = usize::try_from((iters - done).min(POOL as u64)).unwrap();
                        for seed in pool.iter().take(take) {
                            let start = Instant::now();
                            let read = rt.block_on(engine.get_block(seed, &token)).unwrap();
                            total += start.elapsed();
                            assert_eq!(
                                read.source,
                                BlockSource::Disk,
                                "a freshly opened engine has an empty L1, so this must be the disk path"
                            );
                        }
                        done += u64::try_from(take).unwrap();
                        drop(engine);
                    }
                    total
                });
            },
        );
        assert_eq!(fetcher.calls(), 0, "an L2 hit never reaches the fetcher");
        let _ = std::fs::remove_dir_all(&root);
    }
    group.finish();
}

/// N concurrent gets of one cold block: one leader fetch, everyone else joins
/// the same flight. The gate keeps the leader inside the fetch until every
/// follower has had a chance to queue, so the number is coalescing and not a
/// race against a zero-cost fetch.
fn single_flight(c: &mut Criterion) {
    let rt = runtime();
    let mut group = c.benchmark_group("cache_single_flight");
    let block = 4096u64;
    for waiters in [1usize, 8, 64] {
        let root = cache_root("flight");
        let config = CacheConfig::new(block, 64 * block, 64 * block, CacheMode::Minimal).unwrap();
        let fetcher = Arc::new(ZeroFetcher::with_gate(true));
        let engine = Arc::new(
            rt.block_on(CacheEngine::open(&root, config, fetcher.clone()))
                .unwrap(),
        );
        let mut fresh = 0u64;

        group.bench_with_input(
            BenchmarkId::from_parameter(format!("{waiters}_waiters")),
            &waiters,
            |b, &waiters| {
                b.iter(|| {
                    fresh += 1;
                    let key = key(fresh);
                    rt.block_on(async {
                        fetcher.reset();
                        let mut tasks = Vec::with_capacity(waiters);
                        for _ in 0..waiters {
                            let engine = Arc::clone(&engine);
                            let key = key.clone();
                            tasks.push(tokio::spawn(async move {
                                engine
                                    .get_block(&key, &CancellationToken::new())
                                    .await
                                    .unwrap();
                            }));
                        }
                        // the leader is now parked inside the fetch; give
                        // every follower a turn so they really join the flight
                        fetcher.started().await;
                        for _ in 0..waiters {
                            tokio::task::yield_now().await;
                        }
                        fetcher.release();
                        for task in tasks {
                            task.await.unwrap();
                        }
                        assert_eq!(
                            fetcher.calls(),
                            1,
                            "{waiters} concurrent gets of one cold block must be one fetch"
                        );
                    });
                });
            },
        );
        drop(engine);
        let _ = std::fs::remove_dir_all(&root);
    }
    group.finish();
}

/// An insert that lands over budget: the store writes the block, then evicts
/// clean LRU blocks until the tracked size fits again. This is the cost a
/// full cache pays for every newly fetched block.
fn eviction(c: &mut Criterion) {
    let rt = runtime();
    let block = 4096u64;
    let cached_blocks = 64u64;
    let root = cache_root("evict");
    let config =
        CacheConfig::new(block, 8 * block, cached_blocks * block, CacheMode::Standard).unwrap();
    let engine = rt
        .block_on(CacheEngine::open(
            &root,
            config,
            Arc::new(ZeroFetcher::new()),
        ))
        .unwrap();

    // fill the disk layer exactly to its budget
    for index in 0..cached_blocks {
        rt.block_on(engine.put_block(&key(index), payload(block), false))
            .unwrap();
    }
    let stats = rt.block_on(engine.stats());
    assert_eq!(stats.l2_entries as u64, cached_blocks, "cache starts full");

    let mut fresh = cached_blocks;
    let mut group = c.benchmark_group("cache_eviction");
    group.throughput(Throughput::Bytes(block));
    group.bench_function("insert_over_budget", |b| {
        b.iter(|| {
            fresh += 1;
            rt.block_on(engine.put_block(&key(fresh), payload(block), false))
                .unwrap();
        });
    });
    group.finish();

    let stats = rt.block_on(engine.stats());
    assert!(
        stats.l2_entries as u64 <= cached_blocks + 1,
        "eviction keeps the tracked size at the budget: {} entries",
        stats.l2_entries
    );
    drop(engine);
    let _ = std::fs::remove_dir_all(&root);
}

/// A cold 1 MiB range over 64 KiB blocks: sixteen fetches, each as long as the
/// fetcher's delay. Nothing is cached between iterations (fresh file id), so
/// the number is "how many block fetches can be in flight at once" and nothing
/// else -- which is exactly what a real provider round trip makes visible.
fn range_mib(c: &mut Criterion) {
    let rt = runtime();
    let block = 64 * 1024u64;
    let total = 1 << 20;
    let root = cache_root("range");
    let config = CacheConfig::new(block, 8 * block, 4 * total, CacheMode::Minimal).unwrap();
    let fetcher = Arc::new(DelayFetcher::new(Duration::from_millis(5)));
    let engine = rt
        .block_on(CacheEngine::open(&root, config, fetcher.clone()))
        .unwrap();
    let token = CancellationToken::new();
    let range = ByteRange::new(0, total - 1).unwrap();

    let mut group = c.benchmark_group("cache_range");
    group.sample_size(10);
    group.throughput(Throughput::Bytes(total));
    group.bench_function("1mib_64kib_blocks", |b| {
        b.iter(|| {
            // a fresh file id per iteration: the same bytes under a new key
            let file = FileId::new_v7();
            fetcher.reset();
            let bytes = rt
                .block_on(engine.get_range(file, &revision(), range, &token))
                .unwrap();
            assert_eq!(bytes.len() as u64, total, "the whole range is assembled");
            assert_eq!(
                fetcher.calls(),
                usize::try_from(total / block).unwrap(),
                "one fetch per block, none served from a previous iteration"
            );
        });
    });
    group.finish();
    drop(engine);
    let _ = std::fs::remove_dir_all(&root);
}

criterion_group!(benches, l1_hit, l2_hit, single_flight, eviction, range_mib);
criterion_main!(benches);
