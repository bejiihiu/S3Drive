//! Benchmarks of the file engine over a fake object store: what the two
//! operations that decide whether the mount feels usable actually cost.
//!
//! - **read after write**: bytes that are staged (dirty) come from the
//!   staging file, never from the network, and a read of a just-written block
//!   must not pay for a fetch. Measured at 4 KiB (a small overwrite, the
//!   normal case for an editor) and at 4 MiB (a large block, the case the
//!   block-size choice is about).
//! - **commit**: staged bytes through the multipart lifecycle. 15 MiB with a
//!   5 MiB part size is three real parts, which is the shape every large
//!   write takes on the wire; the store is in-memory, so this is the local
//!   work (read staging, assemble, journal, land the entry) and *not* network.
//!
//! The store is [`FakeStore`]: conditions enforced, multipart real, no
//! latency. Disk work happens under the OS temp directory only.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;

use bytes::Bytes;
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use s3drive_bench::fake::FakeStore;
use s3drive_cache::{CacheConfig, CacheEngine, CacheMode};
use s3drive_core::FileId;
use s3drive_fs::{Access, EngineConfig, FileEngine, block_fetcher, shared_index};
use s3drive_metadata::MetadataDb;
use s3drive_namespace::{ManagedConfig, NamespaceMode};
use tokio::runtime::Runtime;
use tokio_util::sync::CancellationToken;

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// One mounted volume's worth of state, wired the way production wires it.
struct Volume {
    engine: FileEngine,
    store: Arc<FakeStore>,
    root: PathBuf,
}

fn open_volume(rt: &Runtime, block_size: u64, part_size: u64) -> Volume {
    let root = std::env::temp_dir().join(format!("s3drive-bench-fs-{}", FileId::new_v7()));
    let db = MetadataDb::open_in_memory(
        NamespaceMode::Managed(ManagedConfig::default()),
        SystemTime::now(),
    )
    .unwrap();
    let index = shared_index(db);
    let store = Arc::new(FakeStore::new());
    let cache_fetcher = block_fetcher(index.clone(), store.clone());
    let cache_config = CacheConfig::new(
        block_size,
        8 * block_size,
        8 * block_size,
        CacheMode::Standard,
    )
    .unwrap();
    let cache = Arc::new(
        rt.block_on(CacheEngine::open(
            root.join("cache"),
            cache_config,
            cache_fetcher,
        ))
        .unwrap(),
    );
    let engine = rt
        .block_on(FileEngine::with_shared_index(
            index,
            store.clone(),
            cache,
            EngineConfig::new(root.join("staging")).with_part_size(part_size),
            CancellationToken::new(),
        ))
        .unwrap();
    Volume {
        engine,
        store,
        root,
    }
}

fn bytes(len: u64, fill: u8) -> Bytes {
    Bytes::from(vec![fill; usize::try_from(len).unwrap()])
}

/// Read of a block that is staged (dirty): the staging file is the only copy,
/// so this is the path an editor's save-then-read-back takes.
fn read_after_write(c: &mut Criterion) {
    let rt = runtime();
    let mut group = c.benchmark_group("fs_read_after_write");
    for (id, block) in [("block_4kib", 4 * 1024u64), ("block_4mib", 4 << 20)] {
        // the part size has to be legal even though nothing is committed here
        let volume = open_volume(&rt, block, 5 << 20);
        let entry = rt
            .block_on(volume.engine.create_file("", "data.bin"))
            .unwrap();
        let handle = rt
            .block_on(volume.engine.open_entry(entry, Access::ReadWrite))
            .unwrap();
        let written = bytes(block, 0x7f);
        rt.block_on(handle.write_at(0, &written)).unwrap();

        let len = usize::try_from(block).unwrap();
        let back = rt.block_on(handle.read_at(0, len)).unwrap();
        assert_eq!(back, written, "a staged block reads back its own bytes");
        volume.store.reset();

        if block >= 1 << 20 {
            group.sample_size(20);
        } else {
            group.sample_size(50);
        }
        group.throughput(Throughput::Bytes(block));
        group.bench_with_input(BenchmarkId::from_parameter(id), &block, |b, _| {
            b.iter(|| rt.block_on(handle.read_at(0, len)).unwrap());
        });
        assert_eq!(
            volume.store.calls(),
            0,
            "a dirty block must never reach the object store"
        );
        drop(handle);
        let _ = std::fs::remove_dir_all(&volume.root);
    }
    group.finish();
}

/// The write side of the same story: a 4 KiB overwrite into an already dirty
/// block. Pays the staging write, the data sync and the staging registry row,
/// which is the price of "this byte is durable before anybody is told so".
fn staging_write(c: &mut Criterion) {
    let rt = runtime();
    let block = 4 * 1024u64;
    let volume = open_volume(&rt, block, 5 << 20);
    let entry = rt
        .block_on(volume.engine.create_file("", "data.bin"))
        .unwrap();
    let handle = rt
        .block_on(volume.engine.open_entry(entry, Access::ReadWrite))
        .unwrap();
    let data = bytes(block, 0x33);
    rt.block_on(handle.write_at(0, &data)).unwrap();

    let mut group = c.benchmark_group("fs_staging_write");
    group.sample_size(30);
    group.throughput(Throughput::Bytes(block));
    group.bench_function("4kib_into_dirty_block", |b| {
        b.iter(|| rt.block_on(handle.write_at(0, &data)).unwrap());
    });
    group.finish();

    drop(handle);
    let _ = std::fs::remove_dir_all(&volume.root);
}

/// 15 MiB through a 5 MiB part size: create, three part uploads, complete,
/// then the journal and the entry landing in one transaction. Setup (the
/// staged bytes) is not timed; the flush is.
fn commit_multipart(c: &mut Criterion) {
    let rt = runtime();
    let part = 5 << 20;
    let total = 3 * part;
    let volume = open_volume(&rt, 1 << 20, part);
    let entry = rt
        .block_on(volume.engine.create_file("", "payload.bin"))
        .unwrap();
    let handle = rt
        .block_on(volume.engine.open_entry(entry.clone(), Access::ReadWrite))
        .unwrap();
    let data = bytes(total, 0xa5);

    let mut group = c.benchmark_group("fs_commit");
    group.sample_size(10);
    group.throughput(Throughput::Bytes(total));
    group.bench_function("multipart_3x5mib", |b| {
        b.iter_batched(
            || {
                rt.block_on(async {
                    handle.write_at(0, &data).await.unwrap();
                });
            },
            |()| {
                rt.block_on(async {
                    handle.flush().await.unwrap();
                });
            },
            BatchSize::PerIteration,
        );
    });
    group.finish();

    let landed = volume.store.object(&entry.object_key).unwrap();
    assert_eq!(
        landed.len() as u64,
        total,
        "the committed object holds every staged byte"
    );
    drop(handle);
    let _ = std::fs::remove_dir_all(&volume.root);
}

criterion_group!(benches, read_after_write, staging_write, commit_multipart);
criterion_main!(benches);
