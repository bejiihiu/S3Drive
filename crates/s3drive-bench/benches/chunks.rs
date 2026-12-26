//! What the chunk engine costs on its pure, network-free paths.
//!
//! The chunk store is mostly sha256 and Reed-Solomon work hiding behind a
//! network round trip; these benches measure the part that is ours, so a
//! regression in the engine itself stays visible without a bucket:
//!
//! - `chunk_digests` — one chunk's content SHA-256, its per-1-MiB block digests
//!   and the anchor (`compute_chunk_digests`). Every put hashes every byte of
//!   the file here first; 16 MiB is the default chunk, 64 MiB is the ceiling.
//! - `chunk_split_plan` — `split_bytes` and `plan_chunks` (the geometry pass a
//!   commit does before hashing) plus `plan_chunks` for a 1000-chunk file.
//! - `chunk_cow_plan` — `plan_generation` over a 16 MiB, four-chunk generation
//!   where one chunk changed: three chunks are reused from the base, one is
//!   new. The cost is dominated by the four chunk digests (there is no way to
//!   reuse a chunk without hashing its content), which is the honest number a
//!   save pays on the plan step.
//! - `erasure_encode_16mib` / `erasure_reconstruct_16mib` — systematic RS 4+2
//!   over one 16 MiB chunk: encode into six shards, reconstruct from five
//!   shards with one data shard missing (the degraded read path). The vendor
//!   benchmarks 32:32, not 4:2; this is the 4:2 number the engine actually
//!   uses.
//! - `chunk_block_cache` — `BlockCache::get` hit and miss, `insert_verified`
//!   under eviction pressure, and `verify_block_digest` over one 1 MiB block:
//!   the per-block work of a read path.
//! - `chunk_block_verify` — `verify_block` geometry + digest check for one
//!   block against a four-block chunk digest list.
//!
//! Everything is in-memory and synchronous: no bucket, no temp files, no
//! tokio runtime. `cargo bench -p s3drive-bench --bench chunks -- --test` is
//! the smoke run; the numbers in a report are criterion's own output.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::hint::black_box;

use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use s3drive_chunk::{
    BlockCache, ChunkId, ChunkPolicy, NewChunk, compute_block_digests, compute_chunk_digests,
    plan_chunks, plan_generation, split_bytes, verify_block, verify_block_digest,
};
use s3drive_erasure::{encode, reconstruct, shard_size_for};
use s3drive_manifest::{FileRef, Manifest, Protection};

const MIB: usize = 1 << 20;
const CHUNK_16: usize = 16 * MIB;
const CHUNK_64: usize = 64 * MIB;
const MIN_CHUNK: u64 = 4 * MIB as u64;

/// Deterministic non-repeating bytes (xorshift), so a digest is over real
/// input and not a zero page the CPU can shortcut.
fn pattern(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed | 1;
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.push((state >> 24) as u8);
    }
    out
}

/// A valid closed chunk id from a counter (`64` lowercase hex digits).
fn chunk_id(n: u64) -> ChunkId {
    ChunkId::parse(&format!("{n:064x}")).unwrap()
}

/// Content SHA-256 + per-1-MiB block digests + anchor.
fn chunk_digests(c: &mut Criterion) {
    let sixteen = pattern(CHUNK_16, 0x16);
    let sixty_four = pattern(CHUNK_64, 0x64);

    let mut group = c.benchmark_group("chunk_digests");
    // 64 MiB per sample is expensive in a debug-profile criterion warmup; keep
    // the sample count small so a local run stays bounded.
    group.sample_size(10);
    group.throughput(Throughput::Bytes(CHUNK_16 as u64));
    group.bench_with_input(BenchmarkId::from_parameter("16mib"), &sixteen, |b, data| {
        b.iter(|| {
            let digests = compute_chunk_digests(black_box(data)).unwrap();
            assert_eq!(digests.size, CHUNK_16 as u32);
            assert_eq!(digests.block_digests.len(), 16);
            digests
        });
    });
    group.throughput(Throughput::Bytes(CHUNK_64 as u64));
    group.bench_with_input(
        BenchmarkId::from_parameter("64mib"),
        &sixty_four,
        |b, data| {
            b.iter(|| {
                let digests = compute_chunk_digests(black_box(data)).unwrap();
                assert_eq!(digests.size, CHUNK_64 as u32);
                assert_eq!(digests.block_digests.len(), 64);
                digests
            });
        },
    );
    group.finish();
}

/// Geometry: `split_bytes` over a 16 MiB buffer and `plan_chunks` for one file
/// and for a thousand-chunk file (pure arithmetic, no hashing).
fn chunk_split_plan(c: &mut Criterion) {
    let data = Bytes::from(pattern(CHUNK_16, 0x51));

    let mut group = c.benchmark_group("chunk_split_plan");
    group.throughput(Throughput::Bytes(CHUNK_16 as u64));
    group.bench_function("split_bytes_16mib_by_4mib", |b| {
        b.iter(|| {
            let chunks = split_bytes(black_box(&data), MIN_CHUNK).unwrap();
            assert_eq!(chunks.len(), 4, "16 MiB in 4 MiB chunks is four spans");
            assert_eq!(chunks[3].len() as u64, MIN_CHUNK);
            chunks
        });
    });
    group.bench_function("plan_chunks_16mib_by_4mib", |b| {
        b.iter(|| {
            let plan = plan_chunks(black_box(CHUNK_16 as u64), MIN_CHUNK).unwrap();
            assert_eq!(plan.len(), 4);
            plan
        });
    });
    group.throughput(Throughput::Elements(1_000));
    group.bench_function("plan_chunks_1000_chunks", |b| {
        b.iter(|| {
            let plan = plan_chunks(black_box(1_000 * 16 * MIB as u64), 16 * MIB as u64).unwrap();
            assert_eq!(plan.len(), 1_000);
            assert_eq!(plan.chunk_size(), 16 * MIB as u64);
            plan
        });
    });
    group.finish();
}

/// CoW planning over a 16 MiB generation: four 4 MiB chunks, one changed.
fn chunk_cow_plan(c: &mut Criterion) {
    let data = pattern(CHUNK_16, 0x77);
    let mut changed = data[8 * MIB..12 * MIB].to_vec();
    changed[0] ^= 0xFF;
    let policy = ChunkPolicy {
        chunk_size: MIN_CHUNK,
        ..ChunkPolicy::default()
    };
    let base_chunks: Vec<NewChunk<'_>> = (0..4)
        .map(|index| NewChunk::new(&data[index * 4 * MIB..(index + 1) * 4 * MIB]))
        .collect();
    let base_plan = plan_generation(None, &base_chunks, &policy, Protection::Single, None, None)
        .expect("the base generation plans");
    let base: Manifest = base_plan.manifest(FileRef::of_key("bench/cow.bin"), 1_000);

    let next_chunks: Vec<NewChunk<'_>> = vec![
        NewChunk::new(&data[0..4 * MIB]),
        NewChunk::new(&data[4 * MIB..8 * MIB]),
        NewChunk::new(&changed),
        NewChunk::new(&data[12 * MIB..16 * MIB]),
    ];

    let mut group = c.benchmark_group("chunk_cow_plan");
    group.sample_size(10);
    group.throughput(Throughput::Bytes(CHUNK_16 as u64));
    group.bench_function("4_chunks_one_changed", |b| {
        b.iter(|| {
            let plan = plan_generation(
                Some(black_box(&base)),
                &next_chunks,
                &policy,
                Protection::Single,
                None,
                None,
            )
            .unwrap();
            let reused = plan.chunks.iter().filter(|chunk| chunk.is_reused()).count();
            assert_eq!(reused, 3, "three unchanged chunks must be reused");
            assert_eq!(plan.chunks.len(), 4);
            assert_eq!(plan.generation, 2);
            plan
        });
    });
    group.finish();
}

/// Reed-Solomon 4+2 over one 16 MiB chunk: encode and reconstruct.
fn erasure(c: &mut Criterion) {
    let data = pattern(CHUNK_16, 0xEC);
    let shard_size = shard_size_for(data.len() as u64).unwrap() as usize;
    let set = encode(&data).unwrap();
    assert_eq!(set.shards.len(), 6);
    assert!(set.shards.iter().all(|shard| shard.len() == shard_size));
    assert_eq!(shard_size, (CHUNK_16 / 4));

    // one data shard missing: 1,2,3 (data) + 4,5 (parity)
    let available: Vec<u8> = [1u8, 2, 3, 4, 5].to_vec();
    let rebuilt = reconstruct(
        &available
            .iter()
            .map(|&index| (index, set.shards[usize::from(index)].as_slice()))
            .collect::<Vec<_>>(),
        data.len() as u32,
    )
    .unwrap();
    assert_eq!(
        rebuilt, data,
        "reconstruct from five shards must equal input"
    );

    let mut group = c.benchmark_group("erasure_encode_16mib");
    group.sample_size(10);
    group.throughput(Throughput::Bytes(CHUNK_16 as u64));
    group.bench_function("4_2", |b| {
        b.iter(|| {
            let set = encode(black_box(&data)).unwrap();
            assert_eq!(set.shards[0].len(), shard_size);
            set
        });
    });
    group.finish();

    let mut group = c.benchmark_group("erasure_reconstruct_16mib");
    group.sample_size(10);
    group.throughput(Throughput::Bytes(CHUNK_16 as u64));
    group.bench_function("4_2_one_data_shard_missing", |b| {
        b.iter(|| {
            let present: Vec<(u8, &[u8])> = available
                .iter()
                .map(|&index| (index, set.shards[usize::from(index)].as_slice()))
                .collect();
            let out = reconstruct(black_box(&present), data.len() as u32).unwrap();
            assert_eq!(out.len(), CHUNK_16);
            out
        });
    });
    group.finish();
}

/// The verified block cache: a hit, a miss, an insert that verifies and evicts,
/// and the block digest check the read path runs before caching.
fn block_cache(c: &mut Criterion) {
    let block = Bytes::from(pattern(MIB, 0xBB));
    let digest = compute_block_digests(&block).unwrap()[0];
    let cached = chunk_id(1);
    let missing = chunk_id(2);

    let mut group = c.benchmark_group("chunk_block_cache");
    group.throughput(Throughput::Bytes(MIB as u64));

    let cache = BlockCache::new(8 * MIB);
    assert!(
        cache
            .insert_verified(&cached, 1, block.clone(), &digest)
            .unwrap()
    );
    let seeded = cache.get(&cached, 1).expect("seed the cached block");
    assert_eq!(seeded.len(), MIB);
    group.bench_function("hit_1mib", |b| {
        b.iter(|| {
            let got = cache.get(black_box(&cached), 1).expect("hit");
            assert_eq!(got.len(), MIB);
            got
        });
    });
    group.bench_function("miss_1mib", |b| {
        b.iter(|| assert!(black_box(cache.get(&missing, 0)).is_none()));
    });

    // capacity 4 blocks: every insert past the fourth evicts the oldest
    let evicting = BlockCache::new(4 * MIB);
    let mut counter = 100u64;
    group.bench_function("insert_verified_1mib_with_eviction", |b| {
        b.iter(|| {
            counter += 1;
            let id = chunk_id(counter % 64 + 100);
            let stored = evicting
                .insert_verified(&id, 0, block.clone(), &digest)
                .unwrap();
            assert!(stored, "a 1 MiB block fits the 4 MiB budget");
            stored
        });
    });
    assert!(
        evicting.len() <= 4,
        "the cache must stay inside its four-block budget, holds {}",
        evicting.len()
    );

    group.bench_function("verify_block_digest_1mib", |b| {
        b.iter(|| {
            verify_block_digest(black_box(&block), &digest).unwrap();
        });
    });
    group.finish();
}

/// `verify_block`: geometry checks plus one block digest, given the chunk's
/// four-entry digest list.
fn block_verify(c: &mut Criterion) {
    let chunk = pattern(4 * MIB, 0xB4);
    let digests = compute_block_digests(&chunk).unwrap();
    assert_eq!(digests.len(), 4);
    let block = &chunk[MIB..2 * MIB];

    let mut group = c.benchmark_group("chunk_block_verify");
    group.throughput(Throughput::Bytes(MIB as u64));
    group.bench_function("verify_block_1mib_of_4mib_chunk", |b| {
        b.iter(|| {
            verify_block(
                black_box((4 * MIB) as u32),
                1,
                black_box(block),
                black_box(&digests),
            )
            .unwrap();
        });
    });
    group.finish();
}

criterion_group!(
    benches,
    chunk_digests,
    chunk_split_plan,
    chunk_cow_plan,
    erasure,
    block_cache,
    block_verify
);
criterion_main!(benches);
