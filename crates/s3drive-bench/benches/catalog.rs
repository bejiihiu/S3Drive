//! The chunk-catalog calls a mount makes on almost every operation.
//!
//! The pool catalog is the chunk pool's authority: it says which files exist,
//! which chunks a generation references, and which member holds which piece.
//! Every read asks it where to go, every commit writes it, every listing walks
//! it. So these three are the numbers that decide whether a chunked volume feels
//! like a disk:
//!
//! - `commit_generation` on a **new** key (file row, generation row, ref row,
//!   `pool_state.seq` bump) and on an **overwrite** (the same work against a row
//!   that already exists — the path every save takes);
//! - `pieces_of_chunk`, the piece list a read, a repair and a piece move start
//!   from — one EC-4-2 chunk, six shard rows;
//! - `list_live_files` over a **ten-thousand-file** catalog. This is the
//!   expensive one: it is the call Explorer makes when a directory is opened,
//!   and unlike the other two it costs O(page) sql work against an ordered
//!   index. It is measured at two page sizes, and once more from a cursor nine
//!   thousand keys in, which is the case a regression to a full scan or a `LIKE`
//!   filter blows up on.
//!
//! Every call goes through the same `PoolCatalog::read` / `write_immediate`
//! doors the store pays — the point is the cost as the store pays it, not a
//! microbenchmark of sqlite. The catalog is **in-memory** (no fsync; production
//! is WAL with `synchronous = FULL`), so these numbers are the sql and
//! row-mapping work, not durability.
//!
//! Each target asserts the shape it measured: a fresh key really inserted, an
//! overwrite really moved the generation, `pieces_of_chunk` really answered every
//! shard, a page really returned its page size and really truncated, and the
//! deep page really starts where the cursor pointed. A listing that got fast by
//! returning nothing fails here.
//!
//! What a regression costs a user: an extra query per generation commit is a
//! slower save on every file; a listing that stopped using the key index is
//! Explorer freezing on a big folder.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::cell::Cell;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use rusqlite::params;
use s3drive_catalog::pool::{
    CatalogError, Checksum, ChunkEncoding, ChunkId, FileListQuery, FileRef, FilesError,
    GenerationCommit, NewChunk, NewChunkRef, NewPiece, PieceRole, PieceState, PoolCatalog,
    PoolMeta, chunk_insert, commit_generation, list_live_files, piece_upsert, pieces_of_chunk,
};
use s3drive_pool::{member_endpoint_fingerprint, piece_key_digest};

/// A catalog the size of a real folder: 10 000 live files.
const SEEDED: usize = 10_000;

/// Every file is one chunk of this size, so a commit is a pure metadata write.
const FILE: u64 = 4096;

/// The one-mebibyte block the chunk digest list is anchored at.
const BLOCK: u64 = 1_048_576;

/// The EC chunk whose six shard rows `pieces_of_chunk` reads.
const EC_SIZE: u64 = 4 * BLOCK;

const NOW: u64 = 2_000;

const POOL: &str = "bench-pool";

/// The prefix every seeded key sits under, so a page walks it as a range.
const PREFIX: &str = "objects/catalog-";

fn hex64(tag: u8, n: u64) -> String {
    format!("{tag:02x}{n:062x}")
}

fn catalog_key(index: usize) -> String {
    format!("{PREFIX}{index:05}.bin")
}

fn chunk_id(tag: u8, n: u64) -> ChunkId {
    ChunkId::parse(&hex64(tag, n)).unwrap()
}

fn checksum() -> Checksum {
    Checksum::parse("sha256:AAAA").unwrap()
}

/// One `chunk_refs` row pointing at the shared raw chunk.
fn raw_ref(chunk: &ChunkId) -> NewChunkRef {
    NewChunkRef {
        chunk_index: 0,
        chunk_id: chunk.clone(),
        size: FILE,
        checksum: checksum(),
        encoding: ChunkEncoding::Raw,
        blocks_digest: hex64(0xdd, 1),
    }
}

/// A generation commit for one small file whose single chunk is `chunk`.
fn commit_for(key: &str, manifest: u64, base: u64, chunk: &ChunkId) -> GenerationCommit {
    let generation = base + 1;
    let file_ref = FileRef::of_key(key);
    GenerationCommit {
        file_key: key.to_owned(),
        manifest_key: format!(
            "s3drive/chunks/manifests/{}/{generation:020}.cbor",
            hex64(0xbb, manifest)
        ),
        manifest_sha256: hex64(0xc0, manifest),
        size: FILE,
        chunk_size: 4 * BLOCK,
        head_etag: Some(format!("\"head-{generation}\"")),
        refs: vec![raw_ref(chunk)],
        now_ms: NOW,
        file_ref,
        base_generation: base,
    }
}

/// One catalog with six members, the shared raw chunk, one EC chunk with six
/// present shard rows, and ten thousand live files (one generation each).
fn seeded() -> PoolCatalog {
    let mut catalog = PoolCatalog::open_in_memory(PoolMeta::new(POOL), NOW).unwrap();
    for index in 0..6 {
        let id = format!("m{index}");
        let endpoint = format!("https://{id}.example");
        let prefix = format!("data/{id}/");
        let domain = format!("d{index}");
        catalog
            .write_immediate(|tx| {
                tx.execute(
                    "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode,
                         weight, capacity_limit, failure_domain, health, lifecycle,
                         health_at_ms, added_at_ms, detached_at_ms)
                     VALUES (?1, 's3', ?2, 'eu-west-1', 'pool', ?3, 'managed', 1, NULL, ?4,
                         'healthy', 'attached', NULL, ?5, NULL)",
                    params![id, endpoint, prefix, domain, NOW as i64 + index],
                )?;
                Ok::<_, CatalogError>(())
            })
            .unwrap();
    }

    let shared = chunk_id(0xaa, 1);
    let shared_chunk = NewChunk::new(
        shared.clone(),
        FILE,
        checksum(),
        ChunkEncoding::Raw,
        1,
        vec![0xAB; 32],
        NOW,
    )
    .with_ready(true);
    catalog
        .write_immediate(|tx| chunk_insert(tx, shared_chunk.clone()))
        .unwrap();

    let ec_id = chunk_id(0xee, 1);
    let ec_chunk = NewChunk::new(
        ec_id.clone(),
        EC_SIZE,
        checksum(),
        ChunkEncoding::Ec42,
        1,
        vec![0xAB; ((EC_SIZE / BLOCK) * 32) as usize],
        NOW,
    )
    .with_ready(true);
    catalog
        .write_immediate(|tx| chunk_insert(tx, ec_chunk.clone()))
        .unwrap();
    let shard_bytes = u64::from(s3drive_capacity::shard_size_for(EC_SIZE));
    for index in 0..6u8 {
        let member = format!("m{index}");
        let prefix = format!("data/{member}/");
        let endpoint = format!("https://{member}.example");
        let shard = Some(index);
        let piece = NewPiece {
            chunk_id: ec_id.clone(),
            piece_index: index,
            role: PieceRole::Shard,
            member_id: member.clone(),
            physical_key: s3drive_catalog::pool::model::canonical_piece_key(&ec_id, shard).unwrap(),
            key_digest: piece_key_digest(&prefix, POOL, ec_id.as_str(), shard),
            endpoint_fingerprint: member_endpoint_fingerprint(&member, &endpoint, "pool", &prefix),
            checksum: checksum(),
            member_etag: Some(format!("\"etag-{index}\"")),
            member_size: Some(shard_bytes),
            state: PieceState::Present,
            verified_at_ms: Some(NOW),
            written_at_ms: NOW,
        };
        catalog
            .write_immediate(|tx| piece_upsert(tx, piece.clone()))
            .unwrap();
    }

    // all ten thousand files in one transaction, so the setup is not ten
    // thousand transactions of its own
    catalog
        .write_immediate(|tx| -> Result<(), FilesError> {
            for index in 0..SEEDED {
                let key = catalog_key(index);
                commit_generation(tx, commit_for(&key, index as u64 + 1, 0, &shared))?;
            }
            Ok(())
        })
        .unwrap();
    catalog
}

/// One generation commit, in the door the write path uses (`BEGIN IMMEDIATE`:
/// the base-generation check, the row writes and the seq bump in one window).
fn commits(c: &mut Criterion) {
    let mut catalog = seeded();
    let shared = chunk_id(0xaa, 1);

    let mut group = c.benchmark_group("catalog_commit_generation");
    group.bench_function("insert", |b| {
        let next = Cell::new(1_000_000_u64);
        b.iter(|| {
            let n = next.get();
            next.set(n + 1);
            let key = format!("objects/insert-{n:07}.bin");
            let commit = commit_for(&key, n, 0, &shared);
            let outcome = catalog
                .write_immediate(|tx| commit_generation(tx, commit.clone()))
                .unwrap();
            assert_eq!(outcome.generation, 1, "a fresh key starts at generation 1");
            assert!(outcome.created, "a fresh key really inserted");
            assert_eq!(outcome.refs, 1);
        });
    });

    // warm one generation so the measured path is the overwrite the store takes
    // on every save, not the insert
    let warm = commit_for("objects/overwrite.bin", 1, 0, &shared);
    let first = catalog
        .write_immediate(|tx| commit_generation(tx, warm))
        .unwrap();
    group.bench_function("overwrite", |b| {
        let base = Cell::new(first.generation);
        b.iter(|| {
            let generation = base.get();
            let commit = commit_for("objects/overwrite.bin", generation + 1, generation, &shared);
            let outcome = catalog
                .write_immediate(|tx| commit_generation(tx, commit.clone()))
                .unwrap();
            base.set(outcome.generation);
            assert_eq!(outcome.generation, generation + 1);
            assert!(!outcome.created, "the overwrite replaced an existing row");
            assert!(!outcome.replayed);
        });
    });
    group.finish();
}

/// Reading one chunk's pieces: every read, repair and piece move starts here.
fn piece_lists(c: &mut Criterion) {
    let catalog = seeded();
    let ec_id = chunk_id(0xee, 1);
    let mut group = c.benchmark_group("catalog_pieces_of_chunk");
    group.bench_function("ec_4_2", |b| {
        b.iter(|| {
            let pieces = catalog.read(|conn| pieces_of_chunk(conn, &ec_id)).unwrap();
            assert_eq!(pieces.len(), 6, "all six shards are listed");
            assert!(pieces.iter().all(|row| row.state == PieceState::Present));
            pieces
        });
    });
    group.finish();
}

/// The keyset page Explorer opens a directory with.
fn listings(c: &mut Criterion) {
    let catalog = seeded();
    let mut group = c.benchmark_group("catalog_list_live_files");

    for max_keys in [100_usize, 1000] {
        group.throughput(Throughput::Elements(max_keys as u64));
        group.bench_with_input(
            BenchmarkId::new("first_page", max_keys),
            &max_keys,
            |b, &max_keys| {
                let query = FileListQuery {
                    prefix: PREFIX,
                    delimiter: None,
                    after_key: None,
                    max_keys,
                };
                b.iter(|| {
                    let page = catalog.read(|conn| list_live_files(conn, &query)).unwrap();
                    assert_eq!(page.entries.len(), max_keys, "a page returns its size");
                    assert!(page.is_truncated, "ten thousand files do not fit one page");
                    assert!(page.next_after.is_some());
                    page
                });
            },
        );
    }

    // from a cursor nine thousand keys in: the case a full scan or a LIKE filter
    // would blow up on
    let deep = catalog_key(9_000);
    group.bench_function("deep_page/100", |b| {
        let query = FileListQuery {
            prefix: PREFIX,
            delimiter: None,
            after_key: Some(&deep),
            max_keys: 100,
        };
        b.iter(|| {
            let page = catalog.read(|conn| list_live_files(conn, &query)).unwrap();
            assert_eq!(page.entries.len(), 100);
            assert_eq!(
                page.entries[0].file_key,
                catalog_key(9_001),
                "the deep page starts right after the cursor"
            );
            assert!(page.is_truncated);
            page
        });
    });
    group.finish();
}

criterion_group!(benches, commits, piece_lists, listings);
criterion_main!(benches);
