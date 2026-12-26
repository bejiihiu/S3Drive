//! The catalog helpers GC rides on top of: the extended reachability set
//! (`gc_reachable`), the chunk-size listing, the guarded chunk-row delete and
//! the two orphan-metadata predicates.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use rusqlite::{Connection, params};
use s3drive_catalog::pool::gc::{
    SweptChunk, chunk_sizes, delete_swept_chunk, head_is_referenced, manifest_is_referenced,
};
use s3drive_catalog::pool::model::ChunkId;
use s3drive_catalog::pool::reach::gc_reachable;
use s3drive_catalog::pool::{PoolCatalog, PoolMeta};
use s3drive_testkit::TestDir;

const NOW: u64 = 1_700_000_000_000;
const CHUNK_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const CHUNK_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const CHUNK_C: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const CHUNK_D: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
const FILE_REF: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const MANIFEST: &str = ".s3drive/chunks/manifests/1111111111111111111111111111111111111111111111111111111111111111/00000000000000000001.cbor";

struct Fixture {
    catalog: PoolCatalog,
    path: std::path::PathBuf,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
        Self {
            catalog,
            path,
            _dir: dir,
        }
    }

    fn exec(&self, sql: &str, params: impl rusqlite::Params) {
        let conn = Connection::open(&self.path).unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        conn.execute(sql, params).unwrap();
    }

    fn member(&self, id: &str) {
        self.exec(
            "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
                 capacity_limit, failure_domain, health, lifecycle, health_at_ms, added_at_ms,
                 detached_at_ms)
             VALUES (?1, 's3', 'https://e.example', 'eu', 'pool', 'p/', 'managed', 1, NULL, 'd1',
                 'healthy', 'attached', NULL, 10, NULL)",
            params![id],
        );
    }

    fn chunk(&self, id: &str, size: i64) {
        self.exec(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests,
                 ready, created_at_ms)
             VALUES (?1, ?2, 'sha256:AAAA', 'raw', 1, 1048576, zeroblob(32), 1, 10)",
            params![id, size],
        );
    }

    fn piece(&self, chunk: &str, member: &str) {
        self.exec(
            "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                 key_digest, endpoint_fingerprint, checksum, member_etag, member_size, state,
                 verified_at_ms, written_at_ms)
             VALUES (?1, 0, 'primary', ?2, 's3drive/chunks/r/aa/key', 'kd', 'fp', 'sha256:AAAA',
                 '\"e1\"', 4, 'present', 10, 10)",
            params![chunk, member],
        );
    }

    fn live_file(&self, key: &str, generation: i64) {
        self.exec(
            "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size,
                 manifest_sha256, head_etag, state, created_at_ms, modified_at_ms)
             VALUES (?1, ?2, ?3, 4, 4, ?4, '\"h\"', 'live', 10, 10)",
            params![
                key,
                FILE_REF,
                generation,
                "2222222222222222222222222222222222222222222222222222222222222222"
            ],
        );
        self.exec(
            "INSERT INTO chunk_generations(file_key, generation, manifest_key, manifest_sha256,
                 size, chunk_size, chunk_count, parent_generation, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, 4, 4, 1, NULL, 10)",
            params![
                key,
                generation,
                MANIFEST,
                "2222222222222222222222222222222222222222222222222222222222222222"
            ],
        );
    }

    fn ref_row(&self, key: &str, generation: i64, chunk: &str) {
        self.exec(
            "INSERT INTO chunk_refs(file_key, generation, chunk_index, chunk_id, size, checksum,
                 encoding, blocks_digest)
             VALUES (?1, ?2, 0, ?3, 4, 'sha256:AAAA', 'raw', ?4)",
            params![
                key,
                generation,
                chunk,
                "3333333333333333333333333333333333333333333333333333333333333333"
            ],
        );
    }

    fn intent(&self, op: &str, chunk: &str, state: &str) {
        self.exec(
            "INSERT INTO piece_journal(op, chunk_id, piece_index, src_member, src_physical,
                 src_etag, dst_member, dst_physical, bytes, checksum, state, attempts,
                 created_at_ms, touched_at_ms, detail)
             VALUES (?1, ?2, 0, 'm1', 'p', '\"e\"', 'm1', 'p', 4, 'sha256:AAAA', ?3, 0, 10, 10,
                 NULL)",
            params![op, chunk, state],
        );
    }

    fn txn(&self, id: &str, state: &str, manifest_key: Option<&str>) {
        self.exec(
            "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, upload_id,
                 base_generation, new_generation, state, chunk_size, size, manifest_key,
                 manifest_sha256, control_etag, detail, created_at_ms, touched_at_ms)
             VALUES (?1, 'put', 's3drive/data/a', ?2, NULL, 0, 1, ?3, 4, 4, ?4, NULL, NULL, NULL,
                 10, 20)",
            params![id, FILE_REF, state, manifest_key],
        );
    }
}

fn id(text: &str) -> ChunkId {
    ChunkId::parse(text).unwrap()
}

#[test]
fn chunk_sizes_lists_every_chunk_in_id_order() {
    let f = Fixture::new("pool-gc-sizes");
    f.chunk(CHUNK_B, 200);
    f.chunk(CHUNK_A, 100);
    let rows = f.catalog.read(chunk_sizes).unwrap();
    assert_eq!(rows, vec![(id(CHUNK_A), 100), (id(CHUNK_B), 200)]);
}

#[test]
fn delete_swept_chunk_refuses_pieces_and_live_refs_and_cascades_candidate() {
    let mut f = Fixture::new("pool-gc-delete");
    f.member("m1");
    f.chunk(CHUNK_A, 4);
    f.piece(CHUNK_A, "m1");
    f.chunk(CHUNK_B, 4);
    f.chunk(CHUNK_C, 4);
    f.live_file("s3drive/data/a", 1);
    f.ref_row("s3drive/data/a", 1, CHUNK_C);

    // a chunk with piece rows is never deleted: a cascade would skip the ledger
    let held = f
        .catalog
        .write_immediate(|tx| {
            Ok::<_, s3drive_catalog::pool::gc::GcError>(delete_swept_chunk(tx, &id(CHUNK_A))?)
        })
        .unwrap();
    assert_eq!(held, SweptChunk::PiecesRemain { remaining: 1 });
    assert!(
        f.catalog
            .read(|conn| Ok(chunk_exists(conn, CHUNK_A)))
            .unwrap()
    );

    // a referenced chunk is left alone even when no pieces are left
    let referenced = f
        .catalog
        .write_immediate(|tx| {
            Ok::<_, s3drive_catalog::pool::gc::GcError>(delete_swept_chunk(tx, &id(CHUNK_C))?)
        })
        .unwrap();
    assert_eq!(referenced, SweptChunk::Referenced);
    assert!(
        f.catalog
            .read(|conn| Ok(chunk_exists(conn, CHUNK_C)))
            .unwrap()
    );

    // an unreachable chunk without pieces goes, and its candidate row cascades
    let deleted = f
        .catalog
        .write_immediate(|tx| {
            s3drive_catalog::pool::gc::mark_candidate_tx(tx, &id(CHUNK_B), 4, 100)?;
            delete_swept_chunk(tx, &id(CHUNK_B))
        })
        .unwrap();
    assert_eq!(deleted, SweptChunk::Deleted);
    let leftover: i64 = f
        .catalog
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT (SELECT COUNT(*) FROM chunks WHERE id = ?1)
                      + (SELECT COUNT(*) FROM chunk_gc_candidates WHERE chunk_id = ?1)",
                params![CHUNK_B],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(leftover, 0);

    // a second delete is a no-op
    let missing = f
        .catalog
        .write_immediate(|tx| {
            Ok::<_, s3drive_catalog::pool::gc::GcError>(delete_swept_chunk(tx, &id(CHUNK_B))?)
        })
        .unwrap();
    assert_eq!(missing, SweptChunk::Missing);
}

#[test]
fn gc_reachable_adds_open_write_intents_but_not_delete_intents() {
    let f = Fixture::new("pool-gc-reach");
    f.member("m1");
    for chunk in [CHUNK_A, CHUNK_B, CHUNK_C, CHUNK_D] {
        f.chunk(chunk, 4);
    }
    f.live_file("s3drive/data/a", 1);
    f.ref_row("s3drive/data/a", 1, CHUNK_A);
    // CHUNK_B is held by an open write intent, CHUNK_C by an open delete intent
    // (the sweep's own op, which must not pin its candidate), CHUNK_D by a
    // settled write intent (no longer pins).
    f.intent("write_piece", CHUNK_B, "pending");
    f.intent("delete_piece", CHUNK_C, "pending");
    f.intent("write_piece", CHUNK_D, "committed");

    let reachable = f.catalog.read(gc_reachable).unwrap();
    assert!(reachable.contains(&id(CHUNK_A)));
    assert!(reachable.contains(&id(CHUNK_B)));
    assert!(!reachable.contains(&id(CHUNK_C)));
    assert!(!reachable.contains(&id(CHUNK_D)));
}

#[test]
fn orphan_predicates_protect_generations_files_and_open_transactions() {
    let f = Fixture::new("pool-gc-orphans");
    // nothing exists yet: both objects are orphans
    assert!(
        !f.catalog
            .read(|conn| manifest_is_referenced(conn, MANIFEST))
            .unwrap()
    );
    assert!(
        !f.catalog
            .read(|conn| head_is_referenced(conn, FILE_REF))
            .unwrap()
    );

    // an open transaction pins both the manifest it named and its file ref
    f.txn("txn-open", "commit", Some(MANIFEST));
    assert!(
        f.catalog
            .read(|conn| manifest_is_referenced(conn, MANIFEST))
            .unwrap()
    );
    assert!(
        f.catalog
            .read(|conn| head_is_referenced(conn, FILE_REF))
            .unwrap()
    );

    // a terminal transaction pins nothing
    let mut g = Fixture::new("pool-gc-orphans-closed");
    g.txn("txn-done", "aborted", Some(MANIFEST));
    assert!(
        !g.catalog
            .read(|conn| manifest_is_referenced(conn, MANIFEST))
            .unwrap()
    );
    assert!(
        !g.catalog
            .read(|conn| head_is_referenced(conn, FILE_REF))
            .unwrap()
    );

    // a committed generation pins its manifest and its file row pins the head
    let mut h = Fixture::new("pool-gc-orphans-live");
    h.live_file("s3drive/data/a", 1);
    assert!(
        h.catalog
            .read(|conn| manifest_is_referenced(conn, MANIFEST))
            .unwrap()
    );
    assert!(
        h.catalog
            .read(|conn| head_is_referenced(conn, FILE_REF))
            .unwrap()
    );
}

fn chunk_exists(conn: &Connection, chunk: &str) -> bool {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM chunks WHERE id = ?1)",
        params![chunk],
        |row| row.get::<_, i64>(0),
    )
    .unwrap()
        != 0
}
