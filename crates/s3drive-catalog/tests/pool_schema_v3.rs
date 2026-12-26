//! Schema v3 through the public surface: a fresh catalog is chunk-only, every
//! table/index/CHECK/FK from the final DDL is really there, reopening is a
//! no-op, and whole-object files (v1/v2) are refused with the migration hint.
//!
//! The v2 fixture is the frozen v1 DDL plus the two v2 `ALTER`s — exactly what
//! a 0.1.0 build left on disk. It lives only here and in the legacy reader's
//! tests; the live schema knows nothing about it.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use rusqlite::{Connection, params};
use s3drive_catalog::pool::{CatalogError, FORMAT_VERSION, PoolCatalog, PoolMeta, SCHEMA_VERSION};
use s3drive_testkit::TestDir;

/// What a v2 pool catalog file holds: v1 tables, v2 counter columns, user_version 2.
const V2_DDL: &str = "
CREATE TABLE pool_state (
  id             INTEGER PRIMARY KEY CHECK (id = 1),
  name           TEXT    NOT NULL,
  epoch          TEXT    NOT NULL,
  seq            INTEGER NOT NULL,
  format_version INTEGER NOT NULL,
  membership_epoch INTEGER NOT NULL DEFAULT 1,
  created_at_ms  INTEGER NOT NULL,
  updated_at_ms  INTEGER NOT NULL
);
CREATE TABLE members (
  id            TEXT PRIMARY KEY,
  provider      TEXT NOT NULL,
  endpoint      TEXT NOT NULL,
  region        TEXT NOT NULL,
  bucket        TEXT NOT NULL,
  prefix        TEXT NOT NULL,
  mode          TEXT NOT NULL,
  weight        INTEGER NOT NULL DEFAULT 1,
  capacity_limit INTEGER,
  failure_domain TEXT NOT NULL,
  health        TEXT NOT NULL,
  lifecycle     TEXT NOT NULL,
  health_at_ms  INTEGER,
  added_at_ms   INTEGER NOT NULL,
  detached_at_ms INTEGER,
  UNIQUE (endpoint, bucket, prefix)
);
CREATE TABLE objects (
  key             TEXT PRIMARY KEY,
  size            INTEGER NOT NULL,
  version         INTEGER NOT NULL,
  checksum        TEXT,
  content_type    TEXT,
  created_at_ms   INTEGER NOT NULL,
  modified_at_ms  INTEGER NOT NULL,
  state           TEXT NOT NULL,
  deleted_at_ms   INTEGER,
  copies_expected INTEGER NOT NULL,
  origin          TEXT NOT NULL
);
CREATE TABLE locations (
  object_key    TEXT NOT NULL REFERENCES objects(key) ON DELETE CASCADE,
  member_id     TEXT NOT NULL REFERENCES members(id),
  physical_key  TEXT NOT NULL,
  role          TEXT NOT NULL,
  state         TEXT NOT NULL,
  written_at_ms INTEGER NOT NULL,
  PRIMARY KEY (object_key, member_id)
);
CREATE TABLE journal (
  seq              INTEGER PRIMARY KEY AUTOINCREMENT,
  op               TEXT    NOT NULL,
  object_key       TEXT    NOT NULL,
  state            TEXT    NOT NULL,
  created_at_ms    INTEGER NOT NULL,
  touched_at_ms    INTEGER NOT NULL
);
CREATE TABLE capacity (
  member_id        TEXT PRIMARY KEY REFERENCES members(id),
  reported_used    INTEGER,
  reported_at_ms   INTEGER,
  reported_source  TEXT NOT NULL DEFAULT 'none',
  indexed_used     INTEGER NOT NULL DEFAULT 0,
  reserve_floor    INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE reservations (
  id            TEXT PRIMARY KEY,
  member_id     TEXT NOT NULL REFERENCES members(id),
  object_key    TEXT NOT NULL,
  seq           INTEGER,
  bytes         INTEGER NOT NULL,
  created_at_ms INTEGER NOT NULL,
  touched_at_ms INTEGER NOT NULL
);
CREATE TABLE multipart (
  upload_key       TEXT PRIMARY KEY,
  object_key       TEXT NOT NULL,
  member_id        TEXT NOT NULL REFERENCES members(id),
  physical_key     TEXT NOT NULL,
  bytes_reserved   INTEGER NOT NULL DEFAULT 0,
  started_at_ms    INTEGER NOT NULL,
  touched_at_ms    INTEGER NOT NULL
);
CREATE TABLE placement_counters (
  member_id      TEXT PRIMARY KEY REFERENCES members(id),
  objects        INTEGER NOT NULL DEFAULT 0,
  last_placed_ms INTEGER
);
CREATE TABLE counters_daily (
  day         TEXT NOT NULL,
  member_id   TEXT NOT NULL,
  puts        INTEGER NOT NULL DEFAULT 0,
  gets        INTEGER NOT NULL DEFAULT 0,
  deletes     INTEGER NOT NULL DEFAULT 0,
  bytes_written INTEGER NOT NULL DEFAULT 0,
  bytes_read    INTEGER NOT NULL DEFAULT 0,
  physical_sampled INTEGER NOT NULL DEFAULT 0,
  logical_bytes INTEGER NOT NULL DEFAULT 0,
  objects INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (day, member_id)
);
";

const EPOCH: &str = "b1d4c1a2-0000-4000-8000-000000000000";
const CHUNK_ID: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const FILE_REF: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const SHA_HEX: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const DIGEST_HEX: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

/// Every table the final v3 DDL creates, sorted.
const TABLES: &[&str] = &[
    "capacity",
    "chunk_files",
    "chunk_gc_candidates",
    "chunk_generations",
    "chunk_pieces",
    "chunk_refs",
    "chunk_snapshot_refs",
    "chunk_snapshots",
    "chunk_transactions",
    "chunk_txn_chunks",
    "chunk_upload_chunks",
    "chunk_upload_parts",
    "chunk_uploads",
    "chunks",
    "counters_daily",
    "members",
    "piece_journal",
    "placement_counters",
    "pool_state",
    "reservations",
];

/// Every non-autoindex index the final v3 DDL creates, sorted.
const INDEXES: &[&str] = &[
    "chunk_files_state",
    "chunk_gc_due",
    "chunk_pieces_member",
    "chunk_pieces_physical",
    "chunk_pieces_primary_unique",
    "chunk_pieces_shard_unique",
    "chunk_refs_chunk",
    "chunk_txn_chunks_chunk",
    "chunk_txn_file",
    "chunk_txn_one_active",
    "chunk_txn_open",
    "chunk_uploads_key",
    "chunk_uploads_open",
    "piece_journal_chunk",
    "piece_journal_open",
    "reservations_chunk",
    "reservations_member",
];

/// The whole-object tables the cutover removed.
const OLD_TABLES: &[&str] = &["journal", "locations", "multipart", "objects"];

fn table_names(conn: &Connection) -> Vec<String> {
    let mut names: Vec<String> = conn
        .prepare(
            "SELECT name FROM sqlite_master
              WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    names.sort();
    names
}

fn index_names(conn: &Connection) -> Vec<String> {
    let mut names: Vec<String> = conn
        .prepare(
            "SELECT name FROM sqlite_master
              WHERE type = 'index' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    names.sort();
    names
}

fn count(conn: &Connection, table: &str) -> i64 {
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
        row.get(0)
    })
    .unwrap()
}

fn has_column(conn: &Connection, table: &str, column: &str) -> bool {
    conn.query_row(
        "SELECT COUNT(*) FROM pragma_table_info(?1) WHERE name = ?2",
        params![table, column],
        |row| row.get::<_, i64>(0),
    )
    .unwrap()
        == 1
}

/// Write a whole-object catalog fixture at `user_version` 1 or 2.
fn legacy_file(tag: &str, version: i64) -> (TestDir, std::path::PathBuf) {
    let dir = TestDir::new(tag);
    let path = dir.join("catalog.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(V2_DDL).unwrap();
    conn.pragma_update(None, "user_version", version).unwrap();
    conn.execute(
        "INSERT INTO pool_state(id, name, epoch, seq, format_version, created_at_ms,
             updated_at_ms)
         VALUES (1, 'legacy-pool', ?1, 7, 1, 10, 20)",
        params![EPOCH],
    )
    .unwrap();
    drop(conn);
    (dir, path)
}

#[test]
fn a_fresh_catalog_has_the_final_chunk_schema_and_no_old_tables() {
    let dir = TestDir::new("pool-v3-fresh");
    let path = dir.join("catalog.db");
    let catalog = PoolCatalog::open(&path, PoolMeta::new("fresh-pool"), 1_000).unwrap();
    assert_eq!(SCHEMA_VERSION, 3);
    assert_eq!(FORMAT_VERSION, 3);
    assert_eq!(catalog.schema_version(), 3);
    assert_eq!(catalog.pool_state().unwrap().format_version, 3);
    drop(catalog);

    let conn = Connection::open(&path).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 3);
    assert_eq!(table_names(&conn), TABLES);
    for old in OLD_TABLES {
        assert!(
            !table_names(&conn).contains(&(*old).to_owned()),
            "the old table {old} must not exist"
        );
    }
    assert_eq!(index_names(&conn), INDEXES);

    assert!(has_column(&conn, "reservations", "chunk_id"));
    assert!(has_column(&conn, "reservations", "piece_index"));
    assert!(!has_column(&conn, "reservations", "object_key"));
    assert!(has_column(&conn, "placement_counters", "pieces"));
    assert!(!has_column(&conn, "placement_counters", "objects"));
    assert!(has_column(&conn, "counters_daily", "files"));
    assert!(!has_column(&conn, "counters_daily", "objects"));
}

#[test]
fn a_v2_catalog_is_refused_with_the_migration_hint() {
    let (_dir, path) = legacy_file("pool-v3-v2", 2);
    let error = PoolCatalog::open(&path, PoolMeta::new("legacy-pool"), 5_000).unwrap_err();
    match &error {
        CatalogError::NeedsChunkMigration { found } => assert_eq!(*found, 2),
        other => panic!("expected NeedsChunkMigration, got {other}"),
    }
    assert!(error.to_string().contains("pool migrate"), "{error}");
    let conn = Connection::open(&path).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 2);
    assert_eq!(count(&conn, "objects"), 0);
}

#[test]
fn a_v1_catalog_is_refused_with_the_010_hint() {
    let (_dir, path) = legacy_file("pool-v3-v1", 1);
    let error = PoolCatalog::open(&path, PoolMeta::new("legacy-pool"), 5_000).unwrap_err();
    match &error {
        CatalogError::NeedsChunkMigration { found } => assert_eq!(*found, 1),
        other => panic!("expected NeedsChunkMigration, got {other}"),
    }
    let message = error.to_string();
    assert!(message.contains("0.1.0"), "{message}");
    assert!(message.contains("pool migrate"), "{message}");
}

#[test]
fn a_newer_schema_is_refused_as_too_new() {
    let dir = TestDir::new("pool-v3-newer");
    let path = dir.join("catalog.db");
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(V2_DDL).unwrap();
        conn.pragma_update(None, "user_version", 4).unwrap();
    }
    let error = PoolCatalog::open(&path, PoolMeta::new("legacy-pool"), 5_000).unwrap_err();
    match error {
        CatalogError::SchemaTooNew { found, supported } => {
            assert_eq!(found, 4);
            assert_eq!(supported, 3);
        }
        other => panic!("expected SchemaTooNew, got {other}"),
    }
}

#[test]
fn reopening_a_v3_catalog_keeps_chunk_rows_and_does_not_restamp() {
    let dir = TestDir::new("pool-v3-idempotent");
    let path = dir.join("catalog.db");
    {
        let catalog = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        assert_eq!(catalog.schema_version(), 3);
    }
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size,
                 block_digests, ready, created_at_ms)
             VALUES (?1, 4, 'sha256:AAAA', 'raw', 1, 1048576, ?2, 0, 10)",
            params![CHUNK_ID, vec![0u8; 32]],
        )
        .unwrap();
    }
    let catalog = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 2_000).unwrap();
    assert_eq!(catalog.schema_version(), 3);
    assert_eq!(catalog.pool_state().unwrap().created_at_ms, 1_000);
    drop(catalog);
    let conn = Connection::open(&path).unwrap();
    assert_eq!(count(&conn, "chunks"), 1);
}

/// One raw catalog connection on a fresh v3 file, with the foreign keys on so the
/// constraint tests see the same rules the catalog's own connection runs with.
struct Checks {
    db: Connection,
    _dir: TestDir,
}

impl Checks {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        {
            let _catalog = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        }
        let db = Connection::open(&path).unwrap();
        db.pragma_update(None, "foreign_keys", "ON").unwrap();
        db.execute(
            "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
                 capacity_limit, failure_domain, health, lifecycle, health_at_ms, added_at_ms,
                 detached_at_ms)
             VALUES ('aws', 's3', 'https://s3.example', 'eu-west-1', 'pool', 'data', 'managed',
                 1, NULL, 'provider:aws', 'healthy', 'attached', NULL, 10, NULL)",
            [],
        )
        .unwrap();
        Self { db, _dir: dir }
    }

    fn chunk(&self) {
        self.db
            .execute(
                "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size,
                     block_digests, ready, created_at_ms)
                 VALUES (?1, 4, 'sha256:AAAA', 'raw', 1, 1048576, ?2, 1, 10)",
                params![CHUNK_ID, vec![0u8; 32]],
            )
            .unwrap();
    }

    fn piece(&self) {
        self.db
            .execute(
                "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                     key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
                 VALUES (?1, 0, 'primary', 'aws', 's3drive/chunks/r/aa/x', 'blake3:cc',
                     'sha256:dd', 'sha256:AAAA', 'present', 10)",
                params![CHUNK_ID],
            )
            .unwrap();
    }

    fn file(&self) {
        self.db
            .execute(
                "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size,
                     manifest_sha256, state, created_at_ms, modified_at_ms)
                 VALUES ('s3drive/data/f1', ?1, 1, 4, 4, ?2, 'live', 10, 10)",
                params![FILE_REF, SHA_HEX],
            )
            .unwrap();
    }

    fn generation(&self) {
        self.db
            .execute(
                "INSERT INTO chunk_generations(file_key, generation, manifest_key,
                     manifest_sha256, size, chunk_size, chunk_count, parent_generation,
                     created_at_ms)
                 VALUES ('s3drive/data/f1', 1, '.s3drive/chunks/manifests/r/1.cbor', ?1, 4, 4,
                     1, NULL, 10)",
                params![SHA_HEX],
            )
            .unwrap();
    }

    fn txn(&self, id: &str, state: &str, new_generation: i64) {
        self.db
            .execute(
                "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, upload_id,
                     base_generation, new_generation, state, chunk_size, size, manifest_key,
                     manifest_sha256, control_etag, detail, created_at_ms, touched_at_ms)
                 VALUES (?1, 'put', 's3drive/data/f1', ?2, NULL, 0, ?3, ?4, 4, 4, NULL, NULL,
                     NULL, NULL, 10, 10)",
                params![id, FILE_REF, new_generation, state],
            )
            .unwrap();
    }

    fn upload(&self) {
        self.db
            .execute(
                "INSERT INTO chunk_uploads(upload_id, file_key, file_ref, base_generation,
                     new_generation, base_etag, chunk_size, protection, state, bytes_received,
                     chunks_finalized, spool_dir, created_at_ms, touched_at_ms)
                 VALUES ('chk1:up1', 's3drive/data/f1', ?1, 0, 1, NULL, 4, 'single', 'open',
                     0, 0, NULL, 10, 10)",
                params![FILE_REF],
            )
            .unwrap();
    }

    fn snapshot(&self) {
        self.db
            .execute(
                "INSERT INTO chunk_snapshots(id, name, state, record_key, created_at_ms)
                 VALUES ('snap-1', 'first', 'active', '.s3drive/chunks/snapshots/snap-1.json',
                     10)",
                [],
            )
            .unwrap();
    }
}

fn refused(db: &Connection, sql: &str, what: &str) {
    let error = match db.execute(sql, []) {
        Ok(_) => panic!("{what}: the row was accepted, expected a constraint refusal"),
        Err(error) => error,
    };
    let text = error.to_string();
    assert!(
        text.contains("constraint failed"),
        "{what}: expected a constraint refusal, got {text}"
    );
}

#[test]
fn piece_uniqueness_guards_shard_indices_and_the_primary() {
    let f = Checks::new("pool-v3-piece-unique");
    f.db.execute(
        "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
             capacity_limit, failure_domain, health, lifecycle, health_at_ms, added_at_ms,
             detached_at_ms)
         VALUES ('r2', 's3', 'https://r2.example', 'eu-west-1', 'pool', 'data', 'managed',
             1, NULL, 'provider:r2', 'healthy', 'attached', NULL, 10, NULL)",
        [],
    )
    .unwrap();
    f.chunk();
    f.piece();

    // a second primary of the same chunk — even on another member — is refused
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                 key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
             VALUES ('{}', 0, 'primary', 'r2', 'p', 'd', 'f', 'c', 'present', 1)",
            CHUNK_ID
        ),
        "second primary for one chunk",
    );
    // mirror-2's replica lives beside the primary (different role) and is legal
    f.db.execute(
        &format!(
            "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                 key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
             VALUES ('{}', 0, 'replica', 'r2', 'p', 'd', 'f', 'c', 'present', 1)",
            CHUNK_ID
        ),
        [],
    )
    .unwrap();

    // an ec-4-2 chunk: six distinct shard indices are fine, a repeated
    // (chunk_id, piece_index) shard is refused even on another member
    let ec_chunk = "1".repeat(64);
    f.db.execute(
        &format!(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests,
                 ready, created_at_ms)
             VALUES ('{ec_chunk}', 4, 'sha256:AAAA', 'ec-4-2', 1, 1048576, zeroblob(32), 1, 10)"
        ),
        [],
    )
    .unwrap();
    f.db.execute(
        &format!(
            "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                 key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
             VALUES ('{ec_chunk}', 0, 'shard', 'aws', 'p', 'd', 'f', 'c', 'present', 1)"
        ),
        [],
    )
    .unwrap();
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                 key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
             VALUES ('{ec_chunk}', 0, 'shard', 'r2', 'p', 'd', 'f', 'c', 'present', 1)"
        ),
        "second shard at the same piece_index",
    );
    for index in 1..=5 {
        f.db.execute(
            &format!(
                "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                     key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
                 VALUES ('{ec_chunk}', {index}, 'shard', 'aws', 'p', 'd', 'f', 'c', 'present', 1)"
            ),
            [],
        )
        .unwrap();
    }
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                 key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
             VALUES ('{ec_chunk}', 1, 'shard', 'r2', 'p', 'd', 'f', 'c', 'present', 1)"
        ),
        "second shard at piece_index 1",
    );
}

#[test]
fn chunk_tables_refuse_rows_the_ddl_forbids() {
    let f = Checks::new("pool-v3-checks");
    f.chunk();
    f.piece();

    // chunks: size window, encoding, copies, block size, raw+2, digest list length
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests, ready, created_at_ms)
             VALUES ('{}', 0, 'sha256:AAAA', 'raw', 1, 1048576, X'00', 0, 1)",
            "0".repeat(64)
        ),
        "size 0",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests, ready, created_at_ms)
             VALUES ('{}', 67108865, 'sha256:AAAA', 'raw', 1, 1048576, zeroblob(64), 0, 1)",
            "0".repeat(64)
        ),
        "size over 64 MiB",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests, ready, created_at_ms)
             VALUES ('{}', 4, 'sha256:AAAA', 'gzip', 1, 1048576, zeroblob(32), 0, 1)",
            "0".repeat(64)
        ),
        "unknown encoding",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests, ready, created_at_ms)
             VALUES ('{}', 4, 'sha256:AAAA', 'raw', 3, 1048576, zeroblob(32), 0, 1)",
            "0".repeat(64)
        ),
        "copies 3",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests, ready, created_at_ms)
             VALUES ('{}', 4, 'sha256:AAAA', 'raw', 1, 4096, zeroblob(32), 0, 1)",
            "0".repeat(64)
        ),
        "block size not 1 MiB",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests, ready, created_at_ms)
             VALUES ('{}', 4, 'sha256:AAAA', 'ec-4-2', 2, 1048576, zeroblob(32), 0, 1)",
            "0".repeat(64)
        ),
        "ec-4-2 chunk with two copies",
    );
    // mirror-2 stores a raw chunk with two pieces: raw + copies=2 is legal
    f.db.execute(
        &format!(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests, ready, created_at_ms)
             VALUES ('{}', 4, 'sha256:AAAA', 'raw', 2, 1048576, zeroblob(32), 0, 1)",
            "1".repeat(64)
        ),
        [],
    )
    .unwrap();
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests, ready, created_at_ms)
             VALUES ('{}', 4, 'sha256:AAAA', 'ec-4-2', 1, 1048576, zeroblob(31), 0, 1)",
            "0".repeat(64)
        ),
        "block_digests length",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests, ready, created_at_ms)
             VALUES ('{}', 4, 'sha256:AAAA', 'raw', 1, 1048576, zeroblob(32), 2, 1)",
            "0".repeat(64)
        ),
        "ready not 0/1",
    );

    // chunk_pieces: indices, roles, states, PK and the role/index pairing
    refused(
        &f.db,
        "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key, key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
         VALUES (NULL, 0, 'primary', 'aws', 'p', 'd', 'f', 'c', 'present', 1)",
        "missing chunk id",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key, key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
             VALUES ('{}', 1, 'primary', 'aws', 'p', 'd', 'f', 'c', 'present', 1)",
            CHUNK_ID
        ),
        "primary with piece_index 1",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key, key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
             VALUES ('{}', 6, 'shard', 'aws', 'p', 'd', 'f', 'c', 'present', 1)",
            CHUNK_ID
        ),
        "shard index 6",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key, key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
             VALUES ('{}', 0, 'spare', 'aws', 'p', 'd', 'f', 'c', 'present', 1)",
            CHUNK_ID
        ),
        "unknown piece role",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key, key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
             VALUES ('{}', 1, 'shard', 'aws', 'p', 'd', 'f', 'c', 'rotten', 1)",
            CHUNK_ID
        ),
        "unknown piece state",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key, key_digest, endpoint_fingerprint, checksum, state, written_at_ms)
             VALUES ('{}', 0, 'primary', 'aws', 'p', 'd', 'f', 'c', 'present', 1)",
            CHUNK_ID
        ),
        "duplicate piece PK",
    );

    // chunk_files: state enum, chunk_size, generation, and the three-way manifest check
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size, manifest_sha256, state, created_at_ms, modified_at_ms)
             VALUES ('k', '{}', 0, 0, 4, NULL, 'gone', 1, 1)",
            "e".repeat(64)
        ),
        "unknown file state",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size, manifest_sha256, state, created_at_ms, modified_at_ms)
             VALUES ('k', '{}', 0, 0, 0, NULL, 'live', 1, 1)",
            "e".repeat(64)
        ),
        "chunk_size 0",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size, manifest_sha256, state, created_at_ms, modified_at_ms)
             VALUES ('k', '{}', -1, 0, 4, NULL, 'live', 1, 1)",
            "e".repeat(64)
        ),
        "negative generation",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size, manifest_sha256, state, created_at_ms, modified_at_ms)
             VALUES ('k', '{}', 0, 0, 4, '{}', 'live', 1, 1)",
            "e".repeat(64),
            SHA_HEX
        ),
        "gen 0 with a manifest",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size, manifest_sha256, state, created_at_ms, modified_at_ms)
             VALUES ('k', '{}', 1, 0, 4, NULL, 'live', 1, 1)",
            "e".repeat(64)
        ),
        "live gen 1 without a manifest",
    );
    // the two legal shapes behind that check: live gen 1 with manifest, deleted gen 1 without
    f.db.execute(
        &format!(
            "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size, manifest_sha256, state, created_at_ms, modified_at_ms)
             VALUES ('deleted-ok', '{}', 1, 0, 4, NULL, 'deleted', 1, 1)",
            "f".repeat(64)
        ),
        [],
    )
    .unwrap();

    // chunk_generations: generation >= 1 and the file FK
    f.file();
    refused(
        &f.db,
        "INSERT INTO chunk_generations(file_key, generation, manifest_key, manifest_sha256, size, chunk_size, chunk_count, parent_generation, created_at_ms)
         VALUES ('s3drive/data/f1', 0, 'm', 's', 0, 4, 0, NULL, 1)",
        "generation 0",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_generations(file_key, generation, manifest_key, manifest_sha256, size, chunk_size, chunk_count, parent_generation, created_at_ms)
         VALUES ('ghost-file', 1, 'm', 's', 0, 4, 0, NULL, 1)",
        "generation without its file",
    );
    f.generation();

    // chunk_refs: index/size checks, PK, and both FKs (generation pair and chunk)
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_refs(file_key, generation, chunk_index, chunk_id, size, checksum, encoding, blocks_digest)
             VALUES ('s3drive/data/f1', 1, -1, '{}', 4, 'sha256:AAAA', 'raw', '{}')",
            CHUNK_ID, DIGEST_HEX
        ),
        "negative chunk_index",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_refs(file_key, generation, chunk_index, chunk_id, size, checksum, encoding, blocks_digest)
             VALUES ('s3drive/data/f1', 1, 0, '{}', 0, 'sha256:AAAA', 'raw', '{}')",
            CHUNK_ID, DIGEST_HEX
        ),
        "zero chunk size in refs",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_refs(file_key, generation, chunk_index, chunk_id, size, checksum, encoding, blocks_digest)
             VALUES ('s3drive/data/f1', 2, 0, '{}', 4, 'sha256:AAAA', 'raw', '{}')",
            CHUNK_ID, DIGEST_HEX
        ),
        "ref to a missing generation",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_refs(file_key, generation, chunk_index, chunk_id, size, checksum, encoding, blocks_digest)
             VALUES ('s3drive/data/f1', 1, 0, '{}', 4, 'sha256:AAAA', 'raw', '{}')",
            "9".repeat(64),
            DIGEST_HEX
        ),
        "ref to a missing chunk",
    );

    // piece_journal: op and state enums, positive bytes, piece index window
    refused(
        &f.db,
        &format!(
            "INSERT INTO piece_journal(op, chunk_id, bytes, checksum, state, created_at_ms, touched_at_ms)
             VALUES ('teleport', '{CHUNK_ID}', 4, 'sha256:AAAA', 'pending', 1, 1)"
        ),
        "unknown journal op",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO piece_journal(op, chunk_id, bytes, checksum, state, created_at_ms, touched_at_ms)
             VALUES ('write_piece', '{CHUNK_ID}', 0, 'sha256:AAAA', 'pending', 1, 1)"
        ),
        "zero piece bytes",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO piece_journal(op, chunk_id, piece_index, bytes, checksum, state, created_at_ms, touched_at_ms)
             VALUES ('write_piece', '{CHUNK_ID}', 6, 4, 'sha256:AAAA', 'pending', 1, 1)"
        ),
        "journal piece index 6",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO piece_journal(op, chunk_id, bytes, checksum, state, created_at_ms, touched_at_ms)
             VALUES ('write_piece', '{CHUNK_ID}', 4, 'sha256:AAAA', 'zombie', 1, 1)"
        ),
        "unknown journal state",
    );

    // chunk_transactions: kind/state enums, new = base + 1, and the active uniqueness
    refused(
        &f.db,
        "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, base_generation, new_generation, state, chunk_size, size, created_at_ms, touched_at_ms)
         VALUES ('t0', 'teleport', 'k', 'r', 0, 1, 'prepare', 4, 4, 1, 1)",
        "unknown transaction kind",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, base_generation, new_generation, state, chunk_size, size, created_at_ms, touched_at_ms)
         VALUES ('t0', 'put', 'k', 'r', 0, 1, 'flying', 4, 4, 1, 1)",
        "unknown transaction state",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, base_generation, new_generation, state, chunk_size, size, created_at_ms, touched_at_ms)
         VALUES ('t0', 'put', 'k', 'r', 1, 3, 'prepare', 4, 4, 1, 1)",
        "new generation not base + 1",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, base_generation, new_generation, state, chunk_size, size, created_at_ms, touched_at_ms)
         VALUES ('t0', 'put', 'k', 'r', -1, 0, 'prepare', 4, 4, 1, 1)",
        "negative base generation",
    );
    f.txn("txn-1", "prepare", 1);
    refused(
        &f.db,
        "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, base_generation, new_generation, state, chunk_size, size, created_at_ms, touched_at_ms)
         VALUES ('txn-2', 'put', 's3drive/data/f1', 'r', 0, 1, 'upload', 4, 4, 1, 1)",
        "second active transaction for the same file and generation",
    );
    // once the first is terminal the slot frees up
    f.db.execute(
        "UPDATE chunk_transactions SET state = 'aborted' WHERE id = 'txn-1'",
        [],
    )
    .unwrap();
    f.txn("txn-2", "prepare", 1);

    // chunk_txn_chunks: enum, copies, size, PK, FK
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_txn_chunks(txn_id, chunk_index, chunk_id, size, checksum, encoding, copies, state)
             VALUES ('txn-2', 0, '{}', 4, 'sha256:AAAA', 'raw', 1, 'pending')",
            CHUNK_ID
        ),
        "unknown txn chunk state",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_txn_chunks(txn_id, chunk_index, chunk_id, size, checksum, encoding, copies, state)
             VALUES ('txn-2', 0, '{}', 0, 'sha256:AAAA', 'raw', 1, 'planned')",
            CHUNK_ID
        ),
        "zero txn chunk size",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_txn_chunks(txn_id, chunk_index, chunk_id, size, checksum, encoding, copies, state)
             VALUES ('txn-2', 0, '{}', 4, 'sha256:AAAA', 'raw', 3, 'planned')",
            CHUNK_ID
        ),
        "txn chunk copies 3",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_txn_chunks(txn_id, chunk_index, chunk_id, size, checksum, encoding, copies, state)
             VALUES ('ghost-txn', 0, '{}', 4, 'sha256:AAAA', 'raw', 1, 'planned')",
            CHUNK_ID
        ),
        "txn chunk without its transaction",
    );
    f.db.execute(
        &format!(
            "INSERT INTO chunk_txn_chunks(txn_id, chunk_index, chunk_id, size, checksum, encoding, copies, state)
             VALUES ('txn-2', 0, '{}', 4, 'sha256:AAAA', 'raw', 1, 'planned')",
            CHUNK_ID
        ),
        [],
    )
    .unwrap();

    // chunk_uploads: protection/state enums, base+1, chunk_size
    refused(
        &f.db,
        "INSERT INTO chunk_uploads(upload_id, file_key, file_ref, base_generation, new_generation, chunk_size, protection, state, created_at_ms, touched_at_ms)
         VALUES ('u0', 'k', 'r', 0, 1, 4, 'triple', 'open', 1, 1)",
        "unknown protection",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_uploads(upload_id, file_key, file_ref, base_generation, new_generation, chunk_size, protection, state, created_at_ms, touched_at_ms)
         VALUES ('u0', 'k', 'r', 0, 1, 4, 'single', 'closed', 1, 1)",
        "unknown upload state",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_uploads(upload_id, file_key, file_ref, base_generation, new_generation, chunk_size, protection, state, created_at_ms, touched_at_ms)
         VALUES ('u0', 'k', 'r', 1, 3, 4, 'single', 'open', 1, 1)",
        "upload new generation not base + 1",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_uploads(upload_id, file_key, file_ref, base_generation, new_generation, chunk_size, protection, state, created_at_ms, touched_at_ms)
         VALUES ('u0', 'k', 'r', 0, 1, 0, 'single', 'open', 1, 1)",
        "upload chunk_size 0",
    );
    f.upload();

    // chunk_upload_parts: part number window, size, FK
    refused(
        &f.db,
        "INSERT INTO chunk_upload_parts(upload_id, part_number, etag, size, checksum, received_at_ms)
         VALUES ('chk1:up1', 0, 'p-1', 4, 'sha256:AAAA', 1)",
        "part number 0",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_upload_parts(upload_id, part_number, etag, size, checksum, received_at_ms)
         VALUES ('chk1:up1', 10001, 'p-1', 4, 'sha256:AAAA', 1)",
        "part number 10001",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_upload_parts(upload_id, part_number, etag, size, checksum, received_at_ms)
         VALUES ('chk1:up1', 1, 'p-1', 0, 'sha256:AAAA', 1)",
        "zero part size",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_upload_parts(upload_id, part_number, etag, size, checksum, received_at_ms)
         VALUES ('ghost', 1, 'p-1', 4, 'sha256:AAAA', 1)",
        "part without its upload",
    );
    f.db.execute(
        "INSERT INTO chunk_upload_parts(upload_id, part_number, etag, size, checksum, received_at_ms)
         VALUES ('chk1:up1', 10000, 'p-10000', 4, 'sha256:AAAA', 1)",
        [],
    )
    .unwrap();

    // chunk_upload_chunks: copies, PK, FK
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_upload_chunks(upload_id, chunk_index, chunk_id, size, checksum, encoding, copies)
             VALUES ('chk1:up1', 0, '{}', 4, 'sha256:AAAA', 'raw', 0)",
            CHUNK_ID
        ),
        "upload chunk copies 0",
    );
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_upload_chunks(upload_id, chunk_index, chunk_id, size, checksum, encoding, copies)
             VALUES ('ghost', 0, '{}', 4, 'sha256:AAAA', 'raw', 1)",
            CHUNK_ID
        ),
        "upload chunk without its upload",
    );
    f.db.execute(
        &format!(
            "INSERT INTO chunk_upload_chunks(upload_id, chunk_index, chunk_id, size, checksum, encoding, copies)
             VALUES ('chk1:up1', 0, '{}', 4, 'sha256:AAAA', 'raw', 1)",
            CHUNK_ID
        ),
        [],
    )
    .unwrap();

    // chunk_snapshots / refs: state enum, name uniqueness, generation >= 1, FKs
    f.snapshot();
    refused(
        &f.db,
        "INSERT INTO chunk_snapshots(id, name, state, record_key, created_at_ms)
         VALUES ('snap-2', 'first', 'active', 'k', 1)",
        "duplicate snapshot name",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_snapshots(id, name, state, record_key, created_at_ms)
         VALUES ('snap-2', 'second', 'frozen', 'k', 1)",
        "unknown snapshot state",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_snapshot_refs(snapshot_id, file_key, generation, manifest_sha256)
         VALUES ('snap-1', 's3drive/data/f1', 0, 's')",
        "snapshot ref generation 0",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_snapshot_refs(snapshot_id, file_key, generation, manifest_sha256)
         VALUES ('snap-1', 's3drive/data/f1', 9, 's')",
        "snapshot ref to a missing generation",
    );
    refused(
        &f.db,
        "INSERT INTO chunk_snapshot_refs(snapshot_id, file_key, generation, manifest_sha256)
         VALUES ('ghost', 's3drive/data/f1', 1, 's')",
        "snapshot ref without its snapshot",
    );
    f.db.execute(
        "INSERT INTO chunk_snapshot_refs(snapshot_id, file_key, generation, manifest_sha256)
         VALUES ('snap-1', 's3drive/data/f1', 1, 'sha')",
        [],
    )
    .unwrap();

    // chunk_gc_candidates: FK to chunks and the chunk-id PK
    refused(
        &f.db,
        &format!(
            "INSERT INTO chunk_gc_candidates(chunk_id, marked_at_ms)
             VALUES ('{}', 1)",
            "9".repeat(64)
        ),
        "candidate for a missing chunk",
    );
    f.db.execute(
        &format!(
            "INSERT INTO chunk_gc_candidates(chunk_id, marked_at_ms, bytes_estimate)
             VALUES ('{}', 1, 4)",
            CHUNK_ID
        ),
        [],
    )
    .unwrap();
}

#[test]
fn deleting_a_parent_takes_its_chunk_children_along() {
    let f = Checks::new("pool-v3-cascade");
    f.chunk();
    f.piece();
    f.file();
    f.generation();
    f.db.execute(
        &format!(
            "INSERT INTO chunk_refs(file_key, generation, chunk_index, chunk_id, size, checksum, encoding, blocks_digest)
             VALUES ('s3drive/data/f1', 1, 0, '{}', 4, 'sha256:AAAA', 'raw', '{}')",
            CHUNK_ID, DIGEST_HEX
        ),
        [],
    )
    .unwrap();
    f.txn("txn-1", "prepare", 1);
    f.db.execute(
        &format!(
            "INSERT INTO chunk_txn_chunks(txn_id, chunk_index, chunk_id, size, checksum, encoding, copies, state)
             VALUES ('txn-1', 0, '{}', 4, 'sha256:AAAA', 'raw', 1, 'planned')",
            CHUNK_ID
        ),
        [],
    )
    .unwrap();
    f.upload();
    f.db.execute(
        "INSERT INTO chunk_upload_parts(upload_id, part_number, etag, size, checksum, received_at_ms)
         VALUES ('chk1:up1', 1, 'p-1', 4, 'sha256:AAAA', 1)",
        [],
    )
    .unwrap();
    f.db.execute(
        &format!(
            "INSERT INTO chunk_upload_chunks(upload_id, chunk_index, chunk_id, size, checksum, encoding, copies)
             VALUES ('chk1:up1', 0, '{}', 4, 'sha256:AAAA', 'raw', 1)",
            CHUNK_ID
        ),
        [],
    )
    .unwrap();
    f.snapshot();
    f.db.execute(
        "INSERT INTO chunk_snapshot_refs(snapshot_id, file_key, generation, manifest_sha256)
         VALUES ('snap-1', 's3drive/data/f1', 1, 'sha')",
        [],
    )
    .unwrap();
    f.db.execute(
        &format!(
            "INSERT INTO chunk_gc_candidates(chunk_id, marked_at_ms) VALUES ('{CHUNK_ID}', 1)"
        ),
        [],
    )
    .unwrap();

    // a chunk still referenced by a committed generation cannot vanish under it
    refused(
        &f.db,
        &format!("DELETE FROM chunks WHERE id = '{CHUNK_ID}'"),
        "chunk referenced by chunk_refs",
    );
    // a generation pinned by a snapshot cannot vanish either
    refused(
        &f.db,
        "DELETE FROM chunk_generations WHERE file_key = 's3drive/data/f1' AND generation = 1",
        "generation pinned by a snapshot ref",
    );

    // drop the pinning side: the file cascades into generations, refs and snapshot refs
    f.db.execute("DELETE FROM chunk_snapshot_refs", []).unwrap();
    f.db.execute("DELETE FROM chunk_refs", []).unwrap();
    f.db.execute("DELETE FROM chunk_files", []).unwrap();
    assert_eq!(count(&f.db, "chunk_generations"), 0);
    assert_eq!(count(&f.db, "chunk_snapshot_refs"), 0);

    // transaction and upload children follow their parents
    f.db.execute("DELETE FROM chunk_transactions", []).unwrap();
    assert_eq!(count(&f.db, "chunk_txn_chunks"), 0);
    f.db.execute("DELETE FROM chunk_uploads", []).unwrap();
    assert_eq!(count(&f.db, "chunk_upload_parts"), 0);
    assert_eq!(count(&f.db, "chunk_upload_chunks"), 0);
    f.db.execute("DELETE FROM chunk_snapshots", []).unwrap();
    assert_eq!(count(&f.db, "chunk_snapshot_refs"), 0);

    // a member holding pieces cannot be deleted while a piece names it
    refused(
        &f.db,
        "DELETE FROM members WHERE id = 'aws'",
        "member with a piece row",
    );

    // finally the chunk: pieces and the GC candidate cascade with it
    f.db.execute(&format!("DELETE FROM chunks WHERE id = '{CHUNK_ID}'"), [])
        .unwrap();
    assert_eq!(count(&f.db, "chunk_pieces"), 0);
    assert_eq!(count(&f.db, "chunk_gc_candidates"), 0);
}
