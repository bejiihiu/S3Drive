//! Schema v3 through the public surface: the additive chunk step lands on a v2
//! file without losing a single old row, every chunk table/index/CHECK/FK from
//! the chunk schema is really there, and reopening a v3 catalog is a no-op.
//!
//! The v2 fixture is the frozen v1 DDL plus the two v2 `ALTER`s — exactly what
//! a 0.1.0 build left on disk. It is copied here on purpose: a shipped DDL is
//! never edited, so the fixture is history, not a copy of live code.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use rusqlite::{Connection, params};
use s3drive_catalog::federation::schema::SCHEMA_VERSION;
use s3drive_catalog::federation::{PoolCatalog, PoolMeta};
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
  origin          TEXT NOT NULL,
  CHECK (state IN ('live','deleted')),
  CHECK (version >= 1)
);
CREATE INDEX objects_recent_del  ON objects(deleted_at_ms) WHERE state = 'deleted';
CREATE TABLE locations (
  object_key    TEXT NOT NULL REFERENCES objects(key) ON DELETE CASCADE,
  member_id     TEXT NOT NULL REFERENCES members(id),
  physical_key  TEXT NOT NULL,
  key_digest    TEXT,
  endpoint_fingerprint TEXT,
  member_etag   TEXT,
  member_size   INTEGER,
  role          TEXT NOT NULL,
  state         TEXT NOT NULL,
  verified_at_ms INTEGER,
  written_at_ms  INTEGER NOT NULL,
  PRIMARY KEY (object_key, member_id)
);
CREATE INDEX locations_member   ON locations(member_id, state);
CREATE INDEX locations_physical ON locations(member_id, physical_key);
CREATE TABLE journal (
  seq              INTEGER PRIMARY KEY AUTOINCREMENT,
  op               TEXT    NOT NULL,
  object_key       TEXT    NOT NULL,
  src_member       TEXT,
  dst_member       TEXT,
  src_physical     TEXT,
  dst_physical     TEXT,
  expected_version INTEGER,
  bytes            INTEGER,
  checksum         TEXT,
  state            TEXT    NOT NULL,
  attempts         INTEGER NOT NULL DEFAULT 0,
  created_at_ms    INTEGER NOT NULL,
  touched_at_ms    INTEGER NOT NULL,
  detail           TEXT
);
CREATE INDEX journal_open   ON journal(state, created_at_ms);
CREATE INDEX journal_object ON journal(object_key, seq);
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
CREATE INDEX reservations_member ON reservations(member_id);
CREATE INDEX reservations_key    ON reservations(object_key);
CREATE TABLE multipart (
  upload_key       TEXT PRIMARY KEY,
  object_key       TEXT NOT NULL,
  member_id        TEXT NOT NULL REFERENCES members(id),
  physical_key     TEXT NOT NULL,
  layout_part_size   INTEGER,
  layout_object_size INTEGER,
  bytes_reserved   INTEGER NOT NULL DEFAULT 0,
  expected_version INTEGER,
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
  PRIMARY KEY (day, member_id)
);
ALTER TABLE counters_daily ADD COLUMN logical_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE counters_daily ADD COLUMN objects INTEGER NOT NULL DEFAULT 0;
";

const EPOCH: &str = "b1d4c1a2-0000-4000-8000-000000000000";
const CHUNK_ID: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const FILE_REF: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const SHA_HEX: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const DIGEST_HEX: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

/// The 14 tables MIGRATION_V3 adds, sorted.
const CHUNK_TABLES: &[&str] = &[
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
    "piece_journal",
];

/// The indexes MIGRATION_V3 adds, sorted (13 chunk indexes, two partial unique
/// piece guards, plus the chunk reservation lookup on the reused table).
const CHUNK_INDEXES: &[&str] = &[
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
];

/// Write a v2 file with one row in each old table, so the migration has
/// something to keep.
fn v2_file(tag: &str) -> (TestDir, std::path::PathBuf) {
    let dir = TestDir::new(tag);
    let path = dir.join("catalog.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(V2_DDL).unwrap();
    conn.pragma_update(None, "user_version", 2).unwrap();
    conn.execute(
        "INSERT INTO pool_state(id, name, epoch, seq, format_version, created_at_ms,
             updated_at_ms)
         VALUES (1, 'legacy-pool', ?1, 7, 1, 10, 20)",
        params![EPOCH],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
             capacity_limit, failure_domain, health, lifecycle, health_at_ms, added_at_ms,
             detached_at_ms)
         VALUES ('aws', 's3', 'https://s3.example', 'eu-west-1', 'pool', 'data', 'managed',
             1, 5000, 'provider:aws', 'healthy', 'attached', NULL, 10, NULL)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO objects(key, size, version, checksum, content_type, created_at_ms,
             modified_at_ms, state, deleted_at_ms, copies_expected, origin)
         VALUES ('ns/old.txt', 42, 3, 'sha256:abc123', 'text/plain', 10, 20, 'live', NULL, 1,
             'created')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO locations(object_key, member_id, physical_key, key_digest,
             endpoint_fingerprint, member_etag, member_size, role, state, verified_at_ms,
             written_at_ms)
         VALUES ('ns/old.txt', 'aws', 'data/old', 'blake3:aa', 'sha256:bb', '\"e1\"', 42,
             'primary', 'present', 30, 20)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO capacity(member_id, reported_used, reported_at_ms, reported_source,
             indexed_used, reserve_floor)
         VALUES ('aws', 100, 50, 'cloudwatch', 42, 5)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO reservations(id, member_id, object_key, seq, bytes, created_at_ms,
             touched_at_ms)
         VALUES ('res-1', 'aws', 'ns/old.txt', NULL, 7, 10, 11)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO counters_daily(day, member_id, puts, gets, deletes, bytes_written,
             bytes_read, physical_sampled, logical_bytes, objects)
         VALUES ('2026-12-24', 'aws', 3, 5, 1, 300, 500, 42, 42, 1)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO journal(op, object_key, state, created_at_ms, touched_at_ms)
         VALUES ('place', 'ns/old.txt', 'committed', 10, 20)",
        [],
    )
    .unwrap();
    drop(conn);
    (dir, path)
}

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

#[test]
fn a_v2_file_migrates_to_v3_and_keeps_every_old_row() {
    let (_dir, path) = v2_file("pool-v3-migrate");
    let catalog = PoolCatalog::open(&path, PoolMeta::new("legacy-pool"), 5_000).unwrap();
    assert_eq!(SCHEMA_VERSION, 3);
    assert_eq!(catalog.schema_version(), 3);
    assert_eq!(catalog.epoch(), EPOCH, "the old identity survived");
    assert_eq!(catalog.seq().unwrap(), 7, "the watermark survived");
    let state = catalog.pool_state().unwrap();
    assert_eq!(state.name, "legacy-pool");
    assert_eq!(state.created_at_ms, 10, "old timestamps are not re-stamped");
    assert_eq!(state.updated_at_ms, 20);
    drop(catalog);

    let conn = Connection::open(&path).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 3);

    let member: (String, String) = conn
        .query_row("SELECT id, mode FROM members", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert_eq!(member, ("aws".to_owned(), "managed".to_owned()));
    let object: (String, i64, String) = conn
        .query_row("SELECT key, version, state FROM objects", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .unwrap();
    assert_eq!(object, ("ns/old.txt".to_owned(), 3, "live".to_owned()));
    assert_eq!(count(&conn, "locations"), 1);
    assert_eq!(count(&conn, "journal"), 1);
    assert_eq!(count(&conn, "reservations"), 1);
    let capacity: (i64, i64, String) = conn
        .query_row(
            "SELECT indexed_used, reserve_floor, reported_source FROM capacity",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(capacity, (42, 5, "cloudwatch".to_owned()));
    let counters: (i64, i64, i64) = conn
        .query_row(
            "SELECT puts, physical_sampled, logical_bytes FROM counters_daily",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(counters, (3, 42, 42));
    // and the chunk half arrived empty, ready for T7+
    for table in CHUNK_TABLES {
        assert_eq!(count(&conn, table), 0, "{table} must start empty");
    }

    // the reused state tables gained their chunk columns with the defaults an
    // old row migrates to: empty chunk id, piece index 0, zero pieces / files
    let reserved: (String, i64) = conn
        .query_row(
            "SELECT chunk_id, piece_index FROM reservations WHERE id = 'res-1'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(reserved, (String::new(), 0));
    let has_column = |table: &str, column: &str| {
        conn.query_row(
            "SELECT COUNT(*) FROM pragma_table_info(?1) WHERE name = ?2",
            params![table, column],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
            == 1
    };
    assert!(has_column("reservations", "chunk_id"));
    assert!(has_column("reservations", "piece_index"));
    assert!(
        has_column("reservations", "object_key"),
        "the v2 column stays"
    );
    assert!(has_column("placement_counters", "pieces"));
    assert!(
        has_column("placement_counters", "objects"),
        "the v2 column stays"
    );
    assert!(has_column("counters_daily", "files"));
    assert!(
        has_column("counters_daily", "objects"),
        "the v2 column stays"
    );
}

#[test]
fn a_fresh_catalog_has_every_chunk_table_and_index_next_to_the_old_ones() {
    let dir = TestDir::new("pool-v3-fresh");
    let path = dir.join("catalog.db");
    let catalog = PoolCatalog::open(&path, PoolMeta::new("fresh-pool"), 1_000).unwrap();
    assert_eq!(catalog.schema_version(), 3);
    drop(catalog);

    let conn = Connection::open(&path).unwrap();
    let tables = table_names(&conn);
    let mut expected: Vec<String> = CHUNK_TABLES
        .iter()
        .map(|name| (*name).to_owned())
        .chain(
            [
                "capacity",
                "counters_daily",
                "journal",
                "locations",
                "members",
                "multipart",
                "objects",
                "placement_counters",
                "pool_state",
                "reservations",
            ]
            .into_iter()
            .map(str::to_owned),
        )
        .collect();
    expected.sort();
    assert_eq!(tables, expected);

    let indexes = index_names(&conn);
    let mut expected_indexes: Vec<String> = CHUNK_INDEXES
        .iter()
        .map(|name| (*name).to_owned())
        .chain(
            [
                "journal_object",
                "journal_open",
                "locations_member",
                "locations_physical",
                "objects_recent_del",
                "reservations_key",
                "reservations_member",
            ]
            .into_iter()
            .map(str::to_owned),
        )
        .collect();
    expected_indexes.sort();
    assert_eq!(indexes, expected_indexes);
}

#[test]
fn reopening_a_v3_catalog_migrates_nothing_and_keeps_chunk_rows() {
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
    drop(catalog);

    let conn = Connection::open(&path).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 3);
    let kept: i64 = conn
        .query_row("SELECT COUNT(*) FROM chunks", [], |row| row.get(0))
        .unwrap();
    assert_eq!(kept, 1, "a reopen is a no-op, not a second migration");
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
