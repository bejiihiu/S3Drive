//! Read-only v2 catalog reader: frozen 0.1.0 DDL, every row shape, refusals
//! for v1 and foreign schemas, corrupt rows as typed errors, and proof the
//! reader never changes a byte of the file (or creates sidecars).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;

use rusqlite::{Connection, params};
use s3drive_catalog::legacy_v2::{
    LEGACY_SCHEMA_VERSION, LegacyCatalog, LegacyError, LegacyLocationRole, LegacyLocationState,
    LegacyMemberMode, LegacyObjectState, LegacyOrigin,
};
use s3drive_testkit::TestDir;

/// What a v2 pool catalog file holds: v1 tables, v2 counter columns, user_version 2.
/// Copied here on purpose: a shipped DDL is history, not a copy of live code.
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

/// A complete v2 catalog: two members, two live objects and one tombstone,
/// locations in several states, capacity, placement and traffic rows.
fn v2_fixture(tag: &str) -> (TestDir, PathBuf) {
    let dir = TestDir::new(tag);
    let path = dir.join("catalog.db");
    let conn = Connection::open(&path).unwrap();
    // the real files are WAL; the reader has to cope with a WAL-mode file
    let mode: String = conn
        .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
    conn.execute_batch(V2_DDL).unwrap();
    conn.pragma_update(None, "user_version", 2).unwrap();
    conn.execute(
        "INSERT INTO pool_state(id, name, epoch, seq, format_version, membership_epoch,
             created_at_ms, updated_at_ms)
         VALUES (1, 'legacy-pool', ?1, 9, 1, 4, 10, 20)",
        params![EPOCH],
    )
    .unwrap();
    for (id, mode, prefix, domain) in [
        ("aws", "managed", "data/aws/", "provider:aws"),
        ("b2", "import", "", "provider:b2"),
    ] {
        conn.execute(
            "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
                 capacity_limit, failure_domain, health, lifecycle, health_at_ms, added_at_ms,
                 detached_at_ms)
             VALUES (?1, 's3', ?3, 'auto', ?1 || '-bucket', ?2, ?4, 2, 5000, ?5, 'healthy',
                 'attached', 30, 10, NULL)",
            params![
                id,
                prefix,
                format!("https://{id}.example.com"),
                mode,
                domain
            ],
        )
        .unwrap();
    }
    let objects = [
        (
            "foreign/b2/notes.txt",
            12_i64,
            2_i64,
            Some("SHA256:abc"),
            Some("text/plain"),
            "live",
            None,
            1_i64,
            "imported",
        ),
        (
            "foreign/b2/zz-gone.txt",
            5_i64,
            1_i64,
            None,
            None,
            "deleted",
            Some(99_i64),
            1_i64,
            "imported",
        ),
        (
            "s3drive/data/entry-1",
            42_i64,
            3_i64,
            Some("sha256:def"),
            None,
            "live",
            None,
            2_i64,
            "created",
        ),
    ];
    for (key, size, version, checksum, ctype, state, deleted, copies, origin) in objects {
        conn.execute(
            "INSERT INTO objects(key, size, version, checksum, content_type, created_at_ms,
                 modified_at_ms, state, deleted_at_ms, copies_expected, origin)
             VALUES (?1, ?2, ?3, ?4, ?5, 10, 20, ?6, ?7, ?8, ?9)",
            params![
                key, size, version, checksum, ctype, state, deleted, copies, origin
            ],
        )
        .unwrap();
    }
    conn.execute_batch(
        "INSERT INTO locations(object_key, member_id, physical_key, key_digest,
             endpoint_fingerprint, member_etag, member_size, role, state, verified_at_ms,
             written_at_ms)
         VALUES
           ('s3drive/data/entry-1', 'aws', 'data/aws/entry-1', 'blake3:aa', 'sha256:bb',
            '\"e1\"', 42, 'primary', 'present', 30, 20),
           ('s3drive/data/entry-1', 'b2', 'foreign-page', NULL, NULL, NULL, NULL,
            'replica', 'missing', NULL, 21),
           ('foreign/b2/notes.txt', 'b2', 'notes.txt', NULL, NULL, '\"e2\"', 12,
            'primary', 'unverified', NULL, 22);
         INSERT INTO capacity(member_id, reported_used, reported_at_ms, reported_source,
             indexed_used, reserve_floor)
         VALUES ('aws', 100, 50, 'cloudwatch', 42, 5),
                ('b2', NULL, NULL, 'none', 12, 0);
         INSERT INTO placement_counters(member_id, objects, last_placed_ms)
         VALUES ('aws', 7, 60), ('b2', 1, NULL);
         INSERT INTO counters_daily(day, member_id, puts, gets, deletes, bytes_written,
             bytes_read, physical_sampled, logical_bytes, objects)
         VALUES ('2026-12-24', 'aws', 3, 5, 1, 300, 500, 42, 42, 1),
                ('2026-12-25', 'b2', 1, 0, 0, 12, 0, 12, 12, 1);",
    )
    .unwrap();
    drop(conn);
    (dir, path)
}

fn dir_names(dir: &TestDir) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[test]
fn reads_every_v2_row_and_leaves_the_file_untouched() {
    let (dir, path) = v2_fixture("legacy-read");
    let before = std::fs::read(&path).unwrap();
    let entries_before = dir_names(&dir);
    assert_eq!(entries_before, vec!["catalog.db"]);

    let catalog = LegacyCatalog::open(&path).unwrap();
    assert_eq!(LEGACY_SCHEMA_VERSION, 2);

    let state = catalog.state().unwrap();
    assert_eq!(state.name, "legacy-pool");
    assert_eq!(state.epoch, EPOCH);
    assert_eq!(state.seq, 9);
    assert_eq!(state.format_version, 1);
    assert_eq!(state.membership_epoch, 4);
    assert_eq!(state.created_at_ms, 10);
    assert_eq!(state.updated_at_ms, 20);

    let members = catalog.members().unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(members[0].id, "aws");
    assert_eq!(members[0].mode, LegacyMemberMode::Managed);
    assert_eq!(members[0].prefix, "data/aws/");
    assert_eq!(members[0].weight, 2);
    assert_eq!(members[0].capacity_limit, Some(5000));
    assert_eq!(members[0].failure_domain, "provider:aws");
    assert_eq!(members[0].health_at_ms, Some(30));
    assert_eq!(members[1].id, "b2");
    assert_eq!(members[1].mode, LegacyMemberMode::Import);
    assert_eq!(members[1].prefix, "");

    // live objects only, in key order
    let objects = catalog.live_objects().unwrap();
    let keys: Vec<&str> = objects.iter().map(|object| object.key.as_str()).collect();
    assert_eq!(keys, vec!["foreign/b2/notes.txt", "s3drive/data/entry-1"]);
    assert_eq!(objects[0].size, 12);
    assert_eq!(objects[0].version, 2);
    assert_eq!(objects[0].checksum.as_deref(), Some("SHA256:abc"));
    assert_eq!(objects[0].content_type.as_deref(), Some("text/plain"));
    assert_eq!(objects[0].state, LegacyObjectState::Live);
    assert_eq!(objects[0].origin, LegacyOrigin::Imported);
    assert_eq!(objects[1].size, 42);
    assert_eq!(objects[1].origin, LegacyOrigin::Created);
    assert_eq!(objects[1].copies_expected, 2);

    let managed = catalog.locations_of("s3drive/data/entry-1").unwrap();
    assert_eq!(managed.len(), 2);
    assert_eq!(managed[0].member_id, "aws");
    assert_eq!(managed[0].physical_key, "data/aws/entry-1");
    assert_eq!(managed[0].key_digest.as_deref(), Some("blake3:aa"));
    assert_eq!(
        managed[0].endpoint_fingerprint.as_deref(),
        Some("sha256:bb")
    );
    assert_eq!(managed[0].member_etag.as_deref(), Some("\"e1\""));
    assert_eq!(managed[0].member_size, Some(42));
    assert_eq!(managed[0].role, LegacyLocationRole::Primary);
    assert_eq!(managed[0].state, LegacyLocationState::Present);
    assert_eq!(managed[0].verified_at_ms, Some(30));
    assert_eq!(managed[1].member_id, "b2");
    assert_eq!(managed[1].key_digest, None);
    assert_eq!(managed[1].member_etag, None);
    assert_eq!(managed[1].role, LegacyLocationRole::Replica);
    assert_eq!(managed[1].state, LegacyLocationState::Missing);

    let foreign = catalog.locations_of("foreign/b2/notes.txt").unwrap();
    assert_eq!(foreign.len(), 1);
    assert_eq!(foreign[0].physical_key, "notes.txt");
    assert_eq!(foreign[0].state, LegacyLocationState::Unverified);
    assert_eq!(foreign[0].member_etag.as_deref(), Some("\"e2\""));
    assert!(catalog.locations_of("no-such-key").unwrap().is_empty());

    let capacity = catalog.capacity().unwrap();
    assert_eq!(capacity.len(), 2);
    assert_eq!(capacity[0].member_id, "aws");
    assert_eq!(capacity[0].reported_used, Some(100));
    assert_eq!(capacity[0].reported_at_ms, Some(50));
    assert_eq!(capacity[0].reported_source, "cloudwatch");
    assert_eq!(capacity[0].indexed_used, 42);
    assert_eq!(capacity[0].reserve_floor, 5);
    assert_eq!(capacity[1].reported_used, None);

    let placement = catalog.placement_counters().unwrap();
    assert_eq!(placement.len(), 2);
    assert_eq!(placement[0].objects, 7);
    assert_eq!(placement[0].last_placed_ms, Some(60));

    let counters = catalog.counters_daily().unwrap();
    assert_eq!(counters.len(), 2);
    assert_eq!(counters[0].day, "2026-12-24");
    assert_eq!(counters[0].puts, 3);
    assert_eq!(counters[0].bytes_written, 300);
    assert_eq!(counters[0].logical_bytes, 42);
    assert_eq!(counters[0].objects, 1);
    assert_eq!(counters[1].member_id, "b2");

    drop(catalog);
    // nothing written: same bytes, same directory entries (no -wal/-shm left)
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(dir_names(&dir), entries_before);
}

fn db_with_version(tag: &str, version: i64) -> (TestDir, PathBuf) {
    let dir = TestDir::new(tag);
    let path = dir.join("catalog.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("CREATE TABLE pool_state (id INTEGER PRIMARY KEY);")
        .unwrap();
    conn.pragma_update(None, "user_version", version).unwrap();
    drop(conn);
    (dir, path)
}

#[test]
fn committed_frames_left_in_a_wal_are_read_from_a_copy() {
    let dir = TestDir::new("legacy-wal");
    let live = dir.join("catalog.db");
    let conn = Connection::open(&live).unwrap();
    let mode: String = conn
        .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
    conn.execute_batch("PRAGMA wal_autocheckpoint = 0;")
        .unwrap();
    conn.execute_batch(V2_DDL).unwrap();
    conn.pragma_update(None, "user_version", 2).unwrap();
    conn.execute(
        "INSERT INTO pool_state(id, name, epoch, seq, format_version, membership_epoch,
             created_at_ms, updated_at_ms)
         VALUES (1, 'wal-pool', ?1, 0, 1, 1, 10, 10)",
        params![EPOCH],
    )
    .unwrap();
    conn.execute_batch(
        "INSERT INTO objects(key, size, version, checksum, content_type, created_at_ms,
             modified_at_ms, state, deleted_at_ms, copies_expected, origin)
         VALUES ('s3drive/data/entry-wal', 3, 1, NULL, NULL, 10, 10, 'live', NULL, 1,
             'created');",
    )
    .unwrap();
    // a crashed mount would have left the main file and its WAL behind; copy
    // both while the writer's uncheckpointed frames are still only in the WAL
    let crashed = dir.join("crashed");
    std::fs::create_dir_all(&crashed).unwrap();
    std::fs::copy(&live, crashed.join("catalog.db")).unwrap();
    std::fs::copy(dir.join("catalog.db-wal"), crashed.join("catalog.db-wal")).unwrap();
    drop(conn);

    let crashed_db = crashed.join("catalog.db");
    assert!(
        std::fs::metadata(crashed.join("catalog.db-wal"))
            .unwrap()
            .len()
            > 0
    );
    let catalog = LegacyCatalog::open(&crashed_db).unwrap();
    assert_eq!(catalog.state().unwrap().name, "wal-pool");
    let objects = catalog.live_objects().unwrap();
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].key, "s3drive/data/entry-wal");
    drop(catalog);
    // the crashed directory is still exactly the two files; the reader worked
    // on its private copy
    let mut names: Vec<String> = std::fs::read_dir(&crashed)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, vec!["catalog.db", "catalog.db-wal"]);
}

#[test]
fn v1_is_refused_with_the_0_1_0_hint() {
    let (_dir, path) = db_with_version("legacy-v1", 1);
    let error = LegacyCatalog::open(&path).unwrap_err();
    assert!(matches!(error, LegacyError::LegacyV1), "{error:?}");
    let message = error.to_string();
    assert!(message.contains("0.1.0"), "{message}");
    assert!(message.contains("v2"), "{message}");
}

#[test]
fn a_non_v2_schema_is_refused() {
    for version in [0_i64, 3, 99, -1] {
        let (_dir, path) = db_with_version(&format!("legacy-v{version}"), version);
        let error = LegacyCatalog::open(&path).unwrap_err();
        assert!(
            matches!(
                error,
                LegacyError::UnsupportedSchema {
                    found,
                    expected: 2
                } if found == version
            ),
            "version {version}: {error:?}"
        );
    }
}

#[test]
fn a_missing_file_is_a_sqlite_error_not_a_panic() {
    let dir = TestDir::new("legacy-missing");
    let error = LegacyCatalog::open(&dir.join("nope.db")).unwrap_err();
    assert!(matches!(error, LegacyError::Sqlite(_)), "{error:?}");
}

#[test]
fn corrupt_rows_are_typed_errors() {
    // unknown location state
    let (dir, path) = v2_fixture("legacy-bad-location");
    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE locations SET state = 'weird' WHERE member_id = 'aws'",
        [],
    )
    .unwrap();
    drop(conn);
    let catalog = LegacyCatalog::open(&path).unwrap();
    let error = catalog.locations_of("s3drive/data/entry-1").unwrap_err();
    assert!(
        matches!(error, LegacyError::CorruptRow { table: "locations", ref id, .. } if id.contains("entry-1@aws")),
        "{error:?}"
    );
    drop(catalog);
    drop(dir);

    // negative object size
    let (dir, path) = v2_fixture("legacy-bad-size");
    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE objects SET size = -1 WHERE key = 'foreign/b2/notes.txt'",
        [],
    )
    .unwrap();
    drop(conn);
    let catalog = LegacyCatalog::open(&path).unwrap();
    let error = catalog.live_objects().unwrap_err();
    assert!(
        matches!(
            error,
            LegacyError::CorruptRow {
                table: "objects",
                ..
            }
        ),
        "{error:?}"
    );
    drop(catalog);
    drop(dir);

    // unknown member mode
    let (dir, path) = v2_fixture("legacy-bad-mode");
    let conn = Connection::open(&path).unwrap();
    conn.execute("UPDATE members SET mode = 'bogus' WHERE id = 'b2'", [])
        .unwrap();
    drop(conn);
    let catalog = LegacyCatalog::open(&path).unwrap();
    let error = catalog.members().unwrap_err();
    assert!(
        matches!(
            error,
            LegacyError::CorruptRow {
                table: "members",
                ..
            }
        ),
        "{error:?}"
    );
    drop(catalog);
    drop(dir);

    // bad day spelling
    let (dir, path) = v2_fixture("legacy-bad-day");
    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE counters_daily SET day = '24-12-2026' WHERE member_id = 'aws'",
        [],
    )
    .unwrap();
    drop(conn);
    let catalog = LegacyCatalog::open(&path).unwrap();
    let error = catalog.counters_daily().unwrap_err();
    assert!(
        matches!(
            error,
            LegacyError::CorruptRow {
                table: "counters_daily",
                ..
            }
        ),
        "{error:?}"
    );
    drop(catalog);
    drop(dir);

    // missing pool_state row
    let (dir, path) = v2_fixture("legacy-no-state");
    let conn = Connection::open(&path).unwrap();
    conn.execute("DELETE FROM pool_state", []).unwrap();
    drop(conn);
    let catalog = LegacyCatalog::open(&path).unwrap();
    let error = catalog.state().unwrap_err();
    assert!(
        matches!(
            error,
            LegacyError::CorruptRow {
                table: "pool_state",
                ..
            }
        ),
        "{error:?}"
    );
    drop(catalog);
    drop(dir);

    // attach mode parses (the migration refuses it, the reader just reads it)
    let (dir, path) = v2_fixture("legacy-attach-mode");
    let conn = Connection::open(&path).unwrap();
    conn.execute("UPDATE members SET mode = 'attach' WHERE id = 'b2'", [])
        .unwrap();
    drop(conn);
    let catalog = LegacyCatalog::open(&path).unwrap();
    let members = catalog.members().unwrap();
    assert_eq!(members[1].mode, LegacyMemberMode::Attach);
    drop(catalog);
    drop(dir);
}
