//! The catalog file through its public surface: a fresh path is created and
//! stamped, an existing catalog reopens untouched, and anything that is not this
//! build's catalog is refused by name instead of adopted.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;

use rusqlite::Connection;
use s3drive_catalog::federation::{FederationError, PoolCatalog, PoolMeta};
use s3drive_testkit::TestDir;

/// Open a raw sqlite connection to a path we are about to hand to the catalog.
/// The connection is dropped before the call so the file is closed on Windows.
fn write_raw(path: &Path, sql: &str) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(sql).unwrap();
}

#[test]
fn a_fresh_path_becomes_a_catalog() {
    let dir = TestDir::new("catalog-fresh");
    let path = dir.join("catalog.db");
    let catalog = PoolCatalog::open(&path, PoolMeta::new("production"), 1_700_000_000_000).unwrap();

    assert_eq!(catalog.schema_version(), 2);
    assert_eq!(catalog.path(), Some(path.as_path()));
    assert_eq!(catalog.epoch().len(), 36);
    assert_eq!(catalog.seq().unwrap(), 0);

    let state = catalog.pool_state().unwrap();
    assert_eq!(state.name, "production");
    assert_eq!(state.format_version, 1);
    assert_eq!(state.membership_epoch, 1);
    assert_eq!(state.created_at_ms, 1_700_000_000_000);
}

#[test]
fn bumping_the_membership_epoch_survives_a_reopen() {
    let dir = TestDir::new("catalog-membership");
    let path = dir.join("catalog.db");
    {
        let mut catalog = PoolCatalog::open(&path, PoolMeta::new("production"), 100).unwrap();
        assert_eq!(catalog.pool_state().unwrap().membership_epoch, 1);
        assert_eq!(catalog.bump_membership_epoch(200).unwrap(), 2);
    }

    // a member was added while one process held the catalog; the next one to open
    // it must see the new epoch, or a placement decision stamped 1 would still
    // look current
    let reopened = PoolCatalog::open(&path, PoolMeta::new("production"), 300).unwrap();
    let state = reopened.pool_state().unwrap();
    assert_eq!(state.membership_epoch, 2);
    assert_eq!(state.updated_at_ms, 200);
    assert_eq!(state.created_at_ms, 100);
    assert_eq!(reopened.epoch().len(), 36);
}

#[test]
fn reopening_keeps_the_identity_and_the_watermark() {
    let dir = TestDir::new("catalog-reopen");
    let path = dir.join("catalog.db");
    let (epoch, created) = {
        let catalog = PoolCatalog::open(&path, PoolMeta::new("production"), 1_000).unwrap();
        (
            catalog.epoch().to_owned(),
            catalog.pool_state().unwrap().created_at_ms,
        )
    };

    // somebody else advanced the watermark (a commit, a CLI run)
    write_raw(&path, "UPDATE pool_state SET seq = 7, updated_at_ms = 2000");

    let reopened = PoolCatalog::open(&path, PoolMeta::new("production"), 5_000).unwrap();
    assert_eq!(reopened.epoch(), epoch);
    assert_eq!(reopened.seq().unwrap(), 7);
    assert_eq!(reopened.pool_state().unwrap().created_at_ms, created);
    assert_eq!(reopened.pool_state().unwrap().updated_at_ms, 2_000);
}

#[test]
fn a_zero_byte_file_is_refused_not_adopted() {
    let dir = TestDir::new("catalog-zero-byte");
    let path = dir.join("catalog.db");
    std::fs::write(&path, b"").unwrap();

    let error = PoolCatalog::open(&path, PoolMeta::new("production"), 0).unwrap_err();
    assert!(
        matches!(
            error,
            FederationError::SchemaTooOld {
                found: 0,
                supported: 2
            }
        ),
        "{error}"
    );
    assert!(error.to_string().contains("refusing to adopt"), "{error}");
}

#[test]
fn another_sqlite_database_is_refused_not_adopted() {
    let dir = TestDir::new("catalog-foreign-db");
    let path = dir.join("catalog.db");
    write_raw(&path, "CREATE TABLE someone_elses(x INTEGER);");

    let error = PoolCatalog::open(&path, PoolMeta::new("production"), 0).unwrap_err();
    assert!(
        matches!(error, FederationError::SchemaTooOld { found: 0, .. }),
        "{error}"
    );
    // and nothing of ours was written into it
    let conn = Connection::open(&path).unwrap();
    let tables: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'objects'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(tables, 0);
}

#[test]
fn a_newer_schema_is_refused_by_name() {
    let dir = TestDir::new("catalog-newer");
    let path = dir.join("catalog.db");
    write_raw(
        &path,
        "CREATE TABLE probe(x INTEGER); PRAGMA user_version = 3;",
    );

    let error = PoolCatalog::open(&path, PoolMeta::new("production"), 0).unwrap_err();
    assert!(
        matches!(
            error,
            FederationError::SchemaTooNew {
                found: 3,
                supported: 2
            }
        ),
        "{error}"
    );
    assert!(error.to_string().contains("upgrade S3Drive"), "{error}");
}

#[test]
fn a_negative_schema_version_is_refused() {
    let dir = TestDir::new("catalog-negative");
    let path = dir.join("catalog.db");
    write_raw(
        &path,
        "CREATE TABLE probe(x INTEGER); PRAGMA user_version = -1;",
    );

    let error = PoolCatalog::open(&path, PoolMeta::new("production"), 0).unwrap_err();
    assert!(
        matches!(error, FederationError::CorruptRow { .. }),
        "{error}"
    );
}

#[test]
fn another_pools_file_is_refused() {
    let dir = TestDir::new("catalog-other-pool");
    let path = dir.join("catalog.db");
    {
        let _catalog = PoolCatalog::open(&path, PoolMeta::new("production"), 0).unwrap();
    }
    let error = PoolCatalog::open(&path, PoolMeta::new("staging"), 0).unwrap_err();
    assert!(
        matches!(error, FederationError::PoolNameMismatch { .. }),
        "{error}"
    );
}

#[test]
fn a_newer_format_stamp_is_refused() {
    let dir = TestDir::new("catalog-format");
    let path = dir.join("catalog.db");
    {
        let _catalog = PoolCatalog::open(&path, PoolMeta::new("production"), 0).unwrap();
    }
    write_raw(&path, "UPDATE pool_state SET format_version = 7");

    let error = PoolCatalog::open(&path, PoolMeta::new("production"), 0).unwrap_err();
    assert!(
        matches!(
            error,
            FederationError::FormatTooNew {
                found: 7,
                supported: 1
            }
        ),
        "{error}"
    );
}

#[test]
fn an_in_memory_catalog_migrates_too() {
    let catalog = PoolCatalog::open_in_memory(PoolMeta::new("dry-run"), 42).unwrap();
    assert_eq!(catalog.schema_version(), 2);
    assert_eq!(catalog.path(), None);
    assert_eq!(catalog.pool_state().unwrap().name, "dry-run");
    assert_eq!(catalog.seq().unwrap(), 0);
}

#[test]
fn a_pool_name_that_cannot_be_stored_is_refused_before_the_file_exists() {
    let dir = TestDir::new("catalog-bad-name");
    let path = dir.join("catalog.db");
    let error = PoolCatalog::open(&path, PoolMeta::new(""), 0).unwrap_err();
    assert!(
        matches!(error, FederationError::InvalidKey { .. }),
        "{error}"
    );
    assert!(
        !path.exists(),
        "a refused name must not leave a file behind"
    );

    let error = PoolCatalog::open(&path, PoolMeta::new("bad\nname"), 0).unwrap_err();
    assert!(
        matches!(error, FederationError::InvalidKey { .. }),
        "{error}"
    );
}

/// The pair a mount and a CLI actually are: two connections on one file, WAL, and
/// what one commits is visible to the other.
#[test]
fn a_second_connection_reads_what_the_catalog_wrote() {
    let dir = TestDir::new("catalog-two-connections");
    let path = dir.join("catalog.db");
    let catalog = PoolCatalog::open(&path, PoolMeta::new("production"), 100).unwrap();

    let reader = Connection::open(&path).unwrap();
    let mode: String = reader
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "wal", "the file must stay in WAL for a second reader");

    let (name, epoch): (String, String) = reader
        .query_row(
            "SELECT name, epoch FROM pool_state WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(name, "production");
    assert_eq!(epoch, catalog.epoch());
}
