//! What a directory rename costs the SQLite index, asserted at the row level.
//!
//! managed object keys are id-shaped (`.s3drive/data/<id>`), so renaming a
//! directory may not touch a single row below it — the walk that used to
//! rewrite every descendant's key to the string it already held is gone. A
//! trigger on `entries` counts the UPDATEs a rename actually lands: one for
//! the renamed row, times nothing else. Timing lives in the benches; this
//! test pins the property that makes the timing true, so it cannot come back
//! quietly.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use rusqlite::Connection;
use s3drive_metadata::{MetadataDb, NamespaceStore, OpenOptions, Synchronous};
use s3drive_namespace::{
    EntryId, EntryKind, ManagedConfig, NamespaceMode, Revision, validate_segment,
};

/// 100 subdirectories of 100 files: a texture/library folder, the shape that
/// made the walk hurt.
const SUBDIRS: usize = 100;
const FILES_PER_SUBDIR: usize = 100;

fn now() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000)
}

fn temp_db_path() -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    std::env::temp_dir().join(format!(
        "s3drive-metadata-rename-{}-{nanos}.db",
        std::process::id()
    ))
}

fn cleanup(path: &Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

fn open(path: &Path) -> MetadataDb {
    // `NORMAL` only to keep the 10k-entry fixture quick: the same commit path
    // runs, minus the per-commit fsync this test has nothing to say about.
    MetadataDb::open_with_options(
        path,
        NamespaceMode::Managed(ManagedConfig::default()),
        now(),
        OpenOptions {
            synchronous: Synchronous::Normal,
            ..OpenOptions::default()
        },
    )
    .unwrap()
}

/// Every UPDATE the store lands on `entries` bumps the probe row. The writer
/// connection stays ours; the probe goes in through a second one on the same
/// WAL file.
fn arm_update_probe(path: &Path) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(
        "CREATE TABLE row_touch_probe (n INTEGER NOT NULL);
         INSERT INTO row_touch_probe (n) VALUES (0);
         CREATE TRIGGER probe_entries_update AFTER UPDATE ON entries
         BEGIN UPDATE row_touch_probe SET n = n + 1; END;",
    )
    .unwrap();
}

fn updates_so_far(path: &Path) -> i64 {
    let conn = Connection::open(path).unwrap();
    conn.query_row("SELECT n FROM row_touch_probe", [], |row| row.get(0))
        .unwrap()
}

fn build_big_dir(db: &mut MetadataDb) -> EntryId {
    let mut big = db.create_dir(db.root_id(), "big", now()).unwrap();
    for d in 0..SUBDIRS {
        let sub = db.create_dir(big.id, &format!("sub{d:03}"), now()).unwrap();
        for f in 0..FILES_PER_SUBDIR {
            let _ = db
                .create_file(
                    sub.id,
                    &format!("file{f:04}.dat"),
                    u64::try_from(f).unwrap(),
                    Revision::none(),
                    now(),
                )
                .unwrap();
        }
    }
    big = db.get(big.id).unwrap();
    big.id
}

/// The whole point: renaming a 10k-entry directory is one UPDATE, and the
/// tree after it is exactly the tree before it, just under a new name.
#[test]
fn managed_rename_of_10k_directory_touches_one_row() {
    let path = temp_db_path();
    let mut db = open(&path);
    let big_id = build_big_dir(&mut db);
    let entry_count = db.entry_count().unwrap();
    assert_eq!(entry_count, 1 + 1 + SUBDIRS + SUBDIRS * FILES_PER_SUBDIR);

    let deep_id = db.resolve_path_str("big/sub042/file0042.dat").unwrap().id;
    let deep_before = db.get(deep_id).unwrap();
    let keys_before: Vec<(EntryId, String)> = db
        .list_children(big_id)
        .unwrap()
        .into_iter()
        .map(|rec| (rec.id, rec.object_key))
        .collect();

    arm_update_probe(&path);
    let _ = db.rename(big_id, "big2", now()).unwrap();
    assert_eq!(
        updates_so_far(&path),
        1,
        "a managed directory rename must not rewrite descendant rows"
    );

    // nothing moved but the name: same ids, same keys, same sizes
    let deep_after = db.resolve_path_str("big2/sub042/file0042.dat").unwrap();
    assert_eq!(deep_after.id, deep_before.id);
    assert_eq!(deep_after.object_key, deep_before.object_key);
    assert_eq!(deep_after.size, deep_before.size);
    assert_eq!(db.entry_count().unwrap(), entry_count);
    assert!(db.resolve_path_str("big/sub042/file0042.dat").is_err());

    let keys_after: Vec<(EntryId, String)> = db
        .list_children(big_id)
        .unwrap()
        .into_iter()
        .map(|rec| (rec.id, rec.object_key))
        .collect();
    assert_eq!(keys_after, keys_before);

    // and every sampled key is still the id-shaped one, not a path
    let mapper = db.mapper().clone();
    for rel in ["big2", "big2/sub042", "big2/sub042/file0042.dat"] {
        let rec = db.resolve_path_str(rel).unwrap();
        let expected = mapper
            .entry_key(&db.path_of(rec.id).unwrap(), rec.kind, rec.id)
            .unwrap();
        assert_eq!(rec.object_key, expected, "{rel}");
        assert!(rec.object_key.starts_with(".s3drive/"), "{rel}");
    }
    let dir = db.resolve_path_str("big2").unwrap();
    assert_eq!(dir.kind, EntryKind::Directory);
    assert_eq!(
        dir.object_key,
        format!(".s3drive/directory-index/{}", dir.id)
    );

    cleanup(&path);
}

/// A move into another parent is the same story: the subtree keeps its keys.
#[test]
fn managed_move_of_a_directory_touches_one_row() {
    let path = temp_db_path();
    let mut db = open(&path);
    let src = db.create_dir(db.root_id(), "src", now()).unwrap();
    let inner = db.create_dir(src.id, "inner", now()).unwrap();
    for f in 0..10 {
        let _ = db
            .create_file(inner.id, &format!("f{f}.txt"), 1, Revision::none(), now())
            .unwrap();
    }
    let dst = db.create_dir(db.root_id(), "dst", now()).unwrap();
    let inner_key = db.get(inner.id).unwrap().object_key;

    arm_update_probe(&path);
    let _ = db.move_to(src.id, dst.id, "moved", now()).unwrap();
    assert_eq!(updates_so_far(&path), 1);

    let moved = db.resolve_path_str("dst/moved/inner/f3.txt").unwrap();
    assert!(moved.object_key.starts_with(".s3drive/data/"));
    assert_eq!(db.resolve_path_str("dst/moved/inner").unwrap().id, inner.id);
    assert_eq!(db.get(inner.id).unwrap().object_key, inner_key);

    cleanup(&path);
}

/// Native keys are paths, so the walk has to stay: the descendant keys must
/// follow the rename. Guards against "fixing" managed by deleting the walk.
#[test]
fn native_rename_still_rewrites_descendant_keys() {
    let path = temp_db_path();
    let mut db = MetadataDb::open_with_options(
        &path,
        NamespaceMode::Native(s3drive_namespace::NativeConfig::new("ws").unwrap()),
        now(),
        OpenOptions {
            synchronous: Synchronous::Normal,
            ..OpenOptions::default()
        },
    )
    .unwrap();
    let dir = db.create_dir(db.root_id(), "data", now()).unwrap();
    let sub = db.create_dir(dir.id, "sub", now()).unwrap();
    let file = db
        .create_file(sub.id, "a.txt", 3, Revision::none(), now())
        .unwrap();
    assert_eq!(file.object_key, "ws/data/sub/a.txt");

    let _ = db.rename(dir.id, "renamed", now()).unwrap();
    assert_eq!(db.get(sub.id).unwrap().object_key, "ws/renamed/sub/");
    assert_eq!(db.get(file.id).unwrap().object_key, "ws/renamed/sub/a.txt");
    assert!(validate_segment("renamed").is_ok());

    cleanup(&path);
}
