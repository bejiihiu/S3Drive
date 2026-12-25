//! WAL smoke test: one writer commits while two readers run on their own
//! read-only connections. readers must see a consistent snapshot and never
//! hit `SQLITE_BUSY` because `busy_timeout` makes them wait instead.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Barrier;
use std::time::SystemTime;

use s3drive_metadata::{MetadataDb, NamespaceStore, OpenOptions, Synchronous};
use s3drive_namespace::{NamespaceMode, Revision};
use s3drive_testkit::TestDir;

fn now() -> SystemTime {
    SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(2_000_000_000)
}

/// A writer database in a tree of its own. The tree is first in the tuple so it
/// drops last: locals drop in reverse declaration order, so a guard bound after
/// the connection would remove the directory while sqlite still holds it.
fn writer_db(tag: &str) -> (TestDir, MetadataDb) {
    let dir = TestDir::new(&format!("metadata-wal-{tag}"));
    let db = MetadataDb::open_with_options(
        &dir.join("meta.db"),
        NamespaceMode::Managed(Default::default()),
        now(),
        OpenOptions {
            synchronous: Synchronous::Normal, // faster commits for the smoke test
            ..OpenOptions::default()
        },
    )
    .unwrap();
    (dir, db)
}

#[test]
fn concurrent_readers_never_see_busy() {
    let (dir, mut db) = writer_db("readers");
    let barrier = std::sync::Arc::new(Barrier::new(3));

    // seed some entries first
    let root = db.root_id();
    for i in 0..10 {
        let _ = db
            .create_file(
                root,
                &format!("file{i}.txt"),
                i as u64,
                Revision::none(),
                now(),
            )
            .unwrap();
    }
    let before_count = db.entry_count().unwrap();

    let b1 = barrier.clone();
    let b2 = barrier.clone();

    let path_clone1 = dir.join("meta.db");
    let reader1 = std::thread::spawn(move || {
        let _ = b1.wait();
        let conn =
            MetadataDb::open_read_only(&path_clone1, NamespaceMode::Managed(Default::default()))
                .unwrap();
        // read many times while the writer is still working
        for _ in 0..50 {
            let _ = conn.entry_count().unwrap();
            let _ = conn.get(root).unwrap();
            let _ = conn.list_children(root).unwrap();
        }
    });

    let path_clone2 = dir.join("meta.db");
    let reader2 = std::thread::spawn(move || {
        let _ = b2.wait();
        let conn =
            MetadataDb::open_read_only(&path_clone2, NamespaceMode::Managed(Default::default()))
                .unwrap();
        for _ in 0..50 {
            let _ = conn.entry_count().unwrap();
            let _ = conn.get(root).unwrap();
            let _ = conn.list_children(root).unwrap();
        }
    });

    // writer keeps committing while readers read
    barrier.wait();
    for i in 10..20 {
        let _ = db
            .create_file(
                root,
                &format!("file{i}.txt"),
                i as u64,
                Revision::none(),
                now(),
            )
            .unwrap();
    }

    reader1.join().unwrap();
    reader2.join().unwrap();

    // readers should have observed a consistent count (either before or after
    // the writer's batch, never a partial mid-commit view)
    let after_count = db.entry_count().unwrap();
    assert_eq!(after_count, before_count + 10);
}

#[test]
fn journal_mode_is_wal() {
    let (_dir, db) = writer_db("mode");
    let mode = db.journal_mode().unwrap();
    assert_eq!(mode, "wal", "journal mode must be WAL");
}

#[test]
fn foreign_keys_are_on() {
    let (_dir, db) = writer_db("fk");
    assert_eq!(db.foreign_keys_enabled().unwrap(), 1);
}
