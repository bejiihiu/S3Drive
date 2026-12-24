//! Benchmarks of the SQLite namespace index — the store a real mount uses.
//!
//! The in-memory namespace bench says what the *contract* costs; this says
//! what it costs with WAL, prepared statements and a page cache in the way.
//! The interesting case is the same one: renaming a directory with 10100
//! entries under it.
//!
//! Managed object keys are id-shaped, so the rename is supposed to touch one
//! row. Until it did, the store walked the recursive CTE, rebuilt every
//! descendant's path and rewrote its key — 10k UPDATEs inside the transaction
//! for a value that was already correct.
//!
//! Two deliberate choices:
//! - `synchronous = NORMAL`. `FULL` (the production default) adds an fsync to
//!   every commit; that cost is identical before and after the fix and would
//!   only dilute the difference this bench exists to show. The SQL work is
//!   what changed, the fsync is what did not.
//! - a real file in the OS temp dir, WAL and all. An in-memory database is
//!   faster than anything a user will ever see.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use s3drive_metadata::{MetadataDb, NamespaceStore, OpenOptions, Synchronous};
use s3drive_namespace::{EntryId, ManagedConfig, NamespaceMode, Revision};

const SUBDIRS: usize = 100;
const FILES_PER_SUBDIR: usize = 100;
const ENTRIES: u64 = 2 + SUBDIRS as u64 + (SUBDIRS * FILES_PER_SUBDIR) as u64;

fn now() -> SystemTime {
    SystemTime::now()
}

/// A throwaway store on disk, cleaned up when the bench is done with it.
struct TempStore {
    path: PathBuf,
    db: MetadataDb,
    big_dir: EntryId,
    deep_file: EntryId,
}

impl Drop for TempStore {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
        let _ = std::fs::remove_file(self.path.with_extension("db-wal"));
        let _ = std::fs::remove_file(self.path.with_extension("db-shm"));
    }
}

fn temp_path() -> PathBuf {
    let nanos = now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    std::env::temp_dir().join(format!(
        "s3drive-bench-sqlite-{}-{nanos}.db",
        std::process::id()
    ))
}

fn open(path: &Path) -> MetadataDb {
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

/// The same 100x100 shape the namespace bench uses, so numbers are comparable.
fn store() -> TempStore {
    let path = temp_path();
    let mut db = open(&path);
    let root = db.root_id();

    let big = db.create_dir(root, "big", now()).unwrap();
    for d in 0..SUBDIRS {
        let sub = db.create_dir(big.id, &format!("sub{d:03}"), now()).unwrap();
        for f in 0..FILES_PER_SUBDIR {
            let _ = db
                .create_file(
                    sub.id,
                    &format!("file{f:04}.dat"),
                    4096,
                    Revision::none(),
                    now(),
                )
                .unwrap();
        }
    }
    let deep = db.resolve_path_str("big/sub000/file0000.dat").unwrap();

    TempStore {
        path,
        db,
        big_dir: big.id,
        deep_file: deep.id,
    }
}

/// Directory rename with 10100 descendants: one UPDATE, or a subtree walk.
fn rename_dir(c: &mut Criterion) {
    let mut store = store();
    let big = store.big_dir;
    let deep = store.deep_file;
    let mut group = c.benchmark_group("sqlite_rename");
    group.throughput(Throughput::Elements(ENTRIES));
    group.bench_function("dir_with_10101_entries", |b| {
        let mut flip = false;
        b.iter(|| {
            flip = !flip;
            let name = if flip { "big2" } else { "big" };
            store.db.rename(big, name, now()).unwrap();
        });
    });
    group.bench_function("one_file", |b| {
        let mut flip = false;
        b.iter(|| {
            flip = !flip;
            let name = if flip {
                "file0000b.dat"
            } else {
                "file0000.dat"
            };
            store.db.rename(deep, name, now()).unwrap();
        });
    });
    group.finish();
}

/// The reads around a rename, for scale: a listing of the whole directory and
/// a lookup by path are what an explorer window does next.
fn reads(c: &mut Criterion) {
    let store = store();
    let mut group = c.benchmark_group("sqlite_read");
    group.throughput(Throughput::Elements(SUBDIRS as u64));
    group.bench_function("list_100_subdirs", |b| {
        b.iter(|| store.db.list_children(store.big_dir).unwrap());
    });
    group.bench_function("resolve_path_str_deep", |b| {
        b.iter(|| {
            store
                .db
                .resolve_path_str("big/sub042/file0042.dat")
                .unwrap()
        });
    });
    group.finish();
}

criterion_group!(benches, rename_dir, reads);
criterion_main!(benches);
