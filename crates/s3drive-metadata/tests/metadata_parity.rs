//! Parity test: the sqlite [`NamespaceStore`] must match the in-memory
//! [`InMemoryIndex`] operation for operation. same inputs, same observable
//! behaviour (names, kinds, sizes, states, collision errors).
//!
//! entry ids differ between the two implementations (uuid v7 vs uuid v7),
//! so we compare *shape* — name/kind/size/state per path — not raw records.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::SystemTime;

use s3drive_metadata::{MetadataDb, NamespaceStore};
use s3drive_namespace::{
    EntryId, EntryKind, EntryState, InMemoryIndex, NamespaceIndex, NamespaceMode, Revision,
};

fn now() -> SystemTime {
    SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000_000)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Shape {
    name: String,
    kind: EntryKind,
    size: u64,
    state: EntryState,
}

fn shape_of(rec: &s3drive_namespace::EntryRecord) -> Shape {
    Shape {
        name: rec.name.clone(),
        kind: rec.kind,
        size: rec.size,
        state: rec.state,
    }
}

fn child_shapes_db(db: &MetadataDb, parent: EntryId) -> Vec<Shape> {
    let mut out: Vec<Shape> = db
        .list_children(parent)
        .unwrap()
        .into_iter()
        .map(|r| shape_of(&r))
        .collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

fn child_shapes_idx(idx: &InMemoryIndex, parent: EntryId) -> Vec<Shape> {
    let mut out: Vec<Shape> = idx
        .list_children(parent)
        .unwrap()
        .into_iter()
        .map(|r| shape_of(&r))
        .collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

fn open_both(mode: NamespaceMode) -> (MetadataDb, InMemoryIndex, std::path::PathBuf) {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "s3drive-metadata-test-parity-{}-{}-{}.db",
        std::process::id(),
        COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let db = MetadataDb::open(&path, mode.clone(), now()).unwrap();
    let idx = InMemoryIndex::new(mode, now()).unwrap();
    (db, idx, path)
}

fn cleanup(path: &std::path::Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

/// Unwrap the inner [`IndexError`] from a [`MetadataError`] so it can be
/// compared with the in-memory index's error verbatim.
fn inner_index_error(err: &s3drive_metadata::MetadataError) -> &s3drive_namespace::IndexError {
    match err {
        s3drive_metadata::MetadataError::Index(e) => e,
        other => panic!("expected an Index error, got {other:?}"),
    }
}

/// Collision errors carry entry ids that differ between implementations
/// (uuid v7), so compare the variant shape without ids.
fn collision_shape(err: &s3drive_namespace::IndexError) -> String {
    match err {
        s3drive_namespace::IndexError::AlreadyExists { name, .. } => {
            format!("AlreadyExists({name})")
        }
        s3drive_namespace::IndexError::CaseCollision {
            name,
            existing_name,
            ..
        } => format!("CaseCollision({name},{existing_name})"),
        other => format!("{other:?}"),
    }
}

fn run_sequence(mode: NamespaceMode) {
    let (mut db, mut idx, path) = open_both(mode);
    let n = now();

    // root shape matches
    assert_eq!(
        shape_of(&db.get(db.root_id()).unwrap()),
        shape_of(&idx.get(idx.root_id()).unwrap())
    );
    assert_eq!(db.entry_count().unwrap(), idx.entry_count());

    // create files and dirs under root
    let db_a = db
        .create_file(db.root_id(), "a.txt", 10, Revision::none(), n)
        .unwrap();
    let idx_a = idx
        .create_file(idx.root_id(), "a.txt", 10, Revision::none(), n)
        .unwrap();
    assert_eq!(shape_of(&db_a), shape_of(&idx_a));

    let db_b = db
        .create_file(db.root_id(), "B.TXT", 20, Revision::none(), n)
        .unwrap();
    let idx_b = idx
        .create_file(idx.root_id(), "B.TXT", 20, Revision::none(), n)
        .unwrap();
    assert_eq!(shape_of(&db_b), shape_of(&idx_b));

    let db_d = db.create_dir(db.root_id(), "sub", n).unwrap();
    let idx_d = idx.create_dir(idx.root_id(), "sub", n).unwrap();
    assert_eq!(shape_of(&db_d), shape_of(&idx_d));

    // children lists match
    assert_eq!(
        child_shapes_db(&db, db.root_id()),
        child_shapes_idx(&idx, idx.root_id())
    );
    assert_eq!(db.entry_count().unwrap(), idx.entry_count());

    // lookup_child matches
    assert_eq!(
        db.lookup_child(db.root_id(), "a.txt")
            .unwrap()
            .map(|r| shape_of(&r)),
        idx.lookup_child(idx.root_id(), "a.txt")
            .unwrap()
            .map(|r| shape_of(&r))
    );
    assert_eq!(
        db.lookup_child(db.root_id(), "missing.txt").unwrap(),
        idx.lookup_child(idx.root_id(), "missing.txt").unwrap()
    );

    // resolve_path matches
    assert_eq!(
        db.resolve_path_str("sub").unwrap().name,
        idx.resolve_path_str("sub").unwrap().name
    );

    // update_file matches
    let rev = Revision::new(Some("\"etag-1\""), Some("v1"));
    let db_upd = db.update_file(db_a.id, 999, rev.clone(), n).unwrap();
    let idx_upd = idx.update_file(idx_a.id, 999, rev.clone(), n).unwrap();
    assert_eq!(shape_of(&db_upd), shape_of(&idx_upd));
    let db_upd = db.update_file(db_a.id, 777, rev.clone(), n).unwrap();
    let idx_upd = idx.update_file(idx_a.id, 777, rev.clone(), n).unwrap();
    assert_eq!(db_upd.size, idx_upd.size);

    // rename matches (case-only rename is allowed, entry excluded from collision)
    let db_ren = db.rename(db_b.id, "b.txt", n).unwrap();
    let idx_ren = idx.rename(idx_b.id, "b.txt", n).unwrap();
    assert_eq!(shape_of(&db_ren), shape_of(&idx_ren));
    assert_eq!(
        child_shapes_db(&db, db.root_id()),
        child_shapes_idx(&idx, idx.root_id())
    );

    // move matches: move a.txt into sub
    let db_moved = db.move_to(db_a.id, db_d.id, "a.txt", n).unwrap();
    let idx_moved = idx.move_to(idx_a.id, idx_d.id, "a.txt", n).unwrap();
    assert_eq!(shape_of(&db_moved), shape_of(&idx_moved));
    assert_eq!(
        child_shapes_db(&db, db.root_id()),
        child_shapes_idx(&idx, idx.root_id())
    );
    assert_eq!(
        child_shapes_db(&db, db_d.id),
        child_shapes_idx(&idx, idx_d.id)
    );

    // a.txt now lives inside sub; purge it first so sub becomes empty
    let _ = db.delete(db_a.id, n).unwrap();
    let _ = idx.delete(idx_a.id, n).unwrap();
    db.purge(db_a.id).unwrap();
    idx.purge(idx_a.id).unwrap();
    assert_eq!(
        child_shapes_db(&db, db_d.id),
        child_shapes_idx(&idx, idx_d.id)
    );

    // delete (two-phase) matches: sub is now childless
    let db_del = db.delete(db_d.id, n).unwrap();
    let idx_del = idx.delete(idx_d.id, n).unwrap();
    assert_eq!(shape_of(&db_del), shape_of(&idx_del));
    assert_eq!(
        child_shapes_db(&db, db.root_id()),
        child_shapes_idx(&idx, idx.root_id())
    );

    // cancel_delete matches
    let db_cancel = db.cancel_delete(db_d.id, n).unwrap();
    let idx_cancel = idx.cancel_delete(idx_d.id, n).unwrap();
    assert_eq!(shape_of(&db_cancel), shape_of(&idx_cancel));
    assert_eq!(
        child_shapes_db(&db, db.root_id()),
        child_shapes_idx(&idx, idx.root_id())
    );
    assert_eq!(db.entry_count().unwrap(), idx.entry_count());

    // path_of matches
    assert_eq!(
        db.path_of(db_b.id).unwrap().to_posix(),
        idx.path_of(idx_b.id).unwrap().to_posix()
    );

    cleanup(&path);
}

#[test]
fn parity_managed_mode() {
    run_sequence(NamespaceMode::Managed(Default::default()));
}

#[test]
fn parity_native_mode() {
    run_sequence(NamespaceMode::Native(
        s3drive_namespace::NativeConfig::new("ws").unwrap(),
    ));
}

// ---------------------------------------------------------------------------
// collision semantics parity
// ---------------------------------------------------------------------------

fn collision_parity(mode: NamespaceMode) {
    let case_policy = mode.case_policy();
    let (mut db, mut idx, path) = open_both(mode);
    let n = now();

    // first creation succeeds
    let _ = db
        .create_file(db.root_id(), "File.txt", 1, Revision::none(), n)
        .unwrap();
    let _ = idx
        .create_file(idx.root_id(), "File.txt", 1, Revision::none(), n)
        .unwrap();

    // same exact name: AlreadyExists on both
    let db_err = db
        .create_file(db.root_id(), "File.txt", 1, Revision::none(), n)
        .unwrap_err();
    let idx_err = idx
        .create_file(idx.root_id(), "File.txt", 1, Revision::none(), n)
        .unwrap_err();
    assert_eq!(
        collision_shape(inner_index_error(&db_err)),
        collision_shape(&idx_err),
        "exact-name collision must match"
    );

    // case-only name: in insensitive mode this collides; in sensitive mode
    // it is a distinct name and succeeds.
    match case_policy {
        s3drive_namespace::CasePolicy::Insensitive => {
            let db_err = db
                .create_file(db.root_id(), "file.txt", 1, Revision::none(), n)
                .unwrap_err();
            let idx_err = idx
                .create_file(idx.root_id(), "file.txt", 1, Revision::none(), n)
                .unwrap_err();
            assert_eq!(
                collision_shape(inner_index_error(&db_err)),
                collision_shape(&idx_err),
                "case collision must match between implementations"
            );
        }
        s3drive_namespace::CasePolicy::Sensitive => {
            let db_rec = db
                .create_file(db.root_id(), "file.txt", 1, Revision::none(), n)
                .unwrap();
            let idx_rec = idx
                .create_file(idx.root_id(), "file.txt", 1, Revision::none(), n)
                .unwrap();
            assert_eq!(shape_of(&db_rec), shape_of(&idx_rec));
        }
    }

    cleanup(&path);
}

#[test]
fn collision_parity_insensitive() {
    collision_parity(NamespaceMode::Managed(Default::default()));
}

#[test]
fn collision_parity_sensitive() {
    collision_parity(NamespaceMode::Native(
        s3drive_namespace::NativeConfig::new("ws").unwrap(),
    ));
}

// ---------------------------------------------------------------------------
// entry id type: root is nil, fresh ids are never root
// ---------------------------------------------------------------------------

#[test]
fn entry_id_semantics_match() {
    let (db, idx, path) = open_both(NamespaceMode::Managed(Default::default()));
    assert!(db.root_id().is_root());
    assert!(idx.root_id().is_root());
    assert_eq!(db.root_id(), EntryId::root());
    assert_eq!(idx.root_id(), EntryId::root());
    cleanup(&path);
}

// ---------------------------------------------------------------------------
// object keys across a directory rename
// ---------------------------------------------------------------------------

const RENAMED_PATHS: [&str; 5] = [
    "renamed",
    "renamed/q",
    "renamed/q/f.txt",
    "renamed/q/sub",
    "renamed/g.txt",
];

fn keys_at(db: &MetadataDb, idx: &InMemoryIndex) -> Vec<(String, String)> {
    RENAMED_PATHS
        .iter()
        .map(|path| {
            (
                db.resolve_path_str(path).unwrap().object_key,
                idx.resolve_path_str(path).unwrap().object_key,
            )
        })
        .collect()
}

/// Rename a two-level directory in both indexes and compare what each one
/// believes the object keys are now.
///
/// ids differ between the implementations, so per-key equality is not the
/// assertion for managed mode; the assertion is that each key is the one its
/// own mapper derives from (path, kind, id) — which for managed means the
/// key did not move, and for native means it followed the rename. Either way
/// both indexes must agree on *shape*, and the sqlite store must not be
/// leaving descendants behind under the old path name.
fn object_key_parity(mode: NamespaceMode) {
    let (mut db, mut idx, path) = open_both(mode.clone());
    let mapper = s3drive_namespace::NamespaceMapper::from_mode(&mode);
    let n = now();

    let db_p = db.create_dir(db.root_id(), "p", n).unwrap();
    let idx_p = idx.create_dir(idx.root_id(), "p", n).unwrap();
    let db_q = db.create_dir(db_p.id, "q", n).unwrap();
    let idx_q = idx.create_dir(idx_p.id, "q", n).unwrap();
    let _ = db
        .create_file(db_q.id, "f.txt", 5, Revision::none(), n)
        .unwrap();
    let _ = idx
        .create_file(idx_q.id, "f.txt", 5, Revision::none(), n)
        .unwrap();
    let _ = db.create_dir(db_q.id, "sub", n).unwrap();
    let _ = idx.create_dir(idx_q.id, "sub", n).unwrap();
    let _ = db
        .create_file(db_p.id, "g.txt", 7, Revision::none(), n)
        .unwrap();
    let _ = idx
        .create_file(idx_p.id, "g.txt", 7, Revision::none(), n)
        .unwrap();

    let before: Vec<(String, String)> = ["p", "p/q", "p/q/f.txt", "p/q/sub", "p/g.txt"]
        .iter()
        .map(|path| {
            (
                db.resolve_path_str(path).unwrap().object_key,
                idx.resolve_path_str(path).unwrap().object_key,
            )
        })
        .collect();

    let _ = db.rename(db_p.id, "renamed", n).unwrap();
    let _ = idx.rename(idx_p.id, "renamed", n).unwrap();

    let after = keys_at(&db, &idx);
    for ((db_key, idx_key), path) in after.iter().zip(RENAMED_PATHS.iter()) {
        let db_rec = db.resolve_path_str(path).unwrap();
        let idx_rec = idx.resolve_path_str(path).unwrap();
        let db_expected = mapper
            .entry_key(&db.path_of(db_rec.id).unwrap(), db_rec.kind, db_rec.id)
            .unwrap();
        let idx_expected = mapper
            .entry_key(&idx.path_of(idx_rec.id).unwrap(), idx_rec.kind, idx_rec.id)
            .unwrap();
        assert_eq!(db_key, &db_expected, "sqlite key for {path}");
        assert_eq!(idx_key, &idx_expected, "in-memory key for {path}");
        // same shape in both: data key, directory-index key, or a path
        assert_eq!(
            db_key.rsplit('/').next().map(str::len),
            idx_key.rsplit('/').next().map(str::len),
            "key tails should look alike for {path}"
        );
    }

    if mode.is_managed() {
        // invariant to the rename: exactly the keys from before
        assert_eq!(after, before);
    } else {
        // the walk still had to run: every descendant key now names the new path
        assert_ne!(after, before);
        for (db_key, _) in &after {
            assert!(db_key.starts_with("ws/renamed"), "{db_key}");
        }
    }

    cleanup(&path);
}

#[test]
fn object_keys_after_rename_managed() {
    object_key_parity(NamespaceMode::Managed(Default::default()));
}

#[test]
fn object_keys_after_rename_native() {
    object_key_parity(NamespaceMode::Native(
        s3drive_namespace::NativeConfig::new("ws").unwrap(),
    ));
}
