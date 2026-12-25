//! The catalog through its public surface: what a mutation writes, what a
//! clean close snapshots, and what a restore brings back after the local
//! index is gone.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::sync::Arc;
use std::time::SystemTime;

use s3drive_catalog::{CatalogEntry, CatalogError, CatalogMirror, RestoreSource, restore};
use s3drive_metadata::{MetadataDb, NamespaceStore};
use s3drive_namespace::{EntryId, ManagedConfig, NamespaceMode, NativeConfig, Revision};
use support::FakeBucket;
use tokio_util::sync::CancellationToken;

fn managed() -> NamespaceMode {
    NamespaceMode::Managed(ManagedConfig::default())
}

fn index() -> MetadataDb {
    MetadataDb::open_in_memory(managed(), SystemTime::UNIX_EPOCH).unwrap()
}

fn mirror(bucket: &Arc<FakeBucket>) -> CatalogMirror {
    CatalogMirror::new(
        Arc::clone(bucket) as Arc<dyn s3drive_storage::ObjectStore>,
        ManagedConfig::default(),
        CancellationToken::new(),
    )
}

/// Mirror every entry of `db` the way the engine does on a mutation, parents
/// first, and return the records for a snapshot.
async fn mirror_tree(db: &MetadataDb, mirror: &CatalogMirror) -> Vec<CatalogEntry> {
    let mut out = Vec::new();
    let mut pending = vec![db.root_id()];
    while let Some(parent) = pending.pop() {
        for child in db.list_children(parent).unwrap() {
            let path = db.path_of(child.id).unwrap();
            mirror.record(&child, &path).await.unwrap();
            out.push(CatalogEntry::of(&child, &path));
            if child.is_directory() {
                pending.push(child.id);
            }
        }
    }
    out.sort_by(|left, right| left.path.cmp(&right.path));
    out
}

/// A small managed tree: one directory with a file, one empty directory.
fn build_tree(db: &mut MetadataDb) -> (EntryId, EntryId, EntryId) {
    let root = db.root_id();
    let now = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    let docs = db.create_dir(root, "docs", now).unwrap();
    let empty = db.create_dir(root, "empty", now).unwrap();
    let file = db
        .create_file(
            docs.id,
            "a.txt",
            5,
            Revision::new(Some("\"e1\""), None),
            now,
        )
        .unwrap();
    (docs.id, empty.id, file.id)
}

#[tokio::test]
async fn a_mutation_writes_its_record_and_a_purge_removes_it() {
    let bucket = FakeBucket::new();
    let mirror = mirror(&bucket);
    let mut db = index();
    let (docs, _empty, file) = build_tree(&mut db);

    let dir = db.get(docs).unwrap();
    let path = db.path_of(docs).unwrap();
    mirror.record(&dir, &path).await.unwrap();
    let key = format!(".s3drive/catalog/entries/{docs}.json");
    let body = bucket.object(&key).expect("the record is in the bucket");
    let read: CatalogEntry = serde_json::from_slice(&body).unwrap();
    assert_eq!(read.id, docs);
    assert_eq!(read.name, "docs");
    assert_eq!(read.parent_id, Some(EntryId::root()));
    assert_eq!(read.path, "docs");
    assert_eq!(read.kind, s3drive_namespace::EntryKind::Directory);

    // a file's record carries the size and the revision a commit set
    let entry = db.get(file).unwrap();
    let path = db.path_of(file).unwrap();
    mirror.record(&entry, &path).await.unwrap();
    let body = bucket
        .object(&format!(".s3drive/catalog/entries/{file}.json"))
        .unwrap();
    let read: CatalogEntry = serde_json::from_slice(&body).unwrap();
    assert_eq!(read.size, 5);
    assert_eq!(read.revision.etag.as_deref(), Some("e1"));
    assert_eq!(read.path, "docs/a.txt");

    // a rename rewrites the same object under the same id
    let renamed = db.rename(file, "b.txt", SystemTime::UNIX_EPOCH).unwrap();
    let path = db.path_of(renamed.id).unwrap();
    mirror.record(&renamed, &path).await.unwrap();
    let body = bucket
        .object(&format!(".s3drive/catalog/entries/{file}.json"))
        .unwrap();
    let read: CatalogEntry = serde_json::from_slice(&body).unwrap();
    assert_eq!(read.name, "b.txt");
    assert_eq!(read.path, "docs/b.txt");
    assert_eq!(bucket.key_count(), 2, "one record per entry, no leftovers");

    // a purge drops the record
    mirror.forget(docs).await.unwrap();
    assert!(
        bucket
            .object(&format!(".s3drive/catalog/entries/{docs}.json"))
            .is_none()
    );
    // forgetting twice is fine: the object is already gone
    mirror.forget(docs).await.unwrap();
    assert_eq!(mirror.failures(), 0);
}

#[tokio::test]
async fn a_clean_close_leaves_a_snapshot_of_the_whole_tree() {
    let bucket = FakeBucket::new();
    let mirror = mirror(&bucket);
    let mut db = index();
    build_tree(&mut db);
    let entries = mirror_tree(&db, &mirror).await;

    mirror
        .write_snapshot(entries.clone(), SystemTime::UNIX_EPOCH)
        .await
        .unwrap();
    let body = bucket
        .object(&mirror.config().catalog_snapshot_key())
        .expect("the snapshot is in the bucket");
    let snapshot: s3drive_catalog::CatalogSnapshot = serde_json::from_slice(&body).unwrap();
    assert_eq!(snapshot.service_prefix, ".s3drive");
    assert_eq!(snapshot.entries.len(), 3, "three entries, root excluded");
    assert_eq!(snapshot.entries, entries);
}

#[tokio::test]
async fn a_restore_brings_the_tree_back_with_the_same_ids() {
    let bucket = FakeBucket::new();
    let mirror = mirror(&bucket);
    let mut original = index();
    let (docs, empty, file) = build_tree(&mut original);
    let entries = mirror_tree(&original, &mirror).await;
    mirror
        .write_snapshot(entries, SystemTime::UNIX_EPOCH)
        .await
        .unwrap();

    // the local index is gone: a fresh one is all the mount has
    let mut recovered = index();
    let report = restore(
        &mut recovered,
        bucket.as_ref(),
        &managed(),
        CancellationToken::new(),
    )
    .await
    .unwrap();

    assert_eq!(report.source, RestoreSource::Snapshot);
    assert_eq!(report.entries, 3);
    assert_eq!(report.files, 1);
    assert_eq!(report.dirs, 2);
    assert_eq!(recovered.entry_count().unwrap(), 4, "root + three");

    let restored_file = recovered.resolve_path_str("docs/a.txt").unwrap();
    assert_eq!(
        restored_file.id, file,
        "the id is what the data object is named by"
    );
    assert_eq!(restored_file.size, 5);
    assert_eq!(restored_file.revision.etag.as_deref(), Some("e1"));
    assert_eq!(
        restored_file.object_key,
        format!(".s3drive/data/{file}"),
        "the key is derived from the id the record kept"
    );
    assert_eq!(recovered.resolve_path_str("empty").unwrap().id, empty);
    assert_eq!(recovered.resolve_path_str("docs").unwrap().id, docs);
}

#[tokio::test]
async fn without_a_snapshot_the_records_carry_the_tree() {
    let bucket = FakeBucket::new();
    let mirror = mirror(&bucket);
    let mut original = index();
    build_tree(&mut original);
    mirror_tree(&original, &mirror).await;
    // no snapshot: the mount never closed cleanly

    let mut recovered = index();
    let report = restore(
        &mut recovered,
        bucket.as_ref(),
        &managed(),
        CancellationToken::new(),
    )
    .await
    .unwrap();

    assert_eq!(report.source, RestoreSource::Entries);
    assert_eq!(report.entries, 3);
    assert_eq!(
        recovered.resolve_path_str("docs/a.txt").unwrap().size,
        5,
        "the per-entry records are enough on their own"
    );
}

#[tokio::test]
async fn a_gap_between_snapshot_and_records_is_refused() {
    let bucket = FakeBucket::new();
    let mirror = mirror(&bucket);
    let mut original = index();
    let (docs, _empty, file) = build_tree(&mut original);
    assert_eq!(docs, original.resolve_path_str("docs").unwrap().id);
    let entries = mirror_tree(&original, &mirror).await;
    mirror
        .write_snapshot(entries, SystemTime::UNIX_EPOCH)
        .await
        .unwrap();
    // the record of one entry never landed: a catalog written in two halves
    assert!(
        bucket.remove(&format!(".s3drive/catalog/entries/{file}.json")),
        "the file's record was there before"
    );

    let mut recovered = index();
    let error = restore(
        &mut recovered,
        bucket.as_ref(),
        &managed(),
        CancellationToken::new(),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(error, CatalogError::Inconsistent { .. }),
        "a half catalog is an error, not a tree that looks complete: {error:?}"
    );
    assert_eq!(recovered.entry_count().unwrap(), 1, "nothing was written");
}

/// A record that exists but is not JSON is a typed `BadRecord`, not a panic
/// and not a silently dropped node.
#[tokio::test]
async fn an_unreadable_record_is_typed() {
    let bucket = FakeBucket::new();
    let mirror = mirror(&bucket);
    let mut original = index();
    let (_docs, _empty, file) = build_tree(&mut original);
    mirror_tree(&original, &mirror).await;
    // no snapshot: the per-entry records are the only source
    bucket.put_external(
        &format!(".s3drive/catalog/entries/{file}.json"),
        b"not json",
    );

    let mut recovered = index();
    let error = restore(
        &mut recovered,
        bucket.as_ref(),
        &managed(),
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, CatalogError::BadRecord { .. }), "{error:?}");
}

#[tokio::test]
async fn restoring_into_a_tree_that_exists_is_refused() {
    let bucket = FakeBucket::new();
    let mirror = mirror(&bucket);
    let mut original = index();
    build_tree(&mut original);
    mirror_tree(&original, &mirror).await;

    let mut occupied = index();
    build_tree(&mut occupied);

    let error = restore(
        &mut occupied,
        bucket.as_ref(),
        &managed(),
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, CatalogError::IndexNotEmpty { entries } if entries == 4),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_native_mount_has_no_catalog_to_restore() {
    let bucket = FakeBucket::new();
    let native = NamespaceMode::Native(NativeConfig::new("").unwrap());
    let mut db = MetadataDb::open_in_memory(native.clone(), SystemTime::UNIX_EPOCH).unwrap();

    let error = restore(&mut db, bucket.as_ref(), &native, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(error, CatalogError::NotManaged), "{error:?}");
}
