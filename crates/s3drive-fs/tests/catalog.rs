//! The catalog half of a managed engine: every namespace mutation leaves a
//! record in the bucket, a clean close leaves a snapshot, and a bucket that
//! refuses the write does not turn a create into an error.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::sync::Arc;

use s3drive_catalog::{CatalogEntry, CatalogMirror, CatalogSnapshot};
use s3drive_fs::{Access, shared_index};
use s3drive_metadata::MetadataDb;
use s3drive_namespace::{EntryKind, ManagedConfig, NamespaceMode};
use support::{CompleteFault, FakeStore, Harness};
use tokio_util::sync::CancellationToken;

/// A harness wired the way `s3drive mount` wires a managed volume.
async fn with_catalog(store: Arc<FakeStore>) -> (Harness, Arc<CatalogMirror>) {
    let config = ManagedConfig::default();
    let mirror = Arc::new(CatalogMirror::new(
        store.clone(),
        config.clone(),
        CancellationToken::new(),
    ));
    let db =
        MetadataDb::open_in_memory(NamespaceMode::Managed(config), std::time::SystemTime::now())
            .unwrap();
    let dir = std::env::temp_dir().join(format!("s3drive-fs-catalog-{}", uuid::Uuid::now_v7()));
    let harness = Harness::over_full(
        shared_index(db),
        store,
        dir,
        |config| config,
        Some(Arc::clone(&mirror)),
    )
    .await;
    (harness, mirror)
}

fn record_of(store: &FakeStore, id: s3drive_namespace::EntryId) -> Option<CatalogEntry> {
    let body = store.object(&format!(".s3drive/catalog/entries/{id}.json"))?;
    Some(serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn a_create_and_a_commit_write_the_record() {
    let store = Arc::new(FakeStore::new());
    let (h, mirror) = with_catalog(Arc::clone(&store)).await;

    let dir = h.engine.create_dir("", "docs").await.unwrap();
    let read = record_of(&h.store, dir.id).expect("the directory record is in the bucket");
    assert_eq!(read.name, "docs");
    assert_eq!(read.kind, EntryKind::Directory);
    assert_eq!(read.path, "docs");
    assert_eq!(read.parent_id, Some(dir.parent_id.unwrap()));

    let file = h.engine.create_file("docs", "a.txt").await.unwrap();
    assert!(
        record_of(&h.store, file.id).is_some(),
        "a new file is recorded"
    );

    // the commit is where the size and the revision exist
    let writer = h
        .engine
        .open("docs/a.txt", Access::ReadWrite)
        .await
        .unwrap();
    writer.write_at(0, b"hello catalog").await.unwrap();
    writer.close().await.unwrap();
    let read = record_of(&h.store, file.id).expect("the record is still there");
    assert_eq!(read.size, 13);
    assert!(read.revision.etag.is_some(), "the committed etag");
    assert_eq!(read.path, "docs/a.txt");
    assert_eq!(mirror.failures(), 0);
}

#[tokio::test]
async fn a_rename_rewrites_the_same_record() {
    let store = Arc::new(FakeStore::new());
    let (h, _mirror) = with_catalog(Arc::clone(&store)).await;
    let file = h.engine.create_file("", "a.txt").await.unwrap();

    let root = h.root_id().await;
    h.engine.rename(file.id, root, "b.txt").await.unwrap();
    let read = record_of(&h.store, file.id).expect("the id did not change, so the key did not");
    assert_eq!(read.name, "b.txt");
    assert_eq!(read.path, "b.txt");
}

#[tokio::test]
async fn a_delete_drops_the_record() {
    let store = Arc::new(FakeStore::new());
    let (h, _mirror) = with_catalog(Arc::clone(&store)).await;
    let file = h.engine.create_file("", "gone.txt").await.unwrap();
    assert!(
        record_of(&h.store, file.id).is_some(),
        "the record is there to begin with"
    );

    h.engine.remove("gone.txt").await.unwrap();
    assert!(
        record_of(&h.store, file.id).is_none(),
        "the purge drops the record with the data object"
    );
    assert!(h.store.object("gone.txt").is_none());
    assert!(
        h.store
            .object(&format!(".s3drive/data/{}", file.id))
            .is_none(),
        "and the data object it named"
    );
}

#[tokio::test]
async fn a_clean_close_snapshots_the_whole_tree() {
    let store = Arc::new(FakeStore::new());
    let (h, _mirror) = with_catalog(Arc::clone(&store)).await;
    let dir = h.engine.create_dir("", "docs").await.unwrap();
    let _file = h.engine.create_file("docs", "a.txt").await.unwrap();

    let count = h.engine.catalog_snapshot().await.unwrap();
    assert_eq!(count, 2, "a directory and a file, root excluded");
    let body = h
        .store
        .object(".s3drive/catalog/snapshot.json")
        .expect("the snapshot is in the bucket");
    let snapshot: CatalogSnapshot = serde_json::from_slice(&body).unwrap();
    assert_eq!(snapshot.entries.len(), 2);
    assert_eq!(snapshot.entries[0].id, dir.id, "parents come first");
    assert_eq!(snapshot.entries[1].path, "docs/a.txt");
}

#[tokio::test]
async fn a_catalog_write_that_fails_does_not_fail_the_create() {
    let store = Arc::new(FakeStore::new());
    let (h, mirror) = with_catalog(Arc::clone(&store)).await;
    // every put in this store fails before it lands
    h.store.set_fault(CompleteFault::FailBeforeApply);

    let created = h.engine.create_file("", "still-here.txt").await.unwrap();
    assert_eq!(created.name, "still-here.txt");
    assert_eq!(
        h.engine.getattr("still-here.txt").await.unwrap().id,
        created.id,
        "the file exists locally even though its record does not"
    );
    assert_eq!(mirror.failures(), 1, "the miss is counted");
    let summary = mirror.summary().expect("and it is reportable");
    assert!(summary.contains("behind the index"), "{summary}");
}

#[tokio::test]
async fn a_native_engine_has_no_catalog_to_snapshot() {
    let h = Harness::in_mode(NamespaceMode::Native(
        s3drive_namespace::NativeConfig::new("").unwrap(),
    ))
    .await;
    assert!(h.engine.catalog().is_none());
    let error = h.engine.catalog_snapshot().await.unwrap_err();
    assert!(matches!(error, s3drive_catalog::CatalogError::NotWired));
}
