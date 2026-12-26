//! The fs side of an adopted entry: a file the pool catalog knows by a member
//! key (`photos/a.jpg`) instead of an entry-id key.
//!
//! The engine resolves every entry through its stored `object_key`, so reading,
//! renaming and overwriting an adopted file all address the same catalog key —
//! and a file created *through* the volume still gets an id-shaped key.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::sync::Arc;
use std::time::SystemTime;

use bytes::Bytes;
use s3drive_fs::{Access, shared_index};
use s3drive_metadata::{MetadataDb, NamespaceStore};
use s3drive_namespace::{ManagedConfig, NamespaceMode, Revision};
use support::{FakeStore, Harness};

#[tokio::test]
async fn an_adopted_entry_reads_writes_and_renames_through_its_catalog_key() {
    let now = SystemTime::now();
    let store = Arc::new(FakeStore::new());
    let etag = store.external_put_at("photos/a.jpg", b"payload", now);

    let mut db =
        MetadataDb::open_in_memory(NamespaceMode::Managed(ManagedConfig::default()), now).unwrap();
    let root = db.root_id();
    let photos = db.create_dir(root, "photos", now).unwrap();
    let adopted = db
        .adopt_file(
            photos.id,
            "a.jpg",
            7,
            Revision::new(Some(&etag), None),
            "photos/a.jpg",
            now,
        )
        .unwrap();
    assert_eq!(adopted.object_key, "photos/a.jpg");
    let index = shared_index(db);

    let dir = s3drive_testkit::TestDir::new("fs-adopted");
    let h = Harness::over(index, Arc::clone(&store), dir).await;

    // a read comes from the catalog key the entry names
    let reader = h.engine.open("photos/a.jpg", Access::Read).await.unwrap();
    assert_eq!(
        reader.read_at(0, 7).await.unwrap(),
        Bytes::from_static(b"payload")
    );
    reader.close().await.unwrap();

    // a rename changes the name only: the key and the bytes stay put
    let renamed = h.engine.rename(adopted.id, root, "b.jpg").await.unwrap();
    assert_eq!(renamed.object_key, "photos/a.jpg");
    assert_eq!(
        store.object("photos/a.jpg"),
        Some(Bytes::from_static(b"payload")),
        "no copy, no re-upload"
    );

    // an overwrite through the volume lands on the same key, not a new one
    let writer = h.engine.open("b.jpg", Access::ReadWrite).await.unwrap();
    writer.write_at(0, b"fresh bytes").await.unwrap();
    writer.close().await.unwrap();
    assert_eq!(
        store.object("photos/a.jpg"),
        Some(Bytes::from_static(b"fresh bytes")),
        "the adopted key is the file's key, so a write overwrites it in place"
    );

    // a file created through the volume still gets an entry-id key
    let created = h.engine.create_file("", "new.txt").await.unwrap();
    assert_eq!(
        created.object_key,
        format!(".s3drive/data/{}", created.id),
        "adoption did not weaken the managed key rule"
    );
}
