//! What a Windows caller sees after a rename or a move: the name changes,
//! the entry and its bytes do not, and the rules the index enforces are the
//! rules the caller gets told about.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use bytes::Bytes;
use s3drive_fs::{Access, FsError};
use s3drive_metadata::MetadataError;
use s3drive_namespace::{IndexError, NamespaceMode, NativeConfig};
use support::Harness;

/// The index error behind an `FsError`, whichever layer wrapped it: the
/// engine's own path keeps it bare, the sqlite store nests it one deeper.
fn index_error(error: &FsError) -> Option<&IndexError> {
    match error {
        FsError::Index(error) => Some(error),
        FsError::Metadata(MetadataError::Index(error)) => Some(error),
        _ => None,
    }
}

#[tokio::test]
async fn rename_changes_the_name_and_leaves_the_bucket_alone() {
    let h = Harness::new().await;
    let file = h.create_file("old.txt").await;
    {
        let writer = h.engine.open("old.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"payload").await.unwrap();
        writer.close().await.unwrap();
    }
    let before = h.object(&file).unwrap();
    let root = h.root_id().await;

    let renamed = h.engine.rename(file.id, root, "new.txt").await.unwrap();
    assert_eq!(renamed.id, file.id, "the id survives the rename");
    assert_eq!(renamed.name, "new.txt");
    assert_eq!(
        renamed.object_key, file.object_key,
        "managed keys are id-shaped and do not follow the name"
    );
    assert!(h.engine.lookup("", "old.txt").await.unwrap().is_none());
    assert_eq!(h.engine.getattr("new.txt").await.unwrap().id, file.id);
    assert_eq!(h.object(&file).unwrap(), before, "no copy, no re-upload");

    // and the content is still reachable through the new name
    let reader = h.engine.open("new.txt", Access::Read).await.unwrap();
    assert_eq!(
        reader.read_at(0, 7).await.unwrap(),
        Bytes::from_static(b"payload")
    );
    reader.close().await.unwrap();
}

#[tokio::test]
async fn move_between_directories_is_one_index_change() {
    let h = Harness::new().await;
    h.engine.create_dir("", "a").await.unwrap();
    h.engine.create_dir("", "b").await.unwrap();
    let file = h.engine.create_file("a", "m.txt").await.unwrap();
    {
        let writer = h.engine.open("a/m.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"moved bytes").await.unwrap();
        writer.close().await.unwrap();
    }
    let b = h.engine.lookup("", "b").await.unwrap().unwrap();

    let moved = h.engine.rename(file.id, b.id, "m.txt").await.unwrap();
    assert_eq!(moved.parent_id, Some(b.id));
    assert_eq!(moved.object_key, file.object_key);
    assert!(h.engine.lookup("a", "m.txt").await.unwrap().is_none());
    assert_eq!(
        h.engine.getattr("b/m.txt").await.unwrap().size,
        "moved bytes".len() as u64
    );

    // the same call also renames: one move, a new name in the new folder
    let renamed = h.engine.rename(file.id, b.id, "renamed.txt").await.unwrap();
    assert_eq!(renamed.name, "renamed.txt");
    assert_eq!(h.engine.getattr("b/renamed.txt").await.unwrap().size, 11);
}

#[tokio::test]
async fn rename_onto_a_taken_name_is_a_collision() {
    let h = Harness::new().await;
    let first = h.create_file("one.txt").await;
    h.create_file("two.txt").await;
    let root = h.root_id().await;

    let error = h
        .engine
        .rename(first.id, root, "two.txt")
        .await
        .unwrap_err();
    assert!(
        matches!(index_error(&error), Some(IndexError::CaseCollision { .. })),
        "a case-fold collision is refused, got {error:?}"
    );

    // nothing moved: the old name still resolves, the new one is untouched
    assert_eq!(h.engine.getattr("one.txt").await.unwrap().id, first.id);
    assert_eq!(h.engine.list("").await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_directory_cannot_move_into_itself() {
    let h = Harness::new().await;
    let outer = h.engine.create_dir("", "outer").await.unwrap();
    let inner = h.engine.create_dir("outer", "inner").await.unwrap();

    let error = h
        .engine
        .rename(outer.id, inner.id, "outer")
        .await
        .unwrap_err();
    assert!(
        matches!(index_error(&error), Some(IndexError::CyclicMove { .. })),
        "a move into a descendant is refused, got {error:?}"
    );
    assert_eq!(h.engine.getattr("outer/inner").await.unwrap().id, inner.id);
}

#[tokio::test]
async fn a_frozen_entry_cannot_be_renamed() {
    let h = Harness::new().await;
    let file = h.create_file("frozen.txt").await;
    h.engine.mark_delete(file.id).await.unwrap();
    let root = h.root_id().await;

    let error = h
        .engine
        .rename(file.id, root, "thawed.txt")
        .await
        .unwrap_err();
    assert!(
        matches!(index_error(&error), Some(IndexError::InvalidState { .. })),
        "delete-pending entries stay put, got {error:?}"
    );
    assert_eq!(h.engine.getattr("frozen.txt").await.unwrap().id, file.id);
}

#[tokio::test]
async fn native_mounts_refuse_rename_in_this_wave() {
    let mode = NamespaceMode::Native(NativeConfig::new("ws").unwrap());
    let h = Harness::in_mode(mode).await;
    let file = h.create_file("n.txt").await;
    let root = h.root_id().await;

    let error = h
        .engine
        .rename(file.id, root, "other.txt")
        .await
        .unwrap_err();
    assert!(
        matches!(error, FsError::Unsupported(_)),
        "a native rename is a typed refusal, not a half-move, got {error:?}"
    );
    assert_eq!(h.engine.getattr("n.txt").await.unwrap().id, file.id);
}
