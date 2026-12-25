//! Recovery over the journal states a crash can leave behind: what gets
//! resumed, what gets rolled back, and what only needs its local half
//! finished.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::time::SystemTime;

use s3drive_metadata::{JournalOpType, JournalState};
use s3drive_namespace::{EntryId, Revision};
use support::Harness;

const PAYLOAD: &[u8] = b"durable bytes";

fn staged_path(h: &Harness, id: EntryId) -> std::path::PathBuf {
    h.dir.join("staging").join(format!("{id}.stage"))
}

/// Leave a put operation exactly where a crash between `commit_file` and the
/// journal's last step leaves it: `committed`, the entry carrying the new
/// revision, and the staging copy still on disk and still dirty.
async fn crash_after_commit(h: &Harness, id: EntryId) -> Revision {
    let path = staged_path(h, id);
    tokio::fs::create_dir_all(h.dir.join("staging"))
        .await
        .unwrap();
    tokio::fs::write(&path, PAYLOAD).await.unwrap();
    let committed = Revision::new(Some("e9"), None);
    let now = SystemTime::now();
    let mut index = h.index.lock().await;
    index
        .register_staging(&path, Some(id), PAYLOAD.len() as u64, now)
        .unwrap();
    let op = index
        .begin_journal(id, JournalOpType::Put, Revision::none(), Some(path), now)
        .unwrap();
    index
        .transition_journal(op.id, JournalState::Staged, now)
        .unwrap();
    index
        .transition_journal(op.id, JournalState::Uploading, now)
        .unwrap();
    index
        .commit_file(op.id, PAYLOAD.len() as u64, committed.clone(), now)
        .unwrap();
    committed
}

#[tokio::test]
async fn a_committed_put_is_settled_instead_of_failing() {
    let h = Harness::new().await;
    let file = h.create_file("a.txt").await;
    let committed = crash_after_commit(&h, file.id).await;
    // the object landed with our bytes; only the local cleanup never ran
    h.store.external_put(&file.object_key, PAYLOAD);

    let (index, store, dir) = h.restart();
    let h = Harness::over(index, store, dir).await;

    let report = h.engine.recover().await.unwrap();
    assert!(report.failed.is_empty(), "{report:?}");
    assert!(
        report.resumed.is_empty() && report.rolled_back.is_empty(),
        "a committed operation has nothing left to upload or roll back: {report:?}"
    );
    assert_eq!(report.cleaned, vec![file.id], "{report:?}");

    // the bucket owns the bytes now, so the local copy is cache
    assert!(
        !staged_path(&h, file.id).exists(),
        "staging must not stay behind"
    );
    // read the stored entry, not through a `getattr`: a getattr now asks the
    // bucket and would adopt the etag this fixture put there, and the claim
    // here is about what *recovery* left in the index
    let entry = h.index.lock().await.get(file.id).unwrap();
    assert_eq!(entry.size, PAYLOAD.len() as u64);
    assert_eq!(
        entry.revision, committed,
        "settling a committed operation never moves the entry's revision"
    );

    // and the operation is closed, so a second pass is a no-op
    let again = h.engine.recover().await.unwrap();
    assert!(again.is_clean(), "{again:?}");
}

#[tokio::test]
async fn a_committed_delete_finishes_its_purge() {
    let h = Harness::new().await;
    let file = h.create_file("gone.txt").await;
    let now = SystemTime::now();
    {
        let mut index = h.index.lock().await;
        let op = index
            .begin_journal(
                file.id,
                JournalOpType::Delete,
                Revision::new(Some("e1"), None),
                None,
                now,
            )
            .unwrap();
        index
            .transition_journal(op.id, JournalState::Staged, now)
            .unwrap();
        index
            .transition_journal(op.id, JournalState::Uploading, now)
            .unwrap();
        index
            .transition_journal(op.id, JournalState::Committed, now)
            .unwrap();
        index.delete(file.id, now).unwrap();
    }

    let (index, store, dir) = h.restart();
    let h = Harness::over(index, store, dir).await;

    let report = h.engine.recover().await.unwrap();
    assert!(report.failed.is_empty(), "{report:?}");
    assert_eq!(report.purged, vec![file.id], "{report:?}");
    assert!(
        h.engine.getattr_by_id(file.id).await.is_err(),
        "the index entry is gone with the object"
    );

    let again = h.engine.recover().await.unwrap();
    assert!(again.is_clean(), "{again:?}");
}
