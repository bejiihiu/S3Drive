#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;
use std::time::SystemTime;

use crate::db::MetadataDb;
use crate::namespace_store::NamespaceStore;
use s3drive_namespace::{EntryId, EntryState, NamespaceMode, Revision};

use super::{JournalOpType, JournalState, JournalStore};

fn ts(secs: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(secs)
}

fn test_db(tag: &str) -> (MetadataDb, PathBuf) {
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let path = std::env::temp_dir().join(format!(
        "s3drive-metadata-test-journal-{tag}-{}-{nanos}.db",
        std::process::id()
    ));
    let db = MetadataDb::open(
        &path,
        NamespaceMode::Managed(Default::default()),
        ts(1_000_000_000),
    )
    .unwrap();
    (db, path)
}

fn cleanup(path: &std::path::Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

fn put_file(db: &mut MetadataDb, name: &str, now: SystemTime) -> EntryId {
    let root = db.root_id();
    let rec = db
        .create_file(root, name, 0, Revision::none(), now)
        .unwrap();
    rec.id
}

#[test]
fn abandon_lands_in_cleaned_from_any_live_state() {
    let (mut db, path) = test_db("abandon");
    let file_id = put_file(&mut db, "a.txt", ts(1));

    // pending -> cleaned in one hop
    let pending = db
        .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(10))
        .unwrap();
    let abandoned = db.abandon_journal(pending.id, ts(11)).unwrap();
    assert_eq!(abandoned.state, JournalState::Cleaned);

    // staged -> cleaned too (the discard-staged path)
    let staged = db
        .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(20))
        .unwrap();
    let _ = db
        .transition_journal(staged.id, JournalState::Staged, ts(21))
        .unwrap();
    let abandoned = db.abandon_journal(staged.id, ts(22)).unwrap();
    assert_eq!(abandoned.state, JournalState::Cleaned);

    // abandoned ops drop out of the recovery to-do list
    assert!(db.list_pending_journal().unwrap().is_empty());

    // cleaning twice is a caller bug, not a silent no-op
    let err = db.abandon_journal(pending.id, ts(30)).unwrap_err();
    assert!(
        matches!(err, crate::error::MetadataError::InvalidTransition { .. }),
        "got {err:?}"
    );
    cleanup(&path);
}

#[test]
fn transition_only_advances_one_step() {
    let (mut db, path) = test_db("transition");
    let file_id = put_file(&mut db, "a.txt", ts(1));
    let op = db
        .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(1))
        .unwrap();
    assert_eq!(op.state, JournalState::Pending);

    let op = db
        .transition_journal(op.id, JournalState::Staged, ts(2))
        .unwrap();
    assert_eq!(op.state, JournalState::Staged);

    // skipping staged -> committed is illegal
    let err = db
        .transition_journal(op.id, JournalState::Committed, ts(3))
        .unwrap_err();
    assert!(
        matches!(err, crate::error::MetadataError::InvalidTransition { .. }),
        "got {err:?}"
    );
    // going backwards is illegal too
    let err = db
        .transition_journal(op.id, JournalState::Pending, ts(4))
        .unwrap_err();
    assert!(
        matches!(err, crate::error::MetadataError::InvalidTransition { .. }),
        "got {err:?}"
    );
    cleanup(&path);
}

#[test]
fn transition_unknown_id_is_not_found() {
    let (mut db, path) = test_db("unknown");
    let err = db
        .transition_journal(uuid::Uuid::nil(), JournalState::Staged, ts(1))
        .unwrap_err();
    assert!(
        matches!(err, crate::error::MetadataError::JournalNotFound { .. }),
        "got {err:?}"
    );
    cleanup(&path);
}

/// A clock that ran ahead and came back stamps a row in the future. Freshness
/// is a guard against racing a live writer, and a writer on this clock cannot
/// have touched a row stamped ahead of it, so the sweep has to take it: the
/// alternative is parking a crashed write for the whole skew.
#[test]
fn recover_takes_an_operation_stamped_in_the_future() {
    let (mut db, path) = test_db("recover-future");
    let file_id = put_file(&mut db, "future.txt", ts(1));
    let op = db
        .begin_journal(
            file_id,
            JournalOpType::Put,
            Revision::none(),
            None,
            ts(5000),
        )
        .unwrap();

    // now is 2000, stale_before 500: the row is "fresh" by the old rule and
    // its stamp is a whole day ahead of the sweep's clock
    let recovered = db.recover_journal(ts(2000), ts(500)).unwrap();
    let recovered_ids: Vec<_> = recovered.iter().map(|o| o.id).collect();
    assert_eq!(
        recovered_ids,
        vec![op.id],
        "a future stamp is visible to the sweep"
    );
    let after = db.get_journal(op.id).unwrap().unwrap();
    assert_eq!(after.retry_count, 1);
    assert_eq!(
        after.updated_at,
        ts(2000),
        "the pass re-stamps with its own clock, which is what ends the skew"
    );
    cleanup(&path);
}

#[test]
fn recover_bumps_retry_count_for_stale_ops_only() {
    let (mut db, path) = test_db("recover");
    let file_id = put_file(&mut db, "a.txt", ts(1));

    // stale operation: updated long ago
    let old = db
        .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(100))
        .unwrap();
    let old_id = old.id;

    // fresh operation: updated just now
    let fresh = db
        .begin_journal(
            file_id,
            JournalOpType::Put,
            Revision::none(),
            None,
            ts(1000),
        )
        .unwrap();
    let fresh_id = fresh.id;

    // cleaned operation: terminal, recovery ignores it
    let _cleaned = db
        .begin_journal(
            file_id,
            JournalOpType::Put,
            Revision::none(),
            None,
            ts(1000),
        )
        .unwrap();
    let cleaned_id = _cleaned.id;
    let _cleaned = db
        .transition_journal(cleaned_id, JournalState::Staged, ts(1001))
        .unwrap();
    let _ = db
        .transition_journal(cleaned_id, JournalState::Uploading, ts(1002))
        .unwrap();
    let _ = db
        .transition_journal(cleaned_id, JournalState::Committed, ts(1003))
        .unwrap();
    let _ = db
        .transition_journal(cleaned_id, JournalState::Cleaned, ts(1004))
        .unwrap();

    // anything older than ts(500) is stale: old (ts 100) qualifies,
    // fresh (ts 1000) and cleaned (ts 1004) do not.
    let recovered = db.recover_journal(ts(2000), ts(500)).unwrap();
    let recovered_ids: Vec<_> = recovered.iter().map(|o| o.id).collect();
    assert!(recovered_ids.contains(&old_id), "stale op is recovered");
    assert!(
        !recovered_ids.contains(&fresh_id),
        "fresh op is not recovered"
    );
    assert!(
        !recovered_ids.contains(&cleaned_id),
        "cleaned op is not recovered"
    );

    let old_again = db.get_journal(old_id).unwrap().unwrap();
    assert_eq!(old_again.retry_count, 1, "retry count bumped");
    let fresh_again = db.get_journal(fresh_id).unwrap().unwrap();
    assert_eq!(fresh_again.retry_count, 0, "fresh op untouched");
    cleanup(&path);
}

#[test]
fn commit_file_updates_entry_and_journal_together() {
    let (mut db, path) = test_db("commit");
    let file_id = put_file(&mut db, "a.txt", ts(1));

    let op = db
        .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(10))
        .unwrap();
    let op_id = op.id;
    let _ = db
        .transition_journal(op_id, JournalState::Staged, ts(20))
        .unwrap();
    let _ = db
        .transition_journal(op_id, JournalState::Uploading, ts(30))
        .unwrap();

    let new_rev = Revision::new(Some("\"etag-2\""), Some("v2"));
    let (entry, op) = db.commit_file(op_id, 42, new_rev.clone(), ts(40)).unwrap();
    assert_eq!(entry.size, 42);
    assert_eq!(entry.revision.etag.as_deref(), Some("etag-2"));
    assert_eq!(op.state, JournalState::Committed);
    assert_eq!(
        op.local_revision.etag.as_deref(),
        Some("etag-2"),
        "journal records the local revision"
    );

    // re-read the entry to confirm it persisted
    let entry_again = db.get_entry(file_id).unwrap().unwrap();
    assert_eq!(entry_again.size, 42);
    assert_eq!(entry_again.revision.etag.as_deref(), Some("etag-2"));
    cleanup(&path);
}

#[test]
fn commit_file_requires_put_op_and_uploading_state() {
    let (mut db, path) = test_db("commit-bad");
    let file_id = put_file(&mut db, "a.txt", ts(1));

    // delete operation: commit_file is wrong op type
    let del_op = db
        .begin_journal(
            file_id,
            JournalOpType::Delete,
            Revision::none(),
            None,
            ts(10),
        )
        .unwrap();
    let err = db
        .commit_file(del_op.id, 42, Revision::none(), ts(20))
        .unwrap_err();
    assert!(
        matches!(err, crate::error::MetadataError::WrongOpType { .. }),
        "got {err:?}"
    );

    // put operation but not yet uploading: wrong state
    let put_op = db
        .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(10))
        .unwrap();
    let err = db
        .commit_file(put_op.id, 42, Revision::none(), ts(20))
        .unwrap_err();
    assert!(
        matches!(err, crate::error::MetadataError::InvalidTransition { .. }),
        "got {err:?}"
    );
    cleanup(&path);
}

#[test]
fn commit_file_rolls_back_on_bad_entry() {
    let (mut db, path) = test_db("rollback");
    let file_id = put_file(&mut db, "a.txt", ts(1));

    let op = db
        .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(10))
        .unwrap();
    let op_id = op.id;
    let _ = db
        .transition_journal(op_id, JournalState::Staged, ts(20))
        .unwrap();
    let _ = db
        .transition_journal(op_id, JournalState::Uploading, ts(30))
        .unwrap();

    // mark the entry delete-pending so commit_file's entry update refuses
    let _ = db.delete(file_id, ts(35)).unwrap();

    let err = db
        .commit_file(op_id, 42, Revision::none(), ts(40))
        .unwrap_err();
    assert!(
        matches!(err, crate::error::MetadataError::Index(_)),
        "got {err:?}"
    );

    // both the journal state and the entry must be unchanged: the whole
    // transaction rolled back.
    let op_again = db.get_journal(op_id).unwrap().unwrap();
    assert_eq!(op_again.state, JournalState::Uploading);
    let entry_again = db.get_entry(file_id).unwrap().unwrap();
    assert_eq!(entry_again.state, EntryState::DeletePending);
    cleanup(&path);
}
