#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;
use std::time::SystemTime;

use crate::db::MetadataDb;
use crate::namespace_store::NamespaceStore;
use s3drive_namespace::{EntryId, EntryState, NamespaceMode, Revision};

use super::{JournalOpType, JournalState, JournalStore, PartRecord};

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

fn part(number: u32, size: u64) -> PartRecord {
    PartRecord {
        part_number: number,
        etag: format!("\"p{number}\""),
        size,
        checksum: Some(format!("c{number}")),
    }
}

/// The whole point of the multipart columns: a part that landed before a crash
/// is still known after it, so the next attempt sends only what is missing.
#[test]
fn multipart_progress_survives_a_reopen() {
    let (mut db, path) = test_db("multipart");
    let file_id = put_file(&mut db, "big.bin", ts(1));
    let op = db
        .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(10))
        .unwrap();
    assert!(
        !op.multipart.is_resumable(),
        "a fresh operation points at no upload"
    );

    let op = db
        .set_journal_multipart(op.id, "upload-7", 12, 5, ts(20))
        .unwrap();
    assert_eq!(op.multipart.upload_id.as_deref(), Some("upload-7"));
    assert_eq!(op.multipart.object_size, Some(12));
    assert_eq!(op.multipart.part_size, Some(5));
    assert!(op.multipart.parts.is_empty(), "a new upload has no parts");

    db.record_journal_part(op.id, &part(1, 5), ts(21)).unwrap();
    let op = db.record_journal_part(op.id, &part(2, 5), ts(22)).unwrap();
    assert_eq!(op.multipart.parts.len(), 2);
    drop(db);

    // reopen the file: the records came from sqlite, not from memory
    let mut db = MetadataDb::open(
        &path,
        NamespaceMode::Managed(Default::default()),
        ts(1_000_000_000),
    )
    .unwrap();
    let remembered = db.get_journal(op.id).unwrap().unwrap().multipart;
    assert_eq!(remembered.upload_id.as_deref(), Some("upload-7"));
    assert!(remembered.matches_layout(12, 5));
    assert_eq!(remembered.part(1), Some(&part(1, 5)));
    assert_eq!(remembered.part(2), Some(&part(2, 5)));

    // a new upload id starts from an empty part list
    let reset = db
        .set_journal_multipart(op.id, "upload-9", 12, 5, ts(30))
        .unwrap();
    assert_eq!(reset.multipart.upload_id.as_deref(), Some("upload-9"));
    assert!(
        reset.multipart.parts.is_empty(),
        "parts of a dead upload are not evidence about a new one"
    );

    // and forgetting it leaves nothing resumable behind
    let cleared = db.clear_journal_multipart(op.id, ts(31)).unwrap();
    assert!(!cleared.multipart.is_resumable());
    assert_eq!(cleared.multipart.object_size, None);
    assert!(cleared.multipart.parts.is_empty());
    cleanup(&path);
}

/// Re-recording a part number is how a part re-sent after an etag mismatch is
/// noted: the same number, the new etag, one record.
#[test]
fn recording_a_part_twice_keeps_one_record() {
    let (mut db, path) = test_db("multipart-repeat");
    let file_id = put_file(&mut db, "big.bin", ts(1));
    let op = db
        .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(10))
        .unwrap();
    let op = db
        .set_journal_multipart(op.id, "u1", 12, 5, ts(11))
        .unwrap();

    db.record_journal_part(op.id, &part(1, 5), ts(12)).unwrap();
    let replaced = PartRecord {
        part_number: 1,
        etag: "\"again\"".to_owned(),
        size: 5,
        checksum: None,
    };
    let op = db.record_journal_part(op.id, &replaced, ts(13)).unwrap();
    assert_eq!(op.multipart.parts, vec![replaced]);
    cleanup(&path);
}

/// A part list that cannot be read is a corrupt row, and reading the operation
/// says so instead of pretending the upload has no parts.
#[test]
fn a_garbage_part_list_is_a_corrupt_row() {
    let (mut db, path) = test_db("multipart-garbage");
    let file_id = put_file(&mut db, "big.bin", ts(1));
    let op = db
        .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(10))
        .unwrap();
    db.conn_mut()
        .execute(
            "UPDATE journal_operations SET parts_done = 'not json' WHERE id = ?1",
            rusqlite::params![op.id.to_string()],
        )
        .unwrap();
    let error = db.get_journal(op.id).unwrap_err();
    assert!(
        matches!(error, crate::error::MetadataError::CorruptRow { .. }),
        "got {error:?}"
    );
    cleanup(&path);
}
