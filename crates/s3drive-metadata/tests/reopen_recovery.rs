//! reopen persistence + crash-recovery shape: entries, an in-flight
//! journal operation and a pinned/dirty staging file all survive a
//! close/reopen, and recovery after the reopen bumps the retry count
//! and hands the operation back.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use s3drive_core::ByteRange;
use s3drive_metadata::{
    JournalOpType, JournalState, JournalStore, MetadataDb, NamespaceStore, StagingStore,
};
use s3drive_namespace::{NamespaceMode, Revision};

fn ts(secs: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(secs)
}

fn temp_db(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "s3drive-metadata-test-reopen-{tag}-{}-{}-{nanos}.db",
        std::process::id(),
        COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ))
}

fn cleanup(path: &Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

fn mode() -> NamespaceMode {
    NamespaceMode::Managed(Default::default())
}

#[test]
fn journal_and_staging_survive_reopen_then_recover() {
    let path = temp_db("crash");
    let staging = Path::new("/staging/inflight.tmp");
    let (file_id, op_id) = {
        let mut db = MetadataDb::open(&path, mode(), ts(1_000_000_000)).unwrap();
        let root = db.root_id();
        let rec = db
            .create_file(root, "hello.txt", 7, Revision::none(), ts(10))
            .unwrap();

        // staging byte ranges must round-trip through the registry: the
        // resumed upload reads them back after a crash to know what
        // still owes the remote copy.
        db.register_staging(staging, Some(rec.id), 7, ts(11))
            .unwrap();
        let ranges = vec![ByteRange::new(0, 2).unwrap(), ByteRange::open_ended(5)];
        let dirty = db
            .mark_staging_dirty(staging, ranges.clone(), ts(12))
            .unwrap();
        assert_eq!(dirty.dirty_ranges, ranges);
        db.pin_staging(staging, ts(13)).unwrap();

        // journal op in flight: pending -> staged -> uploading, then
        // the process "crashes" (drop without cleaned).
        let op = db
            .begin_journal(
                rec.id,
                JournalOpType::Put,
                Revision::none(),
                Some(staging.to_path_buf()),
                ts(100),
            )
            .unwrap();
        db.transition_journal(op.id, JournalState::Staged, ts(110))
            .unwrap();
        db.transition_journal(op.id, JournalState::Uploading, ts(120))
            .unwrap();
        (rec.id, op.id)
        // db dropped here, uncleaned journal and all
    };

    // reopen the same file the way a restarted daemon would
    let mut db = MetadataDb::open(&path, mode(), ts(2_000_000_000)).unwrap();
    let entry = db.get_entry(file_id).unwrap().unwrap();
    assert_eq!(entry.name, "hello.txt");
    assert_eq!(entry.size, 7);

    let pending = db.list_pending_journal().unwrap();
    assert_eq!(
        pending.len(),
        1,
        "the crashed op is still on the to-do list"
    );
    assert_eq!(pending[0].id, op_id);
    assert_eq!(pending[0].state, JournalState::Uploading);
    assert_eq!(pending[0].retry_count, 0, "not recovered yet");
    assert_eq!(
        pending[0].staging_path.as_deref(),
        Some(staging),
        "recovery knows which local file to resume from"
    );

    let staged = db.get_staging(staging).unwrap().unwrap();
    assert!(
        staged.dirty && staged.pinned,
        "staging protection survives reopen"
    );
    assert!(
        !staged.can_evict(),
        "crash-recovery file must not be evictable"
    );
    assert_eq!(staged.dirty_ranges[0], ByteRange::new(0, 2).unwrap());

    // recovery sweep: the op has been untouched since ts(120), so it is
    // stale at ts(2000) and gets bumped exactly once.
    let recovered = db.recover_journal(ts(2000), ts(500)).unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].id, op_id);
    assert_eq!(recovered[0].retry_count, 1);
    let again = db.get_journal(op_id).unwrap().unwrap();
    assert_eq!(again.retry_count, 1, "bump persisted, not just returned");

    cleanup(&path);
}

#[test]
fn cleaned_operations_stay_cleaned_across_reopen() {
    let path = temp_db("cleaned");
    let op_id = {
        let mut db = MetadataDb::open(&path, mode(), ts(1_000_000_000)).unwrap();
        let root = db.root_id();
        let rec = db
            .create_file(root, "done.txt", 1, Revision::none(), ts(10))
            .unwrap();
        let op = db
            .begin_journal(rec.id, JournalOpType::Put, Revision::none(), None, ts(20))
            .unwrap();
        let op_id = op.id;
        db.transition_journal(op_id, JournalState::Staged, ts(21))
            .unwrap();
        db.transition_journal(op_id, JournalState::Uploading, ts(22))
            .unwrap();
        let _ = db
            .commit_file(op_id, 42, Revision::new(Some("e1"), None), ts(23))
            .unwrap();
        db.transition_journal(op_id, JournalState::Cleaned, ts(24))
            .unwrap();
        op_id
    };

    let mut db = MetadataDb::open(&path, mode(), ts(2_000_000_000)).unwrap();
    assert!(
        db.list_pending_journal().unwrap().is_empty(),
        "cleaned ops are not recovery work"
    );
    let op = db.get_journal(op_id).unwrap().unwrap();
    assert_eq!(op.state, JournalState::Cleaned);
    assert_eq!(op.retry_count, 0, "recovery never touched it");
    let recovered = db.recover_journal(ts(3000), ts(1)).unwrap();
    assert!(
        recovered.is_empty(),
        "even a maximally stale sweep ignores cleaned ops"
    );

    cleanup(&path);
}
