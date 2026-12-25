#![allow(clippy::unwrap_used, clippy::expect_used)]

//! The probes against a real index: the states below are the ones the engine
//! leaves behind after a crash, a conflict and a truncated staging file.

use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use s3drive_cache::{CacheDirReport, CacheError};
use s3drive_config::{Config, MountConfig};
use s3drive_metadata::{
    JournalOpType, JournalState, JournalStore, MetadataDb, NamespaceStore, StagingStore,
};
use s3drive_namespace::{EntryId, Revision};

use super::*;

const NOW: u64 = 1_700_000_000;

fn ts(secs: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
}

fn now() -> SystemTime {
    ts(NOW)
}

/// A scratch directory per test, cleaned up by the caller.
fn scratch(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "s3drive-cli-state-{tag}-{}-{nanos}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn mount() -> MountConfig {
    let document = "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
                    prefix = \"workspace\"\nnamespace = \"native\"\n";
    Config::from_toml_str(document)
        .unwrap()
        .mounts
        .remove("work")
        .unwrap()
}

/// Open the mount's index the way a running engine would have.
fn write_index(layout: &Layout) -> MetadataDb {
    std::fs::create_dir_all(layout.mount_dir("work")).unwrap();
    let mode = crate::engine::namespace_mode("work", &mount()).unwrap();
    MetadataDb::open(&layout.index("work"), mode, ts(1)).unwrap()
}

fn put_file(db: &mut MetadataDb, name: &str) -> EntryId {
    let root = db.root_id();
    db.create_file(root, name, 0, Revision::none(), ts(1))
        .unwrap()
        .id
}

#[test]
fn a_mount_that_never_ran_reports_nothing_rather_than_an_error() {
    let root = scratch("empty");
    let layout = Layout::under(&root);
    let state = collect("work", &mount(), &layout, &root.join("cache"), now());

    assert_eq!(state.mount, "work");
    assert!(!state.index.present, "no index file yet");
    assert_eq!(state.index.entries, None);
    assert_eq!(state.index.problem, None, "absent is not broken");
    assert_eq!(state.journal.open, 0);
    assert_eq!(state.staging.dirty_files, 0);
    assert_eq!(state.conflicts.total, 0);
    assert!(!state.cache.present);
    assert_eq!(state.cache.problem, None);
    assert_eq!(state.recovery.retried, 0);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn open_operations_are_counted_by_state_and_by_age() {
    let root = scratch("journal");
    let layout = Layout::under(&root);
    let mut db = write_index(&layout);
    let file = put_file(&mut db, "a.txt");

    // one that never left pending, one that got as far as staged
    db.begin_journal(
        file,
        JournalOpType::Put,
        Revision::none(),
        None,
        ts(NOW - 7200),
    )
    .unwrap();
    let staged = db
        .begin_journal(
            file,
            JournalOpType::Put,
            Revision::none(),
            None,
            ts(NOW - 600),
        )
        .unwrap();
    db.transition_journal(staged.id, JournalState::Staged, ts(NOW - 300))
        .unwrap();
    drop(db);

    let state = collect("work", &mount(), &layout, &root.join("cache"), now());
    assert!(state.index.present);
    assert_eq!(state.index.entries, Some(2), "root and a.txt");
    assert_eq!(state.journal.open, 2);
    assert_eq!(state.journal.pending, 1);
    assert_eq!(state.journal.staged, 1);
    assert_eq!(state.journal.uploading, 0);
    assert_eq!(state.journal.oldest_age_seconds, Some(7200));
    assert_eq!(state.journal.newest_age_seconds, Some(300));
    assert_eq!(state.recovery.retried, 0, "no pass has touched them yet");
    assert_eq!(state.recovery.retried, 0);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_recovery_retry_stamp_shows_up_as_recovery_activity() {
    let root = scratch("retry");
    let layout = Layout::under(&root);
    let mut db = write_index(&layout);
    let file = put_file(&mut db, "a.txt");
    db.begin_journal(
        file,
        JournalOpType::Put,
        Revision::none(),
        None,
        ts(NOW - 600),
    )
    .unwrap();
    // what a pass does to the rows it could not finish
    db.recover_journal(ts(NOW - 60), ts(NOW - 120)).unwrap();
    drop(db);

    let state = collect("work", &mount(), &layout, &root.join("cache"), now());
    assert_eq!(state.recovery.retried, 1);
    assert_eq!(state.recovery.max_retries, 1);
    assert_eq!(state.recovery.newest_retry_age_seconds, Some(60));
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_dirty_staging_file_is_counted_with_its_bytes_and_its_age() {
    let root = scratch("staging");
    let layout = Layout::under(&root);
    let mut db = write_index(&layout);
    let file = put_file(&mut db, "a.txt");

    let staged = layout.staging("work").join("a.part");
    std::fs::create_dir_all(layout.staging("work")).unwrap();
    std::fs::write(&staged, vec![7_u8; 4096]).unwrap();
    db.register_staging(&staged, Some(file), 4096, ts(NOW - 900))
        .unwrap();
    drop(db);

    let state = collect("work", &mount(), &layout, &root.join("cache"), now());
    assert_eq!(state.staging.dirty_files, 1);
    assert_eq!(state.staging.dirty_bytes, 4096);
    assert_eq!(state.staging.oldest_dirty_age_seconds, Some(900));
    assert_eq!(state.staging.corrupt, 0);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_staging_file_that_lost_bytes_is_reported_the_way_the_engine_refuses_it() {
    let root = scratch("corrupt");
    let layout = Layout::under(&root);
    let mut db = write_index(&layout);
    let file = put_file(&mut db, "a.txt");

    std::fs::create_dir_all(layout.staging("work")).unwrap();
    let short = layout.staging("work").join("short.part");
    std::fs::write(&short, b"1234").unwrap();
    db.register_staging(&short, Some(file), 4096, ts(NOW - 60))
        .unwrap();
    let gone = layout.staging("work").join("gone.part");
    db.register_staging(&gone, Some(file), 512, ts(NOW - 60))
        .unwrap();
    drop(db);

    let state = collect("work", &mount(), &layout, &root.join("cache"), now());
    assert_eq!(state.staging.corrupt, 2, "one short, one gone");
    assert_eq!(state.staging.corrupt_examples.len(), 2);
    assert!(
        state
            .staging
            .corrupt_examples
            .iter()
            .any(|example| example.contains("file 4 bytes")),
        "{:?}",
        state.staging.corrupt_examples
    );
    assert!(
        state
            .staging
            .corrupt_examples
            .iter()
            .any(|example| example.contains("is gone")),
        "{:?}",
        state.staging.corrupt_examples
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_pinned_staging_file_is_counted_apart_from_the_dirty_ones() {
    let root = scratch("pinned");
    let layout = Layout::under(&root);
    let mut db = write_index(&layout);
    let file = put_file(&mut db, "a.txt");

    std::fs::create_dir_all(layout.staging("work")).unwrap();
    let path = layout.staging("work").join("held.part");
    std::fs::write(&path, vec![1_u8; 1024]).unwrap();
    db.register_staging(&path, Some(file), 1024, ts(NOW - 10))
        .unwrap();
    db.mark_staging_clean(&path, ts(NOW - 9)).unwrap();
    db.pin_staging(&path, ts(NOW - 8)).unwrap();
    drop(db);

    let state = collect("work", &mount(), &layout, &root.join("cache"), now());
    assert_eq!(state.staging.dirty_files, 0);
    assert_eq!(state.staging.pinned_files, 1);
    assert_eq!(state.staging.pinned_bytes, 1024);
    assert_eq!(state.staging.corrupt, 0, "a held file is not a lost file");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn only_parked_conflicts_count_as_open() {
    let root = scratch("conflicts");
    let layout = Layout::under(&root);
    let area = layout.conflicts("work");
    std::fs::create_dir_all(&area).unwrap();

    let record = |id: &str, resolution: &str, created: u64| {
        format!(
            r#"{{"id":"{id}","entry":"0192f7a0-0000-7000-8000-000000000001",
            "object_key":"workspace/a.txt",
            "local_revision":{{"etag":"local","version_id":null}},
            "remote_revision":{{"etag":"remote","version_id":null}},
            "preserved":"{area}/x.local","resolution":"{resolution}","created_ms":{created}}}"#,
            area = area.display().to_string().replace('\\', "\\\\")
        )
    };
    std::fs::write(
        area.join("0192f7a0-0000-7000-8000-00000000000a.json"),
        record(
            "0192f7a0-0000-7000-8000-00000000000a",
            "parked",
            (NOW - 3600) * 1000,
        ),
    )
    .unwrap();
    std::fs::write(
        area.join("0192f7a0-0000-7000-8000-00000000000b.json"),
        record(
            "0192f7a0-0000-7000-8000-00000000000b",
            "local_wins",
            (NOW - 60) * 1000,
        ),
    )
    .unwrap();
    // the .local copy beside a record is not a record
    std::fs::write(
        area.join("0192f7a0-0000-7000-8000-00000000000a.local"),
        b"bytes",
    )
    .unwrap();
    std::fs::write(area.join("half-written.json.tmp"), b"{").unwrap();
    std::fs::write(area.join("broken.json"), b"not json").unwrap();

    let state = collect("work", &mount(), &layout, &root.join("cache"), now());
    assert_eq!(state.conflicts.total, 2);
    assert_eq!(state.conflicts.open, 1, "the decided one is not waiting");
    assert_eq!(state.conflicts.oldest_open_age_seconds, Some(3600));
    assert_eq!(state.conflicts.corrupt, 1);
    assert_eq!(state.conflicts.problem, None);
    let _ = std::fs::remove_dir_all(&root);
}

/// The record the engine actually writes is the record this probe reads: the
/// on-disk format cannot drift between `s3drive-fs` and `status`/`doctor`
/// without this test going red.
#[tokio::test]
async fn a_record_written_by_the_engine_reads_as_an_open_conflict() {
    use s3drive_consistency::conflict::{Conflict, ConflictPolicy, ConflictResolver};
    use s3drive_namespace::{EntryId, Revision};

    let root = scratch("engine-conflict");
    let layout = Layout::under(&root);
    let area = layout.conflicts("work");
    std::fs::create_dir_all(&area).unwrap();
    // a copy that really exists: the record is about bytes, not about paths
    let local = root.join("bytes.bin");
    std::fs::write(&local, b"payload").unwrap();
    ConflictResolver::new(&area, ConflictPolicy::Manual)
        .resolve(
            Conflict {
                entry: EntryId::from_uuid(uuid::Uuid::now_v7()),
                local: &local,
                local_revision: &Revision::new(Some("\"a\""), None),
                remote_revision: &Revision::new(Some("\"b\""), None),
                object_key: "workspace/a.txt",
            },
            std::time::SystemTime::now(),
        )
        .await
        .unwrap();

    let state = collect("work", &mount(), &layout, &root.join("cache"), now());
    assert_eq!(state.conflicts.total, 1);
    assert_eq!(
        state.conflicts.open, 1,
        "a parked record is an open conflict"
    );
    assert_eq!(state.conflicts.corrupt, 0, "the engine's format parses");
    assert_eq!(state.conflicts.problem, None);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_block_directory_the_cli_cannot_read_is_degraded_not_an_error() {
    let root = scratch("cache");
    let summary = cache_from(
        &root,
        Err(CacheError::Internal("access is denied".to_owned())),
    );
    assert!(!summary.l2_available);
    assert_eq!(
        summary.problem.as_deref(),
        Some("cache bookkeeping error: access is denied")
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn an_empty_cache_directory_is_present_and_available() {
    let root = scratch("cache-empty");
    let summary = cache_from(&root, Ok(CacheDirReport::default()));
    assert!(!summary.present, "the scan found no root");
    assert_eq!(summary.problem, None);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn ages_read_as_a_person_would_say_them() {
    assert_eq!(human_age(0), "0s");
    assert_eq!(human_age(45), "45s");
    assert_eq!(human_age(60), "1m");
    assert_eq!(human_age(3_600), "1h 0m");
    assert_eq!(human_age(7_500), "2h 5m");
    assert_eq!(human_age(86_400), "1d 0h");
    assert_eq!(human_age(86_400 + 14_400), "1d 4h");
}

#[test]
fn a_clock_that_ran_ahead_reads_as_zero_not_as_a_negative_age() {
    let root = scratch("skew");
    let layout = Layout::under(&root);
    let mut db = write_index(&layout);
    let file = put_file(&mut db, "a.txt");
    db.begin_journal(
        file,
        JournalOpType::Put,
        Revision::none(),
        None,
        ts(NOW + 600),
    )
    .unwrap();
    drop(db);

    let state = collect("work", &mount(), &layout, &root.join("cache"), now());
    assert_eq!(state.journal.oldest_age_seconds, Some(0));
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn the_index_is_opened_without_writing_to_it() {
    let root = scratch("readonly");
    let layout = Layout::under(&root);
    let mut db = write_index(&layout);
    let file = put_file(&mut db, "a.txt");
    db.begin_journal(
        file,
        JournalOpType::Put,
        Revision::none(),
        None,
        ts(NOW - 60),
    )
    .unwrap();
    drop(db);

    let before = std::fs::metadata(layout.index("work")).unwrap();
    let state = collect("work", &mount(), &layout, &root.join("cache"), now());
    let after = std::fs::metadata(layout.index("work")).unwrap();
    assert_eq!(state.journal.open, 1);
    assert_eq!(before.len(), after.len());
    assert_eq!(
        before.modified().unwrap(),
        after.modified().unwrap(),
        "a probe must not touch the index"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// The state file the mount would leave behind if its namespace mode changed
/// after the fact: a real index the reader refuses.
#[test]
fn an_index_that_cannot_be_opened_is_a_problem_not_a_panic() {
    let root = scratch("bad-index");
    let layout = Layout::under(&root);
    std::fs::create_dir_all(layout.mount_dir("work")).unwrap();
    std::fs::write(layout.index("work"), b"this is not a database").unwrap();

    let state = collect("work", &mount(), &layout, &root.join("cache"), now());
    assert!(state.index.present);
    assert!(state.index.problem.is_some(), "{:?}", state.index);
    assert_eq!(state.journal.problem, state.index.problem);
    assert_eq!(state.journal.open, 0);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn the_layout_keeps_index_staging_and_conflicts_apart() {
    let layout = Layout::under(std::env::temp_dir().join("s3drive-cli-state-layout"));
    assert_eq!(layout.index("work").file_name().unwrap(), "index.db");
    assert_eq!(layout.staging("work").file_name().unwrap(), "staging");
    assert_eq!(layout.conflicts("work").file_name().unwrap(), "conflicts");
    assert_ne!(layout.staging("work"), layout.conflicts("work"));
}
