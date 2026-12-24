//! Crash recovery: kill the writer at every stage and check the next pass
//! leaves something consistent behind.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, SystemTime};

use s3drive_consistency::{RecoveryAction, RecoveryManager, RecoveryPolicy, StagedPolicy};
use s3drive_metadata::{JournalOpType, JournalState, JournalStore, StagingStore};
use s3drive_namespace::Revision;
use tokio_util::sync::CancellationToken;

#[cfg(feature = "metrics")]
use metrics_util::debugging::{DebugValue, DebuggingRecorder};

use crate::support::{FakeStore, Fixture, advance, stale};

fn manager(staged: StagedPolicy) -> RecoveryManager {
    RecoveryManager::new(RecoveryPolicy {
        min_age: Duration::from_secs(600),
        staged,
        upload_grace: Duration::from_secs(3600),
    })
}

fn token() -> CancellationToken {
    CancellationToken::new()
}

#[tokio::test]
async fn crash_before_staging_abandons_the_operation() {
    let mut fx = Fixture::new("pending");
    let now = fx.now;
    let entry = fx.file("a.txt");
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            None,
            stale(now),
        )
        .unwrap();

    let report = manager(StagedPolicy::Resume)
        .recover(&mut fx.db, None, now, &token())
        .await
        .unwrap();

    assert_eq!(
        report.actions(),
        &[RecoveryAction::AbandonedPending { op: op.id, entry }]
    );
    assert!(
        fx.db.list_pending_journal().unwrap().is_empty(),
        "a pass leaves nothing for the next pass to resurrect"
    );
}

#[tokio::test]
async fn crash_after_staging_resumes_the_dirty_bytes() {
    let mut fx = Fixture::new("resume");
    let now = fx.now;
    let (entry, path) = fx.staged("a.bin");
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            Some(path.clone()),
            stale(now),
        )
        .unwrap();
    advance(&mut fx.db, op.id, JournalState::Staged, stale(now));

    let report = manager(StagedPolicy::Resume)
        .recover(&mut fx.db, None, now, &token())
        .await
        .unwrap();

    let [
        RecoveryAction::ResumedUpload {
            op: resumed,
            entry: resumed_entry,
            object_key,
            staging_path,
        },
    ] = report.actions()
    else {
        panic!("expected one resume, got {:?}", report.actions());
    };
    assert_eq!(*resumed, op.id);
    assert_eq!(*resumed_entry, entry);
    assert_eq!(object_key, &op.object_key);
    assert_eq!(staging_path, &path);

    assert!(
        fx.exists(&path),
        "the bytes the caller must upload are still there"
    );
    assert!(
        fx.pinned_files().contains(&path),
        "resumed bytes are pinned so eviction cannot eat them mid-retry"
    );
    assert!(
        fx.dirty_files().contains(&path),
        "resumed bytes are still owed to the bucket"
    );
    let still_open = fx.db.get_journal(op.id).unwrap().unwrap();
    assert_eq!(
        still_open.state,
        JournalState::Staged,
        "the operation stays open until the caller uploads it"
    );
}

#[tokio::test]
async fn discard_policy_drops_the_bytes_and_closes_the_operation() {
    let mut fx = Fixture::new("discard");
    let now = fx.now;
    let (entry, path) = fx.staged("a.bin");
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            Some(path.clone()),
            stale(now),
        )
        .unwrap();
    advance(&mut fx.db, op.id, JournalState::Staged, stale(now));

    let report = manager(StagedPolicy::Discard)
        .recover(&mut fx.db, None, now, &token())
        .await
        .unwrap();

    assert_eq!(
        report.actions(),
        &[RecoveryAction::DiscardedStaged {
            op: op.id,
            entry,
            staging_path: Some(path.clone()),
            bytes_removed: true,
        }]
    );
    assert!(!fx.exists(&path), "discarding the write removes the bytes");
    assert!(
        fx.db.get_staging(&path).unwrap().is_none(),
        "no registry row outlives its file"
    );
    assert!(fx.db.list_pending_journal().unwrap().is_empty());

    // and a second pass has nothing to do
    let again = manager(StagedPolicy::Discard)
        .recover(&mut fx.db, None, now + Duration::from_secs(7200), &token())
        .await
        .unwrap();
    assert!(again.is_clean(), "got {:?}", again.actions());
}

#[tokio::test]
async fn interrupted_upload_aborts_its_stale_multipart() {
    let mut fx = Fixture::new("uploading");
    let now = fx.now;
    let (entry, path) = fx.staged("big.bin");
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            Some(path.clone()),
            stale(now),
        )
        .unwrap();
    advance(&mut fx.db, op.id, JournalState::Staged, stale(now));
    advance(&mut fx.db, op.id, JournalState::Uploading, stale(now));

    let store = FakeStore::new();
    store.add_upload(
        &op.object_key,
        "upload-ours",
        Some("2001-02-03T04:05:06.000Z"),
    );
    // a sibling key that shares the prefix: recovery must not touch it
    store.add_upload(
        &format!("{}-sibling", op.object_key),
        "upload-sibling",
        Some("2001-02-03T04:05:06.000Z"),
    );

    let report = manager(StagedPolicy::Resume)
        .recover(&mut fx.db, Some(&store), now, &token())
        .await
        .unwrap();

    assert!(
        report
            .actions()
            .contains(&RecoveryAction::AbortedStaleUpload {
                op: op.id,
                object_key: op.object_key.clone(),
                upload_id: "upload-ours".to_owned(),
            }),
        "got {:?}",
        report.actions()
    );
    assert_eq!(
        store.aborted(),
        vec![(op.object_key.clone(), "upload-ours".to_owned())],
        "only the exact key's upload is aborted"
    );
    assert!(
        report
            .actions()
            .iter()
            .any(|a| matches!(a, RecoveryAction::ResumedUpload { .. })),
        "the local bytes are still handed back for another try"
    );
    assert!(fx.exists(&path));
}

#[tokio::test]
async fn young_multipart_is_left_for_a_later_pass() {
    let mut fx = Fixture::new("young");
    let now = fx.now;
    let (entry, path) = fx.staged("big.bin");
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            Some(path),
            stale(now),
        )
        .unwrap();
    advance(&mut fx.db, op.id, JournalState::Staged, stale(now));
    advance(&mut fx.db, op.id, JournalState::Uploading, stale(now));

    let store = FakeStore::new();
    // a grace longer than any age makes every dated upload "fresh"
    let forever = RecoveryPolicy {
        min_age: Duration::from_secs(600),
        staged: StagedPolicy::Resume,
        upload_grace: Duration::from_secs(u32::MAX.into()),
    };
    store.add_upload(&op.object_key, "upload-young", Some("2001-02-03T04:05:06Z"));

    let report = RecoveryManager::new(forever)
        .recover(&mut fx.db, Some(&store), now, &token())
        .await
        .unwrap();

    assert!(
        report
            .actions()
            .iter()
            .any(|a| matches!(a, RecoveryAction::RetainedFreshUpload { .. }))
    );
    assert!(store.aborted().is_empty(), "nothing young gets aborted");
}

#[tokio::test]
async fn undated_multipart_is_never_aborted() {
    let mut fx = Fixture::new("undated");
    let now = fx.now;
    let (entry, path) = fx.staged("big.bin");
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            Some(path),
            stale(now),
        )
        .unwrap();
    advance(&mut fx.db, op.id, JournalState::Staged, stale(now));
    advance(&mut fx.db, op.id, JournalState::Uploading, stale(now));

    let store = FakeStore::new();
    store.add_upload(&op.object_key, "upload-undated", None);

    let report = manager(StagedPolicy::Resume)
        .recover(&mut fx.db, Some(&store), now, &token())
        .await
        .unwrap();

    assert!(
        report
            .actions()
            .iter()
            .any(|a| matches!(a, RecoveryAction::RetainedUndatedUpload { .. }))
    );
    assert!(
        store.aborted().is_empty(),
        "an upload we cannot date is not an upload we get to abort"
    );
}

#[tokio::test]
async fn abort_that_finds_nothing_counts_as_done() {
    let mut fx = Fixture::new("nosuch");
    let now = fx.now;
    let (entry, path) = fx.staged("big.bin");
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            Some(path),
            stale(now),
        )
        .unwrap();
    advance(&mut fx.db, op.id, JournalState::Staged, stale(now));
    advance(&mut fx.db, op.id, JournalState::Uploading, stale(now));

    let store = FakeStore::new();
    store.add_upload(&op.object_key, "upload-gone", Some("2001-02-03T04:05:06Z"));
    store.abort_finds_nothing();

    let report = manager(StagedPolicy::Resume)
        .recover(&mut fx.db, Some(&store), now, &token())
        .await
        .unwrap();

    assert!(
        report
            .actions()
            .iter()
            .any(|a| matches!(a, RecoveryAction::AbortedStaleUpload { .. })),
        "already gone is as good as aborted, got {:?}",
        report.actions()
    );
}

#[tokio::test]
async fn committed_but_uncleaned_releases_staging_and_closes() {
    let mut fx = Fixture::new("committed");
    let now = fx.now;
    let (entry, path) = fx.staged("done.bin");
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            Some(path.clone()),
            stale(now),
        )
        .unwrap();
    advance(&mut fx.db, op.id, JournalState::Staged, stale(now));
    advance(&mut fx.db, op.id, JournalState::Uploading, stale(now));
    let revision = Revision::new(Some("etag-1"), None);
    fx.db.commit_file(op.id, 7, revision, stale(now)).unwrap();

    let report = manager(StagedPolicy::Resume)
        .recover(&mut fx.db, None, now, &token())
        .await
        .unwrap();

    assert_eq!(
        report.actions(),
        &[RecoveryAction::CleanedCommitted {
            op: op.id,
            entry,
            staging_path: Some(path.clone()),
            bytes_removed: true,
        }]
    );
    assert!(
        !fx.exists(&path),
        "the bucket has the bytes, the copy is cache"
    );
    assert!(fx.db.get_staging(&path).unwrap().is_none());
    assert!(
        fx.db.list_pending_journal().unwrap().is_empty(),
        "the operation is cleaned, not just touched"
    );
}

#[tokio::test]
async fn fresh_operations_are_not_touched() {
    let mut fx = Fixture::new("fresh");
    let now = fx.now;
    let (entry, path) = fx.staged("a.bin");
    let _op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            Some(path.clone()),
            now,
        )
        .unwrap();

    let report = manager(StagedPolicy::Discard)
        .recover(&mut fx.db, None, now, &token())
        .await
        .unwrap();
    assert!(
        report.is_clean(),
        "a live writer's operation is not ours to yank: {:?}",
        report.actions()
    );
    assert!(fx.exists(&path));

    // once it is old enough the same pass picks it up
    let later = manager(StagedPolicy::Discard)
        .recover(&mut fx.db, None, now + Duration::from_secs(7200), &token())
        .await
        .unwrap();
    assert_eq!(later.len(), 1, "got {:?}", later.actions());
}

#[tokio::test]
async fn registry_row_without_bytes_is_dropped() {
    let mut fx = Fixture::new("gone");
    let now = fx.now;
    let (entry, path) = fx.staged("a.bin");
    std::fs::remove_file(&path).unwrap();
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            Some(path.clone()),
            stale(now),
        )
        .unwrap();
    advance(&mut fx.db, op.id, JournalState::Staged, stale(now));

    let report = manager(StagedPolicy::Resume)
        .recover(&mut fx.db, None, now, &token())
        .await
        .unwrap();

    assert_eq!(
        report.actions(),
        &[RecoveryAction::DiscardedStaged {
            op: op.id,
            entry,
            staging_path: Some(path.clone()),
            bytes_removed: false,
        }]
    );
    assert!(fx.db.get_staging(&path).unwrap().is_none());
    assert!(fx.db.list_pending_journal().unwrap().is_empty());
}

#[tokio::test]
async fn unregistered_bytes_are_resumed_not_thrown_away() {
    let mut fx = Fixture::new("unregistered");
    let now = fx.now;
    let entry = fx.file("a.bin");
    let path = fx.bytes("a.bin");
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            Some(path.clone()),
            stale(now),
        )
        .unwrap();
    advance(&mut fx.db, op.id, JournalState::Staged, stale(now));

    let report = manager(StagedPolicy::Resume)
        .recover(&mut fx.db, None, now, &token())
        .await
        .unwrap();

    assert!(matches!(
        report.actions(),
        [RecoveryAction::ResumedUpload { .. }]
    ));
    assert!(fx.exists(&path), "unprovable bytes are treated as owed");
}

#[tokio::test]
async fn a_pass_loses_no_dirty_bytes() {
    let mut fx = Fixture::new("dirty-invariant");
    let now = fx.now;
    let mut ops = Vec::new();
    for name in ["a.bin", "b.bin", "c.bin"] {
        let (entry, path) = fx.staged(name);
        let op = fx
            .db
            .begin_journal(
                entry,
                JournalOpType::Put,
                Revision::none(),
                Some(path),
                stale(now),
            )
            .unwrap();
        op_steps(&mut fx, op.id, state_for(name), now);
        ops.push(op.id);
    }
    let dirty_before = {
        let mut dirty = fx.dirty_files();
        dirty.sort();
        dirty
    };
    assert_eq!(dirty_before.len(), 3);

    manager(StagedPolicy::Resume)
        .recover(&mut fx.db, None, now, &token())
        .await
        .unwrap();

    let mut dirty_after = fx.dirty_files();
    dirty_after.sort();
    assert_eq!(
        dirty_after, dirty_before,
        "resume policy never drops bytes that are still owed"
    );
    for path in &dirty_after {
        assert!(fx.exists(path), "{path:?} survived on disk");
    }
}

fn state_for(name: &str) -> JournalState {
    match name {
        "a.bin" => JournalState::Staged,
        "b.bin" => JournalState::Uploading,
        _ => JournalState::Pending,
    }
}

fn op_steps(fx: &mut Fixture, id: uuid::Uuid, state: JournalState, now: SystemTime) {
    if state == JournalState::Pending {
        return;
    }
    advance(&mut fx.db, id, JournalState::Staged, stale(now));
    if state == JournalState::Uploading {
        advance(&mut fx.db, id, JournalState::Uploading, stale(now));
    }
}

#[tokio::test]
async fn cancellation_stops_the_pass_before_it_starts() {
    let mut fx = Fixture::new("cancel");
    let now = fx.now;
    let (entry, path) = fx.staged("a.bin");
    let _op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            Some(path.clone()),
            stale(now),
        )
        .unwrap();
    let cancel = token();
    cancel.cancel();

    let err = manager(StagedPolicy::Discard)
        .recover(&mut fx.db, None, now, &cancel)
        .await
        .unwrap_err();
    assert!(
        matches!(err, s3drive_consistency::ConsistencyError::Cancelled),
        "got {err:?}"
    );
    assert!(fx.exists(&path), "a cancelled pass changed nothing");
    assert!(
        fx.db.get_staging(&path).unwrap().is_some_and(|f| f.dirty),
        "and certainly did not clean anything"
    );
}

#[tokio::test]
async fn pass_without_a_store_still_settles_local_state() {
    let mut fx = Fixture::new("offline");
    let now = fx.now;
    let (entry, path) = fx.staged("big.bin");
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            Some(path.clone()),
            stale(now),
        )
        .unwrap();
    advance(&mut fx.db, op.id, JournalState::Staged, stale(now));
    advance(&mut fx.db, op.id, JournalState::Uploading, stale(now));

    let report = manager(StagedPolicy::Resume)
        .recover(&mut fx.db, None, now, &token())
        .await
        .unwrap();

    assert_eq!(
        report.len(),
        1,
        "offline: local half only, got {:?}",
        report.actions()
    );
    assert!(fx.exists(&path));
}

/// `Discard` is a "lose the edit" policy, and it is only sound where the edit
/// never left the machine. an `uploading` operation may already sit in the
/// bucket (the complete landed, the response did not), and dropping the local
/// copy then hides a landed write from the index forever.
#[tokio::test]
async fn discard_never_settles_an_uploading_operation() {
    let mut fx = Fixture::new("discard-uploading");
    let now = fx.now;
    let (entry, path) = fx.staged("big.bin");
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::new(Some("base"), None),
            Some(path.clone()),
            stale(now),
        )
        .unwrap();
    advance(&mut fx.db, op.id, JournalState::Staged, stale(now));
    advance(&mut fx.db, op.id, JournalState::Uploading, stale(now));
    // the bucket already serves these bytes: this is the crash window where
    // the operation's outcome is unknown, not "abandoned"
    let store = FakeStore::new();
    store.land(&op.object_key, "landed");

    let err = manager(StagedPolicy::Discard)
        .recover(&mut fx.db, Some(&store), now, &token())
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            s3drive_consistency::ConsistencyError::DiscardForbidden { id, .. } if id == op.id
        ),
        "got {err:?}"
    );

    // nothing was thrown away and nothing was closed: a passing Resume sweep
    // still has this operation to work with
    assert!(fx.exists(&path), "the local bytes are still there");
    assert!(
        fx.db.get_staging(&path).unwrap().is_some_and(|f| f.dirty),
        "the registry still says the bytes are owed"
    );
    let still = fx.db.get_journal(op.id).unwrap().unwrap();
    assert_eq!(still.state, JournalState::Uploading);

    let resumed = manager(StagedPolicy::Resume)
        .recover(
            &mut fx.db,
            Some(&store),
            now + Duration::from_secs(7200),
            &token(),
        )
        .await
        .unwrap();
    assert!(matches!(
        resumed.actions(),
        [RecoveryAction::ResumedUpload { .. }]
    ));
}

/// The other side of the same check: an object that still sits at the base
/// revision did not take our upload, so the policy that gives up on the edit
/// is honest here.
#[tokio::test]
async fn discard_settles_an_upload_that_never_moved_the_object() {
    let mut fx = Fixture::new("discard-unmoved");
    let now = fx.now;
    let (entry, path) = fx.staged("big.bin");
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::new(Some("base"), None),
            Some(path.clone()),
            stale(now),
        )
        .unwrap();
    advance(&mut fx.db, op.id, JournalState::Staged, stale(now));
    advance(&mut fx.db, op.id, JournalState::Uploading, stale(now));
    let store = FakeStore::new();
    store.land(&op.object_key, "base");

    let report = manager(StagedPolicy::Discard)
        .recover(&mut fx.db, Some(&store), now, &token())
        .await
        .unwrap();

    assert_eq!(
        report.actions(),
        &[RecoveryAction::DiscardedStaged {
            op: op.id,
            entry,
            staging_path: Some(path.clone()),
            bytes_removed: true,
        }]
    );
    assert!(!fx.exists(&path));
    assert!(fx.db.list_pending_journal().unwrap().is_empty());
}

/// A pass reports what it settled and what it deliberately left, once, through
/// the process metric surface. Local recorder, so a test running next door is
/// not counted.
#[cfg(feature = "metrics")]
#[tokio::test]
async fn a_pass_reports_its_outcomes() {
    let mut fx = Fixture::new("metric-outcomes");
    let now = fx.now;
    let (entry, path) = fx.staged("report.bin");
    let op = fx
        .db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::new(Some("base"), None),
            Some(path.clone()),
            stale(now),
        )
        .unwrap();
    advance(&mut fx.db, op.id, JournalState::Staged, stale(now));
    advance(&mut fx.db, op.id, JournalState::Uploading, stale(now));
    // the upload is inside its grace, so the pass must leave it alone
    let store = FakeStore::new();
    store.add_upload(&op.object_key, "upload-young", Some("2001-02-03T04:05:06Z"));
    // a grace longer than any age makes every dated upload "fresh"
    let forever = RecoveryManager::new(RecoveryPolicy {
        min_age: Duration::from_secs(600),
        staged: StagedPolicy::Resume,
        upload_grace: Duration::from_secs(u32::MAX.into()),
    });

    let recorder: &'static DebuggingRecorder = Box::leak(Box::new(DebuggingRecorder::new()));
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(recorder);

    let report = forever
        .recover(&mut fx.db, Some(&store), now, &token())
        .await
        .unwrap();
    assert_eq!(report.actions().len(), 2, "{:?}", report.actions());
    assert!(
        report
            .actions()
            .iter()
            .any(|action| matches!(action, RecoveryAction::ResumedUpload { .. }))
    );
    assert!(
        report
            .actions()
            .iter()
            .any(|action| matches!(action, RecoveryAction::RetainedFreshUpload { .. }))
    );

    let counters: Vec<(String, u64)> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(key, _, _, value)| {
            let count = match value {
                DebugValue::Counter(count) => count,
                other => panic!("expected counters only, got {other:?}"),
            };
            let labels = key
                .key()
                .labels()
                .map(|label| format!("{}={}", label.key(), label.value()))
                .collect::<Vec<_>>()
                .join(",");
            (labels, count)
        })
        .collect();

    let series = |labels: &str| {
        counters
            .iter()
            .filter(|(series, _)| series == labels)
            .map(|(_, value)| *value)
            .sum::<u64>()
    };
    assert_eq!(series("outcome=recovered"), 1, "{counters:?}");
    assert_eq!(series("outcome=skipped"), 1, "{counters:?}");
    assert_eq!(series("outcome=failed"), 0, "{counters:?}");
    assert!(
        counters.iter().all(|(labels, _)| !labels.is_empty()),
        "every sample here carries an outcome: {counters:?}"
    );
}
