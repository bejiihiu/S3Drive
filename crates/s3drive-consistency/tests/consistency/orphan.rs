//! Orphan collection: report first, delete only what nobody owns.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use s3drive_consistency::{Orphan, OrphanCollector};
use s3drive_metadata::{JournalOpType, JournalStore, StagingStore};
use s3drive_namespace::Revision;
use tokio_util::sync::CancellationToken;

#[cfg(feature = "metrics")]
use metrics_util::debugging::{DebugValue, DebuggingRecorder};

use crate::support::{FakeStore, Fixture, stale};

fn token() -> CancellationToken {
    CancellationToken::new()
}

/// A clock a couple of minutes after the fixture was made, so files written
/// during the test are already older than a zero grace but still younger
/// than the default one.
fn later(fx: &Fixture) -> SystemTime {
    fx.now + Duration::from_secs(120)
}

/// The staging root, created: a directory of its own, because the collector
/// sweeps everything under it.
fn staging(fx: &Fixture) -> PathBuf {
    let dir = fx.dir.join("staging");
    std::fs::create_dir_all(&dir).expect("create staging root");
    dir
}

/// Bytes in the staging root with no registry row.
fn loose(fx: &Fixture, name: &str) -> PathBuf {
    let path = staging(fx).join(name);
    std::fs::write(&path, b"payload").expect("write staging bytes");
    path
}

/// Ages at zero: every file and upload in the fixture is "old enough".
fn immediate(fx: &Fixture) -> OrphanCollector {
    OrphanCollector::new(staging(fx)).with_min_ages(Duration::ZERO, Duration::ZERO)
}

#[tokio::test]
async fn scan_reports_unregistered_bytes_and_touches_nothing() {
    let fx = Fixture::new("orphan-scan");
    let path = loose(&fx, "loose.tmp");

    let report = immediate(&fx)
        .scan(&fx.db, None, later(&fx), &token())
        .await
        .unwrap();

    assert_eq!(
        report.orphans(),
        &[Orphan::StagedBytes {
            path: path.clone(),
            size: 7
        }]
    );
    assert!(report.removed().is_empty(), "a scan is a dry run");
    assert!(fx.exists(&path), "and it deletes nothing");
}

#[tokio::test]
async fn collect_removes_the_bytes_it_reported() {
    let mut fx = Fixture::new("orphan-collect");
    let now = later(&fx);
    let path = loose(&fx, "loose.tmp");
    let collector = immediate(&fx);

    let report = collector
        .collect(&mut fx.db, None, now, &token())
        .await
        .unwrap();

    assert_eq!(report.removed().len(), 1, "got {report:?}");
    assert!(!fx.exists(&path), "collect removes what it reported");

    let again = collector
        .collect(&mut fx.db, None, now, &token())
        .await
        .unwrap();
    assert!(
        again.is_clean(),
        "a second sweep has nothing left: {again:?}"
    );
}

/// The sweep reports what it removed, not what it found: a dry run stays out of
/// the counter.
#[cfg(feature = "metrics")]
#[tokio::test]
async fn a_sweep_reports_what_it_removed() {
    let mut fx = Fixture::new("orphan-metric");
    let now = later(&fx);
    loose(&fx, "one.tmp");
    loose(&fx, "two.tmp");
    let collector = immediate(&fx);

    let recorder: &'static DebuggingRecorder = Box::leak(Box::new(DebuggingRecorder::new()));
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(recorder);

    let scanned = collector.scan(&fx.db, None, now, &token()).await.unwrap();
    assert_eq!(scanned.orphans().len(), 2);
    let report = collector
        .collect(&mut fx.db, None, now, &token())
        .await
        .unwrap();
    assert_eq!(report.removed().len(), 2);

    let removed: u64 = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| key.key().name() == "s3drive_consistency_orphans_removed_total")
        .map(|(_, _, _, value)| match value {
            DebugValue::Counter(count) => count,
            other => panic!("expected a counter, got {other:?}"),
        })
        .sum();
    assert_eq!(removed, 2, "only the collected ones count, not the scan");
}

#[tokio::test]
async fn a_clean_unpinned_row_is_swept_with_its_file() {
    let mut fx = Fixture::new("orphan-clean");
    let now = later(&fx);
    let entry = fx.file("done.txt");
    let path = loose(&fx, "done.tmp");
    fx.db.register_staging(&path, Some(entry), 7, now).unwrap();
    fx.db.mark_staging_clean(&path, now).unwrap();

    let report = immediate(&fx)
        .collect(&mut fx.db, None, now, &token())
        .await
        .unwrap();

    assert_eq!(report.removed().len(), 1, "got {report:?}");
    assert!(!fx.exists(&path));
    assert!(
        fx.db.get_staging(&path).unwrap().is_none(),
        "no registry row outlives its file"
    );
}

#[tokio::test]
async fn dirty_and_pinned_files_survive_a_sweep() {
    let mut fx = Fixture::new("orphan-protected");
    let now = later(&fx);

    // dirty: bytes still owe the bucket
    let entry = fx.file("dirty.txt");
    let dirty = loose(&fx, "dirty.tmp");
    fx.db.register_staging(&dirty, Some(entry), 7, now).unwrap();

    // clean but pinned: an upload or recovery is using it
    let entry = fx.file("pinned.txt");
    let pinned = loose(&fx, "pinned.tmp");
    fx.db
        .register_staging(&pinned, Some(entry), 7, now)
        .unwrap();
    fx.db.mark_staging_clean(&pinned, now).unwrap();
    fx.db.pin_staging(&pinned, now).unwrap();

    // clean and unpinned: the only thing the sweep may take
    let entry = fx.file("cold.txt");
    let cold = loose(&fx, "cold.tmp");
    fx.db.register_staging(&cold, Some(entry), 7, now).unwrap();
    fx.db.mark_staging_clean(&cold, now).unwrap();

    let report = immediate(&fx)
        .collect(&mut fx.db, None, now, &token())
        .await
        .unwrap();

    assert_eq!(
        report.removed(),
        &[Orphan::StagedBytes {
            path: cold.clone(),
            size: 7
        }],
        "only the cold file goes: {report:?}"
    );
    assert!(fx.exists(&dirty), "dirty bytes are never collected");
    assert!(fx.exists(&pinned), "pinned bytes are never collected");
    assert!(fx.db.get_staging(&dirty).unwrap().is_some());
    assert!(fx.db.get_staging(&pinned).unwrap().is_some());
}

#[tokio::test]
async fn bytes_an_open_operation_owns_survive() {
    let mut fx = Fixture::new("orphan-owned");
    let now = later(&fx);
    let entry = fx.file("pending.tmp");
    let path = loose(&fx, "pending.tmp");
    // unregistered, but a live journal op points at these bytes
    fx.db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            Some(path.clone()),
            stale(now),
        )
        .unwrap();

    let report = immediate(&fx)
        .collect(&mut fx.db, None, now, &token())
        .await
        .unwrap();

    assert!(report.is_clean(), "owned bytes are not orphans: {report:?}");
    assert!(fx.exists(&path));
}

#[tokio::test]
async fn fresh_bytes_are_left_alone() {
    let mut fx = Fixture::new("orphan-fresh");
    let now = later(&fx);
    let path = loose(&fx, "just-written.tmp");
    // the default grace is an hour and this file was written a moment ago
    let collector = OrphanCollector::new(staging(&fx));

    let report = collector
        .collect(&mut fx.db, None, now, &token())
        .await
        .unwrap();

    assert!(
        report.is_clean(),
        "a write that has not registered itself yet is not garbage: {report:?}"
    );
    assert!(fx.exists(&path));
}

#[tokio::test]
async fn stale_uploads_are_reported_then_aborted() {
    let mut fx = Fixture::new("orphan-uploads");
    let now = later(&fx);
    let store = FakeStore::new();
    store.add_upload("abandoned.bin", "upload-old", Some("2001-02-03T04:05:06Z"));
    store.add_upload("undated.bin", "upload-undated", None);

    let collector =
        OrphanCollector::new(staging(&fx)).with_min_ages(Duration::ZERO, Duration::ZERO);

    let scan = collector
        .scan(&fx.db, Some(&store), now, &token())
        .await
        .unwrap();
    assert_eq!(
        scan.orphans(),
        &[Orphan::MultipartUpload {
            key: "abandoned.bin".to_owned(),
            upload_id: "upload-old".to_owned(),
        }],
        "an undated upload is not an orphan: {scan:?}"
    );
    assert!(store.aborted().is_empty(), "a scan aborts nothing");

    let done = collector
        .collect(&mut fx.db, Some(&store), now, &token())
        .await
        .unwrap();
    assert_eq!(done.removed().len(), 1);
    assert_eq!(
        store.aborted(),
        vec![("abandoned.bin".to_owned(), "upload-old".to_owned())],
        "only the stale, unowned upload is aborted"
    );
}

#[tokio::test]
async fn young_uploads_are_left_for_a_later_sweep() {
    let mut fx = Fixture::new("orphan-uploads-young");
    let now = later(&fx);
    let store = FakeStore::new();
    // a grace longer than any possible age makes every dated upload young
    store.add_upload("busy.bin", "upload-young", Some("2001-02-03T04:05:06Z"));
    let collector = OrphanCollector::new(staging(&fx))
        .with_min_ages(Duration::ZERO, Duration::from_secs(u32::MAX.into()));

    let report = collector
        .collect(&mut fx.db, Some(&store), now, &token())
        .await
        .unwrap();

    assert!(report.is_clean(), "got {report:?}");
    assert!(
        store.aborted().is_empty(),
        "an upload inside its grace may be a slow live write"
    );
}

#[tokio::test]
async fn an_upload_an_open_operation_owns_is_not_aborted() {
    let mut fx = Fixture::new("orphan-upload-owned");
    let now = later(&fx);
    let entry = fx.file("live.bin");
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
    let store = FakeStore::new();
    store.add_upload(&op.object_key, "upload-live", Some("2001-02-03T04:05:06Z"));

    let report = immediate(&fx)
        .collect(&mut fx.db, Some(&store), now, &token())
        .await
        .unwrap();

    assert!(report.is_clean(), "got {report:?}");
    assert!(
        store.aborted().is_empty(),
        "an interrupted put's own upload belongs to recovery, not here"
    );
}

#[tokio::test]
async fn a_missing_staging_root_is_not_an_error() {
    let mut fx = Fixture::new("orphan-noroot");
    let now = later(&fx);
    let collector = OrphanCollector::new(fx.dir.join("never-created"));

    let report = collector
        .collect(&mut fx.db, None, now, &token())
        .await
        .unwrap();
    assert!(report.is_clean());
}
