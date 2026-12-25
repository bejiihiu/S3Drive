//! What the engine reports into the process metric surface, driven through the
//! public API and the same harness the behaviour tests use.
//!
//! One test, one process, one recorder: installing globally is fine here and it
//! keeps the check independent of which thread an await happens to land on.

#![cfg(feature = "metrics")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use s3drive_fs::Access;

/// Sum of a series by name, labels ignored.
fn total(snapshot: &[(String, u64)], name: &str) -> u64 {
    snapshot
        .iter()
        .filter(|(series, _)| series == name)
        .map(|(_, value)| *value)
        .sum()
}

#[test]
fn an_open_a_commit_and_the_in_flight_gauge_are_reported() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::set_global_recorder(recorder).expect("one recorder per test process");

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let harness = support::Harness::new().await;
        let file = harness.create_file("a.txt").await;

        let handle = harness
            .engine
            .open("a.txt", Access::ReadWrite)
            .await
            .unwrap();
        handle.write_at(0, b"hello").await.unwrap();
        handle.close().await.unwrap();

        // the bucket has the bytes, so this really was a commit
        assert_eq!(harness.object(&file).unwrap().as_ref(), b"hello");
        let committed = harness.engine.getattr_by_id(file.id).await.unwrap();

        // a read-only handle is never a committer: the writer that staged
        // these bytes is gone without a close, so they are unconfirmed, and
        // neither the read nor the close may publish them
        let leftover = harness
            .engine
            .open("a.txt", Access::ReadWrite)
            .await
            .unwrap();
        leftover.write_at(0, b"unpublished").await.unwrap();
        drop(leftover);
        let reader = harness.engine.open("a.txt", Access::Read).await.unwrap();
        assert_eq!(reader.read_at(0, 5).await.unwrap().as_ref(), b"hello");
        reader.close().await.unwrap();
        assert_eq!(harness.object(&file).unwrap().as_ref(), b"hello");
        assert_eq!(
            harness.engine.getattr_by_id(file.id).await.unwrap(),
            committed,
            "a read-only close moved nothing"
        );

        // a clean journal: recovery runs and settles nothing
        let report = harness.engine.recover().await.unwrap();
        assert!(report.is_clean(), "nothing should be left to settle");
    });

    let collected: Vec<(String, u64)> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(key, _, _, value)| {
            let count = match value {
                DebugValue::Counter(count) => count,
                DebugValue::Gauge(gauge) => gauge.into_inner() as u64,
                // the commit histogram: count the samples, not their values
                DebugValue::Histogram(samples) => samples.len() as u64,
            };
            (key.key().name().to_owned(), count)
        })
        .collect();

    assert_eq!(
        total(&collected, "s3drive_fs_opens_total"),
        3,
        "three opens happened (one writer, one writer that was dropped, one reader): {collected:?}"
    );
    assert_eq!(
        total(&collected, "s3drive_fs_commits_total"),
        1,
        "only the writer's close committed; a read-only close never does: {collected:?}"
    );
    assert_eq!(
        total(&collected, "s3drive_fs_errors_total"),
        0,
        "a clean run reports no failure class: {collected:?}"
    );
    assert_eq!(
        total(&collected, "s3drive_fs_in_flight_ops"),
        0,
        "every operation is done, so nothing is in flight: {collected:?}"
    );
    assert_eq!(
        total(&collected, "s3drive_fs_write_ops_total"),
        2,
        "the writer staged five bytes, the dropped one eleven more: {collected:?}"
    );
    assert_eq!(
        total(&collected, "s3drive_fs_bytes_written_total"),
        16,
        "write bytes are what the callers handed to the engine: {collected:?}"
    );
    assert_eq!(
        total(&collected, "s3drive_fs_read_ops_total"),
        1,
        "one read went through a handle: {collected:?}"
    );
    assert_eq!(
        total(&collected, "s3drive_fs_bytes_read_total"),
        5,
        "the read served the committed five bytes, not the unconfirmed staging: {collected:?}"
    );
    assert_eq!(
        total(&collected, "s3drive_fs_io_seconds"),
        3,
        "two writes and one read, one latency sample each: {collected:?}"
    );
    assert!(
        total(&collected, "s3drive_fs_metadata_seconds") > 0,
        "every entry lookup is a metadata sample: {collected:?}"
    );
    assert_eq!(
        total(&collected, "s3drive_fs_upload_queue_depth"),
        0,
        "the commit is over, the upload queue is empty: {collected:?}"
    );
    assert_eq!(
        total(&collected, "s3drive_fs_uploads_active"),
        0,
        "no part is on the wire after the commit: {collected:?}"
    );
}
