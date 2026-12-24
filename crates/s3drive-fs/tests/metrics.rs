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
        1,
        "one open happened: {collected:?}"
    );
    assert_eq!(
        total(&collected, "s3drive_fs_commits_total"),
        1,
        "the close committed once: {collected:?}"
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
}
