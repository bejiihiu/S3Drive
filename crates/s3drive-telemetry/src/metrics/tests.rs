//! A recorder that keeps samples where a test can read them back, and the
//! assertions that the facade actually pushes what it promises.
//!
//! `with_local_recorder` is the thread-local hook: the increment goes to this
//! recorder for the duration of the closure and nowhere else, which is why none
//! of these tests fight over a global.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
    SharedString, Unit,
};

use super::*;

type SampleKey = (String, String);

#[derive(Debug, Default)]
struct Collected {
    counters: Mutex<HashMap<SampleKey, u64>>,
    gauges: Mutex<HashMap<SampleKey, f64>>,
    histograms: Mutex<HashMap<SampleKey, Vec<f64>>>,
}

impl Collected {
    /// Sum of every series with this name, labels ignored.
    fn counter(&self, name: &str) -> u64 {
        self.counters
            .lock()
            .unwrap()
            .iter()
            .filter(|((series, _), _)| series == name)
            .map(|(_, value)| *value)
            .sum()
    }

    /// One series, addressed by its labels (`class=storage`), sorted by key.
    fn counter_with(&self, name: &str, labels: &str) -> u64 {
        *self
            .counters
            .lock()
            .unwrap()
            .get(&(name.to_owned(), labels.to_owned()))
            .unwrap_or(&0)
    }

    fn gauge(&self, name: &str) -> f64 {
        self.gauges
            .lock()
            .unwrap()
            .iter()
            .filter(|((series, _), _)| series == name)
            .map(|(_, value)| *value)
            .sum()
    }

    fn histogram(&self, name: &str) -> Vec<f64> {
        self.histograms
            .lock()
            .unwrap()
            .iter()
            .filter(|((series, _), _)| series == name)
            .flat_map(|(_, values)| values.clone())
            .collect()
    }
}

/// Rendering of a key's labels, sorted so assertions do not depend on order.
fn labels_of(key: &Key) -> String {
    let mut parts: Vec<String> = key
        .labels()
        .map(|label| format!("{}={}", label.key(), label.value()))
        .collect();
    parts.sort();
    parts.join(",")
}

#[derive(Debug)]
struct TestRecorder {
    collected: Arc<Collected>,
}

impl TestRecorder {
    fn new() -> (Self, Arc<Collected>) {
        let collected = Arc::new(Collected::default());
        (
            Self {
                collected: Arc::clone(&collected),
            },
            collected,
        )
    }
}

impl Recorder for TestRecorder {
    fn describe_counter(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_gauge(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_histogram(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn register_counter(&self, key: &Key, _metadata: &Metadata<'_>) -> Counter {
        Counter::from_arc(Arc::new(TestCounter {
            collected: Arc::clone(&self.collected),
            key: (key.name().to_owned(), labels_of(key)),
        }))
    }

    fn register_gauge(&self, key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        Gauge::from_arc(Arc::new(TestGauge {
            collected: Arc::clone(&self.collected),
            key: (key.name().to_owned(), labels_of(key)),
        }))
    }

    fn register_histogram(&self, key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        Histogram::from_arc(Arc::new(TestHistogram {
            collected: Arc::clone(&self.collected),
            key: (key.name().to_owned(), labels_of(key)),
        }))
    }
}

#[derive(Debug)]
struct TestCounter {
    collected: Arc<Collected>,
    key: SampleKey,
}

impl CounterFn for TestCounter {
    fn increment(&self, value: u64) {
        *self
            .collected
            .counters
            .lock()
            .unwrap()
            .entry(self.key.clone())
            .or_insert(0) += value;
    }

    fn absolute(&self, value: u64) {
        self.collected
            .counters
            .lock()
            .unwrap()
            .insert(self.key.clone(), value);
    }
}

#[derive(Debug)]
struct TestGauge {
    collected: Arc<Collected>,
    key: SampleKey,
}

impl GaugeFn for TestGauge {
    fn increment(&self, value: f64) {
        *self
            .collected
            .gauges
            .lock()
            .unwrap()
            .entry(self.key.clone())
            .or_insert(0.0) += value;
    }

    fn decrement(&self, value: f64) {
        *self
            .collected
            .gauges
            .lock()
            .unwrap()
            .entry(self.key.clone())
            .or_insert(0.0) -= value;
    }

    fn set(&self, value: f64) {
        self.collected
            .gauges
            .lock()
            .unwrap()
            .insert(self.key.clone(), value);
    }
}

#[derive(Debug)]
struct TestHistogram {
    collected: Arc<Collected>,
    key: SampleKey,
}

impl HistogramFn for TestHistogram {
    fn record(&self, value: f64) {
        self.collected
            .histograms
            .lock()
            .unwrap()
            .entry(self.key.clone())
            .or_default()
            .push(value);
    }
}

/// Run `body` with a recorder whose samples the test can read afterwards.
fn record(body: impl FnOnce()) -> Arc<Collected> {
    let (recorder, collected) = TestRecorder::new();
    metrics::with_local_recorder(&recorder, body);
    collected
}

#[test]
fn every_cache_counter_reaches_the_recorder() {
    let got = record(|| {
        let metrics = Metrics::new();
        metrics.cache_hit_l1();
        metrics.cache_hit_l1();
        metrics.cache_hit_l2();
        metrics.cache_miss();
        metrics.cache_offline_miss();
        metrics.cache_fetch();
        metrics.cache_eviction();
        metrics.cache_hash_failure();
        metrics.cache_write_failure();
    });

    assert_eq!(got.counter(names::cache::L1_HITS), 2);
    assert_eq!(got.counter(names::cache::L2_HITS), 1);
    assert_eq!(got.counter(names::cache::MISSES), 1);
    assert_eq!(got.counter(names::cache::OFFLINE_MISSES), 1);
    assert_eq!(got.counter(names::cache::FETCHES), 1);
    assert_eq!(got.counter(names::cache::EVICTIONS), 1);
    assert_eq!(got.counter(names::cache::HASH_FAILURES), 1);
    assert_eq!(got.counter(names::cache::WRITE_FAILURES), 1);
}

#[test]
fn every_chunk_counter_reaches_the_recorder() {
    let got = record(|| {
        let metrics = Metrics::new();
        metrics.chunks_write(100);
        metrics.chunks_write(0);
        metrics.chunks_read(40);
        metrics.chunks_reused(2);
        metrics.chunks_block_cache_hit();
        metrics.chunks_block_cache_hit();
        metrics.chunks_block_cache_miss();
        metrics.chunks_erasure_encode();
        metrics.chunks_erasure_reconstruct();
        metrics.chunks_integrity_failure();
        metrics.chunks_transaction(ChunkTxnOutcome::Committed);
        metrics.chunks_transaction(ChunkTxnOutcome::Aborted);
        metrics.chunks_gc_deleted(3, 300);
        metrics.chunks_gc_candidates(7);
        metrics.chunks_rebalance_bytes_moved(50);
        metrics.chunks_manifest_fetched();
        metrics.chunks_manifest_failed();
    });

    assert_eq!(got.counter(names::chunks::WRITES), 2);
    assert_eq!(got.counter(names::chunks::BYTES_WRITTEN), 100);
    assert_eq!(got.counter(names::chunks::READS), 1);
    assert_eq!(got.counter(names::chunks::BYTES_READ), 40);
    assert_eq!(got.counter(names::chunks::REUSED), 2);
    assert_eq!(got.counter(names::chunks::BLOCK_CACHE_HITS), 2);
    assert_eq!(got.counter(names::chunks::BLOCK_CACHE_MISSES), 1);
    assert_eq!(got.counter(names::chunks::ERASURE_ENCODES), 1);
    assert_eq!(got.counter(names::chunks::ERASURE_RECONSTRUCTS), 1);
    assert_eq!(got.counter(names::chunks::INTEGRITY_FAILURES), 1);
    assert_eq!(
        got.counter_with(names::chunks::TRANSACTIONS, "outcome=committed"),
        1
    );
    assert_eq!(
        got.counter_with(names::chunks::TRANSACTIONS, "outcome=aborted"),
        1
    );
    assert_eq!(got.counter(names::chunks::GC_DELETED), 3);
    assert_eq!(got.counter(names::chunks::GC_BYTES_FREED), 300);
    assert_eq!(got.gauge(names::chunks::GC_CANDIDATES), 7.0);
    assert_eq!(got.counter(names::chunks::REBALANCE_BYTES_MOVED), 50);
    assert_eq!(got.counter(names::chunks::MANIFEST_FETCHES), 1);
    assert_eq!(got.counter(names::chunks::MANIFEST_ERRORS), 1);
}

#[test]
fn failures_are_split_by_class() {
    let got = record(|| {
        let metrics = Metrics::new();
        metrics.fs_error(ErrorClass::Storage);
        metrics.fs_error(ErrorClass::Conflict);
        metrics.fs_error(ErrorClass::Conflict);
    });

    assert_eq!(got.counter(names::fs::ERRORS), 3);
    assert_eq!(got.counter_with(names::fs::ERRORS, "class=conflict"), 2);
    assert_eq!(got.counter_with(names::fs::ERRORS, "class=storage"), 1);
}

#[test]
fn recovery_outcomes_keep_their_count() {
    let got = record(|| {
        let metrics = Metrics::new();
        metrics.fs_recovery(RecoveryOutcome::Resumed, 3);
        metrics.fs_recovery(RecoveryOutcome::Failed, 1);
        // zero is not a sample: an outcome that did not happen is not recorded
        metrics.fs_recovery(RecoveryOutcome::Purged, 0);
        metrics.consistency_recovery(ConsistencyOutcome::Recovered, 4);
        metrics.consistency_recovery(ConsistencyOutcome::Skipped, 2);
        metrics.consistency_orphans_removed(5);
    });

    assert_eq!(got.counter_with(names::fs::RECOVERY, "outcome=resumed"), 3);
    assert_eq!(got.counter_with(names::fs::RECOVERY, "outcome=failed"), 1);
    assert_eq!(got.counter_with(names::fs::RECOVERY, "outcome=purged"), 0);
    assert_eq!(
        got.counter_with(names::consistency::RECOVERY, "outcome=recovered"),
        4
    );
    assert_eq!(
        got.counter_with(names::consistency::RECOVERY, "outcome=skipped"),
        2
    );
    assert_eq!(got.counter(names::consistency::ORPHANS_REMOVED), 5);
}

#[test]
fn a_commit_records_latency_and_only_successes_count() {
    let got = record(|| {
        let metrics = Metrics::new();
        metrics.fs_commit_finished(true, Duration::from_millis(20));
        metrics.fs_commit_finished(false, Duration::from_millis(5));
    });

    assert_eq!(got.counter(names::fs::COMMITS), 1);
    let mut durations = got.histogram(names::fs::COMMIT_SECONDS);
    durations.sort_by(f64::total_cmp);
    assert_eq!(durations.len(), 2);
    assert!((durations[0] - 0.005).abs() < 1e-9);
    assert!((durations[1] - 0.020).abs() < 1e-9);
}

#[test]
fn the_in_flight_gauge_returns_to_zero() {
    let (recorder, got) = TestRecorder::new();
    metrics::with_local_recorder(&recorder, || {
        let guard = Metrics::new().fs_op_started();
        assert_eq!(
            got.gauge(names::fs::IN_FLIGHT),
            1.0,
            "the guard must count while it lives"
        );
        drop(guard);
        assert_eq!(
            got.gauge(names::fs::IN_FLIGHT),
            0.0,
            "dropping the guard must take the count back"
        );
    });
}

#[test]
fn content_io_counts_ops_bytes_and_latency() {
    let got = record(|| {
        let metrics = Metrics::new();
        metrics.fs_read_finished(Some(4096), Duration::from_millis(2));
        metrics.fs_read_finished(Some(0), Duration::from_millis(1));
        // a failed read is a latency sample and nothing else: no op, no bytes
        metrics.fs_read_finished(None, Duration::from_millis(7));
        metrics.fs_write_finished(Some(1024), Duration::from_millis(3));
        metrics.fs_write_finished(None, Duration::from_millis(9));
        metrics.fs_metadata_finished(Duration::from_micros(300));
    });

    assert_eq!(got.counter(names::fs::READ_OPS), 2);
    assert_eq!(got.counter(names::fs::WRITE_OPS), 1);
    assert_eq!(got.counter(names::fs::BYTES_READ), 4096);
    assert_eq!(got.counter(names::fs::BYTES_WRITTEN), 1024);
    let mut io = got.histogram(names::fs::IO_SECONDS);
    io.sort_by(f64::total_cmp);
    assert_eq!(io.len(), 5, "every attempt gets a latency sample: {io:?}");
    assert!((io[0] - 0.001).abs() < 1e-9);
    assert_eq!(got.histogram(names::fs::METADATA_SECONDS).len(), 1);
}

#[test]
fn the_upload_gauges_return_to_zero() {
    let (recorder, got) = TestRecorder::new();
    metrics::with_local_recorder(&recorder, || {
        let metrics = Metrics::new();
        let queued = metrics.fs_upload_queued();
        let active = metrics.fs_upload_active();
        let also_active = metrics.fs_upload_active();
        assert_eq!(got.gauge(names::fs::UPLOAD_QUEUE_DEPTH), 1.0);
        assert_eq!(got.gauge(names::fs::UPLOADS_ACTIVE), 2.0);
        drop(also_active);
        drop(active);
        drop(queued);
        assert_eq!(got.gauge(names::fs::UPLOAD_QUEUE_DEPTH), 0.0);
        assert_eq!(got.gauge(names::fs::UPLOADS_ACTIVE), 0.0);
    });
}

#[test]
fn the_updater_counters_are_independent() {
    let got = record(|| {
        let metrics = Metrics::new();
        metrics.updater_check();
        metrics.updater_check();
        metrics.updater_available();
        metrics.updater_applied();
        metrics.updater_rollback();
    });

    assert_eq!(got.counter(names::updater::CHECKS), 2);
    assert_eq!(got.counter(names::updater::AVAILABLE), 1);
    assert_eq!(got.counter(names::updater::APPLIED), 1);
    assert_eq!(got.counter(names::updater::ROLLBACKS), 1);
}

/// A scrape payload the CLI hands out is itself a sample, so a freshly
/// installed recorder renders something rather than an empty page.
#[test]
fn a_handed_out_scrape_counts_itself() {
    let got = record(|| {
        let metrics = Metrics::new();
        metrics.scrape_rendered();
        metrics.scrape_rendered();
    });

    assert_eq!(got.counter(names::cli::SCRAPES), 2);
}

#[test]
fn without_a_recorder_the_facade_is_a_no_op() {
    // nothing installed for this thread, and nothing to observe: the point is
    // that none of this panics or allocates a registry of its own
    let metrics = Metrics::new();
    metrics.cache_hit_l1();
    metrics.fs_error(ErrorClass::Io);
    metrics.fs_commit_finished(true, Duration::from_secs(1));
    drop(metrics.fs_op_started());
}

#[cfg(feature = "prometheus")]
mod prometheus_export {
    use super::*;
    use metrics_exporter_prometheus::PrometheusBuilder;

    #[test]
    fn renders_the_facade_samples_as_text() {
        let recorder = PrometheusBuilder::new()
            .set_buckets(prometheus::SECONDS_BUCKETS)
            .expect("the bucket list is never empty")
            .build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let metrics = Metrics::new();
            metrics.cache_hit_l1();
            metrics.fs_error(ErrorClass::Storage);
            metrics.fs_commit_finished(true, Duration::from_millis(5));
            drop(metrics.fs_op_started());
        });

        let text = handle.render();
        assert!(
            text.contains("# TYPE s3drive_cache_l1_hits_total counter"),
            "missing counter family in:\n{text}"
        );
        assert!(
            text.contains("s3drive_cache_l1_hits_total 1"),
            "missing counter sample in:\n{text}"
        );
        assert!(
            text.contains(r#"s3drive_fs_errors_total{class="storage"} 1"#),
            "missing labelled sample in:\n{text}"
        );
        assert!(
            text.contains("# TYPE s3drive_fs_commit_seconds histogram"),
            "missing histogram family in:\n{text}"
        );
        assert!(
            text.contains("s3drive_fs_commit_seconds_bucket"),
            "a histogram needs buckets, not quantiles, in:\n{text}"
        );
        assert!(
            text.contains("s3drive_fs_commit_seconds_count 1"),
            "missing histogram count in:\n{text}"
        );
        assert!(
            text.contains("s3drive_fs_in_flight_ops 0"),
            "the gauge must be back to zero in:\n{text}"
        );
    }

    #[test]
    fn install_takes_the_global_slot_once() {
        let first = Prometheus::install();
        assert!(first.is_ok(), "the first install must win: {first:?}");
        let second = Prometheus::install();
        assert!(
            matches!(second, Err(PrometheusError::AlreadyInstalled)),
            "a second recorder must be refused, not silently ignored"
        );
        // a sample recorded after install is visible through the handle
        Metrics::new().updater_check();
        let text = first.expect("already checked").render();
        assert!(
            text.contains("s3drive_updater_checks_total 1"),
            "the installed recorder must see the sample in:\n{text}"
        );
    }
}
