//! The metric hooks the GC passes call.
//!
//! With the `metrics` feature off both helpers are the identity function; with
//! it on they push into the process metric surface (a no-op until a recorder
//! is installed).

#[cfg(feature = "metrics")]
mod imp {
    use s3drive_telemetry::metrics::Metrics;

    /// Chunks marked as GC candidates after a mark pass (a gauge).
    pub(crate) fn candidates(count: u64) {
        Metrics::new().chunks_gc_candidates(count);
    }

    /// Chunks removed by a sweep and the logical bytes they freed.
    pub(crate) fn swept(chunks: u64, bytes: u64) {
        Metrics::new().chunks_gc_deleted(chunks, bytes);
    }
}

#[cfg(not(feature = "metrics"))]
mod imp {
    pub(crate) fn candidates(_count: u64) {}
    pub(crate) fn swept(_chunks: u64, _bytes: u64) {}
}

pub(crate) use imp::*;

#[cfg(all(test, feature = "metrics"))]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    #[test]
    fn the_gc_hooks_push_deleted_bytes_and_the_candidate_gauge() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::set_global_recorder(recorder).expect("one recorder per test process");

        super::candidates(4);
        super::swept(2, 4096);
        super::swept(0, 0);

        let mut counters = std::collections::HashMap::new();
        let mut gauges = std::collections::HashMap::new();
        for (key, _, _, value) in snapshotter.snapshot().into_vec() {
            let name = key.key().name().to_owned();
            match value {
                DebugValue::Counter(count) => {
                    counters.insert(name, count);
                }
                DebugValue::Gauge(gauge) => {
                    gauges.insert(name, gauge.into_inner());
                }
                DebugValue::Histogram(_) => {}
            }
        }
        assert_eq!(counters.get("s3drive_chunks_gc_deleted_total"), Some(&2));
        assert_eq!(
            counters.get("s3drive_chunks_gc_bytes_freed_total"),
            Some(&4096)
        );
        assert_eq!(gauges.get("s3drive_chunks_gc_candidates"), Some(&4.0));
    }
}
