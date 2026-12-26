//! The metric hooks the transaction engine's settled paths call.
//!
//! With the `metrics` feature off every helper is the identity function; with
//! it on they push into the process metric surface (a no-op until a recorder
//! is installed).

#[cfg(feature = "metrics")]
mod imp {
    use s3drive_telemetry::metrics::{ChunkTxnOutcome, Metrics};

    /// A transaction row reached `complete`.
    pub(crate) fn committed() {
        Metrics::new().chunks_transaction(ChunkTxnOutcome::Committed);
    }

    /// A transaction row moved to `aborted`.
    pub(crate) fn aborted() {
        Metrics::new().chunks_transaction(ChunkTxnOutcome::Aborted);
    }

    /// One manifest fetched and verified.
    pub(crate) fn manifest_fetched() {
        Metrics::new().chunks_manifest_fetched();
    }

    /// One manifest fetch that failed (other than cancellation).
    pub(crate) fn manifest_failed() {
        Metrics::new().chunks_manifest_failed();
    }
}

#[cfg(not(feature = "metrics"))]
mod imp {
    pub(crate) fn committed() {}
    pub(crate) fn aborted() {}
    pub(crate) fn manifest_fetched() {}
    pub(crate) fn manifest_failed() {}
}

pub(crate) use imp::*;

#[cfg(all(test, feature = "metrics"))]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    #[test]
    fn the_transaction_hooks_push_txn_outcomes_and_manifest_counts() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::set_global_recorder(recorder).expect("one recorder per test process");

        super::committed();
        super::committed();
        super::aborted();
        super::manifest_fetched();
        super::manifest_failed();

        let mut counters = std::collections::HashMap::new();
        for (key, _, _, value) in snapshotter.snapshot().into_vec() {
            if let DebugValue::Counter(count) = value {
                let labels = key
                    .key()
                    .labels()
                    .map(|label| format!("{}={}", label.key(), label.value()))
                    .collect::<Vec<_>>()
                    .join(",");
                counters.insert(format!("{}{labels}", key.key().name()), count);
            }
        }
        assert_eq!(
            counters.get("s3drive_chunks_transactions_totaloutcome=committed"),
            Some(&2)
        );
        assert_eq!(
            counters.get("s3drive_chunks_transactions_totaloutcome=aborted"),
            Some(&1)
        );
        assert_eq!(
            counters.get("s3drive_chunks_manifest_fetches_total"),
            Some(&1)
        );
        assert_eq!(
            counters.get("s3drive_chunks_manifest_errors_total"),
            Some(&1)
        );
    }
}
