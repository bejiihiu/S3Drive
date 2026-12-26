//! The metric hooks the chunk engine's public paths call.
//!
//! With the `metrics` feature off every helper here is the identity function:
//! the calls cost nothing and the engine code has no `cfg` of its own. With
//! the feature on, each helper pushes into the process metric surface, which
//! stays a no-op until a recorder is installed.
//!
//! What is counted: one write/read per store call with its payload bytes,
//! chunks reused instead of uploaded, 1 MiB block cache hits/misses, erasure
//! encodes/reconstructs, and integrity failures caught on the way. Transaction
//! outcomes and GC numbers are emitted by the crates that own those paths
//! (`s3drive-transaction`, `s3drive-gc`).

#[cfg(feature = "metrics")]
mod imp {
    use s3drive_telemetry::metrics::Metrics;

    /// One committed file write and its payload bytes.
    pub(crate) fn write(bytes: u64) {
        Metrics::new().chunks_write(bytes);
    }

    /// One read served and the bytes returned.
    pub(crate) fn read(bytes: u64) {
        Metrics::new().chunks_read(bytes);
    }

    /// Chunk writes that reused an existing chunk instead of uploading.
    pub(crate) fn reused(count: u64) {
        Metrics::new().chunks_reused(count);
    }

    /// A 1 MiB block served from the cache.
    pub(crate) fn block_cache_hit() {
        Metrics::new().chunks_block_cache_hit();
    }

    /// A 1 MiB block lookup that went to a piece.
    pub(crate) fn block_cache_miss() {
        Metrics::new().chunks_block_cache_miss();
    }

    /// One Reed-Solomon 4+2 encode.
    pub(crate) fn erasure_encode() {
        Metrics::new().chunks_erasure_encode();
    }

    /// One Reed-Solomon 4+2 reconstruct.
    pub(crate) fn erasure_reconstruct() {
        Metrics::new().chunks_erasure_reconstruct();
    }

    /// A digest, checksum or size mismatch.
    pub(crate) fn integrity_failure() {
        Metrics::new().chunks_integrity_failure();
    }
}

#[cfg(not(feature = "metrics"))]
mod imp {
    pub(crate) fn write(_bytes: u64) {}
    pub(crate) fn read(_bytes: u64) {}
    pub(crate) fn reused(_count: u64) {}
    pub(crate) fn block_cache_hit() {}
    pub(crate) fn block_cache_miss() {}
    pub(crate) fn erasure_encode() {}
    pub(crate) fn erasure_reconstruct() {}
    pub(crate) fn integrity_failure() {}
}

pub(crate) use imp::*;

#[cfg(all(test, feature = "metrics"))]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    #[test]
    fn the_chunk_hooks_push_the_counters() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::set_global_recorder(recorder).expect("one recorder per test process");

        super::write(1000);
        super::write(0);
        super::read(10);
        super::reused(2);
        super::block_cache_hit();
        super::block_cache_hit();
        super::block_cache_miss();
        super::erasure_encode();
        super::erasure_reconstruct();
        super::integrity_failure();

        let mut counters = std::collections::HashMap::new();
        for (key, _, _, value) in snapshotter.snapshot().into_vec() {
            if let DebugValue::Counter(count) = value {
                counters.insert(key.key().name().to_owned(), count);
            }
        }
        assert_eq!(counters.get("s3drive_chunks_writes_total"), Some(&2));
        assert_eq!(
            counters.get("s3drive_chunks_bytes_written_total"),
            Some(&1000)
        );
        assert_eq!(counters.get("s3drive_chunks_reads_total"), Some(&1));
        assert_eq!(counters.get("s3drive_chunks_bytes_read_total"), Some(&10));
        assert_eq!(counters.get("s3drive_chunks_reused_total"), Some(&2));
        assert_eq!(
            counters.get("s3drive_chunks_block_cache_hits_total"),
            Some(&2)
        );
        assert_eq!(
            counters.get("s3drive_chunks_block_cache_misses_total"),
            Some(&1)
        );
        assert_eq!(
            counters.get("s3drive_chunks_erasure_encodes_total"),
            Some(&1)
        );
        assert_eq!(
            counters.get("s3drive_chunks_erasure_reconstructs_total"),
            Some(&1)
        );
        assert_eq!(
            counters.get("s3drive_chunks_integrity_failures_total"),
            Some(&1)
        );
    }
}
