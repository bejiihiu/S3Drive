//! Counters. These are plain atomics first: tests need deterministic reads, the
//! daemon's `doctor`/status path needs a snapshot struct, and the hot path must
//! not depend on whether a recorder exists. The emission site is
//! `CacheEngine::stats()`; whoever owns the process can forward the snapshot
//! into their exporter.
//!
//! With the `metrics` feature on, every increment is *also* pushed into the
//! process metric surface (`s3drive-telemetry`), which is a no-op until a
//! recorder is installed. The atomics stay authoritative either way -- the
//! facade mirrors them, it does not replace them. Off by default, so a plain
//! build neither links the facade nor adds a branch to `hit()`.
//!
//! Cardinality is closed (fixed counter names, no per-key labels) -- the only
//! sane way to count in a hot cache path.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::config::CacheMode;

/// Mirror an increment into the process metric surface.
///
/// Both arms are `#[inline]` and take nothing, so the default build erases the
/// call entirely and the `metrics` build is one facade push next to the atomic.
#[cfg(feature = "metrics")]
mod emit {
    use s3drive_telemetry::metrics::Metrics;

    #[inline]
    pub(super) fn hit() {
        Metrics::new().cache_hit_l1();
    }

    #[inline]
    pub(super) fn l2_hit() {
        Metrics::new().cache_hit_l2();
    }

    #[inline]
    pub(super) fn miss() {
        Metrics::new().cache_miss();
    }

    #[inline]
    pub(super) fn offline_miss() {
        Metrics::new().cache_offline_miss();
    }

    #[inline]
    pub(super) fn fetch() {
        Metrics::new().cache_fetch();
    }

    #[inline]
    pub(super) fn eviction() {
        Metrics::new().cache_eviction();
    }

    #[inline]
    pub(super) fn hash_failure() {
        Metrics::new().cache_hash_failure();
    }

    #[inline]
    pub(super) fn write_failure() {
        Metrics::new().cache_write_failure();
    }
}

#[cfg(not(feature = "metrics"))]
mod emit {
    #[inline]
    pub(super) fn hit() {}

    #[inline]
    pub(super) fn l2_hit() {}

    #[inline]
    pub(super) fn miss() {}

    #[inline]
    pub(super) fn offline_miss() {}

    #[inline]
    pub(super) fn fetch() {}

    #[inline]
    pub(super) fn eviction() {}

    #[inline]
    pub(super) fn hash_failure() {}

    #[inline]
    pub(super) fn write_failure() {}
}

/// Point-in-time copy of every counter plus current sizes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheStats {
    /// L1 hits.
    pub hits: u64,
    /// L2 (disk) hits.
    pub l2_hits: u64,
    /// Lookups that missed both layers (offline misses counted separately
    /// too, see `offline_misses`).
    pub misses: u64,
    /// Misses refused by offline mode.
    pub offline_misses: u64,
    /// Logical network fetches performed (single-flight leaders only;
    /// retry attempts inside one logical fetch are the fetcher's business).
    pub fetches: u64,
    /// L2 entries evicted to respect the disk budget. L1 evictions are
    /// moka-internal and intentionally not counted here.
    pub evictions: u64,
    /// Blocks whose BLAKE3 did not match their sidecar (or L1 copy).
    /// Always treated as a miss, never served.
    pub hash_failures: u64,
    /// L2 stores the disk refused on the read path. Each one cost a cached
    /// copy, never the read: the bytes were served from L1 and the network
    /// anyway. A climbing counter means the cache is shrinking, not that
    /// anything is broken for the caller.
    pub write_failures: u64,
    /// Whether the disk layer is in play. `false` means the cache opened
    /// degraded -- the block directory could not be opened -- and reads run
    /// from L1 and the network only.
    pub l2_available: bool,
    /// Approximate L1 weighted size in bytes (moka estimate, after a
    /// maintenance pass).
    pub l1_bytes_estimate: u64,
    /// Tracked L2 size in bytes (sum of block lengths in the index).
    pub l2_bytes: u64,
    /// Number of blocks currently indexed on disk.
    pub l2_entries: usize,
    pub mode: CacheMode,
}

#[derive(Debug, Default)]
pub(crate) struct CacheMetrics {
    hits: AtomicU64,
    l2_hits: AtomicU64,
    misses: AtomicU64,
    offline_misses: AtomicU64,
    fetches: AtomicU64,
    evictions: AtomicU64,
    hash_failures: AtomicU64,
    write_failures: AtomicU64,
}

impl CacheMetrics {
    fn inc(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn hit(&self) {
        Self::inc(&self.hits);
        emit::hit();
    }

    pub(crate) fn l2_hit(&self) {
        Self::inc(&self.l2_hits);
        emit::l2_hit();
    }

    pub(crate) fn miss(&self) {
        Self::inc(&self.misses);
        emit::miss();
    }

    pub(crate) fn offline_miss(&self) {
        Self::inc(&self.offline_misses);
        emit::offline_miss();
    }

    pub(crate) fn fetch(&self) {
        Self::inc(&self.fetches);
        emit::fetch();
    }

    pub(crate) fn eviction(&self) {
        Self::inc(&self.evictions);
        emit::eviction();
    }

    pub(crate) fn hash_failure(&self) {
        Self::inc(&self.hash_failures);
        emit::hash_failure();
    }

    pub(crate) fn write_failure(&self) {
        Self::inc(&self.write_failures);
        emit::write_failure();
    }

    pub(crate) fn snapshot(
        &self,
        l1_bytes_estimate: u64,
        l2_bytes: u64,
        l2_entries: usize,
        mode: CacheMode,
        l2_available: bool,
    ) -> CacheStats {
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        CacheStats {
            hits: load(&self.hits),
            l2_hits: load(&self.l2_hits),
            misses: load(&self.misses),
            offline_misses: load(&self.offline_misses),
            fetches: load(&self.fetches),
            evictions: load(&self.evictions),
            hash_failures: load(&self.hash_failures),
            write_failures: load(&self.write_failures),
            l2_available,
            l1_bytes_estimate,
            l2_bytes,
            l2_entries,
            mode,
        }
    }
}

#[cfg(all(test, feature = "metrics"))]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    use super::*;

    /// Every counter has to land in the recorder *and* in the atomics: the
    /// snapshot a `doctor` reads and the surface a scraper reads must agree.
    #[test]
    fn increments_reach_both_the_atomics_and_the_facade() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let metrics = CacheMetrics::default();
        metrics::with_local_recorder(&recorder, || {
            metrics.hit();
            metrics.l2_hit();
            metrics.miss();
            metrics.offline_miss();
            metrics.fetch();
            metrics.eviction();
            metrics.hash_failure();
            metrics.write_failure();
        });

        let snapshot = snapshotter.snapshot().into_vec();
        let recorded = |name: &str| -> u64 {
            snapshot
                .iter()
                .find(|(key, ..)| key.key().name() == name)
                .map(|(_, _, _, value)| match value {
                    DebugValue::Counter(value) => *value,
                    other => panic!("{name} is not a counter: {other:?}"),
                })
                .unwrap_or(0)
        };

        assert_eq!(recorded("s3drive_cache_l1_hits_total"), 1);
        assert_eq!(recorded("s3drive_cache_l2_hits_total"), 1);
        assert_eq!(recorded("s3drive_cache_misses_total"), 1);
        assert_eq!(recorded("s3drive_cache_offline_misses_total"), 1);
        assert_eq!(recorded("s3drive_cache_fetches_total"), 1);
        assert_eq!(recorded("s3drive_cache_evictions_total"), 1);
        assert_eq!(recorded("s3drive_cache_hash_failures_total"), 1);
        assert_eq!(recorded("s3drive_cache_write_failures_total"), 1);

        let stats = metrics.snapshot(0, 0, 0, CacheMode::Standard, true);
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.l2_hits, 1);
        assert_eq!(stats.misses, 1);
        assert_eq!(stats.offline_misses, 1);
        assert_eq!(stats.fetches, 1);
        assert_eq!(stats.evictions, 1);
        assert_eq!(stats.hash_failures, 1);
        assert_eq!(stats.write_failures, 1);
        assert!(stats.l2_available);
    }
}
