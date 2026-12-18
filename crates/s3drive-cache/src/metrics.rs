//! Counters. These are plain atomics, not the `metrics` facade, on purpose:
//! a library crate cannot assume a global recorder is installed, tests need
//! deterministic reads, and the daemon's `doctor`/status path needs a
//! snapshot struct anyway. The emission site is `CacheEngine::stats()`;
//! whoever owns the process can forward the snapshot into their exporter.
//! Cardinality is closed (fixed counter names, no per-key labels) -- the
//! only sane way to count in a hot cache path.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::config::CacheMode;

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
}

impl CacheMetrics {
    fn inc(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn hit(&self) {
        Self::inc(&self.hits);
    }

    pub(crate) fn l2_hit(&self) {
        Self::inc(&self.l2_hits);
    }

    pub(crate) fn miss(&self) {
        Self::inc(&self.misses);
    }

    pub(crate) fn offline_miss(&self) {
        Self::inc(&self.offline_misses);
    }

    pub(crate) fn fetch(&self) {
        Self::inc(&self.fetches);
    }

    pub(crate) fn eviction(&self) {
        Self::inc(&self.evictions);
    }

    pub(crate) fn hash_failure(&self) {
        Self::inc(&self.hash_failures);
    }

    pub(crate) fn snapshot(
        &self,
        l1_bytes_estimate: u64,
        l2_bytes: u64,
        l2_entries: usize,
        mode: CacheMode,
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
            l1_bytes_estimate,
            l2_bytes,
            l2_entries,
            mode,
        }
    }
}
