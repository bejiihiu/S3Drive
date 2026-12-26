//! The emit side of the metric surface.
//!
//! [`Metrics`] is a zero-sized handle: every method names one of the constants
//! in [`super::names`] and increments it through the `metrics` facade. There is
//! no state to share, no registry to keep alive and nothing to drop.
//!
//! Two properties matter and both come from the facade itself:
//!
//! - **no recorder, no work.** With nothing installed the facade hands out
//!   no-op handles, so a library crate (or a test) can call these without
//!   asking permission. A process that never installs a recorder pays one
//!   pointer read per call, and the counters genuinely holding the truth
//!   (atomics, discussed in `s3drive-cache`) stay where they are.
//! - **no thread, no timer.** Recording is a push into whatever recorder is
//!   installed; nothing here wakes up on its own. Expiry of stale series is the
//!   exporter's upkeep job, and only a process that opts in ever calls it.

use std::time::Duration;

use metrics::{counter, gauge, histogram};

use super::names::{self, labels};

/// Coarse bucket a failure is counted under, used as the `class` label.
///
/// The set is closed on purpose: alerting on a label needs a value list that
/// does not grow every time an error variant is added. The mapping from a
/// crate's own error type to a class lives in that crate (it is the only place
/// that knows its variants).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    /// The object moved under the base revision; local bytes are preserved.
    Conflict,
    /// The object store failed.
    Storage,
    /// The metadata database or journal failed.
    Metadata,
    /// A namespace rule was violated.
    Index,
    /// The block cache failed.
    Cache,
    /// A core value type rejected its input.
    Core,
    /// A local file operation failed.
    Io,
    /// A local file lost bytes it was supposed to hold.
    Corrupt,
    /// The caller asked for something that does not apply (not a file, a
    /// closed handle, an offset past the offset space, a bad config).
    Request,
    /// The caller cancelled the operation.
    Cancelled,
    /// A store call missed its deadline.
    Timeout,
    /// Deliberately not implemented.
    Unsupported,
}

impl ErrorClass {
    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Conflict => "conflict",
            Self::Storage => "storage",
            Self::Metadata => "metadata",
            Self::Index => "index",
            Self::Cache => "cache",
            Self::Core => "core",
            Self::Io => "io",
            Self::Corrupt => "corrupt",
            Self::Request => "request",
            Self::Cancelled => "cancelled",
            Self::Timeout => "timeout",
            Self::Unsupported => "unsupported",
        }
    }
}

/// How an offline recovery pass (the engine's own journal scan) settled
/// something, used as the `outcome` label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryOutcome {
    /// An upload was finished (or found already landed) and committed.
    Resumed,
    /// Staged bytes were gone and the journal was closed without touching
    /// content.
    RolledBack,
    /// The object moved and the local bytes were kept for a decision.
    Conflict,
    /// A pending delete owns the entry; left alone.
    Deferred,
    /// A delete-pending entry was purged because its journal was done.
    Purged,
    /// The bucket already had the bytes; only the cleanup was missing.
    Cleaned,
    /// Left open for a person: recovery refused to guess.
    Failed,
}

impl RecoveryOutcome {
    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Resumed => "resumed",
            Self::RolledBack => "rolled_back",
            Self::Conflict => "conflict",
            Self::Deferred => "deferred",
            Self::Purged => "purged",
            Self::Cleaned => "cleaned",
            Self::Failed => "failed",
        }
    }
}

/// How a chunk transaction settled, used as the `outcome` label on
/// `s3drive_chunks_transactions_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkTxnOutcome {
    /// The catalog commit and its transaction row reached `complete`.
    Committed,
    /// The transaction was rolled back to `aborted`.
    Aborted,
}

impl ChunkTxnOutcome {
    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Committed => "committed",
            Self::Aborted => "aborted",
        }
    }
}

/// How a crash-recovery pass over the metadata journal went, used as the
/// `outcome` label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsistencyOutcome {
    /// Staged bytes resumed, or a committed operation was closed.
    Recovered,
    /// The pass itself failed and will be retried.
    Failed,
    /// Deliberately left for a later pass (a fresh or undatable upload).
    Skipped,
}

impl ConsistencyOutcome {
    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Recovered => "recovered",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
        }
    }
}

/// The emit handle. Copy it wherever it is needed; there is nothing in it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Metrics;

impl Metrics {
    /// A handle. Identical in value to every other one.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    // -- cache ------------------------------------------------------------

    /// An L1 hit.
    pub fn cache_hit_l1(&self) {
        counter!(names::cache::L1_HITS).increment(1);
    }

    /// An L2 hit.
    pub fn cache_hit_l2(&self) {
        counter!(names::cache::L2_HITS).increment(1);
    }

    /// A lookup that missed both layers.
    pub fn cache_miss(&self) {
        counter!(names::cache::MISSES).increment(1);
    }

    /// A miss refused by offline mode.
    pub fn cache_offline_miss(&self) {
        counter!(names::cache::OFFLINE_MISSES).increment(1);
    }

    /// A logical network fetch.
    pub fn cache_fetch(&self) {
        counter!(names::cache::FETCHES).increment(1);
    }

    /// One L2 eviction.
    pub fn cache_eviction(&self) {
        counter!(names::cache::EVICTIONS).increment(1);
    }

    /// A block whose hash did not match.
    pub fn cache_hash_failure(&self) {
        counter!(names::cache::HASH_FAILURES).increment(1);
    }

    /// An L2 store the disk refused on the read path. The bytes were served
    /// anyway; a climbing rate means the cache is not keeping what it reads.
    pub fn cache_write_failure(&self) {
        counter!(names::cache::WRITE_FAILURES).increment(1);
    }

    /// One block an explicit prefetch pulled from the network, and its size.
    pub fn cache_prefetch(&self, bytes: u64) {
        counter!(names::cache::PREFETCH_FETCHES).increment(1);
        counter!(names::cache::PREFETCH_BYTES).increment(bytes);
    }

    /// Disk bytes held by pinned blocks, as of this snapshot.
    pub fn cache_pinned_bytes(&self, bytes: u64) {
        gauge!(names::cache::PINNED_BYTES).set(bytes as f64);
    }

    // -- fs ---------------------------------------------------------------

    /// A successful open.
    pub fn fs_open(&self) {
        counter!(names::fs::OPENS).increment(1);
    }

    /// One commit attempt: the histogram always records, the counter only
    /// counts what came back, so `commits / attempts` reads like a rate.
    pub fn fs_commit_finished(&self, ok: bool, elapsed: Duration) {
        histogram!(names::fs::COMMIT_SECONDS).record(elapsed.as_secs_f64());
        if ok {
            counter!(names::fs::COMMITS).increment(1);
        }
    }

    /// A commit refused because the object moved.
    pub fn fs_conflict(&self) {
        counter!(names::fs::CONFLICTS).increment(1);
    }

    /// A failure of the given class.
    pub fn fs_error(&self, class: ErrorClass) {
        counter!(names::fs::ERRORS, labels::CLASS => class.as_str()).increment(1);
    }

    /// `count` recovery outcomes of one kind.
    pub fn fs_recovery(&self, outcome: RecoveryOutcome, count: u64) {
        if count > 0 {
            counter!(names::fs::RECOVERY, labels::OUTCOME => outcome.as_str()).increment(count);
        }
    }

    /// Mark one engine call as in flight until the guard drops.
    #[must_use = "the gauge is decremented when the guard drops"]
    pub fn fs_op_started(&self) -> GaugeGuard {
        gauge!(names::fs::IN_FLIGHT).increment(1.0);
        GaugeGuard {
            name: names::fs::IN_FLIGHT,
        }
    }

    /// One content read, as the adapter asked for it: the latency sample is
    /// always taken (`None` for a read that failed), the operation and its
    /// bytes only when it came back.
    pub fn fs_read_finished(&self, bytes: Option<u64>, elapsed: Duration) {
        histogram!(names::fs::IO_SECONDS).record(elapsed.as_secs_f64());
        if let Some(bytes) = bytes {
            counter!(names::fs::READ_OPS).increment(1);
            if bytes > 0 {
                counter!(names::fs::BYTES_READ).increment(bytes);
            }
        }
    }

    /// One content write, same shape as [`Metrics::fs_read_finished`].
    pub fn fs_write_finished(&self, bytes: Option<u64>, elapsed: Duration) {
        histogram!(names::fs::IO_SECONDS).record(elapsed.as_secs_f64());
        if let Some(bytes) = bytes {
            counter!(names::fs::WRITE_OPS).increment(1);
            if bytes > 0 {
                counter!(names::fs::BYTES_WRITTEN).increment(bytes);
            }
        }
    }

    /// One metadata lookup: latency only. What failed there is already in
    /// `fs_errors_total`, so a second counter here would count the same event
    /// twice.
    pub fn fs_metadata_finished(&self, elapsed: Duration) {
        histogram!(names::fs::METADATA_SECONDS).record(elapsed.as_secs_f64());
    }

    /// Mark one commit as queued for upload until the guard drops.
    #[must_use = "the gauge is decremented when the guard drops"]
    pub fn fs_upload_queued(&self) -> GaugeGuard {
        gauge!(names::fs::UPLOAD_QUEUE_DEPTH).increment(1.0);
        GaugeGuard {
            name: names::fs::UPLOAD_QUEUE_DEPTH,
        }
    }

    /// Mark one multipart part as being on the wire until the guard drops.
    #[must_use = "the gauge is decremented when the guard drops"]
    pub fn fs_upload_active(&self) -> GaugeGuard {
        gauge!(names::fs::UPLOADS_ACTIVE).increment(1.0);
        GaugeGuard {
            name: names::fs::UPLOADS_ACTIVE,
        }
    }

    // -- consistency ------------------------------------------------------

    /// `count` recovery outcomes of one kind.
    pub fn consistency_recovery(&self, outcome: ConsistencyOutcome, count: u64) {
        if count > 0 {
            counter!(names::consistency::RECOVERY, labels::OUTCOME => outcome.as_str())
                .increment(count);
        }
    }

    /// `count` orphans actually removed (staging files and uploads together).
    pub fn consistency_orphans_removed(&self, count: u64) {
        if count > 0 {
            counter!(names::consistency::ORPHANS_REMOVED).increment(count);
        }
    }

    // -- updater ----------------------------------------------------------

    /// A release check.
    pub fn updater_check(&self) {
        counter!(names::updater::CHECKS).increment(1);
    }

    /// A check that found a newer release.
    pub fn updater_available(&self) {
        counter!(names::updater::AVAILABLE).increment(1);
    }

    /// A cycle that left the new binary running.
    pub fn updater_applied(&self) {
        counter!(names::updater::APPLIED).increment(1);
    }

    /// A cycle that put the previous binary back.
    pub fn updater_rollback(&self) {
        counter!(names::updater::ROLLBACKS).increment(1);
    }

    // -- chunks -----------------------------------------------------------

    /// One chunk write that reached the members and came back, and the files'
    /// payload bytes it committed.
    pub fn chunks_write(&self, bytes: u64) {
        counter!(names::chunks::WRITES).increment(1);
        if bytes > 0 {
            counter!(names::chunks::BYTES_WRITTEN).increment(bytes);
        }
    }

    /// One chunk read served to the caller, and the bytes returned.
    pub fn chunks_read(&self, bytes: u64) {
        counter!(names::chunks::READS).increment(1);
        if bytes > 0 {
            counter!(names::chunks::BYTES_READ).increment(bytes);
        }
    }

    /// `count` chunk writes that reused an existing chunk instead of
    /// uploading it.
    pub fn chunks_reused(&self, count: u64) {
        if count > 0 {
            counter!(names::chunks::REUSED).increment(count);
        }
    }

    /// A 1 MiB block served from the in-process cache.
    pub fn chunks_block_cache_hit(&self) {
        counter!(names::chunks::BLOCK_CACHE_HITS).increment(1);
    }

    /// A 1 MiB block lookup that went to a piece.
    pub fn chunks_block_cache_miss(&self) {
        counter!(names::chunks::BLOCK_CACHE_MISSES).increment(1);
    }

    /// One Reed-Solomon 4+2 encode.
    pub fn chunks_erasure_encode(&self) {
        counter!(names::chunks::ERASURE_ENCODES).increment(1);
    }

    /// One Reed-Solomon 4+2 reconstruct on a degraded read.
    pub fn chunks_erasure_reconstruct(&self) {
        counter!(names::chunks::ERASURE_RECONSTRUCTS).increment(1);
    }

    /// A digest, checksum or size mismatch caught on read or write.
    pub fn chunks_integrity_failure(&self) {
        counter!(names::chunks::INTEGRITY_FAILURES).increment(1);
    }

    /// One chunk transaction settled, by outcome.
    pub fn chunks_transaction(&self, outcome: ChunkTxnOutcome) {
        counter!(names::chunks::TRANSACTIONS, labels::OUTCOME => outcome.as_str()).increment(1);
    }

    /// Chunks removed by a GC sweep and the logical bytes they freed.
    pub fn chunks_gc_deleted(&self, chunks: u64, bytes: u64) {
        if chunks > 0 {
            counter!(names::chunks::GC_DELETED).increment(chunks);
        }
        if bytes > 0 {
            counter!(names::chunks::GC_BYTES_FREED).increment(bytes);
        }
    }

    /// How many chunks are marked as GC candidates right now (a gauge).
    pub fn chunks_gc_candidates(&self, count: u64) {
        gauge!(names::chunks::GC_CANDIDATES).set(count as f64);
    }

    /// Piece bytes moved by the rebalancer.
    pub fn chunks_rebalance_bytes_moved(&self, bytes: u64) {
        if bytes > 0 {
            counter!(names::chunks::REBALANCE_BYTES_MOVED).increment(bytes);
        }
    }

    /// One manifest fetched from the control member.
    pub fn chunks_manifest_fetched(&self) {
        counter!(names::chunks::MANIFEST_FETCHES).increment(1);
    }

    /// One manifest fetch that failed (decode, hash mismatch, control refusal).
    pub fn chunks_manifest_failed(&self) {
        counter!(names::chunks::MANIFEST_ERRORS).increment(1);
    }

    // -- the command line ------------------------------------------------

    /// One scrape payload handed out (printed once, or answered on `/metrics`).
    pub fn scrape_rendered(&self) {
        counter!(names::cli::SCRAPES).increment(1);
    }
}

/// Keeps a gauge honest across early returns, `?` and cancels: the gauge goes
/// up when one of the `Metrics::fs_*_started`-style methods hands this out and
/// comes down exactly once, when the operation's future is done with it.
#[derive(Debug)]
#[must_use = "dropping the guard immediately records nothing useful"]
pub struct GaugeGuard {
    name: &'static str,
}

impl Drop for GaugeGuard {
    fn drop(&mut self) {
        gauge!(self.name).decrement(1.0);
    }
}
