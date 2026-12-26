//! Every metric name and label key, in one place.
//!
//! These strings are the contract with whatever scrapes them: a dashboard or
//! alert breaks when one of them changes, so they are written once here and
//! used through the constants, never spelled out at the call site.
//!
//! Every counter name ends in `_total`, and the Prometheus exporter is left
//! with `with_recommended_naming` off so the scrape name is exactly the
//! string below (the exporter would otherwise append a second `_total`).

/// Counters for the two-layer block cache.
pub mod cache {
    /// Serves from L1 (memory).
    pub const L1_HITS: &str = "s3drive_cache_l1_hits_total";
    /// Serves from L2 (disk), BLAKE3 already verified.
    pub const L2_HITS: &str = "s3drive_cache_l2_hits_total";
    /// Lookups that found nothing in either layer.
    pub const MISSES: &str = "s3drive_cache_misses_total";
    /// Misses refused because the cache runs in offline mode.
    pub const OFFLINE_MISSES: &str = "s3drive_cache_offline_misses_total";
    /// Logical network fetches (single-flight leaders, not retries).
    pub const FETCHES: &str = "s3drive_cache_fetches_total";
    /// L2 entries dropped to stay inside the disk budget.
    pub const EVICTIONS: &str = "s3drive_cache_evictions_total";
    /// Blocks whose bytes did not match their recorded hash; never served.
    pub const HASH_FAILURES: &str = "s3drive_cache_hash_failures_total";
    /// L2 stores the disk refused on the read path. The read was served from
    /// L1 or the network anyway; the counter says the cache is shrinking.
    pub const WRITE_FAILURES: &str = "s3drive_cache_write_failures_total";
    /// Blocks an explicit `prefetch` call pulled from the network. `FETCHES`
    /// counts every logical fetch the cache makes; this one is the share a
    /// caller asked for on purpose, which is what a warming report measures.
    pub const PREFETCH_FETCHES: &str = "s3drive_cache_prefetch_fetches_total";
    /// Bytes those prefetches carried.
    pub const PREFETCH_BYTES: &str = "s3drive_cache_prefetch_bytes_total";
    /// Disk bytes currently under the pinned flag, as of the last snapshot.
    /// A gauge, not a counter: pins come and go, so the honest reading is
    /// "how much is held right now".
    pub const PINNED_BYTES: &str = "s3drive_cache_pinned_bytes";
}

/// Counters, a gauge and a histogram from the file engine.
pub mod fs {
    /// Files opened (by path or by entry id).
    pub const OPENS: &str = "s3drive_fs_opens_total";
    /// Commits that reached the object store and came back.
    pub const COMMITS: &str = "s3drive_fs_commits_total";
    /// Commits refused because the object moved under the base revision.
    pub const CONFLICTS: &str = "s3drive_fs_conflicts_total";
    /// Engine calls in flight right now (reads and writes).
    pub const IN_FLIGHT: &str = "s3drive_fs_in_flight_ops";
    /// Failures by `class` label.
    pub const ERRORS: &str = "s3drive_fs_errors_total";
    /// Recovery outcomes by `outcome` label.
    pub const RECOVERY: &str = "s3drive_fs_recovery_outcomes_total";
    /// Wall time one commit took, failed ones included.
    pub const COMMIT_SECONDS: &str = "s3drive_fs_commit_seconds";
    /// Bytes handed back by content reads.
    pub const BYTES_READ: &str = "s3drive_fs_bytes_read_total";
    /// Bytes taken in by content writes.
    pub const BYTES_WRITTEN: &str = "s3drive_fs_bytes_written_total";
    /// Content reads that came back.
    pub const READ_OPS: &str = "s3drive_fs_read_ops_total";
    /// Content writes that came back.
    pub const WRITE_OPS: &str = "s3drive_fs_write_ops_total";
    /// Wall time of one content read or write, failed ones included.
    pub const IO_SECONDS: &str = "s3drive_fs_io_seconds";
    /// Wall time of one metadata lookup against the index.
    pub const METADATA_SECONDS: &str = "s3drive_fs_metadata_seconds";
    /// Commits inside the engine that have not finished uploading. This is
    /// the depth of the upload queue as the engine sees it: a commit is
    /// queued from the moment it has staged work until the bytes are gone
    /// from staging.
    pub const UPLOAD_QUEUE_DEPTH: &str = "s3drive_fs_upload_queue_depth";
    /// Multipart parts on the wire right now.
    pub const UPLOADS_ACTIVE: &str = "s3drive_fs_uploads_active";
}

/// Counters for crash recovery and orphan sweeps.
pub mod consistency {
    /// Recovery outcomes by `outcome` label.
    pub const RECOVERY: &str = "s3drive_consistency_recovery_outcomes_total";
    /// Staging files and multipart uploads an orphan sweep actually removed.
    pub const ORPHANS_REMOVED: &str = "s3drive_consistency_orphans_removed_total";
}

/// Counters for the update cycle.
pub mod updater {
    /// Release checks performed.
    pub const CHECKS: &str = "s3drive_updater_checks_total";
    /// Checks that answered "a newer release exists".
    pub const AVAILABLE: &str = "s3drive_updater_available_total";
    /// Update cycles that ended with the new binary running.
    pub const APPLIED: &str = "s3drive_updater_applied_total";
    /// Cycles that put the previous binary back.
    pub const ROLLBACKS: &str = "s3drive_updater_rollbacks_total";
}

/// Counters the command line keeps about the metric surface itself.
pub mod cli {
    /// Scrape payloads produced: one per `s3drive metrics`, one per answered
    /// `/metrics` request. The only sample a fresh recorder has, and the proof
    /// that the endpoint is being read rather than polled blindly.
    pub const SCRAPES: &str = "s3drive_cli_scrapes_total";
}

/// Counters and one gauge from the chunk storage engine and its GC/mover.
pub mod chunks {
    /// Chunk writes that reached the members and came back.
    pub const WRITES: &str = "s3drive_chunks_writes_total";
    /// Chunk reads served to the caller.
    pub const READS: &str = "s3drive_chunks_reads_total";
    /// Payload bytes written as pieces.
    pub const BYTES_WRITTEN: &str = "s3drive_chunks_bytes_written_total";
    /// Payload bytes read back from pieces.
    pub const BYTES_READ: &str = "s3drive_chunks_bytes_read_total";
    /// Chunk writes that reused an existing chunk by checksum instead of uploading.
    pub const REUSED: &str = "s3drive_chunks_reused_total";
    /// 1 MiB block cache hits.
    pub const BLOCK_CACHE_HITS: &str = "s3drive_chunks_block_cache_hits_total";
    /// 1 MiB block cache misses that went to a piece.
    pub const BLOCK_CACHE_MISSES: &str = "s3drive_chunks_block_cache_misses_total";
    /// Erasure encodes (4+2 shard sets produced).
    pub const ERASURE_ENCODES: &str = "s3drive_chunks_erasure_encodes_total";
    /// Erasure reconstructions (degraded reads rebuilt from shards).
    pub const ERASURE_RECONSTRUCTS: &str = "s3drive_chunks_erasure_reconstructs_total";
    /// Digest or size mismatches caught on read/write.
    pub const INTEGRITY_FAILURES: &str = "s3drive_chunks_integrity_failures_total";
    /// Chunk transactions settled, by `outcome` label (`labels::OUTCOME`).
    pub const TRANSACTIONS: &str = "s3drive_chunks_transactions_total";
    /// Chunks deleted by a GC sweep.
    pub const GC_DELETED: &str = "s3drive_chunks_gc_deleted_total";
    /// Piece bytes freed by GC.
    pub const GC_BYTES_FREED: &str = "s3drive_chunks_gc_bytes_freed_total";
    /// Chunks currently marked as GC candidates. A gauge: the candidate set
    /// grows and shrinks, so the honest reading is "how many right now".
    pub const GC_CANDIDATES: &str = "s3drive_chunks_gc_candidates";
    /// Piece bytes moved by the rebalancer.
    pub const REBALANCE_BYTES_MOVED: &str = "s3drive_chunks_rebalance_bytes_moved_total";
    /// Manifest fetches from the control member.
    pub const MANIFEST_FETCHES: &str = "s3drive_chunks_manifest_fetches_total";
    /// Manifest failures (decode, hash mismatch, control-plane refusal).
    pub const MANIFEST_ERRORS: &str = "s3drive_chunks_manifest_errors_total";
}

/// Label keys. Values are documented on the enums that produce them.
pub mod labels {
    /// Kind of failure, see `ErrorClass`.
    pub const CLASS: &str = "class";
    /// How a recovery pass settled something, see `RecoveryOutcome` and
    /// `ConsistencyOutcome`.
    pub const OUTCOME: &str = "outcome";
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all_names() -> Vec<&'static str> {
        vec![
            cache::L1_HITS,
            cache::L2_HITS,
            cache::MISSES,
            cache::OFFLINE_MISSES,
            cache::FETCHES,
            cache::EVICTIONS,
            cache::HASH_FAILURES,
            cache::WRITE_FAILURES,
            cache::PREFETCH_FETCHES,
            cache::PREFETCH_BYTES,
            cache::PINNED_BYTES,
            fs::OPENS,
            fs::COMMITS,
            fs::CONFLICTS,
            fs::IN_FLIGHT,
            fs::ERRORS,
            fs::RECOVERY,
            fs::COMMIT_SECONDS,
            fs::BYTES_READ,
            fs::BYTES_WRITTEN,
            fs::READ_OPS,
            fs::WRITE_OPS,
            fs::IO_SECONDS,
            fs::METADATA_SECONDS,
            fs::UPLOAD_QUEUE_DEPTH,
            fs::UPLOADS_ACTIVE,
            consistency::RECOVERY,
            consistency::ORPHANS_REMOVED,
            updater::CHECKS,
            updater::AVAILABLE,
            updater::APPLIED,
            updater::ROLLBACKS,
            cli::SCRAPES,
            chunks::WRITES,
            chunks::READS,
            chunks::BYTES_WRITTEN,
            chunks::BYTES_READ,
            chunks::REUSED,
            chunks::BLOCK_CACHE_HITS,
            chunks::BLOCK_CACHE_MISSES,
            chunks::ERASURE_ENCODES,
            chunks::ERASURE_RECONSTRUCTS,
            chunks::INTEGRITY_FAILURES,
            chunks::TRANSACTIONS,
            chunks::GC_DELETED,
            chunks::GC_BYTES_FREED,
            chunks::GC_CANDIDATES,
            chunks::REBALANCE_BYTES_MOVED,
            chunks::MANIFEST_FETCHES,
            chunks::MANIFEST_ERRORS,
        ]
    }

    #[test]
    fn names_are_prefixed_and_unique() {
        let mut seen = std::collections::HashSet::new();
        for name in all_names() {
            assert!(name.starts_with("s3drive_"), "{name} lost its prefix");
            assert!(seen.insert(name), "{name} is declared twice");
        }
    }

    /// The names that are not counters, by identity: a gauge reads a level and
    /// a histogram reads a distribution, so neither takes a `_total` suffix.
    /// Listed one by one rather than guessed from a suffix -- `*_bytes` is a
    /// counter (`BYTES_READ`) as often as it is a gauge (`PINNED_BYTES`), and a
    /// suffix rule would wave a misnamed counter through.
    fn not_counters() -> Vec<&'static str> {
        vec![
            cache::PINNED_BYTES,
            fs::IN_FLIGHT,
            fs::COMMIT_SECONDS,
            fs::IO_SECONDS,
            fs::METADATA_SECONDS,
            fs::UPLOAD_QUEUE_DEPTH,
            fs::UPLOADS_ACTIVE,
            chunks::GC_CANDIDATES,
        ]
    }

    #[test]
    fn counters_end_in_total() {
        let not_counters = not_counters();
        for name in all_names() {
            if not_counters.contains(&name) {
                continue;
            }
            assert!(
                name.ends_with("_total"),
                "{name} is not named like a counter"
            );
        }
    }

    /// The counter a degraded L2 raises on the read path: it has to be inside
    /// the closed contract, or a name that ships is never checked by the two
    /// tests above.
    #[test]
    fn the_write_failure_counter_is_in_the_contract() {
        assert!(
            all_names().contains(&cache::WRITE_FAILURES),
            "{} is declared but not listed in all_names()",
            cache::WRITE_FAILURES
        );
    }

    /// The chunk names are one closed family under `s3drive_chunks_`. Every
    /// name in §5.15 has its own constant, the gauges are here by identity,
    /// and no constant borrows another family's prefix.
    #[test]
    fn chunk_names_are_one_family_with_listed_gauges() {
        let chunk_names: Vec<&'static str> = all_names()
            .into_iter()
            .filter(|name| name.starts_with("s3drive_chunks_"))
            .collect();
        assert_eq!(
            chunk_names.len(),
            17,
            "the chunk family has 17 names: {chunk_names:?}"
        );
        for name in &chunk_names {
            let gauge = *name == chunks::GC_CANDIDATES;
            assert_eq!(
                name.ends_with("_total"),
                !gauge,
                "{name} is listed with the wrong counter/gauge shape"
            );
        }
        assert_eq!(
            chunk_names
                .iter()
                .filter(|name| !name.ends_with("_total"))
                .count(),
            1,
            "GC_CANDIDATES is the one gauge in the chunk family"
        );
    }
}
