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
            consistency::RECOVERY,
            consistency::ORPHANS_REMOVED,
            updater::CHECKS,
            updater::AVAILABLE,
            updater::APPLIED,
            updater::ROLLBACKS,
            cli::SCRAPES,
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

    #[test]
    fn counters_end_in_total() {
        for name in all_names() {
            // gauges and a histogram: a unit suffix is their naming, not a counter
            if name.ends_with("_ops") || name.ends_with("_seconds") || name.ends_with("_bytes") {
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
}
