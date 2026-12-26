//! What one mount's on-disk state says, read without opening the engine.
//!
//! `status` and `doctor` are short-lived probes: no store, no fetcher, no
//! engine, no thread. They read the four things the engine leaves on disk and
//! would otherwise only reach a person through the log:
//!
//! - the index, opened **read-only** (WAL, so the live writer is not blocked),
//!   which carries the journal and the staging registry;
//! - the staging files the registry points at, checked against the size it
//!   recorded — that is exactly the condition the engine refuses as
//!   `StagingCorrupt`;
//! - the conflict area, where `ConflictResolver` parks records waiting for a
//!   decision;
//! - the block cache directory, read with the same scan `cache inspect` uses.
//!
//! Anything a probe cannot read becomes a `problem` string on that section.
//! Nothing is guessed and nothing is created: a probe never writes, and a
//! missing directory means "nothing has happened here yet", not an error.
//!
//! One thing is deliberately absent: the cache's `write_failures` counter lives
//! in the process that owns the engine. A one-shot CLI cannot read it, so the
//! field reports `null` instead of a fabricated zero.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, SystemTime};

use s3drive_cache::inspect_cache_dir;
use s3drive_config::MountConfig;
use s3drive_consistency::ConflictRecord;
use s3drive_metadata::{
    JournalOperation, JournalState, JournalStore, MetadataDb, NamespaceStore, StagingFile,
    StagingStore,
};
use serde::Serialize;

use crate::engine::{self, Layout};

/// Version of the JSON document `s3drive status --json` prints. Bumped when a
/// field changes meaning, never for a new optional field.
///
/// Two: the `pool` block came back on the chunk model (chunk numbers, state
/// and reasons, degradation from members and stale open work).
pub const STATUS_SCHEMA: u32 = 2;

/// Staged bytes untouched for this long count as abandoned, not in flight.
pub const STALE_STAGING: Duration = Duration::from_secs(24 * 60 * 60);

/// The index file and whether it could be read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct IndexInfo {
    /// `index.db` under the mount directory.
    pub path: String,
    /// False when the file is not there: this mount has never run.
    pub present: bool,
    /// Namespace entries in the index, `null` when unreadable.
    pub entries: Option<usize>,
    /// Why the index could not be read, if it could not.
    pub problem: Option<String>,
}

/// Journal operations that have not reached `cleaned`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct JournalSummary {
    /// Every operation still on the recovery to-do list.
    pub open: usize,
    /// Never staged and never sent.
    pub pending: usize,
    /// Bytes on local disk, not yet sent.
    pub staged: usize,
    /// Upload in flight, or interrupted mid-flight.
    pub uploading: usize,
    /// Remote object confirmed, local cleanup still owed.
    pub committed: usize,
    /// Age of the newest touch on any open operation.
    pub newest_age_seconds: Option<u64>,
    /// Age of the oldest open operation.
    pub oldest_age_seconds: Option<u64>,
    /// Why the journal could not be read, if it could not.
    pub problem: Option<String>,
}

/// Registered staging files.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct StagingSummary {
    /// Files whose bytes are not confirmed remotely.
    pub dirty_files: usize,
    /// Sum of their registered sizes.
    pub dirty_bytes: u64,
    /// Files an upload or a recovery pass is holding.
    pub pinned_files: usize,
    /// Sum of their registered sizes.
    pub pinned_bytes: u64,
    /// Age of the least recently touched dirty file.
    pub oldest_dirty_age_seconds: Option<u64>,
    /// Dirty or pinned files that lost bytes: gone, or shorter than the
    /// registry says. The engine refuses these as `StagingCorrupt`.
    pub corrupt: usize,
    /// A few of them, `path (registry N bytes, file M bytes)`.
    pub corrupt_examples: Vec<String>,
    /// Why the registry could not be read, if it could not.
    pub problem: Option<String>,
}

/// Records in the conflict area.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ConflictSummary {
    /// Where records and their `.local` copies live.
    pub area: String,
    /// Records still waiting for a decision.
    pub open: usize,
    /// Every record, decided or not.
    pub total: usize,
    /// Files that are not a readable record.
    pub corrupt: usize,
    /// Age of the oldest open conflict.
    pub oldest_open_age_seconds: Option<u64>,
    /// Why the area could not be listed, if it could not.
    pub problem: Option<String>,
}

/// The block cache shard belonging to one mount.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct CacheSummary {
    /// `<cache directory>/<mount>`.
    pub root: String,
    /// Whether the cache root exists at all.
    pub present: bool,
    /// True when the block directory could be read: the engine running over it
    /// keeps its disk layer. False means it opened degraded (L1 + network), or
    /// has not run yet.
    pub l2_available: bool,
    /// Valid blocks.
    pub entries: usize,
    /// Data bytes on disk.
    pub total_bytes: u64,
    /// Blocks flagged dirty (staged, never evictable).
    pub dirty_entries: usize,
    /// Blocks flagged pinned.
    pub pinned_entries: usize,
    /// Data bytes held by pinned blocks: what the cache keeps on purpose, and
    /// therefore what the disk budget spends without being able to reclaim it.
    pub pinned_bytes: u64,
    /// Sidecars that failed validation.
    pub malformed_entries: usize,
    /// Data files with no sidecar.
    pub orphan_data_files: usize,
    /// Only a live engine knows this counter; a one-shot probe reports `null`.
    pub write_failures: Option<u64>,
    /// Why the directory could not be read, if it could not.
    pub problem: Option<String>,
}

/// What the journal says about past recovery passes.
///
/// The engine keeps no recovery log of its own: a pass that finished its work
/// leaves nothing behind. What is visible is the retry counter a pass stamps on
/// the operations it touched, so that is what this reports.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct RecoverySummary {
    /// Open operations a pass has retried at least once.
    pub retried: usize,
    /// The highest retry count found: more than one pass tried that operation.
    pub max_retries: u32,
    /// Age of the newest retry stamp.
    pub newest_retry_age_seconds: Option<u64>,
}

/// Everything one mount leaves on disk.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct MountState {
    /// Mount name from the configuration.
    pub mount: String,
    /// The index file.
    pub index: IndexInfo,
    /// Journal operations still open.
    pub journal: JournalSummary,
    /// Registered staging files.
    pub staging: StagingSummary,
    /// Records waiting for a human.
    pub conflicts: ConflictSummary,
    /// The block cache shard.
    pub cache: CacheSummary,
    /// The trace previous recovery passes left in the journal.
    pub recovery: RecoverySummary,
}

/// Probe every part of one mount. Never fails: a section that cannot be read
/// carries the reason instead.
pub fn collect(
    name: &str,
    mount: &MountConfig,
    layout: &Layout,
    cache_root: &Path,
    now: SystemTime,
) -> MountState {
    let mut state = MountState {
        mount: name.to_owned(),
        cache: cache_summary(&cache_root.join(name)),
        conflicts: conflict_summary(&layout.conflicts(name), now),
        ..MountState::default()
    };

    let index_path = layout.index(name);
    state.index.path = index_path.display().to_string();
    if !index_path.is_file() {
        return state;
    }
    state.index.present = true;

    match open_index(&index_path, name, mount) {
        Ok(db) => read_index(&db, &mut state, now),
        Err(problem) => {
            state.index.problem = Some(problem.clone());
            state.journal.problem = Some(problem);
        }
    }
    state
}

/// The index read-only, in the namespace mode the mount is configured for.
fn open_index(path: &Path, name: &str, mount: &MountConfig) -> Result<MetadataDb, String> {
    let mode = engine::namespace_mode(name, mount).map_err(|error| error.to_string())?;
    MetadataDb::open_read_only(path, mode).map_err(|error| error.to_string())
}

fn read_index(db: &MetadataDb, state: &mut MountState, now: SystemTime) {
    match db.entry_count() {
        Ok(count) => state.index.entries = Some(count),
        Err(error) => state.index.problem = Some(error.to_string()),
    }

    let operations = db.list_pending_journal();
    match &operations {
        Ok(operations) => {
            summarise_journal(operations, &mut state.journal, &mut state.recovery, now)
        }
        Err(error) => state.journal.problem = Some(error.to_string()),
    }

    state.staging = staging_summary(db, now);
}

fn summarise_journal(
    operations: &[JournalOperation],
    journal: &mut JournalSummary,
    recovery: &mut RecoverySummary,
    now: SystemTime,
) {
    for operation in operations {
        journal.open += 1;
        match operation.state {
            JournalState::Pending => journal.pending += 1,
            JournalState::Staged => journal.staged += 1,
            JournalState::Uploading => journal.uploading += 1,
            JournalState::Committed => journal.committed += 1,
            JournalState::Cleaned => {}
        }
        journal.oldest_age_seconds =
            max_age(journal.oldest_age_seconds, age(now, operation.created_at));
        journal.newest_age_seconds =
            min_age(journal.newest_age_seconds, age(now, operation.updated_at));
        if operation.retry_count > 0 {
            recovery.retried += 1;
            recovery.max_retries = recovery.max_retries.max(operation.retry_count);
            recovery.newest_retry_age_seconds = min_age(
                recovery.newest_retry_age_seconds,
                age(now, operation.updated_at),
            );
        }
    }
}

fn staging_summary(db: &MetadataDb, now: SystemTime) -> StagingSummary {
    let mut summary = StagingSummary::default();
    let dirty = match db.list_dirty_staging() {
        Ok(files) => files,
        Err(error) => {
            summary.problem = Some(error.to_string());
            return summary;
        }
    };
    let pinned = match db.list_pinned_staging() {
        Ok(files) => files,
        Err(error) => {
            summary.problem = Some(error.to_string());
            return summary;
        }
    };

    let mut files: BTreeMap<String, (StagingFile, bool, bool)> = BTreeMap::new();
    for file in dirty {
        files.insert(file.path.display().to_string(), (file, true, false));
    }
    for file in pinned {
        let key = file.path.display().to_string();
        match files.get_mut(&key) {
            Some(slot) => slot.2 = true,
            None => {
                files.insert(key, (file, false, true));
            }
        }
    }

    for (_, (file, is_dirty, is_pinned)) in files {
        if is_dirty {
            summary.dirty_files += 1;
            summary.dirty_bytes += file.size;
            summary.oldest_dirty_age_seconds =
                max_age(summary.oldest_dirty_age_seconds, age(now, file.updated_at));
        }
        if is_pinned {
            summary.pinned_files += 1;
            summary.pinned_bytes += file.size;
        }
        if let Some(loss) = bytes_lost(&file) {
            summary.corrupt += 1;
            if summary.corrupt_examples.len() < CORRUPT_EXAMPLES {
                summary.corrupt_examples.push(loss);
            }
        }
    }
    summary
}

/// How many paths the report spells out; the count is always complete.
const CORRUPT_EXAMPLES: usize = 3;

/// The `StagingCorrupt` condition, judged from the registry row and the file:
/// a registered file that is gone or holds fewer bytes than recorded has lost
/// data, and the engine will refuse it rather than upload the gap as zeros.
fn bytes_lost(file: &StagingFile) -> Option<String> {
    let actual = std::fs::metadata(&file.path).map(|meta| meta.len()).ok();
    match actual {
        Some(actual) if actual >= file.size => None,
        Some(actual) => Some(format!(
            "{} (registry {} bytes, file {actual} bytes)",
            file.path.display(),
            file.size
        )),
        None => Some(format!(
            "{} (registry {} bytes, file is gone)",
            file.path.display(),
            file.size
        )),
    }
}

fn conflict_summary(area: &Path, now: SystemTime) -> ConflictSummary {
    let mut summary = ConflictSummary {
        area: area.display().to_string(),
        ..ConflictSummary::default()
    };
    let dir = match std::fs::read_dir(area) {
        Ok(dir) => dir,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return summary,
        Err(error) => {
            summary.problem = Some(error.to_string());
            return summary;
        }
    };
    for entry in dir {
        let Ok(entry) = entry else {
            summary.corrupt += 1;
            continue;
        };
        let path = entry.path();
        if path.extension().is_none_or(|extension| extension != "json") {
            // the `.local` copies, and a record caught mid-write
            continue;
        }
        let record = std::fs::read_to_string(&path)
            .map_err(|error| error.to_string())
            .and_then(|text| {
                serde_json::from_str::<ConflictRecord>(&text).map_err(|error| error.to_string())
            });
        match record {
            Ok(record) => {
                summary.total += 1;
                if record.is_open() {
                    summary.open += 1;
                    summary.oldest_open_age_seconds =
                        max_age(summary.oldest_open_age_seconds, age(now, record.created()));
                }
            }
            Err(_) => summary.corrupt += 1,
        }
    }
    summary
}

fn cache_summary(root: &Path) -> CacheSummary {
    let report = inspect_cache_dir(root);
    cache_from(root, report)
}

/// The mapping from a scan result to the report, split out so the degraded
/// branch (a directory the CLI cannot read) can be exercised without an ACL
/// dance on the test machine.
fn cache_from(
    root: &Path,
    report: Result<s3drive_cache::CacheDirReport, s3drive_cache::CacheError>,
) -> CacheSummary {
    let mut summary = CacheSummary {
        root: root.display().to_string(),
        ..CacheSummary::default()
    };
    match report {
        Ok(report) => {
            summary.present = report.exists;
            summary.l2_available = report.exists;
            summary.entries = report.entries;
            summary.total_bytes = report.total_bytes;
            summary.dirty_entries = report.dirty_entries;
            summary.pinned_entries = report.pinned_entries;
            summary.pinned_bytes = report.pinned_bytes;
            summary.malformed_entries = report.malformed_entries;
            summary.orphan_data_files = report.orphan_data_files;
        }
        Err(error) => summary.problem = Some(error.to_string()),
    }
    summary
}

/// Seconds between `then` and `now`; a stamp in the future (a clock that ran
/// ahead and came back) reads as zero rather than as a negative age.
fn age(now: SystemTime, then: SystemTime) -> u64 {
    now.duration_since(then)
        .map_or(0, |elapsed| elapsed.as_secs())
}

/// The larger of two optional ages.
fn max_age(current: Option<u64>, candidate: u64) -> Option<u64> {
    Some(current.map_or(candidate, |current| current.max(candidate)))
}

/// The smaller of two optional ages.
fn min_age(current: Option<u64>, candidate: u64) -> Option<u64> {
    Some(current.map_or(candidate, |current| current.min(candidate)))
}

/// A duration a person can read: `45s`, `7m`, `2h 5m`, `3d 4h`.
pub fn human_age(seconds: u64) -> String {
    let (days, rest) = (seconds / 86_400, seconds % 86_400);
    let (hours, rest) = (rest / 3_600, rest % 3_600);
    let (minutes, seconds) = (rest / 60, rest % 60);
    if days > 0 {
        format!("{days}d {hours}h")
    } else if hours > 0 {
        format!("{hours}h {minutes}m")
    } else if minutes > 0 {
        format!("{minutes}m")
    } else {
        format!("{seconds}s")
    }
}

#[cfg(test)]
mod tests;
