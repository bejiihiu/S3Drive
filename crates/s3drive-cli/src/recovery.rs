//! What a mount settles before the volume appears.
//!
//! A crash leaves three kinds of wreckage behind: journal operations that were
//! in flight (so the sizes the index shows are older than the bytes on disk),
//! staging files nothing claims any more, and multipart uploads nobody will
//! ever finish. `s3drive mount` clears all three *before* the drive letter
//! exists, because a volume that came up on a half-settled journal shows the
//! user the wrong size and then argues with itself about what is durable.
//!
//! The pass runs once, on the way up: no timer, no thread, no interval. A
//! mounted volume is idle until Windows asks it for something.
//!
//! Two layers do the work, in this order:
//!
//! 1. [`RecoveryManager`] settles the journal by policy (its owner on a mount)
//!    and aborts multipart uploads that are past their grace;
//! 2. [`OrphanCollector`] counts the leftovers nobody owns -- and removes them
//!    only when the command line asked for it.
//!
//! The engine's own scan (`FileEngine::recover`) runs after this module has
//! returned, because it needs the built engine: it is the pass that actually
//! re-uploads a resumed put, and it reports back into [`StartupReport::puts`].
//!
//! The bucket is optional throughout. A volume has to come up offline, and
//! everything here except aborting remote uploads is local work.

use std::path::Path;
use std::time::SystemTime;

use s3drive_consistency::{
    ConsistencyError, Orphan, OrphanCollector, OrphanReport, RecoveryAction, RecoveryManager,
    RecoveryPolicy, RecoveryReport,
};
use s3drive_fs::RecoveryReport as ScanReport;
use s3drive_metadata::MetadataDb;
use s3drive_storage::ObjectStore;
use tokio_util::sync::CancellationToken;

use crate::cache::human_bytes;
use crate::error::CliError;

/// Whether a mount settles what an earlier process left behind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovery {
    /// Settle the journal, look at the leftovers (and remove them when
    /// `sweep` says so), then finish the interrupted writes.
    On {
        /// Remove what the orphan pass finds instead of only counting it.
        sweep: bool,
    },
    /// Mount on top of whatever is there. Diagnostics only: sizes stay stale
    /// and staging keeps growing, so the mount says so instead of pretending.
    Off,
}

impl Default for Recovery {
    /// A mount settles the journal and only counts the leftovers: removing
    /// bytes is something the operator asks for (`--sweep`), not a default.
    fn default() -> Self {
        Self::On { sweep: false }
    }
}

impl Recovery {
    /// The two flags the command line has, folded into one value: `--sweep`
    /// with `--no-recover` is not a thing, so it cannot be expressed here.
    #[must_use]
    pub fn from_flags(no_recover: bool, sweep: bool) -> Self {
        if no_recover {
            Self::Off
        } else {
            Self::On { sweep }
        }
    }

    /// True when this mount settles the journal.
    #[must_use]
    pub fn settles(self) -> bool {
        matches!(self, Self::On { .. })
    }

    /// True when the orphan pass was told to remove, not just count.
    #[must_use]
    pub fn sweeps(self) -> bool {
        matches!(self, Self::On { sweep: true })
    }
}

/// What the start-up passes did, in the order they ran.
///
/// Filled in two halves: [`settle`] owns the journal and the orphan report,
/// the engine's own scan adds [`StartupReport::puts`] once the engine exists.
#[derive(Clone, Debug, Default)]
pub struct StartupReport {
    requested: Recovery,
    journal: Option<RecoveryReport>,
    journal_failure: Option<String>,
    orphans: Option<OrphanReport>,
    uploads_unchecked: bool,
    puts: Option<ScanReport>,
}

impl StartupReport {
    /// What the mount was asked for.
    #[must_use]
    pub fn requested(&self) -> Recovery {
        self.requested
    }

    /// The journal pass, once it has finished.
    #[must_use]
    pub fn journal(&self) -> Option<&RecoveryReport> {
        self.journal.as_ref()
    }

    /// Why the journal pass stopped early, if it did. The mount goes on: a
    /// volume comes up even when the bucket does not answer.
    #[must_use]
    pub fn journal_failure(&self) -> Option<&str> {
        self.journal_failure.as_deref()
    }

    /// What the orphan pass found (and, with `--sweep`, removed).
    #[must_use]
    pub fn orphans(&self) -> Option<&OrphanReport> {
        self.orphans.as_ref()
    }

    /// What the engine's own scan settled after this module returned.
    #[must_use]
    pub fn puts(&self) -> Option<&ScanReport> {
        self.puts.as_ref()
    }

    /// Record the engine's scan. Called by whoever owns the built engine.
    pub fn record_scan(&mut self, puts: ScanReport) {
        self.puts = Some(puts);
    }

    /// The lines a mount prints before it raises the volume.
    ///
    /// A clean mount says so instead of staying quiet: silence looks like
    /// "nothing ran", and "nothing to settle" is an answer a person can use.
    #[must_use]
    pub fn render(&self) -> String {
        if !self.requested.settles() {
            return "recovery: skipped (--no-recover); unfinished writes were left as they are, \
                    so sizes may be stale and staging keeps growing\n"
                .to_owned();
        }

        let mut text = String::new();
        match (&self.journal, self.journal_failure()) {
            (_, Some(error)) => {
                text.push_str(&format!("recovery: did not finish: {error}\n"));
            }
            (Some(journal), None) => {
                let (settled, skipped) = tally(journal);
                text.push_str(&format!(
                    "recovery: {settled} recovered, 0 failed, {skipped} skipped\n"
                ));
            }
            (None, None) => {}
        }
        if let Some(orphans) = self.orphans() {
            text.push_str(&orphan_line(
                orphans,
                self.requested.sweeps(),
                !self.uploads_unchecked,
            ));
            text.push('\n');
        }
        if let Some(puts) = self.puts() {
            text.push_str(&scan_line(puts));
            text.push('\n');
        }
        text
    }
}

/// Settle the journal and look at the leftovers, before anything else opens
/// the index.
///
/// Takes the raw [`MetadataDb`] on purpose: both halves mutate the journal and
/// the staging registry, and they run before the index is shared with the
/// cache and the engine, which is the only moment a `&mut` handle exists.
///
/// # Errors
///
/// A broken index (the journal or the staging registry cannot be read). A
/// bucket that does not answer is *not* an error: the pass records what it
/// could not do and the mount carries on.
pub async fn settle(
    db: &mut MetadataDb,
    store: Option<&dyn ObjectStore>,
    staging: &Path,
    recovery: Recovery,
    now: SystemTime,
    cancel: &CancellationToken,
) -> Result<StartupReport, CliError> {
    let mut report = StartupReport {
        requested: recovery,
        ..StartupReport::default()
    };
    if !recovery.settles() {
        return Ok(report);
    }

    let manager = RecoveryManager::new(RecoveryPolicy::default());
    let mut bucket = store;
    match manager.recover(db, store, now, cancel).await {
        Ok(journal) => report.journal = Some(journal),
        Err(error @ ConsistencyError::Storage(_)) => {
            // the endpoint is gone. the journal is left for the engine's own
            // scan (which reports per-operation failures instead of aborting)
            // and every remote step below is skipped rather than retried into
            // the same wall
            report.journal_failure = Some(error.to_string());
            report.uploads_unchecked = true;
            bucket = None;
        }
        Err(error) => return Err(error.into()),
    }

    let collector = OrphanCollector::new(staging);
    report.orphans = Some(
        match sweep(&collector, db, bucket, recovery.sweeps(), now, cancel).await {
            Ok(orphans) => orphans,
            // a bucket that does not answer costs the upload half of the sweep,
            // not the mount: the staged bytes on this disk are still worth
            // counting, and a volume has to come up offline
            Err(ConsistencyError::Storage(_)) => {
                report.uploads_unchecked = true;
                sweep(&collector, db, None, recovery.sweeps(), now, cancel).await?
            }
            Err(error) => return Err(error.into()),
        },
    );
    Ok(report)
}

/// One orphan pass, either way round.
async fn sweep(
    collector: &OrphanCollector,
    db: &mut MetadataDb,
    store: Option<&dyn ObjectStore>,
    remove: bool,
    now: SystemTime,
    cancel: &CancellationToken,
) -> Result<OrphanReport, ConsistencyError> {
    if remove {
        collector.collect(db, store, now, cancel).await
    } else {
        collector.scan(db, store, now, cancel).await
    }
}

/// What a journal pass settled, and what it deliberately left for a later one.
fn tally(report: &RecoveryReport) -> (usize, usize) {
    let mut settled = 0;
    let mut skipped = 0;
    for action in report.actions() {
        match action {
            RecoveryAction::AbandonedPending { .. }
            | RecoveryAction::ResumedUpload { .. }
            | RecoveryAction::DiscardedStaged { .. }
            | RecoveryAction::CleanedCommitted { .. }
            | RecoveryAction::AbortedStaleUpload { .. } => settled += 1,
            // an upload inside its grace is a slow part, not a corpse
            RecoveryAction::RetainedFreshUpload { .. }
            | RecoveryAction::RetainedUndatedUpload { .. } => skipped += 1,
        }
    }
    (settled, skipped)
}

/// One line about the leftovers: what they are, and what happened to them.
fn orphan_line(report: &OrphanReport, swept: bool, uploads_checked: bool) -> String {
    let unchecked = if uploads_checked {
        ""
    } else {
        ", uploads not checked (the bucket did not answer)"
    };
    if report.is_clean() {
        return format!("orphans: none{unchecked}");
    }
    if !swept {
        return format!(
            "orphans: {} (dry run; pass `s3drive mount --sweep` to remove them){unchecked}",
            describe_orphans(report.orphans())
        );
    }
    let mut line = format!(
        "orphans: removed {}{unchecked}",
        describe_orphans(report.removed())
    );
    let left = report.orphans().len() - report.removed().len();
    if left > 0 {
        // everything the sweep re-checked and found claimed after all
        line.push_str(&format!(", {left} left alone (still owed)"));
    }
    line
}

/// `2 files (8.0 KiB), 1 multipart upload`.
fn describe_orphans(orphans: &[Orphan]) -> String {
    let mut files = 0;
    let mut bytes = 0;
    let mut uploads = 0;
    for orphan in orphans {
        match orphan {
            Orphan::StagedBytes { size, .. } => {
                files += 1;
                bytes += size;
            }
            Orphan::MultipartUpload { .. } => uploads += 1,
        }
    }
    let mut parts = Vec::new();
    if files > 0 {
        parts.push(format!(
            "{} ({})",
            plural(files, "file", "files"),
            human_bytes(bytes)
        ));
    }
    if uploads > 0 {
        parts.push(plural(uploads, "multipart upload", "multipart uploads"));
    }
    parts.join(", ")
}

/// One line about the interrupted writes the engine's own scan settled.
fn scan_line(report: &ScanReport) -> String {
    let mut line = format!(
        "interrupted writes: {} examined, {} resumed, {} rolled back, {} cleaned, \
         {} conflicts, {} failed",
        report.examined,
        report.resumed.len(),
        report.rolled_back.len(),
        report.cleaned.len(),
        report.conflicts.len(),
        report.failed.len()
    );
    if !report.purged.is_empty() {
        line.push_str(&format!(", {} deleted", report.purged.len()));
    }
    if !report.deferred.is_empty() {
        line.push_str(&format!(", {} waiting on a delete", report.deferred.len()));
    }
    line
}

/// `1 file`, `2 files`.
fn plural(count: usize, one: &str, many: &str) -> String {
    format!("{count} {}", if count == 1 { one } else { many })
}

#[cfg(test)]
mod tests;
