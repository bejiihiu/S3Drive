//! `s3drive pool migrate`: the offline v2 -> v3 whole-object converter.
//!
//! Wiring only: the converter itself is `s3drive_chunk::migrate_v2` (T32). This
//! verb loads the document, builds the same fleet the mount uses, derives the
//! control chain key from the control member's sealed secret, hands the engine
//! the request and prints its report.
//!
//! Exit codes: 0 completed, a clean dry run or a budget stop with no failures;
//! 25 at least one file failed, stayed incomplete or was left over; 26 a
//! precondition/refusal (removed config keys, `attach`, v1 catalog, a live
//! mount holding the lock, cancelled).

use std::sync::Arc;
use std::time::SystemTime;

use s3drive_catalog::federation::control::MacKey;
use s3drive_chunk::{
    ChunkPolicy, MigrateError, MigrateOptions, MigratePaths, MigrateReport, MigrateRequest,
    dedup_key_from_chain_key, migrate_v2,
};
use s3drive_metadata::{MetadataDb, NamespaceStore};
use s3drive_namespace::{EntryId, NamespaceMode};
use s3drive_pool::PiecePlacement;
use tokio_util::sync::CancellationToken;

use super::command::MigrateArgs;
use super::error::PoolError;
use super::{Context, Report, load_document, pool_of};
use crate::engine::pool::{Adapters, AssemblyError};
use crate::engine::{Layout, pool as assembly};
use crate::error::{CliError, Outcome};

/// `pool migrate <name> [--dry-run] [--max-bytes BYTES] [--resume]`.
pub(crate) fn run(
    context: &Context,
    args: &MigrateArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let document = pool_of(&config, context, Some(&args.name))?;
    let layout = Layout::under(context.data_dir.clone());
    let built =
        assembly::fleet(&document, &config, &layout, adapters).map_err(|error| match error {
            AssemblyError::Document(text) => CliError::Pool(PoolError::Document(text)),
            AssemblyError::Refused(text) => CliError::Pool(PoolError::ChunkRefusal(text)),
            AssemblyError::Unavailable(text) => CliError::message(text),
        })?;
    let policy = ChunkPolicy::from_section(&document.chunks);
    let limits = assembly::limits_of(&document);
    let placement: Arc<dyn PiecePlacement> =
        Arc::new(assembly::placement_of(&built.pool, 1).map_err(|error| {
            CliError::Pool(PoolError::Document(format!(
                "the pool's placement rules cannot be used: {error}"
            )))
        })?);
    let dedup_key = policy
        .dedup
        .then(|| dedup_key_from_chain_key(&built.chain_key));
    let paths = mount_paths(context, &document.name, &layout)?;
    let pool_dir = layout.pool_dir(&document.name);
    let options = MigrateOptions {
        dry_run: args.dry_run,
        max_bytes: args.max_bytes,
        resume: args.resume,
    };
    let runtime = super::runtime()?;
    let result = runtime.block_on(migrate_v2(
        MigrateRequest {
            pool_name: &document.name,
            pool_dir: &pool_dir,
            fleet: Arc::clone(&built.fleet),
            placement,
            policy,
            limits,
            chain_key: MacKey::new(built.chain_key),
            dedup_key,
            paths: paths.as_ref().map(|paths| paths as &dyn MigratePaths),
        },
        &options,
        context.now_ms,
        CancellationToken::new(),
    ));
    let report = result.map_err(migrate_error)?;
    let outcome = outcome_of(&report);
    Ok(Report {
        text: render(&report),
        outcome,
    })
}

/// A migration refusal with the exit code the operator can act on.
fn migrate_error(error: MigrateError) -> CliError {
    match error {
        MigrateError::Precondition(_)
        | MigrateError::Locked(_)
        | MigrateError::Cancelled
        | MigrateError::Legacy(_) => CliError::Pool(PoolError::ChunkRefusal(error.to_string())),
        other => CliError::integrity(format!("the migration stopped: {other}")),
    }
}

/// What the process leaves with: failures and leftovers are integrity findings,
/// a budget stop with nothing failed is a clean partial run.
fn outcome_of(report: &MigrateReport) -> Outcome {
    if report.dry_run {
        return Outcome::DONE;
    }
    let failed = !report.failures.is_empty() || !report.incomplete.is_empty();
    let blocked = report.remaining > 0 && !report.budget_stopped;
    if failed || blocked {
        Outcome::new(super::error::EXIT_INTEGRITY)
    } else {
        Outcome::DONE
    }
}

/// The mount-index path resolver for `[pool.chunks].rules`: read-only lookup
/// when the mount has an index already, `None` when it has none (the default
/// protection applies, as the engine's own docs say).
fn mount_paths(
    context: &Context,
    pool_name: &str,
    layout: &Layout,
) -> Result<Option<MountPaths>, CliError> {
    let _ = context;
    let managed = assembly::pool_namespace()?;
    let data_prefix = managed.data_prefix();
    let index_path = layout.index(pool_name);
    if !index_path.is_file() {
        return Ok(None);
    }
    let mode = NamespaceMode::Managed(managed);
    let index = MetadataDb::open(&index_path, mode, SystemTime::now()).ok();
    Ok(Some(MountPaths {
        index: std::sync::Mutex::new(index),
        data_prefix,
    }))
}

struct MountPaths {
    index: std::sync::Mutex<Option<MetadataDb>>,
    data_prefix: String,
}

impl MigratePaths for MountPaths {
    fn logical_path(&self, file_key: &str) -> Option<String> {
        let id = file_key.strip_prefix(self.data_prefix.as_str())?;
        let id: EntryId = id.parse().ok()?;
        let guard = self.index.lock().ok()?;
        let path = guard.as_ref()?.path_of(id).ok()?;
        let posix = path.to_posix();
        (!posix.is_empty()).then_some(posix)
    }
}

fn render(report: &MigrateReport) -> String {
    let mode = if report.dry_run {
        "dry run (nothing was written)"
    } else if report.renamed {
        "migrated; catalog.db is now the v3 chunk catalog (v2 kept as catalog.v2.bak)"
    } else {
        "partial run; the old catalog is untouched"
    };
    let mut out = format!(
        "pool:      {}\nmode:      {mode}\nepoch:     {}\n",
        report.pool_name,
        if report.epoch.is_empty() {
            "not created yet"
        } else {
            report.epoch.as_str()
        }
    );
    out.push_str(&format!(
        "objects:   {} total, {} migrated, {} already done, {} without copies\n",
        report.objects_total,
        report.objects_migrated,
        report.objects_already,
        report.skipped_no_copies
    ));
    out.push_str(&format!(
        "bytes:     {} read, {} written\n",
        super::bytes_of(Some(report.bytes_read)),
        super::bytes_of(Some(report.bytes_written))
    ));
    out.push_str(&format!(
        "pieces:    {} chunks, {} pieces\n",
        report.chunks, report.pieces
    ));
    out.push_str(&format!(
        "old:       {} copies deleted, {} left\n",
        report.old_copies_deleted, report.old_copies_left
    ));
    out.push_str(&format!(
        "remaining: {}{}\n",
        report.remaining,
        if report.budget_stopped {
            " (stopped at the byte budget)"
        } else {
            ""
        }
    ));
    out.push_str(&format!(
        "lock:      {}\n",
        if report.lock_released {
            "released"
        } else {
            "was not held"
        }
    ));
    if !report.estimates.is_empty() {
        out.push_str("estimates:\n");
        for estimate in &report.estimates {
            out.push_str(&format!(
                "  {:<9} {} objects, {} read, {} written, {} chunks, {} pieces\n",
                estimate.protection,
                estimate.objects,
                super::bytes_of(Some(estimate.bytes_read)),
                super::bytes_of(Some(estimate.bytes_written)),
                estimate.chunks,
                estimate.pieces
            ));
        }
    }
    if !report.failures.is_empty() {
        out.push_str("failures:\n");
        for failure in &report.failures {
            out.push_str(&format!("  {}: {}\n", failure.file_key, failure.reason));
        }
    }
    if !report.incomplete.is_empty() {
        out.push_str("incomplete (old copies left behind):\n");
        for incomplete in &report.incomplete {
            out.push_str(&format!(
                "  {}: {}\n",
                incomplete.file_key, incomplete.reason
            ));
        }
    }
    if report.renamed {
        out.push_str(
            "next:      mount the pool again; run `s3drive pool rebuild-index`, then \
             `s3drive pool catalog snapshot` (old snapshots are not restorable in v3); \
             `s3drive pool verify --deep` confirms the new pieces\n",
        );
    }
    out
}
