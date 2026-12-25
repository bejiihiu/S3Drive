//! `s3drive namespace`: what the local index knows, and what the bucket holds.
//!
//! Two verbs, two directions:
//!
//! - `namespace rebuild` walks the bucket and imports what the index does not
//!   know yet ([`s3drive_catalog::rebuild`]). This is how an existing bucket
//!   becomes a volume, and `mount --rebuild-index` runs the same pass before
//!   the drive letter exists.
//! - `namespace restore` rebuilds a managed tree from the catalog in the
//!   bucket ([`s3drive_catalog::restore()`]) — the recovery path when the local
//!   index is gone (a reinstall, a wiped `%ProgramData%`).
//!
//! Both work offline of the volume: they open the index file directly, so a
//! mount does not have to be running. They also refuse to pretend: a restore
//! into a tree that already exists is an error, and a rebuild that cannot
//! reach the bucket says so instead of reporting zero objects.
//!
//! Progress goes to stdout while a long rebuild runs, because a first import
//! of a real bucket is minutes of listings and a silent terminal looks dead.

use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use s3drive_catalog::{RebuildOptions, RebuildReport, RestoreReport};
use s3drive_config::Config;
use s3drive_metadata::{MetadataDb, NamespaceStore};
use s3drive_namespace::NamespaceMode;
use s3drive_storage::ObjectStore;
use tokio_util::sync::CancellationToken;

use crate::cli::NamespaceCommand;
use crate::config;
use crate::engine::{self, Layout};
use crate::error::{CliError, Outcome};
use crate::{EXIT_INCOMPLETE_STEPS, pick_mount, print_flushed};

/// `s3drive namespace <verb>`.
pub fn run(config_path: &Path, command: NamespaceCommand) -> Result<Outcome, CliError> {
    let config = config::load(config_path)?;
    match command {
        NamespaceCommand::Rebuild { name, json } => {
            rebuild_verb(config_path, &config, name.as_deref(), json)
        }
        NamespaceCommand::Restore { name } => restore_verb(config_path, &config, name.as_deref()),
    }
}

fn rebuild_verb(
    config_path: &Path,
    config: &Config,
    name: Option<&str>,
    json: bool,
) -> Result<Outcome, CliError> {
    let (name, mount) = pick_mount(config, config_path, name)?;
    let layout = Layout::machine();
    let mode = engine::namespace_mode(&name, &mount)?;
    let store = engine::open_store(&name, &mount, config)?;
    let mut index = open_index(&layout, &name, &mode)?;

    let runtime = runtime()?;
    let cancel = CancellationToken::new();
    let tripped = cancel.clone();
    runtime.spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        tripped.cancel();
    });

    let options = if json {
        RebuildOptions::new()
    } else {
        RebuildOptions::new().with_progress(25, |progress| {
            print_flushed(&format!(
                "  {} on {}, {} and {} so far\n",
                s3drive_catalog::count(progress.objects, "object", "objects"),
                s3drive_catalog::count(progress.pages, "page", "pages"),
                s3drive_catalog::count(progress.files, "file", "files"),
                s3drive_catalog::count(progress.dirs, "directory", "directories")
            ));
        })
    };
    let report = runtime.block_on(s3drive_catalog::rebuild(
        &mut index, store, &mode, options, cancel,
    ))?;

    if json {
        print_flushed(&format!("{}\n", rebuild_json(&name, &mode, &report)));
    } else {
        print_flushed(&format!("{name}: {}\n", report.render()));
        if mode.is_managed() {
            print_flushed(
                "  managed mounts import nothing from a key walk: their keys are IDs, not paths.\n  \
                 `s3drive namespace restore` rebuilds the tree from the catalog in the bucket.\n",
            );
        }
    }
    Ok(if report.cancelled {
        Outcome::new(EXIT_INCOMPLETE_STEPS)
    } else {
        Outcome::DONE
    })
}

fn restore_verb(
    config_path: &Path,
    config: &Config,
    name: Option<&str>,
) -> Result<Outcome, CliError> {
    let (name, mount) = pick_mount(config, config_path, name)?;
    let layout = Layout::machine();
    let mode = engine::namespace_mode(&name, &mount)?;
    let store = engine::open_store(&name, &mount, config)?;
    let mut index = open_index(&layout, &name, &mode)?;

    let runtime = runtime()?;
    let report = runtime.block_on(s3drive_catalog::restore(
        &mut index,
        store.as_ref(),
        &mode,
        CancellationToken::new(),
    ))?;

    print_flushed(&format!("{name}: {}\n", restore_line(&report)));
    Ok(Outcome::DONE)
}

/// One rebuild, for a caller that already has the index and the store open
/// (`mount --rebuild-index`).
///
/// # Errors
///
/// anything the pass refuses: a storage failure, an index this build cannot
/// write, or the mount token tripping mid-pass.
pub async fn rebuild_into(
    index: &mut dyn NamespaceStore,
    store: Arc<dyn ObjectStore>,
    mode: &NamespaceMode,
    progress: bool,
    cancel: &CancellationToken,
) -> Result<RebuildReport, CliError> {
    let options = if progress {
        RebuildOptions::new().with_progress(25, |progress| {
            print_flushed(&format!(
                "  {} on {}, {} and {} so far\n",
                s3drive_catalog::count(progress.objects, "object", "objects"),
                s3drive_catalog::count(progress.pages, "page", "pages"),
                s3drive_catalog::count(progress.files, "file", "files"),
                s3drive_catalog::count(progress.dirs, "directory", "directories")
            ));
        })
    } else {
        RebuildOptions::new()
    };
    Ok(s3drive_catalog::rebuild(index, store, mode, options, cancel.child_token()).await?)
}

/// The index file for one mount, created if this is the first run.
fn open_index(layout: &Layout, name: &str, mode: &NamespaceMode) -> Result<MetadataDb, CliError> {
    std::fs::create_dir_all(layout.mount_dir(name))?;
    Ok(MetadataDb::open(
        &layout.index(name),
        mode.clone(),
        SystemTime::now(),
    )?)
}

fn runtime() -> Result<tokio::runtime::Runtime, CliError> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| CliError::message(format!("the local runtime could not start: {error}")))
}

/// The line a restore prints.
fn restore_line(report: &RestoreReport) -> String {
    let source = match report.source {
        s3drive_catalog::RestoreSource::Snapshot => "the snapshot",
        s3drive_catalog::RestoreSource::Entries => "the per-entry records",
    };
    let entries = report.entries as u64;
    let files = report.files as u64;
    let dirs = report.dirs as u64;
    format!(
        "restored {} from {source}: {} and {} now resolve; data objects were not touched",
        s3drive_catalog::count(entries, "entry", "entries"),
        s3drive_catalog::count(files, "file", "files"),
        s3drive_catalog::count(dirs, "directory", "directories")
    )
}

/// The same report as a JSON object, for a script.
fn rebuild_json(name: &str, mode: &NamespaceMode, report: &RebuildReport) -> String {
    let document = serde_json::json!({
        "mount": name,
        "mode": if mode.is_managed() { "managed" } else { "native" },
        "pages": report.pages,
        "objects": report.objects,
        "files": report.files,
        "dirs": report.dirs,
        "already_known": report.already_known,
        "service": report.service,
        "foreign": report.foreign,
        "unsafe_names": report.unsafe_names,
        "unsafe_examples": report.unsafe_examples,
        "cancelled": report.cancelled,
    });
    serde_json::to_string_pretty(&document).unwrap_or_else(|error| {
        // the value is built from owned scalars, so this cannot fire; saying
        // something readable beats an empty line if it ever does
        format!("{{\"error\":\"report could not be rendered: {error}\"}}")
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn the_restore_line_names_the_source_and_the_counts() {
        let report = RestoreReport {
            source: s3drive_catalog::RestoreSource::Snapshot,
            entries: 3,
            files: 1,
            dirs: 2,
        };
        let line = restore_line(&report);
        assert!(line.contains("3 entries from the snapshot"), "{line}");
        assert!(line.contains("1 file and 2 directories"), "{line}");
        assert!(line.contains("not touched"), "{line}");
    }

    #[test]
    fn the_json_report_carries_the_numbers_a_script_reads() {
        let mode =
            s3drive_namespace::NamespaceMode::Managed(s3drive_namespace::ManagedConfig::default());
        let report = RebuildReport {
            pages: 2,
            objects: 9,
            files: 8,
            dirs: 1,
            ..RebuildReport::default()
        };
        let json: serde_json::Value =
            serde_json::from_str(&rebuild_json("work", &mode, &report)).unwrap();
        assert_eq!(json["mount"], "work");
        assert_eq!(json["mode"], "managed");
        assert_eq!(json["objects"], 9);
        assert_eq!(json["cancelled"], false);
    }
}
