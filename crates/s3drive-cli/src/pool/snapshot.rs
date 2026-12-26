//! `s3drive pool catalog snapshot|restore`: the local-file halves, and the
//! dispatch that sends a restore to the bucket when no local file was named.
//!
//! A snapshot is the whole catalog as one portable document -- members, live
//! objects with their copies, and the journal tail -- and the crate that writes
//! and reads it is `s3drive-catalog`'s (`snapshot_write`, `snapshot_restore`).
//! What lives here is the decision an operator makes: which file, which catalog,
//! and what happens when the two disagree.
//!
//! **A restore only ever writes a fresh file unless `--force` says otherwise.** That
//! is the crate's rule and it is the right one: an existing path might be the catalog
//! the operator is trying to recover, and overwriting it would lose the thing the
//! snapshot was a backup of. So when the target exists, this command compares the
//! snapshot against the journal that machine already holds and refuses with **exit
//! 24** if the snapshot and the journal disagree about any row they share; if they
//! agree, it says the file is in the way and how to move it. With `--force` the new
//! file is built beside the old one and the old one is kept as `<name>.bak`: a
//! replacement the operator asked for, never a silent loss of the previous catalog.
//!
//! The witness this half *has* is the local catalog's journal. A restore with no
//! `--from` (or with `--from-bucket`) is not this half: `pool::restore` reads the
//! control area in the bucket, checks the snapshot against the signed records past
//! its watermark, and replays them. This file keeps the local-file path honest about
//! what it does not check.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::path::{Path, PathBuf};

use s3drive_catalog::federation::snapshot::{
    RestoreCheck, RestoreReport, SnapshotDoc, SnapshotError, SnapshotReport, snapshot_check,
    snapshot_read, snapshot_restore, snapshot_write,
};

use super::catalog::Catalog;
use super::command::CatalogCommand;
use super::error::PoolError;
use super::{Context, Report, pool_of_document, shown};
use crate::engine::pool::Adapters;
use crate::error::CliError;

/// `pool catalog ...`.
pub(crate) fn run(
    context: &Context,
    command: CatalogCommand,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    match command {
        CatalogCommand::Snapshot { name, out } => snapshot(context, &name, out),
        CatalogCommand::Restore {
            name,
            from,
            from_bucket: _,
            into,
            dry_run,
            force,
        } => match from {
            Some(from) => restore_local(context, &name, &from, into, dry_run, force),
            // no --from is the bucket: `--from-bucket` is the same choice said
            // out loud for a script
            None => super::restore::from_bucket(context, &name, into, dry_run, force, adapters),
        },
    }
}

/// `pool catalog snapshot <name>`: write the catalog as one document.
fn snapshot(context: &Context, name: &str, out: Option<PathBuf>) -> Result<Report, CliError> {
    let pool = pool_of_document(context, Some(name))?;
    let path = context.catalog_path(&pool.name);
    let Some(catalog) = Catalog::open(&path)? else {
        return Err(CliError::message(format!(
            "there is no pool catalog at {}; nothing has mounted {:?} on this machine, so there is \
             nothing to snapshot",
            shown(&path),
            pool.name
        )));
    };
    let seq = catalog.seq()?;
    let out = out.unwrap_or_else(|| default_snapshot_path(&path, seq));
    if let Some(parent) = out.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut sink = BufWriter::new(File::create(&out)?);
    let report = snapshot_write(catalog.connection(), &mut sink).map_err(|error| {
        CliError::message(format!(
            "the catalog at {} could not be written to {}: {error}",
            shown(&path),
            shown(&out)
        ))
    })?;
    sink.flush()?;
    Ok(Report::done(text(&out, &report, &pool.name)))
}

fn default_snapshot_path(catalog: &Path, seq: u64) -> PathBuf {
    let name = format!("snapshot-{seq}.json");
    catalog.with_file_name(name)
}

fn text(out: &Path, report: &SnapshotReport, pool: &str) -> String {
    format!(
        "pool:     {pool}\nsnapshot: {} (watermark seq {}, format {})\n  {} members, {} live objects, \
         {} copies, {} journal rows\nnote:     this file is the catalog. The control area in the \
         bucket (the lock and the off-machine recovery records) is written by a mount: one record \
         per committed operation, a snapshot every [pool.metadata] snapshot_every_mutations, and a \
         snapshot again on a clean close. This command reads the local file only and checks \
         nothing against the bucket\n",
        shown(out),
        report.seq,
        s3drive_catalog::federation::schema::FORMAT_VERSION,
        report.members,
        report.objects,
        report.locations,
        report.journal
    )
}

/// `pool catalog restore <name> --from FILE`.
fn restore_local(
    context: &Context,
    name: &str,
    from: &Path,
    into: Option<PathBuf>,
    dry_run: bool,
    force: bool,
) -> Result<Report, CliError> {
    let pool = pool_of_document(context, Some(name))?;
    let target = into.unwrap_or_else(|| context.catalog_path(&pool.name));

    let doc = snapshot_read(File::open(from).map_err(|error| {
        CliError::message(format!("{} could not be opened: {error}", shown(from)))
    })?)
    .map_err(|error| disagreeable(&error))?;
    doc.check_format().map_err(|error| disagreeable(&error))?;
    if doc.pool != pool.name {
        return Err(CliError::message(format!(
            "{} is a snapshot of the pool {:?}, not {:?}; a restore never renames a catalog",
            shown(from),
            doc.pool,
            pool.name
        )));
    }

    let existing = target.exists();
    if existing && !force {
        // the one witness this half has: the journal this machine already holds
        if let Some(catalog) = Catalog::open(&target)? {
            compare_journal(&catalog, &doc, from, &target)?;
        }
        let message = format!(
            "{} already holds a catalog, and it agrees about the {} journal rows the snapshot \
             carries -- but a restore only writes a fresh file: move the old one away (it is the \
             record of what this machine wrote) and run this again, or pass --force to replace \
             it (the old file is kept as {})",
            shown(&target),
            doc.journal.len(),
            shown(&backup_path(&target))
        );
        if !dry_run {
            return Err(CliError::message(message));
        }
        snapshot_check(&doc, &RestoreCheck::bare()).map_err(|error| disagreeable(&error))?;
        return Ok(Report::done(would_restore(
            &target,
            from,
            &doc,
            Some(&format!("would refuse unless --force: {message}")),
        )));
    }

    if dry_run {
        snapshot_check(&doc, &RestoreCheck::bare()).map_err(|error| disagreeable(&error))?;
        let target_note = existing.then(|| {
            format!(
                "would be replaced by --force; the old file is kept as {}",
                shown(&backup_path(&target))
            )
        });
        return Ok(Report::done(would_restore(
            &target,
            from,
            &doc,
            target_note.as_deref(),
        )));
    }

    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let work = if existing {
        staged_path(&target)
    } else {
        target.clone()
    };
    let report = snapshot_restore(
        &work,
        File::open(from).map_err(|error| {
            CliError::message(format!("{} could not be opened: {error}", shown(from)))
        })?,
        &RestoreCheck::bare(),
        context.now_ms,
    )
    .map_err(|error| disagreeable(&error))?;
    let backup = if existing {
        swap_into_place(&work, &target)?
    } else {
        None
    };
    Ok(Report::done(restored(
        &target,
        from,
        &report,
        &pool.name,
        backup.as_deref(),
    )))
}

/// Refuse a snapshot that contradicts the journal the target already holds: the one
/// disagreement that gets its own code (24).
fn compare_journal(
    catalog: &Catalog,
    doc: &SnapshotDoc,
    from: &Path,
    target: &Path,
) -> Result<(), CliError> {
    let held: BTreeMap<u64, _> = catalog
        .journal_upto(doc.seq)?
        .into_iter()
        .map(|row| (row.seq, row))
        .collect();
    for row in &doc.journal {
        if let Some(mine) = held.get(&row.seq)
            && mine != row
        {
            return Err(CliError::Pool(PoolError::CatalogDisagrees(format!(
                "the snapshot at {} says seq {} is one row and the journal in {} says it is \
                 another; restoring would replace a record this machine already holds, so \
                 nothing was written. `pool catalog snapshot` the current catalog first and \
                 compare the two documents",
                shown(from),
                row.seq,
                shown(target)
            ))));
        }
    }
    Ok(())
}

fn restored(
    target: &Path,
    from: &Path,
    report: &RestoreReport,
    pool: &str,
    backup: Option<&Path>,
) -> String {
    let backup_line = backup.map_or_else(String::new, |backup| {
        format!(
            "note:     the catalog that was there is kept at {}\n",
            shown(backup)
        )
    });
    format!(
        "pool:     {pool}\nrestored: {} from {}\n  catalog epoch {}, watermark seq {}, membership \
         epoch {}\n  {} members, {} live objects, {} copies, {} journal rows\n{backup_line}note:     \
         the document was checked against itself; this local-file half reads no bucket and \
         replays no control records -- use `pool catalog restore {pool} --from-bucket` to rebuild \
         from the control area\n",
        shown(target),
        shown(from),
        report.epoch,
        report.seq,
        report.membership_epoch,
        report.members,
        report.objects,
        report.locations,
        report.journal
    )
}

fn would_restore(
    target: &Path,
    from: &Path,
    doc: &SnapshotDoc,
    target_note: Option<&str>,
) -> String {
    let notes = target_note.map_or_else(String::new, |note| format!("target:   {note}\n"));
    format!(
        "pool:     {}\nwould restore: {} from {}\n  catalog epoch {}, watermark seq {}, membership \
         epoch {}\n  {} members, {} live objects, {} copies, {} journal rows\n{notes}note:     dry \
         run: nothing was written -- no catalog file, no journal row\n",
        doc.pool,
        shown(target),
        shown(from),
        doc.epoch,
        doc.seq,
        doc.membership_epoch,
        doc.members.len(),
        doc.objects.len(),
        doc.objects
            .iter()
            .map(|entry| entry.locations.len())
            .sum::<usize>(),
        doc.journal.len()
    )
}

/// A snapshot refusal, with the code the disagreement case gets.
///
/// `SnapshotDisagrees` is the one refusal with its own code (24): the bucket (or,
/// here, the local journal) knows a row the document does not. Everything else a
/// restore refuses is a document this build cannot rebuild, which is a plain
/// failure and says so in its own words.
pub(super) fn disagreeable(error: &SnapshotError) -> CliError {
    match error {
        SnapshotError::SnapshotDisagrees { .. } => {
            CliError::Pool(PoolError::CatalogDisagrees(error.to_string()))
        }
        other => CliError::message(format!("the snapshot was refused: {other}")),
    }
}

/// A sibling path beside the target that no restore has used yet.
pub(super) fn staged_path(target: &Path) -> PathBuf {
    let name = target
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("catalog.db");
    let parent = target.parent().unwrap_or_else(|| Path::new("."));
    for attempt in 0..1000u32 {
        let candidate = parent.join(format!(".{name}.restore-{}-{attempt}", std::process::id()));
        if !candidate.exists() {
            return candidate;
        }
    }
    parent.join(format!(".{name}.restore-{}", std::process::id()))
}

/// Where an existing catalog is kept when `--force` replaces it.
pub(super) fn backup_path(target: &Path) -> PathBuf {
    let name = target
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("catalog.db");
    target.with_file_name(format!("{name}.bak"))
}

/// Remove a catalog file and the sidecars sqlite keeps beside it.
pub(super) fn remove_catalog_files(path: &Path) {
    let _ = std::fs::remove_file(path);
    for suffix in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(sidecar(path, suffix));
    }
}

fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}

/// Put `staged` where `target` lives. An existing target (and its sqlite sidecars)
/// is moved to `<name>.bak` first; a failed replacement puts it back.
///
/// Returns the backup path when there was a file to keep.
pub(super) fn swap_into_place(staged: &Path, target: &Path) -> Result<Option<PathBuf>, CliError> {
    if !target.exists() {
        std::fs::rename(staged, target)?;
        return Ok(None);
    }
    let backup = backup_path(target);
    if let Err(error) = move_aside(target, &backup) {
        remove_catalog_files(staged);
        return Err(CliError::message(format!(
            "the catalog at {} could not be moved aside to {}: {error}; nothing was replaced",
            shown(target),
            shown(&backup)
        )));
    }
    if let Err(error) = std::fs::rename(staged, target) {
        let _ = move_aside(&backup, target);
        remove_catalog_files(staged);
        return Err(CliError::message(format!(
            "the restored catalog could not be moved to {}: {error}; the catalog that was there is \
             untouched",
            shown(target)
        )));
    }
    Ok(Some(backup))
}

/// Move a catalog file and its `-wal`/`-shm` sidecars from one path to another,
/// replacing an older copy of the destination if one is there.
fn move_aside(from: &Path, to: &Path) -> std::io::Result<()> {
    for suffix in ["", "-wal", "-shm"] {
        let source = if suffix.is_empty() {
            from.to_path_buf()
        } else {
            sidecar(from, suffix)
        };
        let destination = if suffix.is_empty() {
            to.to_path_buf()
        } else {
            sidecar(to, suffix)
        };
        if destination.exists() {
            std::fs::remove_file(&destination)?;
        }
        if source.exists() {
            std::fs::rename(&source, &destination)?;
        }
    }
    Ok(())
}
