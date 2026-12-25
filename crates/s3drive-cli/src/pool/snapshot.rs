//! `s3drive pool catalog snapshot|restore`: the local-file halves.
//!
//! A snapshot is the whole catalog as one portable document -- members, live
//! objects with their copies, and the journal tail -- and the crate that writes
//! and reads it is `s3drive-catalog`'s (`snapshot_write`, `snapshot_restore`).
//! What lives here is the decision an operator makes: which file, which catalog,
//! and what happens when the two disagree.
//!
//! **A restore only ever writes a fresh file.** That is the crate's rule and it is
//! the right one: an existing path might be the catalog the operator is trying to
//! recover, and overwriting it would lose the thing the snapshot was a backup of.
//! So when the target exists, this command compares the snapshot against the
//! journal that machine already holds and refuses with **exit 24** if the
//! snapshot and the journal disagree about any row they share; if they agree, it
//! says the file is in the way and how to move it.
//!
//! The witness this half *has* is the local catalog's journal. The control records
//! in the bucket are the mount's witness, and nothing here reads a bucket -- the
//! report says so, because a restore that pretends to have checked the control
//! area would be the exact lie this product cannot afford.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::path::{Path, PathBuf};

use s3drive_catalog::federation::snapshot::{
    RestoreCheck, RestoreReport, SnapshotError, SnapshotReport, snapshot_read, snapshot_restore,
    snapshot_write,
};

use super::catalog::Catalog;
use super::command::CatalogCommand;
use super::error::PoolError;
use super::{Context, Report, pool_of_document, shown};
use crate::error::CliError;

/// `pool catalog ...`.
pub(crate) fn run(context: &Context, command: CatalogCommand) -> Result<Report, CliError> {
    match command {
        CatalogCommand::Snapshot { name, out } => snapshot(context, &name, out),
        CatalogCommand::Restore { name, from, into } => restore(context, &name, &from, into),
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
fn restore(
    context: &Context,
    name: &str,
    from: &Path,
    into: Option<PathBuf>,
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

    // the one witness this half has: the journal this machine already holds
    if let Some(catalog) = Catalog::open(&target)? {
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
                    shown(&target)
                ))));
            }
        }
        return Err(CliError::message(format!(
            "{} already holds a catalog, and they agree about the {} journal rows the snapshot \
             carries -- but a restore only writes a fresh file: move the old one away (it is the \
             record of what this machine wrote) and run this again",
            shown(&target),
            doc.journal.len()
        )));
    }

    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let report = snapshot_restore(
        &target,
        File::open(from).map_err(|error| {
            CliError::message(format!("{} could not be opened: {error}", shown(from)))
        })?,
        &RestoreCheck::bare(),
        context.now_ms,
    )
    .map_err(|error| disagreeable(&error))?;
    Ok(Report::done(restored(&target, from, &report, &pool.name)))
}

fn restored(target: &Path, from: &Path, report: &RestoreReport, pool: &str) -> String {
    format!(
        "pool:     {pool}\nrestored: {} from {}\n  catalog epoch {}, watermark seq {}, membership \
         epoch {}\n  {} members, {} live objects, {} copies, {} journal rows\nnote:     the document \
         was checked against itself, and nothing here read the bucket. A mount writes the control \
         records and snapshots to the bucket, but this build has no pass that replays them into a \
         restored catalog, so a snapshot taken here cannot detect a bucket that moved past it\n",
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

/// A snapshot refusal, with the code the design gives the disagreement case.
///
/// `SnapshotDisagrees` is the one refusal with its own code (24): the bucket (or,
/// here, the local journal) knows a row the document does not. Everything else a
/// restore refuses is a document this build cannot rebuild, which is a plain
/// failure and says so in its own words.
fn disagreeable(error: &SnapshotError) -> CliError {
    match error {
        SnapshotError::SnapshotDisagrees { .. } => {
            CliError::Pool(PoolError::CatalogDisagrees(error.to_string()))
        }
        other => CliError::message(format!("the snapshot was refused: {other}")),
    }
}
