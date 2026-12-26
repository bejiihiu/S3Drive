//! `pool catalog restore` from the control area in the bucket.
//!
//! A machine that lost its catalog has one thing left that says what the pool
//! committed: the control member's bucket. The mount writes one signed record per
//! committed operation and a snapshot every `[pool.metadata]
//! snapshot_every_mutations` (and again on a clean close). This pass reads that
//! bucket back into a catalog file:
//!
//! 1. read the newest snapshot and the records past its watermark under the chain
//!    key derived from the control member's sealed secret
//!    ([`ControlArea::read_for_restore`]);
//! 2. check the snapshot exactly as a local-file restore does — format, epoch,
//!    watermark — against the verified records, so a disagreement is exit `24`
//!    before anything is written;
//! 3. rebuild a fresh catalog file from the snapshot, and replay the records above
//!    its watermark onto it with the recovery pass's own settle decision.
//!
//! **Nothing is written until the bucket's side has passed every check.** A wrong
//! chain key or a tampered record fails at the first record that does not verify,
//! before the target file exists; a replay that fails outright removes the file it
//! started, so a restore still leaves either a catalog or nothing.
//!
//! **An existing catalog is never overwritten without `--force`.** A fresh path is
//! the default target (`pools/<pool>/catalog.db`); an existing file is refused with
//! the move-it-away / `--force` sentence. With `--force` the new file is built
//! beside the old one and the old one is kept as `<name>.bak`: replacing a catalog
//! is an operator's explicit decision, and the file it replaced is still the record
//! of what this machine wrote.
//!
//! **A missing sealed secret is the same answer the writer gave.** A control member
//! signed by the SDK's own chain has no key file, so no chain key exists and the
//! writer recorded nothing off-machine; this verb says that instead of inventing a
//! key. A key file that exists and will not open is an error from the same
//! derivation the mount uses ([`crate::engine::pool::fleet`]).

use std::path::PathBuf;
use std::sync::Arc;

use s3drive_catalog::federation::control::{ControlArea, ControlError};
use s3drive_catalog::federation::snapshot::{RestoreCheck, snapshot_check, snapshot_restore};
use s3drive_federation::recovery::{self, ReplayReport};
use tokio_util::sync::CancellationToken;

use super::error::PoolError;
use super::snapshot::{
    backup_path, disagreeable, remove_catalog_files, staged_path, swap_into_place,
};
use super::{Context, Report, load_document, pool_of, runtime, shown};
use crate::engine::{Layout, pool as assembly};
use crate::error::{CliError, Outcome};

/// `pool catalog restore <name> [--from-bucket] [--into PATH] [--dry-run] [--force]`.
pub(crate) fn from_bucket(
    context: &Context,
    name: &str,
    into: Option<PathBuf>,
    dry_run: bool,
    force: bool,
    adapters: &dyn assembly::Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let document = pool_of(&config, context, Some(name))?;
    let pool_name = document.name.clone();
    let layout = Layout::under(context.data_dir.clone());
    // one fleet, built the way the mount builds it: the control member's adapter
    // reads the bucket, and the same adapters become the store replay runs over
    let mut fleet =
        assembly::fleet(&document, &config, &layout, adapters).map_err(|error| match error {
            assembly::AssemblyError::Document(text) => CliError::Pool(PoolError::Document(text)),
            assembly::AssemblyError::Unavailable(text) => CliError::message(text),
        })?;
    let Some(key) = fleet.chain_key.take() else {
        return Err(CliError::message(format!(
            "pool {name} keeps no control records: the off-machine copy of the journal needs a \
             chain key, and the control member signs with the SDK's own chain, so there is no \
             sealed secret to derive one from. The local catalog is the only record of what \
             commits; restore from a snapshot file with `pool catalog restore {name} --from PATH` \
             instead"
        )));
    };
    let control_member = fleet.pool.metadata.control_member.as_str().to_owned();
    let control = fleet
        .members
        .iter()
        .find(|member| member.spec.id.as_str() == control_member)
        .ok_or_else(|| {
            CliError::message(format!(
                "the pool pins member {control_member:?} as the control member and the fleet has \
                 no adapter for it"
            ))
        })?;
    let store = Arc::clone(&control.store);
    let prefix = fleet.pool.reserved_prefix.trim_end_matches('/').to_owned();
    let target = into.unwrap_or_else(|| context.catalog_path(&pool_name));

    let rt = runtime()?;
    let reading = rt
        .block_on(ControlArea::read_for_restore(
            store,
            prefix.clone(),
            key,
            CancellationToken::new(),
        ))
        .map_err(control_error)?;
    let Some(reading) = reading else {
        return Err(CliError::message(format!(
            "the control area on member {control_member} under {prefix:?} holds no snapshot: the \
             records alone carry journal rows, not the catalog, so there is nothing to rebuild \
             from. A clean unmount, or a snapshot every [pool.metadata] \
             snapshot_every_mutations, writes one"
        )));
    };
    if reading.snapshot.pool != pool_name {
        return Err(CliError::message(format!(
            "the snapshot in the control area is of the pool {:?}, not {pool_name:?}; a restore \
             never renames a catalog",
            reading.snapshot.pool
        )));
    }

    let check = RestoreCheck {
        epoch: Some(&reading.snapshot.epoch),
        records: &reading.records,
    };
    // the same checks the local-file half runs, against verified records: a
    // contradicting record is exit 24 and nothing has been written yet
    snapshot_check(&reading.snapshot, &check).map_err(|error| disagreeable(&error))?;

    let existing = target.exists();
    if dry_run {
        let target_note = if existing {
            if force {
                format!(
                    "would be replaced; the old file is kept as {}",
                    shown(&backup_path(&target))
                )
            } else {
                format!(
                    "already holds a catalog; a real run refuses unless --force (then the old \
                     file is kept as {})",
                    shown(&backup_path(&target))
                )
            }
        } else {
            "free".to_owned()
        };
        return Ok(Report::done(would_restore(
            &target,
            &control_member,
            &prefix,
            &reading.snapshot,
            &reading.records,
            &target_note,
        )));
    }
    if existing && !force {
        return Err(CliError::message(format!(
            "{} already holds a catalog; a restore writes a fresh file only and will not overwrite \
             one. Move it away, pass --into another path, or pass --force to replace it (the old \
             file is kept as {})",
            shown(&target),
            shown(&backup_path(&target))
        )));
    }
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent)?;
    }
    // with --force the new file is built beside the old one and swapped in only
    // after the replay finished: a failure leaves the old catalog untouched
    let staged = existing.then(|| staged_path(&target));
    let work = staged.clone().unwrap_or_else(|| target.clone());
    let bytes = serde_json::to_vec(&reading.snapshot).map_err(|error| {
        CliError::message(format!(
            "the snapshot document could not be encoded for the restored file: {error}"
        ))
    })?;
    let restore_report = match snapshot_restore(&work, bytes.as_slice(), &check, context.now_ms) {
        Ok(report) => report,
        Err(error) => {
            remove_catalog_files(&work);
            return Err(disagreeable(&error));
        }
    };

    let work_for_replay = work.clone();
    let pool_for_replay = pool_name.clone();
    let replayed = rt.block_on(async move {
        let assembly = match assembly::assemble(
            &pool_for_replay,
            &document,
            work_for_replay,
            fleet,
            context.now_ms,
        ) {
            Ok(assembly) => assembly,
            Err(error) => return Err(error.to_string()),
        };
        recovery::replay(
            assembly.store(),
            &reading.records,
            reading.snapshot.seq,
            context.now_ms,
            CancellationToken::new(),
        )
        .await
        .map_err(|error| error.to_string())
    });
    let replay = match replayed {
        Ok(report) => report,
        Err(note) => {
            remove_catalog_files(&work);
            return Err(CliError::message(format!(
                "the snapshot was restored into {} but its control records could not be replayed: \
                 {note}; nothing was left at {}",
                shown(&work),
                shown(&target)
            )));
        }
    };
    let backup = if existing {
        swap_into_place(&work, &target)?
    } else {
        None
    };

    let mut text = format!(
        "pool:     {pool_name}\nrestored: {} from the control area on member {control_member} \
         (prefix {prefix})\n  catalog epoch {}, watermark seq {}, membership epoch {}\n  {} \
         members, {} live objects, {} copies, {} journal rows\n",
        shown(&target),
        restore_report.epoch,
        restore_report.seq,
        restore_report.membership_epoch,
        restore_report.members,
        restore_report.objects,
        restore_report.locations,
        restore_report.journal
    );
    if let Some(backup) = &backup {
        text.push_str(&format!(
            "note:     the catalog that was there is kept at {}\n",
            shown(backup)
        ));
    }
    text.push_str(&replay_text(&replay));
    text.push_str(
        "note:     the snapshot's format, epoch and watermark were checked against the control \
         records; every record's MAC chain verified with the key derived from the control \
         member's sealed secret; every replayed row was settled against its member's bytes (a \
         copy whose digest disagrees is refused, never adopted)\n",
    );
    let outcome = if replay.is_clean() {
        Outcome::DONE
    } else {
        Outcome::new(crate::EXIT_FAILURE)
    };
    Ok(Report { text, outcome })
}

fn replay_text(report: &ReplayReport) -> String {
    let skipped = if report.skipped > 0 {
        format!(", {} skipped", report.skipped)
    } else {
        String::new()
    };
    let mut text = format!(
        "replay:   {} control record(s) above the watermark, {} journal row(s): {} committed, {} \
         adopted, {} abandoned, {} left pending, {} failed{skipped}\n",
        report.records,
        report.rows,
        report.committed,
        report.adopted,
        report.abandoned,
        report.left_pending,
        report.failed
    );
    if report.cancelled {
        text.push_str("note:     the replay stopped on cancellation; what settled is settled\n");
    }
    for item in &report.items {
        text.push_str(&format!(
            "  seq {} {} {} -> {}: {}\n",
            item.seq,
            item.op.as_str(),
            item.key,
            item.decision.as_str(),
            item.detail
        ));
    }
    text
}

#[allow(clippy::too_many_arguments)]
fn would_restore(
    target: &std::path::Path,
    control_member: &str,
    prefix: &str,
    snapshot: &s3drive_catalog::federation::snapshot::SnapshotDoc,
    records: &[s3drive_catalog::federation::control::ControlRecord],
    target_note: &str,
) -> String {
    let rows: usize = records.iter().map(|record| record.rows.len()).sum();
    let locations: usize = snapshot
        .objects
        .iter()
        .map(|entry| entry.locations.len())
        .sum();
    format!(
        "pool:     {}\ndry run:  would restore {} from the control area on member {control_member} \
         (prefix {prefix})\n  snapshot watermark seq {}, catalog epoch {}, membership epoch {}\n  {} \
         members, {} live objects, {} copies, {} journal rows\n  replay:   {} control record(s) \
         above the watermark, {rows} journal row(s)\ntarget:   {target_note}\nnote:     dry run: \
         nothing was written -- no catalog file, no journal row, no member object\n",
        snapshot.pool,
        shown(target),
        snapshot.seq,
        snapshot.epoch,
        snapshot.membership_epoch,
        snapshot.members.len(),
        snapshot.objects.len(),
        locations,
        snapshot.journal.len(),
        records.len()
    )
}

/// A control-area refusal, with the shape the operator can act on.
fn control_error(error: ControlError) -> CliError {
    match error {
        ControlError::ChainBroken { seq } => CliError::message(format!(
            "the control records do not verify ({error}); the chain is broken at seq {seq}, so \
             nothing was restored. The records were signed with another chain key (the control \
             member's sealed secret was rotated or belongs to another machine), or a record was \
             edited, removed or reordered"
        )),
        ControlError::StaleEpoch { seq, .. } => {
            CliError::Pool(PoolError::CatalogDisagrees(format!(
                "the control record at seq {seq} belongs to another catalog epoch: {error}; the \
             snapshot and the records disagree, so nothing was restored"
            )))
        }
        other => CliError::message(format!("the control area could not be read: {other}")),
    }
}
