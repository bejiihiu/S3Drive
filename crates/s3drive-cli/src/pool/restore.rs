//! `pool catalog restore --from-bucket`: rebuild a chunk catalog from the
//! control member.
//!
//! A machine that lost its catalog has one thing left that says what the pool
//! committed: the signed catalog snapshot and the keyed journal chain on the
//! pinned control member. This verb finds the snapshot envelope's epoch, builds
//! the control plane over it with the chain key derived from the control
//! member's sealed secret, and hands the rebuild to `s3drive_transaction`'s
//! `restore`, which verifies the MAC/epoch/sha, replays the records above the
//! watermark and cross-checks manifests, refs, pieces and the piece objects on
//! the members (HEAD through the fleet's prefix-applied member views) before
//! writing a fresh catalog file.
//!
//! **An existing catalog is never overwritten without `--force`.** With
//! `--force` the transaction layer keeps the old file as `<path>.bak` and swaps
//! the fresh one in. `--dry-run` validates and writes nothing.
//!
//! Exit codes: 0 restored (or a clean dry run), 24 snapshot/records/manifest or
//! a piece object disagree, 25 a manifest or digest failed verification, 1 a
//! plain refusal (an existing target without `--force`, no snapshot at all, an
//! unreachable control member or a member whose piece object could not be
//! HEADed).

use std::path::PathBuf;
use std::sync::Arc;

use s3drive_catalog::pool::control::MacKey;
use s3drive_core::{ByteRange, ObjectKey};
use s3drive_storage::{GetRangeRequest, ObjectStore, StorageError};
use s3drive_transaction::{
    ChunkControlPlane, ControlError, RestoreOptions, RestoreReport, TxnError, restore,
};
use tokio_util::sync::CancellationToken;

use super::error::PoolError;
use super::{Context, Report, load_document, pool_of, runtime, shown};
use crate::engine::{Layout, pool as assembly};
use crate::error::CliError;

/// `pool catalog restore <name> [--into PATH] [--dry-run] [--force]`.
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
    let built =
        assembly::fleet(&document, &config, &layout, adapters).map_err(|error| match error {
            assembly::AssemblyError::Document(text) => CliError::Pool(PoolError::Document(text)),
            assembly::AssemblyError::Refused(text) => CliError::Pool(PoolError::ChunkRefusal(text)),
            assembly::AssemblyError::Unavailable(text) => CliError::message(text),
        })?;
    let control = Arc::clone(&built.control_store);
    let prefix = built.pool.reserved_prefix.trim_end_matches('/').to_owned();
    let target = into.unwrap_or_else(|| context.catalog_path(&pool_name));
    let runtime = runtime()?;

    // the snapshot envelope carries the epoch; the control plane checks every
    // record and the envelope itself against the epoch it is built with
    let epoch = match snapshot_epoch(&runtime, &control, &prefix)? {
        Some(epoch) => epoch,
        None => {
            // let the restore answer the canonical refusal: a legacy snapshot is
            // `LegacySnapshotUnsupported`, an empty control area is
            // `NoCatalogSnapshot`
            "00000000-0000-4000-8000-000000000000".to_owned()
        }
    };
    let plane = ChunkControlPlane::new(control, &prefix, epoch, MacKey::new(built.chain_key))
        .map_err(|error| {
            CliError::message(format!(
                "the chunk control plane could not be built from prefix {prefix:?}: {error}"
            ))
        })?;
    let mut options = RestoreOptions::new(pool_name.clone(), context.now_ms);
    // the fleet's member views carry the member prefix exactly once; restore
    // HEADs every pinned chunk's piece object through the member that holds it
    for member in &built.members {
        options = options.with_member(member.spec.id.as_str(), Arc::clone(&member.store));
    }
    if dry_run {
        options = options.dry_run();
    }
    if force {
        options = options.force();
    }
    let report = runtime
        .block_on(restore(&target, &plane, &options, CancellationToken::new()))
        .map_err(|error| restore_error(&target, error))?;
    Ok(Report::done(text(&pool_name, &prefix, &report)))
}

/// Read the signed catalog snapshot envelope's epoch from the control member.
///
/// `Ok(None)` means the envelope is absent (the restore will then refuse with
/// its own typed answer). A body that is not JSON or carries no usable epoch is
/// exit 24: the snapshot and the records disagree.
fn snapshot_epoch(
    runtime: &tokio::runtime::Runtime,
    control: &Arc<dyn ObjectStore>,
    prefix: &str,
) -> Result<Option<String>, CliError> {
    let key = ChunkControlPlane::catalog_snapshot_key_for(prefix).map_err(|error| {
        CliError::message(format!(
            "the catalog snapshot key under prefix {prefix:?} is not usable: {error}"
        ))
    })?;
    let object_key = ObjectKey::new(key.clone()).map_err(|error| {
        CliError::message(format!(
            "the catalog snapshot key {key:?} is not usable: {error}"
        ))
    })?;
    let request = GetRangeRequest::new(object_key, ByteRange::open_ended(0));
    let outcome = runtime.block_on(control.get_range(request, CancellationToken::new()));
    let outcome = match outcome {
        Ok(outcome) => outcome,
        Err(StorageError::NotFound { .. }) => return Ok(None),
        Err(error) => {
            return Err(CliError::Pool(PoolError::ChunkRefusal(format!(
                "the catalog snapshot on the control member could not be read: {error}"
            ))));
        }
    };
    let value: serde_json::Value = serde_json::from_slice(&outcome.data).map_err(|error| {
        CliError::Pool(PoolError::CatalogDisagrees(format!(
            "the catalog snapshot envelope on the control member is not JSON: {error}"
        )))
    })?;
    let epoch = value
        .get("epoch")
        .and_then(serde_json::Value::as_str)
        .filter(|epoch| !epoch.trim().is_empty())
        .ok_or_else(|| {
            CliError::Pool(PoolError::CatalogDisagrees(
                "the catalog snapshot envelope on the control member names no epoch".to_owned(),
            ))
        })?;
    Ok(Some(epoch.to_owned()))
}

/// A restore refusal with the exit code the operator can act on.
fn restore_error(target: &std::path::Path, error: TxnError) -> CliError {
    match error {
        TxnError::TargetExists { .. } => CliError::message(format!(
            "{} already holds a catalog; a restore writes a fresh file only. Move it away, pass \
             --into another path, or pass --force to replace it (the old file is kept as {})",
            shown(target),
            shown(&backup_path(target))
        )),
        TxnError::NoCatalogSnapshot => CliError::message(
            "the control member holds no signed chunk catalog snapshot: the records alone carry \
             journal rows, not the catalog, so there is nothing to rebuild from. A clean unmount, \
             a `pool catalog snapshot`, or a snapshot every [pool.metadata] \
             snapshot_every_mutations writes one",
        ),
        TxnError::SnapshotDisagrees { .. }
        | TxnError::UnsupportedJournalRecord { .. }
        | TxnError::FormatTooNew { .. } => {
            CliError::Pool(PoolError::CatalogDisagrees(error.to_string()))
        }
        TxnError::Control(ControlError::ChainBroken { .. })
        | TxnError::Control(ControlError::StaleEpoch { .. })
        | TxnError::Control(ControlError::Corrupt { .. })
        | TxnError::Control(ControlError::LegacySnapshotUnsupported)
        | TxnError::Control(ControlError::FormatTooNew { .. }) => {
            CliError::Pool(PoolError::CatalogDisagrees(error.to_string()))
        }
        TxnError::Manifest(_) | TxnError::Control(ControlError::Manifest(_)) => {
            CliError::Pool(PoolError::Integrity(error.to_string()))
        }
        other => CliError::message(format!("the catalog was not restored: {other}")),
    }
}

fn backup_path(target: &std::path::Path) -> PathBuf {
    let name = target
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("catalog.db");
    target.with_file_name(format!("{name}.bak"))
}

fn text(pool: &str, prefix: &str, report: &RestoreReport) -> String {
    let mode = if report.dry_run {
        "would restore"
    } else {
        "restored"
    };
    let mut out = format!(
        "pool:     {pool}\n{mode}: {} from the control member (prefix {prefix}/chunks)\n  \
         snapshot: watermark seq {}, epoch {}, sha256 {}\n  {} journal record(s) above the \
         watermark\n  {} members, {} files, {} generations, {} refs, {} chunks, {} pieces, {} \
         snapshots, {} snapshot refs\n",
        shown(&report.target),
        report.snapshot_seq,
        report.snapshot_epoch,
        report.snapshot_sha256,
        report.journal_records,
        report.members,
        report.files,
        report.generations,
        report.refs,
        report.chunks,
        report.pieces,
        report.snapshots,
        report.snapshot_refs
    );
    if let Some(backup) = &report.backup {
        out.push_str(&format!(
            "note:     the catalog that was there is kept at {}\n",
            shown(backup)
        ));
    }
    if report.dry_run {
        out.push_str("note:     dry run: nothing was written -- no catalog file, no journal row\n");
    } else {
        out.push_str(
            "note:     the snapshot's MAC, epoch, sha and the record chain above the watermark \
             were verified; every generation's manifest was fetched and sha-checked, its refs \
             and piece rows cross-checked and every pinned piece object HEAD-checked on its \
             member. Next: `s3drive namespace restore` and `s3drive pool rebuild-index` to bring \
             the mount index back\n",
        );
    }
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::super::command::{CatalogCommand, PoolCommand};
    use super::super::fixtures::{World, chunk_document};
    use super::super::run_report_with;

    fn restore_into(target: std::path::PathBuf) -> PoolCommand {
        PoolCommand::Catalog(CatalogCommand::Restore {
            name: "prod".to_owned(),
            from: None,
            from_bucket: true,
            into: Some(target),
            dry_run: false,
            force: false,
        })
    }

    #[test]
    fn catalog_restore_heads_piece_objects_on_the_members_and_refuses_a_lie() {
        // mirror-2: both members hold the piece, so one member lying about its
        // object is enough to refuse the restore
        let mut world = World::new(
            "restore-head",
            &chunk_document("mirror-2", "4MiB"),
            &[("s3drive/data/a", 4096)],
        );
        world.close_and_drop();

        // a lying HEAD size is a snapshot disagreement: exit 24, nothing written
        world.fake("r2").set_head_size_delta(1);
        let lied = world.context.data_dir.join("restored-lie/catalog.db");
        let error = run_report_with(
            &world.context,
            restore_into(lied.clone()),
            world.adapters.as_ref(),
        )
        .unwrap_err();
        assert_eq!(error.exit_code(), 24, "{error}");
        assert!(error.to_string().contains("piece objects"), "{error}");
        assert!(!lied.exists(), "a refused restore writes no catalog");

        // an offline member is not counted as present: exit 1, nothing written
        world.fake("r2").set_head_size_delta(0);
        world.fake("r2").set_offline(true);
        let offline = world.context.data_dir.join("restored-offline/catalog.db");
        let error = run_report_with(
            &world.context,
            restore_into(offline.clone()),
            world.adapters.as_ref(),
        )
        .unwrap_err();
        assert_eq!(error.exit_code(), 1, "{error}");
        assert!(error.to_string().contains("not restored"), "{error}");
        assert!(!offline.exists(), "a refused restore writes no catalog");

        // the member is back: restore HEADs both piece objects and succeeds
        world.fake("r2").set_offline(false);
        let ok = world.context.data_dir.join("restored/catalog.db");
        let report = run_report_with(
            &world.context,
            restore_into(ok.clone()),
            world.adapters.as_ref(),
        )
        .unwrap();
        assert!(report.text.contains("HEAD-checked"), "{}", report.text);
        assert!(ok.is_file());
    }
}
