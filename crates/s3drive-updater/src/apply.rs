//! The apply cycle: stage, stop, swap, start, prove, roll back.
//!
//! Order is the point. Elevation is checked before a byte is downloaded, the
//! staged file is discarded on every failure path, and a rollback attempts
//! every step even after an earlier one failed -- a machine with a broken
//! binary and a stopped service is the worst outcome available.

use std::path::Path;

use semver::Version;

use crate::{ApplyReport, ServiceControl, UpdateError, UpdatePlan, Updater};

/// Run the full cycle for `plan`. With `dry_run` nothing is touched.
///
/// A plan that is not newer than what is installed is refused before any side
/// effect: applying the same release twice would download it again and bounce
/// the service for nothing.
pub(crate) fn run(
    updater: &Updater,
    plan: &UpdatePlan,
    dry_run: bool,
) -> Result<ApplyReport, UpdateError> {
    let from = crate::state::current_version(&updater.config)?;
    if plan.version <= from {
        return Err(UpdateError::AlreadyInstalled {
            version: plan.version.to_string(),
        });
    }
    let report = ApplyReport {
        from,
        to: plan.version.clone(),
        binary: updater.config.binary.clone(),
        backup: updater.config.backup(),
        dry_run,
    };
    if dry_run {
        return Ok(report);
    }

    // elevation first: downloading a file we may not be allowed to put in
    // place would only waste the user's bandwidth
    updater.service.require_elevation()?;

    let staged = crate::download::stage(
        updater.http.as_ref(),
        &plan.asset,
        &updater.config.staging(),
        updater.config.download_budget(plan.asset.size),
    )?;

    // the mounts go down before the service does, because a running volume is
    // a process running the very image the swap replaces. A refusal is
    // reported, never retried: the user has a drive open
    if let Err(error) = updater.mounts.unmount_all() {
        remove_quietly(&staged.path, "the staged file");
        return Err(error);
    }

    if let Err(error) = updater.service.stop() {
        remove_quietly(&staged.path, "the staged file");
        return Err(error);
    }

    // between the download and this line the file sat in a directory other
    // processes can write to; the digest is the only claim about its bytes
    if let Err(error) = crate::download::verify_staged(&staged.path, &plan.asset) {
        remove_quietly(&staged.path, "the staged file");
        restart_quietly(updater.service.as_ref(), "the staged file did not verify");
        return Err(error);
    }

    if let Err(error) =
        updater
            .replacer
            .replace(&updater.config.binary, &staged.path, &report.backup)
    {
        remove_quietly(&staged.path, "the staged file");
        restart_quietly(updater.service.as_ref(), "the replacement failed");
        return Err(error);
    }

    if let Err(error) = updater.service.start() {
        return Err(roll_back(
            updater,
            &plan.version,
            &report.backup,
            format!("the new binary did not start: {error}"),
        ));
    }

    if let Err(error) = updater.health.check(&updater.config.binary, &plan.version) {
        return Err(roll_back(
            updater,
            &plan.version,
            &report.backup,
            error.to_string(),
        ));
    }

    // record last: the file must never name a build that did not pass its
    // health check
    crate::state::record(
        &updater.config.state,
        &plan.version,
        &plan.tag,
        plan.asset.digest,
    )
    .map_err(|error| UpdateError::StateNotRecorded {
        version: plan.version.to_string(),
        detail: error.to_string(),
    })?;

    // the old binary is only needed until the new one passes its check;
    // leaving a copy of it next to the install is litter
    remove_quietly(&report.backup, "the previous binary");

    // and the drives come back at logon the way they always did. Best effort:
    // the swap already happened, and a machine without the logon task (a
    // service-only install) has nothing to restart
    match updater.mounts.restart_logon_task() {
        Ok(()) => tracing::info!("asked the logon task to mount again"),
        Err(error) => {
            tracing::warn!(%error, "the logon task did not restart; sign in again to mount")
        }
    }

    Ok(report)
}

/// Stop, put the backup back, start again. Every step is attempted even when
/// an earlier one failed.
fn roll_back(updater: &Updater, version: &Version, backup: &Path, detail: String) -> UpdateError {
    let stopped = updater.service.stop();
    if let Err(error) = &stopped {
        tracing::error!(%error, "the service did not stop for the rollback");
    }
    let restored = updater.replacer.restore(&updater.config.binary, backup);
    let started = updater.service.start();

    match (restored, started) {
        (Ok(()), Ok(())) => UpdateError::RolledBack {
            version: version.to_string(),
            detail,
        },
        (Err(restore), _) => UpdateError::RollbackFailed {
            detail: format!("{detail}; restoring the previous binary failed: {restore}"),
        },
        (Ok(()), Err(start)) => UpdateError::RollbackFailed {
            detail: format!(
                "{detail}; the previous binary is back but the service did not start: {start}"
            ),
        },
    }
}

fn remove_quietly(path: &Path, context: &str) {
    if let Err(error) = std::fs::remove_file(path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(path = %path.display(), %error, context, "could not remove the file");
    }
}

fn restart_quietly(service: &dyn ServiceControl, context: &str) {
    if let Err(error) = service.start() {
        tracing::error!(%error, context, "the service did not come back up");
    }
}
