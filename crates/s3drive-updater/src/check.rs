//! Comparing the installed version against the latest release.
//!
//! "Could not tell" must never read as "nothing new": a rate limit, a 404 or a
//! release without a usable asset is an error, while `UpToDate` is a real
//! answer that the caller can act on.

use crate::config;
use crate::{CheckOutcome, UpdateError, UpdatePlan, Updater};

/// Ask GitHub, compare against the installed version, and pick the asset.
pub(crate) fn run(updater: &Updater) -> Result<CheckOutcome, UpdateError> {
    let current = config::installed_version(&updater.config.manifest)?;
    let release = crate::release::fetch_latest(
        updater.http.as_ref(),
        &updater.config.owner,
        &updater.config.repo,
    )?;
    release.ensure_installable()?;
    let version = release.version()?;
    if version <= current {
        return Ok(CheckOutcome::UpToDate { current });
    }
    let asset = crate::asset::select(
        &release,
        &updater.config.asset,
        updater.config.max_download_bytes,
    )?;
    Ok(CheckOutcome::Available(UpdatePlan {
        version,
        tag: release.tag_name,
        asset,
    }))
}
