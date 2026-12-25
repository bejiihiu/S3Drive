//! Auto-update from GitHub Releases.
//!
//! The module is deliberately thin: ask GitHub what the latest release is,
//! pick one asset by exact name, require its digest, stream it to staging,
//! stop the service, swap the binary, start the service, prove the new build
//! answers `doctor` and reports the expected version — and put the previous
//! binary back if any of that fails.
//!
//! Who owns what: the installer still owns installation (config, credentials,
//! SCM registration, repair); this crate only replaces the executable of an
//! installed machine. Every side effect goes through one of four seams
//! ([`HttpClient`], [`ServiceControl`], [`FileReplacer`], [`HealthCheck`]), so
//! the whole cycle is exercised in tests without a network, a service or a
//! real `ReplaceFileW`.
//!
//! [`Updater`] here is the facade and nothing else: `check` compares the
//! installed version against the latest release and picks the asset, `apply`
//! runs the download/stop/swap/start/rollback cycle, `manifest` reads the
//! version the installer recorded.
//!
//! Version bookkeeping is split the same way. The installer's manifest says
//! what it installed and is never rewritten here; the version this crate
//! applied lives in its own [`state`] file, which `check` reads first and
//! `apply` writes after the new build passes its health check. The manifest
//! answers only for a machine the updater has not touched.
//!
//! Windows only in practice: the swap and the SCM are Win32. The transport and
//! the orchestration compile anywhere, which is what lets the tests run
//! everywhere.

use std::path::PathBuf;

use semver::Version;

pub mod asset;
pub mod cli;
pub mod config;
pub mod download;
pub mod error;
pub mod health;
pub mod http;
pub mod mounts;
pub mod release;
pub mod replace;
pub mod service;
pub mod state;

mod apply;
mod check;
mod manifest;
mod observe;

pub use asset::{AssetSpec, Digest};
pub use config::UpdaterConfig;
pub use error::UpdateError;
pub use health::{DoctorHealthCheck, HealthCheck, ProcessRunner, SystemProcessRunner};
pub use http::{HttpClient, UreqClient};
pub use mounts::{MountControl, SystemMountControl};
pub use release::Release;
pub use replace::FileReplacer;
pub use service::{ServiceControl, ServiceState};
pub use state::UpdateState;

/// An update that passed every check and is ready to be applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdatePlan {
    pub version: Version,
    /// The release tag it came from, kept for the log.
    pub tag: String,
    pub asset: AssetSpec,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckOutcome {
    UpToDate { current: Version },
    Available(UpdatePlan),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyReport {
    pub from: Version,
    pub to: Version,
    pub binary: PathBuf,
    pub backup: PathBuf,
    pub dry_run: bool,
}

/// The orchestration, over injected seams.
pub struct Updater {
    pub(crate) config: UpdaterConfig,
    pub(crate) http: Box<dyn HttpClient>,
    pub(crate) service: Box<dyn ServiceControl>,
    pub(crate) replacer: Box<dyn FileReplacer>,
    pub(crate) health: Box<dyn HealthCheck>,
    pub(crate) mounts: Box<dyn MountControl>,
}

impl Updater {
    pub fn new(
        config: UpdaterConfig,
        http: Box<dyn HttpClient>,
        service: Box<dyn ServiceControl>,
        replacer: Box<dyn FileReplacer>,
        health: Box<dyn HealthCheck>,
        mounts: Box<dyn MountControl>,
    ) -> Self {
        Self {
            config,
            http,
            service,
            replacer,
            health,
            mounts,
        }
    }

    #[cfg(windows)]
    pub fn system(config: UpdaterConfig) -> Self {
        let service = service::WindowsServiceControl::new(
            config.service.clone(),
            std::time::Duration::from_secs(config.stop_timeout_secs),
        );
        let health = DoctorHealthCheck::new(SystemProcessRunner::new(
            std::time::Duration::from_secs(config.health_timeout_secs),
        ));
        let http = UreqClient::with_budget(config.download_budget(config.max_download_bytes));
        let mounts = SystemMountControl::new(
            config.binary.clone(),
            std::time::Duration::from_secs(config.stop_timeout_secs),
        );
        Self::new(
            config,
            Box::new(http),
            Box::new(service),
            Box::new(replace::WindowsReplacer::new()),
            Box::new(health),
            Box::new(mounts),
        )
    }

    pub fn config(&self) -> &UpdaterConfig {
        &self.config
    }

    /// Ask GitHub, compare against the installed version, and pick the asset.
    ///
    /// The current version comes from the updater's own state file, and from
    /// the installer's manifest only when the updater has never applied
    /// anything (see [`crate::state`]).
    ///
    /// `UpToDate` is an answer, not an error. A rate limit, a 404 or a missing
    /// digest are errors: "could not tell" must never read as "nothing new".
    pub fn check(&self) -> Result<CheckOutcome, UpdateError> {
        let result = check::run(self);
        crate::observe::check(&result);
        result
    }

    /// Run the full cycle for `plan`. With `dry_run` nothing is touched.
    ///
    /// A plan that is not newer than what is installed is refused before any
    /// side effect: applying the same release twice would download it again and
    /// bounce the service for nothing.
    pub fn apply(&self, plan: &UpdatePlan, dry_run: bool) -> Result<ApplyReport, UpdateError> {
        let result = apply::run(self, plan, dry_run);
        // a dry run applies nothing, so it must not read as an applied update
        if !dry_run {
            crate::observe::apply(&result);
        }
        result
    }
}

#[cfg(test)]
mod tests;
