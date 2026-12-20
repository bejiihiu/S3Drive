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
//! Windows only in practice: the swap and the SCM are Win32. The transport and
//! the orchestration compile anywhere, which is what lets the tests run
//! everywhere.

use std::path::{Path, PathBuf};

use semver::Version;

pub mod asset;
pub mod config;
pub mod download;
pub mod error;
pub mod health;
pub mod http;
pub mod release;
pub mod replace;
pub mod service;

pub use asset::{AssetSpec, Digest};
pub use config::UpdaterConfig;
pub use error::UpdateError;
pub use health::{DoctorHealthCheck, HealthCheck, ProcessRunner, SystemProcessRunner};
pub use http::{HttpClient, UreqClient};
pub use release::Release;
pub use replace::FileReplacer;
pub use service::{ServiceControl, ServiceState};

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
    config: UpdaterConfig,
    http: Box<dyn HttpClient>,
    service: Box<dyn ServiceControl>,
    replacer: Box<dyn FileReplacer>,
    health: Box<dyn HealthCheck>,
}

impl Updater {
    pub fn new(
        config: UpdaterConfig,
        http: Box<dyn HttpClient>,
        service: Box<dyn ServiceControl>,
        replacer: Box<dyn FileReplacer>,
        health: Box<dyn HealthCheck>,
    ) -> Self {
        Self {
            config,
            http,
            service,
            replacer,
            health,
        }
    }

    #[cfg(windows)]
    pub fn system(config: UpdaterConfig) -> Self {
        let service = service::WindowsServiceControl::new(
            config.service.clone(),
            std::time::Duration::from_secs(config.stop_timeout_secs),
        );
        Self::new(
            config,
            Box::new(UreqClient::new()),
            Box::new(service),
            Box::new(replace::WindowsReplacer::new()),
            Box::new(DoctorHealthCheck::new(SystemProcessRunner)),
        )
    }

    pub fn config(&self) -> &UpdaterConfig {
        &self.config
    }

    /// Ask GitHub, compare against the installed version, and pick the asset.
    ///
    /// `UpToDate` is an answer, not an error. A rate limit, a 404 or a missing
    /// digest are errors: "could not tell" must never read as "nothing new".
    pub fn check(&self) -> Result<CheckOutcome, UpdateError> {
        let current = config::installed_version(&self.config.manifest)?;
        let release =
            release::fetch_latest(self.http.as_ref(), &self.config.owner, &self.config.repo)?;
        release.ensure_installable()?;
        let version = release.version()?;
        if version <= current {
            return Ok(CheckOutcome::UpToDate { current });
        }
        let asset = asset::select(&release, &self.config.asset, self.config.max_download_bytes)?;
        Ok(CheckOutcome::Available(UpdatePlan {
            version,
            tag: release.tag_name,
            asset,
        }))
    }

    /// Run the full cycle for `plan`. With `dry_run` nothing is touched.
    pub fn apply(&self, plan: &UpdatePlan, dry_run: bool) -> Result<ApplyReport, UpdateError> {
        let from = config::installed_version(&self.config.manifest)?;
        let report = ApplyReport {
            from,
            to: plan.version.clone(),
            binary: self.config.binary.clone(),
            backup: self.config.backup(),
            dry_run,
        };
        if dry_run {
            return Ok(report);
        }

        // elevation first: downloading a file we may not be allowed to put in
        // place would only waste the user's bandwidth
        self.service.require_elevation()?;

        let staged = download::stage(self.http.as_ref(), &plan.asset, &self.config.staging())?;
        if let Err(error) = self.service.stop() {
            discard(&staged.path);
            return Err(error);
        }

        if let Err(error) = self
            .replacer
            .replace(&self.config.binary, &staged.path, &report.backup)
        {
            discard(&staged.path);
            restart_quietly(self.service.as_ref(), "the replacement failed");
            return Err(error);
        }

        if let Err(error) = self.service.start() {
            return Err(self.roll_back(
                &plan.version,
                &report.backup,
                format!("the new binary did not start: {error}"),
            ));
        }

        if let Err(error) = self.health.check(&self.config.binary, &plan.version) {
            return Err(self.roll_back(&plan.version, &report.backup, error.to_string()));
        }

        Ok(report)
    }

    /// Stop, put the backup back, start again. Every step is attempted even
    /// when an earlier one failed, because a machine left with a broken binary
    /// and a stopped service is the worst outcome available.
    fn roll_back(&self, version: &Version, backup: &Path, detail: String) -> UpdateError {
        let stopped = self.service.stop();
        if let Err(error) = &stopped {
            tracing::error!(%error, "the service did not stop for the rollback");
        }
        let restored = self.replacer.restore(&self.config.binary, backup);
        let started = self.service.start();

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
}

fn discard(path: &Path) {
    if let Err(error) = std::fs::remove_file(path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(path = %path.display(), %error, "could not remove the staged file");
    }
}

fn restart_quietly(service: &dyn ServiceControl, context: &str) {
    if let Err(error) = service.start() {
        tracing::error!(%error, context, "the service did not come back up");
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::http::{HttpClient, HttpResponse};
    use sha2::{Digest as _, Sha256};
    use std::sync::Mutex;

    // ---- fakes -------------------------------------------------------------

    struct FakeHttp {
        replies: Mutex<Vec<(u16, Vec<u8>)>>,
        calls: Mutex<usize>,
    }

    impl FakeHttp {
        fn sequence(replies: Vec<(u16, Vec<u8>)>) -> Self {
            Self {
                replies: Mutex::new(replies),
                calls: Mutex::new(0),
            }
        }

        fn calls(&self) -> usize {
            *self.calls.lock().unwrap()
        }
    }

    impl HttpClient for FakeHttp {
        fn get(&self, _request: &http::HttpRequest) -> Result<HttpResponse, UpdateError> {
            *self.calls.lock().unwrap() += 1;
            let mut replies = self.replies.lock().unwrap();
            let (status, body) = replies.remove(0);
            Ok(HttpResponse::new(status, std::io::Cursor::new(body)))
        }
    }

    #[derive(Default)]
    struct FakeService {
        elevated: bool,
        calls: Mutex<Vec<&'static str>>,
    }

    impl FakeService {
        fn elevated() -> Self {
            Self {
                elevated: true,
                calls: Mutex::new(Vec::new()),
            }
        }

        fn calls(&self) -> Vec<&'static str> {
            self.calls.lock().unwrap().clone()
        }

        fn record(&self, call: &'static str) {
            self.calls.lock().unwrap().push(call);
        }
    }

    impl ServiceControl for FakeService {
        fn state(&self) -> Result<ServiceState, UpdateError> {
            Ok(ServiceState::Running)
        }

        fn stop(&self) -> Result<(), UpdateError> {
            self.record("stop");
            Ok(())
        }

        fn start(&self) -> Result<(), UpdateError> {
            self.record("start");
            Ok(())
        }

        fn require_elevation(&self) -> Result<(), UpdateError> {
            if self.elevated {
                Ok(())
            } else {
                Err(UpdateError::NotElevated {
                    detail: "the test says so".to_owned(),
                })
            }
        }
    }

    #[derive(Default)]
    struct FakeReplacer {
        calls: Mutex<Vec<&'static str>>,
        fail: bool,
    }

    impl FakeReplacer {
        fn ok() -> Self {
            Self::default()
        }

        fn failing() -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                fail: true,
            }
        }

        fn calls(&self) -> Vec<&'static str> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl FileReplacer for FakeReplacer {
        fn replace(
            &self,
            _target: &Path,
            _source: &Path,
            _backup: &Path,
        ) -> Result<(), UpdateError> {
            self.calls.lock().unwrap().push("replace");
            if self.fail {
                return Err(UpdateError::Replace {
                    path: _target.to_path_buf(),
                    code: 5,
                });
            }
            Ok(())
        }

        fn restore(&self, _target: &Path, _backup: &Path) -> Result<(), UpdateError> {
            self.calls.lock().unwrap().push("restore");
            Ok(())
        }
    }

    struct FakeHealth {
        healthy: bool,
        checks: Mutex<usize>,
    }

    impl FakeHealth {
        fn healthy() -> Self {
            Self {
                healthy: true,
                checks: Mutex::new(0),
            }
        }

        fn unhealthy() -> Self {
            Self {
                healthy: false,
                checks: Mutex::new(0),
            }
        }

        fn checks(&self) -> usize {
            *self.checks.lock().unwrap()
        }
    }

    impl HealthCheck for FakeHealth {
        fn check(&self, _binary: &Path, expected: &Version) -> Result<(), UpdateError> {
            *self.checks.lock().unwrap() += 1;
            if self.healthy {
                Ok(())
            } else {
                Err(UpdateError::Unhealthy {
                    detail: format!("the binary never reported {expected}"),
                })
            }
        }
    }

    // ---- harness -----------------------------------------------------------

    const VERSION: &str = "0.2.0";
    const BODY: &[u8] = b"the new binary, honestly not an exe";

    fn digest_hex(bytes: &[u8]) -> String {
        let mut hasher = Sha256::new();
        hasher.update(bytes);
        let finished = hasher.finalize();
        finished.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    fn release_json() -> String {
        format!(
            r#"{{
                "tag_name": "v{VERSION}",
                "draft": false,
                "prerelease": false,
                "assets": [{{
                    "name": "s3drive.exe",
                    "size": {},
                    "digest": "sha256:{}",
                    "browser_download_url": "https://example.com/s3drive.exe"
                }}]
            }}"#,
            BODY.len(),
            digest_hex(BODY)
        )
    }

    struct Harness {
        dir: PathBuf,
        config: UpdaterConfig,
    }

    impl Harness {
        fn new(name: &str, installed: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("s3drive-updater-lib-{name}"));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(dir.join("bin")).unwrap();
            let manifest = dir.join("install-manifest.toml");
            std::fs::write(&manifest, format!("version = \"{installed}\"\n")).unwrap();
            let config = UpdaterConfig {
                binary: dir.join("bin").join("s3drive.exe"),
                manifest,
                ..UpdaterConfig::default()
            };
            Self { dir, config }
        }

        fn updater(
            &self,
            http: &std::sync::Arc<FakeHttp>,
            service: &std::sync::Arc<FakeService>,
            replacer: &std::sync::Arc<FakeReplacer>,
            health: &std::sync::Arc<FakeHealth>,
        ) -> Updater {
            Updater::new(
                self.config.clone(),
                Box::new(std::sync::Arc::clone(http)),
                Box::new(std::sync::Arc::clone(service)),
                Box::new(std::sync::Arc::clone(replacer)),
                Box::new(std::sync::Arc::clone(health)),
            )
        }

        fn plan(&self) -> UpdatePlan {
            UpdatePlan {
                version: Version::parse(VERSION).unwrap(),
                tag: format!("v{VERSION}"),
                asset: AssetSpec {
                    name: "s3drive.exe".to_owned(),
                    url: "https://example.com/s3drive.exe".to_owned(),
                    size: BODY.len() as u64,
                    digest: Digest::parse(&format!("sha256:{}", digest_hex(BODY))).unwrap(),
                },
            }
        }

        fn staging(&self) -> PathBuf {
            self.config.staging()
        }
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    // ---- tests -------------------------------------------------------------

    #[test]
    fn check_twice_reports_the_same_plan() {
        let harness = Harness::new("idempotent", "0.1.0");
        let http = std::sync::Arc::new(FakeHttp::sequence(vec![
            (200, release_json().into_bytes()),
            (200, release_json().into_bytes()),
        ]));
        let updater = harness.updater(
            &http,
            &std::sync::Arc::new(FakeService::elevated()),
            &std::sync::Arc::new(FakeReplacer::ok()),
            &std::sync::Arc::new(FakeHealth::healthy()),
        );

        let first = updater.check().unwrap();
        let second = updater.check().unwrap();
        assert_eq!(first, second);
        match first {
            CheckOutcome::Available(plan) => {
                assert_eq!(plan.version, Version::parse(VERSION).unwrap());
                assert_eq!(plan.asset.size, BODY.len() as u64);
            }
            other => panic!("expected an update, got {other:?}"),
        }
        assert_eq!(http.calls(), 2);
    }

    #[test]
    fn the_installed_version_is_the_ceiling() {
        let harness = Harness::new("uptodate", VERSION);
        let http =
            std::sync::Arc::new(FakeHttp::sequence(vec![(200, release_json().into_bytes())]));
        let updater = harness.updater(
            &http,
            &std::sync::Arc::new(FakeService::elevated()),
            &std::sync::Arc::new(FakeReplacer::ok()),
            &std::sync::Arc::new(FakeHealth::healthy()),
        );
        assert_eq!(
            updater.check().unwrap(),
            CheckOutcome::UpToDate {
                current: Version::parse(VERSION).unwrap()
            }
        );
    }

    #[test]
    fn a_rate_limit_is_not_reported_as_up_to_date() {
        let harness = Harness::new("ratelimited", "0.1.0");
        let http = std::sync::Arc::new(FakeHttp::sequence(vec![(403, Vec::new())]));
        let updater = harness.updater(
            &http,
            &std::sync::Arc::new(FakeService::elevated()),
            &std::sync::Arc::new(FakeReplacer::ok()),
            &std::sync::Arc::new(FakeHealth::healthy()),
        );
        assert!(matches!(
            updater.check().unwrap_err(),
            UpdateError::RateLimited { .. }
        ));
    }

    #[test]
    fn apply_downloads_stops_swaps_starts_and_checks() {
        let harness = Harness::new("apply", "0.1.0");
        let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, BODY.to_vec())]));
        let service = std::sync::Arc::new(FakeService::elevated());
        let replacer = std::sync::Arc::new(FakeReplacer::ok());
        let health = std::sync::Arc::new(FakeHealth::healthy());
        let updater = harness.updater(&http, &service, &replacer, &health);

        let report = updater.apply(&harness.plan(), false).unwrap();
        assert_eq!(report.from, Version::new(0, 1, 0));
        assert_eq!(report.to, Version::parse(VERSION).unwrap());
        assert!(!report.dry_run);
        assert_eq!(service.calls(), vec!["stop", "start"]);
        assert_eq!(replacer.calls(), vec!["replace"]);
        assert_eq!(health.checks(), 1);

        let staged = harness.staging().join("s3drive.exe");
        assert_eq!(std::fs::read(&staged).unwrap(), BODY);
    }

    #[test]
    fn a_failed_health_check_rolls_back_and_restarts_the_old_build() {
        let harness = Harness::new("rollback", "0.1.0");
        let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, BODY.to_vec())]));
        let service = std::sync::Arc::new(FakeService::elevated());
        let replacer = std::sync::Arc::new(FakeReplacer::ok());
        let health = std::sync::Arc::new(FakeHealth::unhealthy());
        let updater = harness.updater(&http, &service, &replacer, &health);

        let error = updater.apply(&harness.plan(), false).unwrap_err();
        assert!(matches!(error, UpdateError::RolledBack { .. }), "{error}");
        assert_eq!(replacer.calls(), vec!["replace", "restore"]);
        assert_eq!(service.calls(), vec!["stop", "start", "stop", "start"]);
    }

    #[test]
    fn a_failed_replacement_brings_the_service_back_up() {
        let harness = Harness::new("replace-fail", "0.1.0");
        let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, BODY.to_vec())]));
        let service = std::sync::Arc::new(FakeService::elevated());
        let replacer = std::sync::Arc::new(FakeReplacer::failing());
        let health = std::sync::Arc::new(FakeHealth::healthy());
        let updater = harness.updater(&http, &service, &replacer, &health);

        let error = updater.apply(&harness.plan(), false).unwrap_err();
        assert!(
            matches!(error, UpdateError::Replace { code: 5, .. }),
            "{error}"
        );
        assert_eq!(service.calls(), vec!["stop", "start"]);
        assert_eq!(replacer.calls(), vec!["replace"]);
        assert_eq!(health.checks(), 0);
        assert!(
            !harness.staging().join("s3drive.exe").exists(),
            "a failed apply leaves no staged file"
        );
    }

    #[test]
    fn without_elevation_apply_stops_before_downloading() {
        let harness = Harness::new("unelevated", "0.1.0");
        let http = std::sync::Arc::new(FakeHttp::sequence(vec![]));
        let service = std::sync::Arc::new(FakeService::default());
        let replacer = std::sync::Arc::new(FakeReplacer::ok());
        let updater = harness.updater(
            &http,
            &service,
            &replacer,
            &std::sync::Arc::new(FakeHealth::healthy()),
        );

        let error = updater.apply(&harness.plan(), false).unwrap_err();
        assert!(matches!(error, UpdateError::NotElevated { .. }), "{error}");
        assert_eq!(http.calls(), 0);
        assert!(service.calls().is_empty());
        assert!(replacer.calls().is_empty());
        assert!(!harness.staging().exists());
    }

    #[test]
    fn a_dry_run_changes_nothing() {
        let harness = Harness::new("dry-run", "0.1.0");
        let http = std::sync::Arc::new(FakeHttp::sequence(vec![]));
        let service = std::sync::Arc::new(FakeService::elevated());
        let replacer = std::sync::Arc::new(FakeReplacer::ok());
        let health = std::sync::Arc::new(FakeHealth::healthy());
        let updater = harness.updater(&http, &service, &replacer, &health);

        let report = updater.apply(&harness.plan(), true).unwrap();
        assert!(report.dry_run);
        assert_eq!(report.from, Version::new(0, 1, 0));
        assert_eq!(http.calls(), 0, "a dry run downloads nothing");
        assert!(service.calls().is_empty());
        assert!(replacer.calls().is_empty());
        assert_eq!(health.checks(), 0);
        assert!(!harness.staging().exists());
    }

    #[test]
    fn a_corrupted_download_never_reaches_the_service() {
        let harness = Harness::new("corrupt", "0.1.0");
        let mut corrupted = BODY.to_vec();
        corrupted[0] ^= 0xff;
        let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, corrupted)]));
        let service = std::sync::Arc::new(FakeService::elevated());
        let replacer = std::sync::Arc::new(FakeReplacer::ok());
        let updater = harness.updater(
            &http,
            &service,
            &replacer,
            &std::sync::Arc::new(FakeHealth::healthy()),
        );

        let error = updater.apply(&harness.plan(), false).unwrap_err();
        assert!(
            matches!(error, UpdateError::DigestMismatch { .. }),
            "{error}"
        );
        assert!(service.calls().is_empty(), "the service is not stopped");
        assert!(replacer.calls().is_empty());
    }
}
