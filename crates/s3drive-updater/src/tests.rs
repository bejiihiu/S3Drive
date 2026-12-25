//! Tests for the check/apply cycle over faked seams: no network, no service,
//! no real `ReplaceFileW`.

#![allow(clippy::unwrap_used)]

use super::*;
use crate::http::{HttpClient, HttpResponse};
use sha2::{Digest as _, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

// ---- fakes -------------------------------------------------------------

/// The mounts an apply has to take down first.
#[derive(Default)]
struct FakeMounts {
    calls: Mutex<Vec<&'static str>>,
    /// What `unmount_all` answers.
    refuse: Option<&'static str>,
    /// What `restart_logon_task` answers.
    task_fails: bool,
}

impl FakeMounts {
    fn ok() -> Self {
        Self::default()
    }

    fn refusing(detail: &'static str) -> Self {
        Self {
            refuse: Some(detail),
            ..Self::default()
        }
    }

    fn with_broken_task() -> Self {
        Self {
            task_fails: true,
            ..Self::default()
        }
    }

    fn calls(&self) -> Vec<&'static str> {
        self.calls.lock().unwrap().clone()
    }

    fn record(&self, call: &'static str) {
        self.calls.lock().unwrap().push(call);
    }
}

impl MountControl for FakeMounts {
    fn unmount_all(&self) -> Result<(), UpdateError> {
        self.record("unmount_all");
        match self.refuse {
            Some(detail) => Err(UpdateError::MountInUse {
                detail: detail.to_owned(),
            }),
            None => Ok(()),
        }
    }

    fn restart_logon_task(&self) -> Result<(), UpdateError> {
        self.record("restart_task");
        if self.task_fails {
            return Err(UpdateError::Service {
                message: "the scheduler said no".to_owned(),
            });
        }
        Ok(())
    }
}

/// `Box<Arc<T>>` would need `Arc<T>: MountControl`; the harness hands the same
/// fake to one updater, so it forwards.
impl MountControl for std::sync::Arc<FakeMounts> {
    fn unmount_all(&self) -> Result<(), UpdateError> {
        (**self).unmount_all()
    }

    fn restart_logon_task(&self) -> Result<(), UpdateError> {
        (**self).restart_logon_task()
    }
}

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
    tamper: Option<PathBuf>,
}

impl FakeService {
    fn elevated() -> Self {
        Self {
            elevated: true,
            calls: Mutex::new(Vec::new()),
            tamper: None,
        }
    }

    /// Rewrite `path` while the service is stopped, which is where an attacker
    /// would get at the staged file.
    fn tampering_with(path: PathBuf) -> Self {
        Self {
            elevated: true,
            calls: Mutex::new(Vec::new()),
            tamper: Some(path),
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
        if let Some(path) = &self.tamper {
            std::fs::write(path, b"somebody else's bytes").unwrap();
        }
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
    fn replace(&self, _target: &Path, _source: &Path, _backup: &Path) -> Result<(), UpdateError> {
        self.calls.lock().unwrap().push("replace");
        if self.fail {
            return Err(UpdateError::Replace {
                path: _target.to_path_buf(),
                code: 5,
            });
        }
        // `ReplaceFileW` leaves the old target at the backup; a fake that
        // skipped that would hide a rollback path with nothing to restore and a
        // success path that leaves litter behind
        std::fs::write(_backup, b"the previous binary").unwrap();
        Ok(())
    }

    fn restore(&self, _target: &Path, _backup: &Path) -> Result<(), UpdateError> {
        self.calls.lock().unwrap().push("restore");
        let _ = std::fs::remove_file(_backup);
        Ok(())
    }
}

struct FakeHealth {
    healthy: bool,
    timed_out: bool,
    checks: Mutex<usize>,
}
impl FakeHealth {
    fn healthy() -> Self {
        Self {
            healthy: true,
            timed_out: false,
            checks: Mutex::new(0),
        }
    }

    fn unhealthy() -> Self {
        Self {
            healthy: false,
            timed_out: false,
            checks: Mutex::new(0),
        }
    }

    /// What a `doctor` that never returns looks like from the seam.
    fn timed_out() -> Self {
        Self {
            healthy: false,
            timed_out: true,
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
        if self.timed_out {
            return Err(UpdateError::HealthTimeout {
                program: "s3drive.exe".to_owned(),
                timeout_ms: 120_000,
            });
        }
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
    mounts: std::sync::Arc<FakeMounts>,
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
            state: dir.join("update-state.json"),
            ..UpdaterConfig::default()
        };
        Self {
            dir,
            config,
            mounts: std::sync::Arc::new(FakeMounts::ok()),
        }
    }

    /// The same harness with a configured mount seam.
    fn with_mounts(name: &str, installed: &str, mounts: FakeMounts) -> Self {
        let mut harness = Self::new(name, installed);
        harness.mounts = std::sync::Arc::new(mounts);
        harness
    }

    fn mounts(&self) -> &std::sync::Arc<FakeMounts> {
        &self.mounts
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
            Box::new(std::sync::Arc::clone(&self.mounts)),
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
    let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, release_json().into_bytes())]));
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
fn a_hung_health_check_rolls_back_and_restarts_the_old_build() {
    let harness = Harness::new("hung-health", "0.1.0");
    let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, BODY.to_vec())]));
    let service = std::sync::Arc::new(FakeService::elevated());
    let replacer = std::sync::Arc::new(FakeReplacer::ok());
    let health = std::sync::Arc::new(FakeHealth::timed_out());
    let updater = harness.updater(&http, &service, &replacer, &health);

    let error = updater.apply(&harness.plan(), false).unwrap_err();

    assert!(matches!(error, UpdateError::RolledBack { .. }), "{error}");
    assert!(error.to_string().contains("did not answer"), "{error}");
    assert_eq!(replacer.calls(), vec!["replace", "restore"]);
    assert_eq!(
        service.calls(),
        vec!["stop", "start", "stop", "start"],
        "the old build is started again after the rollback"
    );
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
fn a_second_check_and_a_second_apply_do_nothing_after_a_successful_update() {
    let harness = Harness::new("apply-twice", "0.1.0");
    let http = std::sync::Arc::new(FakeHttp::sequence(vec![
        (200, release_json().into_bytes()),
        (200, BODY.to_vec()),
        (200, release_json().into_bytes()),
    ]));
    let service = std::sync::Arc::new(FakeService::elevated());
    let replacer = std::sync::Arc::new(FakeReplacer::ok());
    let health = std::sync::Arc::new(FakeHealth::healthy());
    let updater = harness.updater(&http, &service, &replacer, &health);
    let plan = harness.plan();

    let CheckOutcome::Available(first) = updater.check().unwrap() else {
        panic!("the fixture offers 0.2.0 to an installed 0.1.0");
    };
    updater.apply(&first, false).unwrap();
    assert_eq!(service.calls(), vec!["stop", "start"]);

    // the manifest still says 0.1.0; the updater's own state says 0.2.0
    assert_eq!(
        updater.check().unwrap(),
        CheckOutcome::UpToDate {
            current: Version::parse(VERSION).unwrap()
        }
    );
    assert_eq!(http.calls(), 3, "the second check only asks about releases");

    let error = updater.apply(&plan, false).unwrap_err();
    assert!(
        matches!(error, UpdateError::AlreadyInstalled { .. }),
        "{error}"
    );
    assert_eq!(http.calls(), 3, "nothing is downloaded again");
    assert_eq!(
        service.calls(),
        vec!["stop", "start"],
        "the service is not bounced for a release that is already installed"
    );
}

#[test]
fn apply_records_what_it_installed() {
    let harness = Harness::new("recorded", "0.1.0");
    let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, BODY.to_vec())]));
    let updater = harness.updater(
        &http,
        &std::sync::Arc::new(FakeService::elevated()),
        &std::sync::Arc::new(FakeReplacer::ok()),
        &std::sync::Arc::new(FakeHealth::healthy()),
    );

    updater.apply(&harness.plan(), false).unwrap();

    let recorded = crate::state::read(&harness.config.state).unwrap().unwrap();
    assert_eq!(recorded.installed_version, VERSION);
    assert_eq!(recorded.source_release, format!("v{VERSION}"));
    assert_eq!(recorded.digest, format!("sha256:{}", digest_hex(BODY)));
}

#[test]
fn a_rolled_back_update_records_nothing() {
    let harness = Harness::new("no-record", "0.1.0");
    let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, BODY.to_vec())]));
    let updater = harness.updater(
        &http,
        &std::sync::Arc::new(FakeService::elevated()),
        &std::sync::Arc::new(FakeReplacer::ok()),
        &std::sync::Arc::new(FakeHealth::unhealthy()),
    );

    updater.apply(&harness.plan(), false).unwrap_err();

    assert!(
        crate::state::read(&harness.config.state).unwrap().is_none(),
        "a version that never passed its health check is not recorded"
    );
}

#[test]
fn the_state_file_beats_the_manifest_whichever_says_what() {
    let harness = Harness::new("state-wins", "0.1.0");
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

    // the manifest claims something older than what the updater applied
    std::fs::write(&harness.config.manifest, "version = \"0.0.1\"\n").unwrap();
    crate::state::record(
        &harness.config.state,
        &Version::new(0, 2, 0),
        "v0.2.0",
        harness.plan().asset.digest,
    )
    .unwrap();

    assert_eq!(
        updater.check().unwrap(),
        CheckOutcome::UpToDate {
            current: Version::parse(VERSION).unwrap()
        },
        "the manifest must not resurrect a release the updater already applied"
    );

    // and the other way round: a manifest ahead of the state does not hide the
    // release either, because the state is what is actually on disk
    std::fs::write(&harness.config.manifest, "version = \"9.9.9\"\n").unwrap();
    crate::state::record(
        &harness.config.state,
        &Version::new(0, 1, 0),
        "v0.1.0",
        harness.plan().asset.digest,
    )
    .unwrap();
    assert!(
        matches!(updater.check().unwrap(), CheckOutcome::Available(_)),
        "the state file, not the manifest, decides what is installed"
    );
}

#[test]
fn a_machine_without_a_state_file_falls_back_to_the_manifest() {
    let harness = Harness::new("manifest-fallback", "0.1.0");
    let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, release_json().into_bytes())]));
    let updater = harness.updater(
        &http,
        &std::sync::Arc::new(FakeService::elevated()),
        &std::sync::Arc::new(FakeReplacer::ok()),
        &std::sync::Arc::new(FakeHealth::healthy()),
    );

    assert!(!harness.config.state.exists());
    assert!(matches!(
        updater.check().unwrap(),
        CheckOutcome::Available(_)
    ));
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
fn a_staged_file_swapped_before_the_swap_is_refused() {
    let harness = Harness::new("swapped", "0.1.0");
    let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, BODY.to_vec())]));
    let staged = harness.staging().join("s3drive.exe");
    let service = std::sync::Arc::new(FakeService::tampering_with(staged));
    let replacer = std::sync::Arc::new(FakeReplacer::ok());
    let health = std::sync::Arc::new(FakeHealth::healthy());
    let updater = harness.updater(&http, &service, &replacer, &health);

    let error = updater.apply(&harness.plan(), false).unwrap_err();

    assert!(
        matches!(error, UpdateError::DigestMismatch { .. }),
        "{error}"
    );
    assert!(
        replacer.calls().is_empty(),
        "a file that no longer matches the digest is never swapped in"
    );
    assert_eq!(
        service.calls(),
        vec!["stop", "start"],
        "the service comes back up after the refusal"
    );
}

/// A running volume is a process running the image the swap replaces, so the
/// mounts come down before the service does — and come back afterwards.
#[test]
fn an_apply_takes_the_mounts_down_first_and_asks_the_task_to_restart() {
    let harness = Harness::new("mounts-first", "0.1.0");
    let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, BODY.to_vec())]));
    let service = std::sync::Arc::new(FakeService::elevated());
    let replacer = std::sync::Arc::new(FakeReplacer::ok());
    let health = std::sync::Arc::new(FakeHealth::healthy());
    let updater = harness.updater(&http, &service, &replacer, &health);

    updater.apply(&harness.plan(), false).unwrap();

    assert_eq!(
        harness.mounts().calls(),
        vec!["unmount_all", "restart_task"]
    );
    assert_eq!(
        service.calls(),
        vec!["stop", "start"],
        "the service still stops around the swap"
    );
}

/// A drive that would not let go is reported, not retried, and nothing is
/// swapped: the staged file is thrown away and the service is never stopped.
#[test]
fn a_drive_that_will_not_let_go_stops_the_apply_before_the_service() {
    let harness = Harness::with_mounts(
        "mounts-refuse",
        "0.1.0",
        FakeMounts::refusing("`s3drive unmount --all` exited 4"),
    );
    let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, BODY.to_vec())]));
    let service = std::sync::Arc::new(FakeService::elevated());
    let replacer = std::sync::Arc::new(FakeReplacer::ok());
    let health = std::sync::Arc::new(FakeHealth::healthy());
    let updater = harness.updater(&http, &service, &replacer, &health);

    let error = updater.apply(&harness.plan(), false).unwrap_err();

    assert!(matches!(error, UpdateError::MountInUse { .. }), "{error}");
    assert!(
        error.to_string().contains("drive is still mounted"),
        "{error}"
    );
    assert!(service.calls().is_empty(), "the service is not bounced");
    assert!(replacer.calls().is_empty(), "nothing is swapped");
    assert_eq!(harness.mounts().calls(), vec!["unmount_all"]);
    assert!(
        !harness.staging().join("s3drive.exe").exists(),
        "the staged download is discarded"
    );
}

/// The drives are back on disk after the swap; a scheduler that refuses the
/// task must not turn a healthy update into a failed one.
#[test]
fn a_task_that_will_not_restart_does_not_fail_a_healthy_update() {
    let harness = Harness::with_mounts("task-refuses", "0.1.0", FakeMounts::with_broken_task());
    let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, BODY.to_vec())]));
    let updater = harness.updater(
        &http,
        &std::sync::Arc::new(FakeService::elevated()),
        &std::sync::Arc::new(FakeReplacer::ok()),
        &std::sync::Arc::new(FakeHealth::healthy()),
    );

    let report = updater.apply(&harness.plan(), false).unwrap();

    assert_eq!(report.to, Version::parse(VERSION).unwrap());
    assert_eq!(
        crate::state::read(&harness.config.state)
            .unwrap()
            .unwrap()
            .installed_version,
        VERSION,
        "the applied version is recorded even when the task refuses"
    );
    assert_eq!(
        harness.mounts().calls(),
        vec!["unmount_all", "restart_task"]
    );
}

/// A dry run asks nothing of the mounts either.
#[test]
fn a_dry_run_does_not_touch_the_mounts() {
    let harness = Harness::new("dry-run-mounts", "0.1.0");
    let updater = harness.updater(
        &std::sync::Arc::new(FakeHttp::sequence(vec![])),
        &std::sync::Arc::new(FakeService::elevated()),
        &std::sync::Arc::new(FakeReplacer::ok()),
        &std::sync::Arc::new(FakeHealth::healthy()),
    );

    updater.apply(&harness.plan(), true).unwrap();

    assert!(harness.mounts().calls().is_empty());
}

#[test]
fn a_successful_update_leaves_no_previous_binary_behind() {
    let harness = Harness::new("no-litter", "0.1.0");
    let http = std::sync::Arc::new(FakeHttp::sequence(vec![(200, BODY.to_vec())]));
    let updater = harness.updater(
        &http,
        &std::sync::Arc::new(FakeService::elevated()),
        &std::sync::Arc::new(FakeReplacer::ok()),
        &std::sync::Arc::new(FakeHealth::healthy()),
    );

    let report = updater.apply(&harness.plan(), false).unwrap();

    assert!(
        !report.backup.exists(),
        "the backup is only needed until the health check passes: {}",
        report.backup.display()
    );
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
