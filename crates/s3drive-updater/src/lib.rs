//! Auto-update from GitHub Releases.
//!
//! The module is deliberately thin: ask GitHub what the latest release is,
//! pick one asset by exact name, require its digest — and refuse everything
//! that cannot be verified. Applying the update is the next layer, kept out of
//! this one so the check can run without any right to touch the machine.
//!
//! Who owns what: the installer still owns installation (config, credentials,
//! SCM registration, repair); this crate only replaces the executable of an
//! installed machine. Every side effect goes through a seam — here,
//! [`HttpClient`] — so the whole check runs in tests without a network.
//!
//! Windows only in practice: the swap and the SCM are Win32. The transport and
//! the orchestration compile anywhere, which is what lets the tests run
//! everywhere.

use semver::Version;

pub mod asset;
pub mod config;
pub mod error;
pub mod http;
pub mod release;

pub use asset::{AssetSpec, Digest};
pub use config::UpdaterConfig;
pub use error::UpdateError;
pub use http::{HttpClient, UreqClient};
pub use release::Release;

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

/// The check, over an injected transport.
pub struct Updater {
    config: UpdaterConfig,
    http: Box<dyn HttpClient>,
}

impl Updater {
    pub fn new(config: UpdaterConfig, http: Box<dyn HttpClient>) -> Self {
        Self { config, http }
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
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::http::{HttpClient, HttpResponse};
    use sha2::{Digest as _, Sha256};
    use std::path::PathBuf;
    use std::sync::Mutex;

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
            let dir = std::env::temp_dir().join(format!("s3drive-updater-check-{name}"));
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

        fn updater(&self, http: &std::sync::Arc<FakeHttp>) -> Updater {
            Updater::new(self.config.clone(), Box::new(std::sync::Arc::clone(http)))
        }
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    #[test]
    fn check_twice_reports_the_same_plan() {
        let harness = Harness::new("idempotent", "0.1.0");
        let http = std::sync::Arc::new(FakeHttp::sequence(vec![
            (200, release_json().into_bytes()),
            (200, release_json().into_bytes()),
        ]));
        let updater = harness.updater(&http);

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
        let updater = harness.updater(&http);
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
        let updater = harness.updater(&http);
        assert!(matches!(
            updater.check().unwrap_err(),
            UpdateError::RateLimited { .. }
        ));
    }
}
