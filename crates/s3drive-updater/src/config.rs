//! What the updater is allowed to act on.
//!
//! Defaults describe a normal machine-wide install, so `updater check` works
//! with no configuration at all. `--config` points at a JSON document that
//! overrides them; unknown keys are refused, because a typo that silently
//! points the updater at the wrong binary is worse than a stopped check.

use std::path::{Path, PathBuf};

use semver::Version;
use serde::Deserialize;

use crate::error::UpdateError;

pub const DEFAULT_OWNER: &str = "bejiihiu";
pub const DEFAULT_REPO: &str = "S3Drive";
/// Asset name the release has to publish, as a bare file with a digest.
pub const DEFAULT_ASSET: &str = "s3drive.exe";
pub const DEFAULT_SERVICE: &str = "S3Drive";

pub const BINARY_NAME: &str = "s3drive.exe";
pub const DATA_DIR_NAME: &str = "S3Drive";
pub const BIN_DIR_NAME: &str = "bin";
pub const MANIFEST_FILE_NAME: &str = "install-manifest.toml";
pub const STAGING_DIR_NAME: &str = ".staging";

/// Hard cap on a download, independent of what the API claims.
pub const MAX_DOWNLOAD_BYTES: u64 = 256 * 1024 * 1024;
const STOP_TIMEOUT_SECS: u64 = 30;

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UpdaterConfig {
    /// GitHub owner of the releases repository.
    pub owner: String,
    /// GitHub repository name.
    pub repo: String,
    /// Exact asset name to install.
    pub asset: String,
    /// The installed binary that gets replaced.
    pub binary: PathBuf,
    /// The install manifest the current version is read from.
    pub manifest: PathBuf,
    /// Where a download lands; defaults to `.staging` next to the binary.
    pub staging_dir: Option<PathBuf>,
    /// SCM service name that is stopped around the swap.
    pub service: String,
    /// Upper bound on an asset, and on what the download will accept.
    pub max_download_bytes: u64,
    /// How long a stop or start may take before it counts as failed.
    pub stop_timeout_secs: u64,
}

impl Default for UpdaterConfig {
    fn default() -> Self {
        let data_dir = data_dir();
        Self {
            owner: DEFAULT_OWNER.to_owned(),
            repo: DEFAULT_REPO.to_owned(),
            asset: DEFAULT_ASSET.to_owned(),
            binary: data_dir.join(BIN_DIR_NAME).join(BINARY_NAME),
            manifest: data_dir.join(MANIFEST_FILE_NAME),
            staging_dir: None,
            service: DEFAULT_SERVICE.to_owned(),
            max_download_bytes: MAX_DOWNLOAD_BYTES,
            stop_timeout_secs: STOP_TIMEOUT_SECS,
        }
    }
}

impl UpdaterConfig {
    pub fn load(path: &Path) -> Result<Self, UpdateError> {
        let text = std::fs::read_to_string(path)
            .map_err(|source| UpdateError::io("could not read", path, source))?;
        serde_json::from_str(&text).map_err(|error| UpdateError::Config {
            path: path.to_path_buf(),
            message: error.to_string(),
        })
    }

    /// The staging directory: next to the target by default, which keeps the
    /// final move on the same volume and therefore atomic.
    pub fn staging(&self) -> PathBuf {
        match &self.staging_dir {
            Some(dir) => dir.clone(),
            None => self
                .binary
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join(STAGING_DIR_NAME),
        }
    }

    /// Where the file the update replaces is kept for a rollback.
    pub fn backup(&self) -> PathBuf {
        let mut name = self.binary.file_name().unwrap_or_default().to_os_string();
        name.push(".prev");
        self.binary.with_file_name(name)
    }

    pub fn repo_slug(&self) -> String {
        format!("{}/{}", self.owner, self.repo)
    }
}

/// `%ProgramData%\S3Drive`, the same root the installer writes.
fn data_dir() -> PathBuf {
    let root = std::env::var_os("PROGRAMDATA")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("C:\\ProgramData"));
    root.join(DATA_DIR_NAME)
}

/// The version the installer recorded.
///
/// The manifest is TOML and this crate deliberately carries no TOML parser, so
/// exactly one `version = "…"` line is read. Anything unexpected stops the
/// check instead of guessing: a wrong "current version" would either hide an
/// update or apply one twice.
pub fn installed_version(manifest: &Path) -> Result<Version, UpdateError> {
    let text = std::fs::read_to_string(manifest)
        .map_err(|source| UpdateError::io("could not read", manifest, source))?;
    for line in text.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        if key.trim() != "version" {
            continue;
        }
        let raw = value.trim().trim_matches('"');
        return Version::parse(raw).map_err(|_| UpdateError::Manifest {
            path: manifest.to_path_buf(),
            message: format!("version {raw:?} is not a semantic version"),
        });
    }
    Err(UpdateError::Manifest {
        path: manifest.to_path_buf(),
        message: "no version line; was this machine installed by the installer?".to_owned(),
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("s3drive-updater-config-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn the_defaults_describe_the_machine_wide_install() {
        let config = UpdaterConfig::default();
        assert_eq!(config.repo_slug(), "bejiihiu/S3Drive");
        assert_eq!(config.asset, "s3drive.exe");
        assert_eq!(config.service, "S3Drive");
        assert!(config.binary.ends_with("S3Drive/bin/s3drive.exe"));
        assert!(config.manifest.ends_with("S3Drive/install-manifest.toml"));
        assert_eq!(config.max_download_bytes, MAX_DOWNLOAD_BYTES);
    }

    #[test]
    fn staging_and_backup_sit_next_to_the_binary() {
        let config = UpdaterConfig {
            binary: PathBuf::from("C:/ProgramData/S3Drive/bin/s3drive.exe"),
            ..UpdaterConfig::default()
        };
        assert_eq!(
            config.staging(),
            PathBuf::from("C:/ProgramData/S3Drive/bin/.staging")
        );
        assert_eq!(
            config.backup(),
            PathBuf::from("C:/ProgramData/S3Drive/bin/s3drive.exe.prev")
        );
    }

    #[test]
    fn an_explicit_staging_directory_wins() {
        let config = UpdaterConfig {
            staging_dir: Some(PathBuf::from("D:/staging")),
            ..UpdaterConfig::default()
        };
        assert_eq!(config.staging(), PathBuf::from("D:/staging"));
    }

    #[test]
    fn a_json_document_overrides_the_defaults() {
        let dir = temp_dir("json");
        let path = dir.join("updater.json");
        std::fs::write(
            &path,
            r#"{"owner":"me","repo":"mine","asset":"app.exe","binary":"C:/x/app.exe","manifest":"C:/x/m.toml","stop_timeout_secs":5}"#,
        )
        .unwrap();
        let config = UpdaterConfig::load(&path).unwrap();
        assert_eq!(config.repo_slug(), "me/mine");
        assert_eq!(config.binary, PathBuf::from("C:/x/app.exe"));
        assert_eq!(config.stop_timeout_secs, 5);
        assert_eq!(config.service, "S3Drive", "unmentioned keys keep defaults");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_unknown_key_is_refused_instead_of_ignored() {
        let dir = temp_dir("typo");
        let path = dir.join("updater.json");
        std::fs::write(&path, r#"{"bnary":"C:/typo.exe"}"#).unwrap();
        let error = UpdaterConfig::load(&path).unwrap_err();
        assert!(matches!(error, UpdateError::Config { .. }));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_installed_version_comes_from_the_manifest() {
        let dir = temp_dir("manifest");
        let path = dir.join(MANIFEST_FILE_NAME);
        std::fs::write(
            &path,
            "version = \"1.2.3\"\nautostart = \"service\"\nbinary = \"C:/x\"\n",
        )
        .unwrap();
        assert_eq!(installed_version(&path).unwrap(), Version::new(1, 2, 3));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_manifest_without_a_version_stops_the_check() {
        let dir = temp_dir("manifest-missing");
        let path = dir.join(MANIFEST_FILE_NAME);
        std::fs::write(&path, "autostart = \"service\"\n").unwrap();
        let error = installed_version(&path).unwrap_err();
        assert!(matches!(error, UpdateError::Manifest { .. }));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_manifest_version_that_is_not_a_version_stops_the_check() {
        let dir = temp_dir("manifest-bad");
        let path = dir.join(MANIFEST_FILE_NAME);
        std::fs::write(&path, "version = \"nightly\"\n").unwrap();
        let error = installed_version(&path).unwrap_err();
        assert!(matches!(error, UpdateError::Manifest { .. }));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
