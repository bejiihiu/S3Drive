//! What this machine is running, according to the updater itself.
//!
//! `install-manifest.toml` belongs to the installer: it is written once, at
//! install time, and says which build was installed. After an apply the machine
//! runs something newer, and a check that still trusted the manifest would offer
//! the same release forever — a download and a service bounce on every trigger.
//! So the applied version is recorded here, in a file the updater owns, and read
//! back before the manifest. The manifest is only the fallback for a machine
//! that has never been updated by this crate, which is exactly what a fresh
//! installer run leaves behind.
//!
//! The file is written atomically (temp then rename) and parsed strictly: a
//! half-written or hand-edited state is an error, because silently falling back
//! to the manifest would resurrect the re-apply loop this file exists to stop.

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use s3drive_utils::time::format_rfc3339_secs;
use semver::Version;
use serde::{Deserialize, Serialize};

use crate::asset::Digest;
use crate::config::{self, UpdaterConfig};
use crate::error::UpdateError;

pub const STATE_FILE_NAME: &str = "update-state.json";

/// The record of the last successful apply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateState {
    /// The version now on disk, in `semver` form.
    pub installed_version: String,
    /// When the apply finished, RFC 3339 in UTC.
    pub updated_at: String,
    /// Release tag the binary came from, kept for support.
    pub source_release: String,
    /// Digest of the bytes that were installed.
    pub digest: String,
}

impl UpdateState {
    pub fn version(&self) -> Result<Version, UpdateError> {
        Version::parse(&self.installed_version).map_err(|_| UpdateError::State {
            path: PathBuf::from(STATE_FILE_NAME),
            message: format!(
                "installed_version {:?} is not a semantic version",
                self.installed_version
            ),
        })
    }
}

/// Read the state file. A missing file is `None`, not an error: that is a
/// machine the installer set up and the updater has not touched yet.
pub fn read(path: &Path) -> Result<Option<UpdateState>, UpdateError> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(UpdateError::io("could not read", path, error)),
    };
    let state: UpdateState = serde_json::from_str(&text).map_err(|error| UpdateError::State {
        path: path.to_path_buf(),
        message: error.to_string(),
    })?;
    state.version().map_err(|error| UpdateError::State {
        path: path.to_path_buf(),
        message: error.to_string(),
    })?;
    Ok(Some(state))
}

/// Record a finished apply. Called only after the new binary passed its health
/// check, so the file never claims a version that is not on disk.
pub fn record(
    path: &Path,
    version: &Version,
    release: &str,
    digest: Digest,
) -> Result<UpdateState, UpdateError> {
    let state = UpdateState {
        installed_version: version.to_string(),
        updated_at: format_rfc3339_secs(SystemTime::now()),
        source_release: release.to_owned(),
        digest: digest.to_string(),
    };
    let text = serde_json::to_string_pretty(&state).map_err(|error| UpdateError::State {
        path: path.to_path_buf(),
        message: error.to_string(),
    })?;
    write_atomically(path, &text)?;
    Ok(state)
}

/// Write the whole document next to its destination and rename it over, so a
/// crash leaves the previous state in place instead of a truncated one.
fn write_atomically(path: &Path, text: &str) -> Result<(), UpdateError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| UpdateError::io("could not create", parent, error))?;
    }
    let mut temporary = path.as_os_str().to_os_string();
    temporary.push(".tmp");
    let temporary = PathBuf::from(temporary);
    std::fs::write(&temporary, text)
        .map_err(|error| UpdateError::io("could not write", &temporary, error))?;
    std::fs::rename(&temporary, path).map_err(|error| {
        let _ = std::fs::remove_file(&temporary);
        UpdateError::io("could not move into place", path, error)
    })
}

/// The version running now: the updater's state first, the installer's manifest
/// only when the updater has never applied anything.
pub fn current_version(config: &UpdaterConfig) -> Result<Version, UpdateError> {
    match read(&config.state)? {
        Some(state) => state.version().map_err(|error| UpdateError::State {
            path: config.state.clone(),
            message: error.to_string(),
        }),
        None => config::installed_version(&config.manifest),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::config::{MANIFEST_FILE_NAME, UpdaterConfig};

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("s3drive-updater-state-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn digest() -> Digest {
        Digest::parse(&format!("sha256:{}", "a".repeat(64))).unwrap()
    }

    #[test]
    fn a_recorded_apply_round_trips() {
        let dir = temp_dir("round-trip");
        let path = dir.join(STATE_FILE_NAME);
        let recorded = record(&path, &Version::new(0, 2, 0), "v0.2.0", digest()).unwrap();

        let read_back = read(&path).unwrap().unwrap();
        assert_eq!(read_back, recorded);
        assert_eq!(read_back.installed_version, "0.2.0");
        assert_eq!(read_back.source_release, "v0.2.0");
        assert_eq!(read_back.digest, digest().to_string());
        assert!(
            read_back.updated_at.ends_with('Z') && read_back.updated_at.len() == 20,
            "{}",
            read_back.updated_at
        );
        assert!(!dir.join("update-state.json.tmp").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_state_file_wins_over_the_manifest() {
        let dir = temp_dir("wins");
        let config = UpdaterConfig {
            manifest: dir.join(MANIFEST_FILE_NAME),
            state: dir.join(STATE_FILE_NAME),
            ..UpdaterConfig::default()
        };
        std::fs::write(&config.manifest, "version = \"0.1.0\"\n").unwrap();
        record(&config.state, &Version::new(0, 2, 0), "v0.2.0", digest()).unwrap();

        assert_eq!(current_version(&config).unwrap(), Version::new(0, 2, 0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn without_a_state_file_the_manifest_is_the_answer() {
        let dir = temp_dir("fallback");
        let config = UpdaterConfig {
            manifest: dir.join(MANIFEST_FILE_NAME),
            state: dir.join(STATE_FILE_NAME),
            ..UpdaterConfig::default()
        };
        std::fs::write(&config.manifest, "version = \"0.1.0\"\n").unwrap();

        assert_eq!(current_version(&config).unwrap(), Version::new(0, 1, 0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_broken_state_file_is_an_error_not_a_silent_fallback() {
        let dir = temp_dir("broken");
        let config = UpdaterConfig {
            manifest: dir.join(MANIFEST_FILE_NAME),
            state: dir.join(STATE_FILE_NAME),
            ..UpdaterConfig::default()
        };
        std::fs::write(&config.manifest, "version = \"0.1.0\"\n").unwrap();
        std::fs::write(&config.state, r#"{"installed_version":"#).unwrap();

        assert!(matches!(
            current_version(&config).unwrap_err(),
            UpdateError::State { .. }
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_state_file_naming_a_non_version_is_refused() {
        let dir = temp_dir("nightly");
        let path = dir.join(STATE_FILE_NAME);
        std::fs::write(
            &path,
            r#"{"installed_version":"nightly","updated_at":"2026-12-20T00:00:00Z","source_release":"v1","digest":"sha256:aa"}"#,
        )
        .unwrap();
        assert!(matches!(
            read(&path).unwrap_err(),
            UpdateError::State { .. }
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
