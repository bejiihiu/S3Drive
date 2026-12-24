//! The version the installer recorded.
//!
//! This is the fallback, not the source of truth: [`crate::state`] holds the
//! version the updater last applied, and that file wins whenever it exists. The
//! manifest answers only for a machine this crate has never updated — the state
//! a fresh installer run leaves behind. The updater never rewrites it: it is the
//! installer's file.
//!
//! The manifest is TOML and this crate deliberately carries no TOML parser, so
//! exactly one `version = "…"` line is read. Anything unexpected stops the
//! check instead of guessing: a wrong "current version" would either hide an
//! update or apply one twice.

use std::path::Path;

use semver::Version;

use crate::error::UpdateError;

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
    use std::path::PathBuf;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("s3drive-updater-manifest-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn the_installed_version_comes_from_the_manifest() {
        let dir = temp_dir("version");
        let path = dir.join("install-manifest.toml");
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
        let dir = temp_dir("missing");
        let path = dir.join("install-manifest.toml");
        std::fs::write(&path, "autostart = \"service\"\n").unwrap();
        let error = installed_version(&path).unwrap_err();
        assert!(matches!(error, UpdateError::Manifest { .. }));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_manifest_version_that_is_not_a_version_stops_the_check() {
        let dir = temp_dir("bad");
        let path = dir.join("install-manifest.toml");
        std::fs::write(&path, "version = \"nightly\"\n").unwrap();
        let error = installed_version(&path).unwrap_err();
        assert!(matches!(error, UpdateError::Manifest { .. }));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
