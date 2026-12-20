//! Where an installed S3Drive lives on disk.
//!
//! One machine-wide directory: `%ProgramData%\S3Drive` holds the installed
//! binary, the config the service reads, the DPAPI-protected credentials, the
//! install manifest and the default cache root. Everything the installer
//! touches goes through this struct, so a test can point the whole product at
//! a temp directory (`--data-dir`) without touching the real ProgramData.

use std::path::{Path, PathBuf};

use s3drive_service::{CONFIG_FILE_NAME, DATA_DIR_NAME};

use crate::error::InstallerError;

/// File name of the installed binary, i.e. what the SCM and the logon task run.
pub const BINARY_NAME: &str = "s3drive.exe";
/// Subdirectory holding the installed binary.
pub const BIN_DIR_NAME: &str = "bin";
/// DPAPI-protected credentials, next to the config but never inside it.
pub const CREDENTIALS_FILE_NAME: &str = "credentials.dpapi";
/// Record of what the installer put on the machine, used by repair/uninstall.
pub const MANIFEST_FILE_NAME: &str = "install-manifest.toml";
/// Default cache folder, used when the plan does not name one.
pub const CACHE_DIR_NAME: &str = "cache";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    data_dir: PathBuf,
}

impl Layout {
    /// `%ProgramData%\S3Drive`, the normal machine-wide install.
    pub fn machine() -> Self {
        Self::rooted(program_data_root().join(DATA_DIR_NAME))
    }

    /// The same layout under an arbitrary root.
    pub fn rooted(root: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: root.into(),
        }
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn bin_dir(&self) -> PathBuf {
        self.data_dir.join(BIN_DIR_NAME)
    }

    pub fn binary(&self) -> PathBuf {
        self.bin_dir().join(BINARY_NAME)
    }

    pub fn config(&self) -> PathBuf {
        self.data_dir.join(CONFIG_FILE_NAME)
    }

    pub fn credentials(&self) -> PathBuf {
        self.data_dir.join(CREDENTIALS_FILE_NAME)
    }

    pub fn manifest(&self) -> PathBuf {
        self.data_dir.join(MANIFEST_FILE_NAME)
    }

    pub fn default_cache_dir(&self) -> PathBuf {
        self.data_dir.join(CACHE_DIR_NAME)
    }

    pub fn create_dirs(&self) -> Result<(), InstallerError> {
        for dir in [self.data_dir.clone(), self.bin_dir()] {
            std::fs::create_dir_all(&dir)
                .map_err(|e| InstallerError::io("could not create", &dir, e))?;
        }
        Ok(())
    }
}

/// `%ProgramData%` on a normal Windows install; the environment wins so tests
/// and portable installs can point it anywhere.
fn program_data_root() -> PathBuf {
    std::env::var_os("PROGRAMDATA")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("C:\\ProgramData"))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn every_artifact_sits_under_the_data_dir() {
        let layout = Layout::rooted("C:/tmp/s3drive-test");
        assert_eq!(layout.data_dir(), Path::new("C:/tmp/s3drive-test"));
        for path in [
            layout.binary(),
            layout.config(),
            layout.credentials(),
            layout.manifest(),
            layout.default_cache_dir(),
        ] {
            assert!(path.starts_with(layout.data_dir()), "{}", path.display());
        }
        assert!(layout.binary().ends_with("bin/s3drive.exe"));
        assert!(layout.config().ends_with("config.toml"));
    }

    #[test]
    fn machine_layout_hangs_off_program_data() {
        let layout = Layout::machine();
        assert!(layout.config().ends_with("S3Drive/config.toml"));
        assert_eq!(
            layout.data_dir().parent().unwrap(),
            program_data_root().as_path()
        );
    }

    #[test]
    fn create_dirs_is_idempotent() {
        let root = std::env::temp_dir().join("s3drive-installer-layout-dirs");
        let _ = std::fs::remove_dir_all(&root);
        let layout = Layout::rooted(&root);
        layout.create_dirs().unwrap();
        layout.create_dirs().unwrap();
        assert!(layout.bin_dir().is_dir());
        let _ = std::fs::remove_dir_all(&root);
    }
}
