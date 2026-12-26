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
/// What earlier releases also copied into `bin/`, one file per program. The
/// release ships a single exe now, so a machine installed before that keeps
/// these as leftovers until setup or uninstall sweeps them.
pub const LEGACY_BINARY_NAMES: [&str; 2] = ["installer.exe", "updater.exe"];
/// DPAPI-protected credentials, next to the config but never inside it.
pub const CREDENTIALS_FILE_NAME: &str = "credentials.dpapi";
/// Record of what the installer put on the machine, used by repair/uninstall.
/// The name has one home ([`s3drive_service::INSTALL_MANIFEST_FILE_NAME`])
/// because the support bundle looks for the same file from another crate.
pub const MANIFEST_FILE_NAME: &str = s3drive_service::INSTALL_MANIFEST_FILE_NAME;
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

    /// The copy of the WinFsp runtime DLL that sits next to the binary, because
    /// the mount host imports it at load time.
    pub fn winfsp_dll(&self) -> PathBuf {
        self.bin_dir().join(crate::winfsp::RUNTIME_DLL_NAME)
    }

    pub fn config(&self) -> PathBuf {
        self.data_dir.join(CONFIG_FILE_NAME)
    }

    pub fn credentials(&self) -> PathBuf {
        self.data_dir.join(CREDENTIALS_FILE_NAME)
    }

    /// One sealed credentials file per pool member lives here, so a copy of one
    /// member's file is one provider's keys and not the whole pool's.
    pub fn credentials_dir(&self) -> PathBuf {
        self.data_dir
            .join(s3drive_credentials::CREDENTIALS_DIR_NAME)
    }

    /// `<data>\credentials\<member>.dpapi`, the one place a member's keys live.
    /// The name is derived from the member id by the credentials crate, so a
    /// writer and a reader cannot disagree about it.
    pub fn member_credentials(
        &self,
        member: &str,
    ) -> Result<PathBuf, s3drive_credentials::CredentialsError> {
        s3drive_credentials::member_file_path(&self.data_dir, member)
    }

    pub fn manifest(&self) -> PathBuf {
        self.data_dir.join(MANIFEST_FILE_NAME)
    }

    pub fn default_cache_dir(&self) -> PathBuf {
        self.data_dir.join(CACHE_DIR_NAME)
    }

    pub fn create_dirs(&self) -> Result<(), InstallerError> {
        for dir in [
            self.data_dir.clone(),
            self.bin_dir(),
            self.credentials_dir(),
        ] {
            std::fs::create_dir_all(&dir)
                .map_err(|e| InstallerError::io("could not create", &dir, e))?;
        }
        Ok(())
    }

    /// Remove the per-program files older releases put next to the single exe.
    ///
    /// Returns the paths that went. A file that is not there is not an error,
    /// and a locked one is left for the next run: the sweep exists to tidy a
    /// machine up, never to fail an install or an uninstall over a stray copy.
    pub fn remove_legacy_binaries(&self) -> Vec<PathBuf> {
        let mut removed = Vec::new();
        for name in LEGACY_BINARY_NAMES {
            let path = self.bin_dir().join(name);
            if path.is_file() && std::fs::remove_file(&path).is_ok() {
                removed.push(path);
            }
        }
        removed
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
            layout.winfsp_dll(),
            layout.config(),
            layout.credentials(),
            layout.manifest(),
            layout.default_cache_dir(),
        ] {
            assert!(path.starts_with(layout.data_dir()), "{}", path.display());
        }
        assert!(layout.binary().ends_with("bin/s3drive.exe"));
        assert!(layout.winfsp_dll().ends_with("bin/winfsp-x64.dll"));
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

    #[test]
    fn the_legacy_sweep_takes_only_the_old_program_files() {
        let root = std::env::temp_dir().join("s3drive-installer-layout-legacy");
        let _ = std::fs::remove_dir_all(&root);
        let layout = Layout::rooted(&root);
        layout.create_dirs().unwrap();
        for name in LEGACY_BINARY_NAMES {
            std::fs::write(layout.bin_dir().join(name), b"old").unwrap();
        }
        std::fs::write(layout.binary(), b"current").unwrap();
        std::fs::write(layout.bin_dir().join("notes.txt"), b"not ours").unwrap();

        let removed = layout.remove_legacy_binaries();
        assert_eq!(removed.len(), LEGACY_BINARY_NAMES.len());
        // the installed binary and an unrelated file stay
        assert!(layout.binary().is_file());
        assert!(layout.bin_dir().join("notes.txt").is_file());
        // a second sweep finds nothing and does not fail
        assert!(layout.remove_legacy_binaries().is_empty());
        let _ = std::fs::remove_dir_all(&root);
    }
}
