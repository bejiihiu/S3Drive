//! The install manifest: what setup actually put on this machine.
//!
//! Repair and uninstall read it instead of guessing. It holds no secret and no
//! S3 key -- paths, the autostart mode and the mount name are all it needs.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::InstallerError;
use crate::fsutil;
use crate::layout::Layout;
use crate::plan::{AutostartMode, InstallPlan};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    /// Installer version that wrote this machine.
    pub version: String,
    /// `service` or `logon-task`; unknown values are treated as logon-task.
    pub autostart: String,
    pub binary: PathBuf,
    pub config: PathBuf,
    pub credentials: PathBuf,
    pub mount: String,
}

impl Manifest {
    pub fn for_plan(plan: &InstallPlan, layout: &Layout) -> Self {
        Self {
            version: crate::VERSION.to_owned(),
            autostart: plan.autostart.as_str().to_owned(),
            binary: layout.binary(),
            config: layout.config(),
            credentials: layout.credentials(),
            mount: plan.mount_name.clone(),
        }
    }

    pub fn load(path: &Path) -> Result<Self, InstallerError> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| InstallerError::io("could not read", path, e))?;
        toml::from_str(&text).map_err(|e| InstallerError::Manifest {
            path: path.to_path_buf(),
            message: e.to_string(),
        })
    }

    pub fn save(&self, path: &Path) -> Result<(), InstallerError> {
        let text = toml::to_string(self).map_err(|e| InstallerError::Manifest {
            path: path.to_path_buf(),
            message: e.to_string(),
        })?;
        fsutil::write_atomic(path, text.as_bytes())
    }

    /// Autostart as recorded. An unrecognised value means a manifest written by
    /// a newer build; falling back to the logon task keeps repair honest and
    /// harmless (it can install a task, it cannot silently take over a service).
    pub fn autostart_mode(&self) -> AutostartMode {
        AutostartMode::parse(&self.autostart).unwrap_or(AutostartMode::LogonTask)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn plan() -> InstallPlan {
        InstallPlan::blank(
            PathBuf::from("C:\\ProgramData\\S3Drive\\cache"),
            AutostartMode::Service,
        )
    }

    #[test]
    fn a_manifest_round_trips_through_a_file() {
        let dir = std::env::temp_dir().join("s3drive-installer-manifest");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("install-manifest.toml");
        let layout = Layout::rooted(&dir);

        let manifest = Manifest::for_plan(&plan(), &layout);
        manifest.save(&path).unwrap();
        let loaded = Manifest::load(&path).unwrap();
        assert_eq!(loaded, manifest);
        assert_eq!(loaded.autostart_mode(), AutostartMode::Service);
        assert_eq!(loaded.mount, "default");
        assert_eq!(loaded.binary, layout.binary());
        // a manifest never carries a key
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(!text.to_lowercase().contains("secret"), "{text}");
        assert!(!text.to_lowercase().contains("access_key"), "{text}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_unknown_autostart_value_falls_back_to_the_task() {
        let manifest = Manifest {
            version: "9.9.9".to_owned(),
            autostart: "quantum".to_owned(),
            binary: PathBuf::from("b"),
            config: PathBuf::from("c"),
            credentials: PathBuf::from("d"),
            mount: "m".to_owned(),
        };
        assert_eq!(manifest.autostart_mode(), AutostartMode::LogonTask);
    }
}
