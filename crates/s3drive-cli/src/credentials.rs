//! Where a mount gets its signing keys.
//!
//! Two answers, chosen by `use_installer_credentials`:
//!
//! * the DPAPI file the installer wrote (`credentials.dpapi` in the data
//!   directory, or whatever `credentials_file` names) -- the normal case, and
//!   the reason a mounted volume signs as the account the machine was set up
//!   with;
//! * the SDK's own default chain (environment, shared config/SSO, web
//!   identity, ECS, IMDS) -- for a hand-configured box or a dev machine.
//!
//! A missing file is an error and never a quiet fallback to the second answer:
//! signing as somebody else is a data-loss bug, not a convenience.

use std::path::PathBuf;

use s3drive_config::MountConfig;
use s3drive_credentials::{CredentialsError, Keys};

use crate::error::CliError;
use crate::paths;

/// The key file this mount reads.
pub fn key_file(mount: &MountConfig) -> PathBuf {
    mount
        .credentials_file
        .clone()
        .unwrap_or_else(|| paths::data_dir().join(s3drive_credentials::CREDENTIALS_FILE_NAME))
}

/// The installer's keys for this mount, decrypted.
pub fn load(name: &str, mount: &MountConfig) -> Result<Keys, CliError> {
    let path = key_file(mount);
    s3drive_credentials::read_file(&path).map_err(|error| match error {
        CredentialsError::Missing { .. } => CliError::message(format!(
            "[mounts.{name}] reads its keys from {}, which does not exist. Run \
             `s3drive setup reconfigure` to store them again, point \
             `credentials_file` at the right file, or set \
             `use_installer_credentials = false` to sign with the SDK's default chain",
            path.display()
        )),
        other => CliError::message(format!("[mounts.{name}] keys: {other}")),
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn mount(credentials_file: Option<PathBuf>, use_installer: bool) -> MountConfig {
        MountConfig {
            endpoint: "https://s3.example.com".to_owned(),
            region: "auto".to_owned(),
            bucket: "b".to_owned(),
            prefix: String::new(),
            enabled: true,
            drive_letter: "S:".to_owned(),
            volume_size: s3drive_config::mount::default_volume_size(),
            namespace: s3drive_config::NamespaceMode::Managed,
            consistency: s3drive_config::ConsistencyMode::Optimistic,
            cache_mode: s3drive_config::CacheMode::Standard,
            dispatcher_threads: s3drive_config::mount::DEFAULT_DISPATCHER_THREADS,
            deadlines: s3drive_config::DeadlineConfig::default(),
            multipart: s3drive_config::MultipartConfig::default(),
            retry: s3drive_config::RetryConfig::default(),
            capabilities: s3drive_config::CapabilitiesConfig::default(),
            unconditional_commits: false,
            revalidate_on_open: true,
            revalidate_ttl_ms: s3drive_config::mount::DEFAULT_REVALIDATE_TTL_MS,
            use_installer_credentials: use_installer,
            credentials_file,
            pins: Vec::new(),
            on_conflict: s3drive_config::OnConflict::Manual,
        }
    }

    #[test]
    fn the_machine_default_sits_in_the_data_directory() {
        let path = key_file(&mount(None, true));
        assert!(path.starts_with(paths::data_dir()), "{path:?}");
        assert!(
            path.ends_with(s3drive_credentials::CREDENTIALS_FILE_NAME),
            "{path:?}"
        );
    }

    #[test]
    fn an_explicit_path_wins() {
        let explicit = PathBuf::from("D:/keys/agent.dpapi");
        assert_eq!(key_file(&mount(Some(explicit.clone()), true)), explicit);
    }

    #[test]
    fn a_missing_file_says_how_to_fix_it() {
        let dir = s3drive_testkit::TestDir::new("cli-credentials-missing");
        let path = dir.join("nope.dpapi");
        let error = load("work", &mount(Some(path.clone()), true)).unwrap_err();
        let text = error.to_string();
        assert!(text.contains(&path.display().to_string()), "{text}");
        assert!(text.contains("s3drive setup reconfigure"), "{text}");
        assert!(text.contains("use_installer_credentials = false"), "{text}");
    }

    /// A member's sealed file is not a mount's key file: it names a member and
    /// an endpoint, and a mount that signed with it would sign as somebody whose
    /// binding nobody checked. The mount path refuses it and says which member.
    #[cfg(windows)]
    #[test]
    fn a_member_blob_is_not_mounted_as_the_mounts_keys() {
        let dir = s3drive_testkit::TestDir::new("cli-credentials-member-blob");
        let path = dir.join("keys.dpapi");
        let blob = s3drive_credentials::encrypt_for_member(
            &Keys::new("AKIAEXAMPLE", "top-secret-value"),
            "aws-primary",
            "https://s3.example",
            s3drive_credentials::Scope::CurrentUser,
        )
        .unwrap();
        std::fs::write(&path, blob).unwrap();

        let error = load("work", &mount(Some(path), true)).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("aws-primary"), "{text}");
        assert!(text.contains("pool member"), "{text}");
        assert!(!text.contains("top-secret-value"), "{text}");
    }
}
