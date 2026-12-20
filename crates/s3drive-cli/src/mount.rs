//! `s3drive mount` / `s3drive unmount`.
//!
//! Nothing in this build drives the engine to a volume: the WinFsp adapter is
//! not linked in yet, so both verbs end in [`CliError::EngineNotLinked`] and
//! exit code 3 -- deliberately not exit 1, so a wrapper script can tell "not
//! available in this build" apart from "the mount broke". Everything up to that
//! point is real: the document is parsed, the mount name is resolved and the
//! session guard runs, so the arguments are checked exactly as they will be
//! once the adapter is there.

use std::path::Path;

use s3drive_service::{RunMode, require_interactive};

use crate::config;
use crate::error::CliError;

/// Mount one configured mount, every one of them, or the only one there is.
pub fn mount(config_path: &Path, name: Option<&str>, all: bool) -> Result<String, CliError> {
    mount_in(config_path, name, all, RunMode::detect())
}

/// Unmount. Same resolution and the same typed error: a volume this build
/// cannot have mounted is not one it can take down. The session guard is the
/// same one mount runs, and for the same reason: a drive letter lives in a
/// user's session, so a request from session 0 has to fail loudly.
pub fn unmount(config_path: &Path, name: Option<&str>, all: bool) -> Result<String, CliError> {
    unmount_in(config_path, name, all, RunMode::detect())
}

fn mount_in(
    config_path: &Path,
    name: Option<&str>,
    all: bool,
    mode: RunMode,
) -> Result<String, CliError> {
    let config = config::load(config_path)?;
    let targets = resolve_targets(&config, config_path, name, all)?;
    require_interactive(mode)?;
    Err(CliError::EngineNotLinked {
        mount: targets.join(", "),
    })
}

fn unmount_in(
    config_path: &Path,
    name: Option<&str>,
    all: bool,
    mode: RunMode,
) -> Result<String, CliError> {
    let config = config::load(config_path)?;
    let targets = resolve_targets(&config, config_path, name, all)?;
    require_interactive(mode)?;
    Err(CliError::EngineNotLinked {
        mount: targets.join(", "),
    })
}

/// Which mounts the command is about, as human labels (`production (S:)`).
fn resolve_targets(
    config: &s3drive_config::Config,
    config_path: &Path,
    name: Option<&str>,
    all: bool,
) -> Result<Vec<String>, CliError> {
    if all {
        if config.mounts.is_empty() {
            return Err(CliError::message(format!(
                "{} has no mounts configured",
                config_path.display()
            )));
        }
        return Ok(config
            .mounts
            .iter()
            .map(|(name, mount)| label(name, mount))
            .collect());
    }
    if let Some(name) = name {
        let mount = config.mounts.get(name).ok_or_else(|| {
            CliError::message(format!(
                "no mount named {name:?} in {}; configured: {}",
                config_path.display(),
                names(config)
            ))
        })?;
        return Ok(vec![label(name, mount)]);
    }
    match config.mounts.len() {
        0 => Err(CliError::message(format!(
            "{} has no mounts configured",
            config_path.display()
        ))),
        1 => Ok(config
            .mounts
            .iter()
            .map(|(name, mount)| label(name, mount))
            .collect()),
        _ => Err(CliError::message(format!(
            "several mounts are configured ({}); name one or pass --all",
            names(config)
        ))),
    }
}

fn label(name: &str, mount: &s3drive_config::MountConfig) -> String {
    format!("{name} ({})", mount.normalized_drive_letter())
}

fn names(config: &s3drive_config::Config) -> String {
    config.mounts.keys().cloned().collect::<Vec<_>>().join(", ")
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use std::path::PathBuf;

    const TWO_MOUNTS: &str = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b1"
drive_letter = "S:"

[mounts.archive]
endpoint = "https://s3.example.com"
bucket = "b2"
drive_letter = "T:"
"#;

    const ONE_MOUNT: &str = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b1"
drive_letter = "S:"
"#;

    fn temp_config(name: &str, text: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("s3drive-cli-mount-{name}"));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, text).unwrap();
        path
    }

    fn engine_not_linked(error: &CliError) -> &str {
        match error {
            CliError::EngineNotLinked { mount } => mount,
            other => panic!("expected EngineNotLinked, got {other:?}"),
        }
    }

    #[test]
    fn a_named_mount_ends_in_the_typed_error() {
        let path = temp_config("named", ONE_MOUNT);
        let error = mount(&path, Some("production"), false).unwrap_err();
        assert_eq!(error.exit_code(), 3);
        assert_eq!(engine_not_linked(&error), "production (S:)");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn the_only_mount_is_the_default_target() {
        let path = temp_config("only", ONE_MOUNT);
        let error = mount(&path, None, false).unwrap_err();
        assert_eq!(engine_not_linked(&error), "production (S:)");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn several_mounts_need_a_name_or_all() {
        let path = temp_config("several", TWO_MOUNTS);
        let error = mount(&path, None, false).unwrap_err();
        assert!(error.to_string().contains("--all"), "{error}");
        let all = mount(&path, None, true).unwrap_err();
        let targets = engine_not_linked(&all);
        assert!(targets.contains("production (S:)"), "{targets}");
        assert!(targets.contains("archive (T:)"), "{targets}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn an_unknown_name_lists_what_there_is() {
        let path = temp_config("unknown", TWO_MOUNTS);
        let error = mount(&path, Some("nope"), false).unwrap_err();
        assert!(error.to_string().contains("archive"), "{error}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn no_mounts_at_all_is_a_plain_failure() {
        let path = temp_config("empty", "[cache]\nmax_size = \"1GiB\"\n");
        let error = mount(&path, None, true).unwrap_err();
        assert_eq!(error.exit_code(), 1);
        assert!(error.to_string().contains("no mounts"), "{error}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn unmount_reports_the_same_missing_engine() {
        let path = temp_config("unmount", ONE_MOUNT);
        let error = unmount(&path, Some("production"), false).unwrap_err();
        assert_eq!(error.exit_code(), 3);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// A drive letter belongs to a user's session, and the SCM starts services
    /// in session 0. Both verbs have to say so instead of pretending.
    #[test]
    fn both_verbs_refuse_a_service_session() {
        let path = temp_config("session", ONE_MOUNT);
        for error in [
            mount_in(&path, None, false, RunMode::Service).unwrap_err(),
            unmount_in(&path, None, false, RunMode::Service).unwrap_err(),
        ] {
            assert!(
                matches!(error, CliError::Service(_)),
                "expected the session guard, got {error:?}"
            );
            assert!(
                error.to_string().contains("interactive"),
                "the message says what is wrong: {error}"
            );
        }
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
