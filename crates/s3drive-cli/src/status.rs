//! `s3drive status` -- one screen that answers "is this machine set up and is
//! the thing running". Everything it cannot learn is printed as unknown
//! rather than guessed at.

use std::path::Path;

use s3drive_cache::inspect_cache_dir;
use s3drive_service::{ServiceManager, ServiceStatus};

use crate::cache::human_bytes;
use crate::config;

/// Collect and render the status block. Failures of the individual probes are
/// rendered inline: `status` itself only fails if it cannot print.
pub fn report(config_path: &Path, cache_root: &Path, service: &ServiceManager) -> String {
    let mut out = String::new();

    match config::load(config_path) {
        Ok(config) => {
            out.push_str(&format!(
                "config:   {} ({} mounts)\n",
                config_path.display(),
                config.mounts.len()
            ));
            for (name, mount) in &config.mounts {
                out.push_str(&format!(
                    "          {name}: {} -> {}\n",
                    mount.endpoint,
                    mount.normalized_drive_letter()
                ));
            }
        }
        Err(crate::CliError::ConfigMissing { .. }) => {
            out.push_str(&format!(
                "config:   {} (not created yet)\n",
                config_path.display()
            ));
        }
        Err(error) => {
            out.push_str(&format!("config:   {} is invalid\n", config_path.display()));
            out.push_str(&format!("          {error}\n"));
        }
    }

    match service.status() {
        Ok(status) => out.push_str(&format!("service:  {}\n", describe(&status))),
        Err(error) => out.push_str(&format!("service:  unknown ({error})\n")),
    }

    match inspect_cache_dir(cache_root) {
        Ok(report) if !report.exists => {
            out.push_str(&format!("cache:    {} (empty)\n", cache_root.display()));
        }
        Ok(report) => out.push_str(&format!(
            "cache:    {} ({} blocks, {})\n",
            cache_root.display(),
            report.entries,
            human_bytes(report.total_bytes)
        )),
        Err(error) => out.push_str(&format!("cache:    unknown ({error})\n")),
    }

    out
}

fn describe(status: &ServiceStatus) -> String {
    match status {
        ServiceStatus::NotInstalled => "not installed".to_owned(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use s3drive_service::{CommandOutput, CommandRunner, ServiceError};
    use std::sync::Arc;

    struct Fixed(CommandOutput);

    impl CommandRunner for Fixed {
        fn run(&self, _program: &str, _raw_args: &[String]) -> Result<CommandOutput, ServiceError> {
            Ok(self.0.clone())
        }
    }

    fn running() -> ServiceManager {
        ServiceManager::new(
            "S3Drive",
            Arc::new(Fixed(CommandOutput {
                success: true,
                exit_code: Some(0),
                stdout: "STATE              : 4  RUNNING".to_owned(),
                stderr: String::new(),
            })),
        )
    }

    fn not_installed() -> ServiceManager {
        ServiceManager::new(
            "S3Drive",
            Arc::new(Fixed(CommandOutput {
                success: false,
                exit_code: Some(1060),
                stdout: String::new(),
                stderr: "[SC] OpenService FAILED 1060:".to_owned(),
            })),
        )
    }

    fn temp_config(name: &str, text: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("s3drive-cli-status-{name}"));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, text).unwrap();
        path
    }

    fn empty_cache() -> std::path::PathBuf {
        let path = std::env::temp_dir().join("s3drive-cli-status-cache-none");
        let _ = std::fs::remove_dir_all(&path);
        path
    }

    #[test]
    fn reports_config_mounts_service_and_cache() {
        let path = temp_config(
            "good",
            "[mounts.production]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n",
        );
        let text = report(&path, &empty_cache(), &running());
        assert!(text.contains("1 mounts"), "{text}");
        assert!(text.contains("production"), "{text}");
        assert!(text.contains("service:  running"), "{text}");
        assert!(text.contains("(empty)"), "{text}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn missing_config_and_missing_service_are_reported_not_fatal() {
        let text = report(
            Path::new("D:/definitely/absent/config.toml"),
            &empty_cache(),
            &not_installed(),
        );
        assert!(text.contains("not created yet"), "{text}");
        assert!(text.contains("service:  not installed"), "{text}");
    }

    #[test]
    fn invalid_config_is_shown_with_its_reason() {
        let path = temp_config("bad", "[mounts.bad]\nendpoint = \"nope\"\nbucket = \"b\"\n");
        let text = report(&path, &empty_cache(), &running());
        assert!(text.contains("is invalid"), "{text}");
        assert!(text.contains("endpoint"), "{text}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
