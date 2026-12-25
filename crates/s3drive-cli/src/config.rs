//! `s3drive config ...` -- check and print the document the service reads.

use std::path::Path;

use s3drive_config::Config;

use crate::error::CliError;

/// Load a document, turning "no such file" into the one error a user can act
/// on and everything else into "invalid configuration in <path>".
pub fn load(path: &Path) -> Result<Config, CliError> {
    if !path.is_file() {
        return Err(CliError::ConfigMissing {
            path: path.to_path_buf(),
        });
    }
    Config::load(path).map_err(|source| CliError::Config {
        path: path.to_path_buf(),
        source,
    })
}

/// Validate and summarize: what a person wants to see after editing the file.
pub fn validate_report(path: &Path) -> Result<String, CliError> {
    let config = load(path)?;
    let mut out = String::new();
    out.push_str(&format!("configuration is valid: {}\n", path.display()));
    out.push_str(&format!(
        "  cache directory: {}\n",
        config.cache.directory.display()
    ));
    out.push_str(&format!(
        "  cache size: {} bytes\n",
        config.cache.max_size.as_bytes()
    ));
    out.push_str(&format!("  mounts: {}\n", config.mounts.len()));
    for (name, mount) in &config.mounts {
        out.push_str(&format!(
            "    {name}: {} -> {} (bucket {})\n",
            mount.endpoint,
            mount.normalized_drive_letter(),
            mount.bucket
        ));
    }
    Ok(out)
}

/// Effective configuration as TOML: defaults, the file, then `S3DRIVE_*`
/// environment overrides. Nothing here is secret -- credentials live in the OS
/// credential store and never enter this document.
pub fn show_report(path: &Path) -> Result<String, CliError> {
    let mut config = load(path)?;
    config.apply_env_overrides()?;
    Ok(config.to_toml_string()?)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use std::path::PathBuf;

    const VALID: &str = r#"
[cache]
max_size = "1GiB"

[mounts.production]
endpoint = "https://s3.example.com"
bucket = "my-projects"
drive_letter = "s:"
namespace = "native"
"#;

    /// A config file in the OS temp dir; the caller cleans up.
    fn write_temp(name: &str, text: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("s3drive-cli-config-{name}"));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, text).unwrap();
        path
    }

    #[test]
    fn validate_summarizes_a_good_document() {
        let path = write_temp("valid", VALID);
        let report = validate_report(&path).unwrap();
        assert!(report.contains("is valid"), "{report}");
        assert!(report.contains("production"), "{report}");
        assert!(report.contains("S:"), "{report}");
        assert!(report.contains("1073741824"), "{report}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn missing_file_says_which_path_to_create() {
        let path = std::env::temp_dir().join("s3drive-cli-config-absent/none.toml");
        let err = validate_report(&path).unwrap_err();
        assert!(matches!(err, CliError::ConfigMissing { .. }), "{err:?}");
        assert_eq!(err.exit_code(), crate::EXIT_FAILURE);
        assert!(err.to_string().contains("none.toml"), "{err}");
    }

    #[test]
    fn invalid_document_names_the_file_and_the_field() {
        let path = write_temp(
            "bad",
            "[mounts.production]\nendpoint = \"ftp://x\"\nbucket = \"b\"\n",
        );
        let err = validate_report(&path).unwrap_err();
        match &err {
            CliError::Config { path: named, .. } => assert_eq!(named, &path),
            other => panic!("expected Config error, got {other:?}"),
        }
        assert!(err.to_string().contains("endpoint"), "{err}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn show_prints_toml_that_round_trips() {
        let path = write_temp("show", VALID);
        let text = show_report(&path).unwrap();
        let reparsed = Config::from_toml_str(&text).unwrap();
        assert_eq!(reparsed.mounts["production"].bucket, "my-projects");
        assert!(text.contains("max_size"), "{text}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
