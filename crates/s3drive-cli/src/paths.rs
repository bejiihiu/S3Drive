//! Where the CLI expects things to live on disk.
//!
//! Machine-wide by default: the service and an admin's CLI have to agree on
//! one document, and the cache is shared between them. Overrides come from
//! `--config`, `S3DRIVE_CACHE_DIRECTORY`, or (for the cache) `--dir`.

use std::path::{Path, PathBuf};

use s3drive_service::DATA_DIR_NAME;

/// `%ProgramData%` on a normal Windows install; the environment wins so
/// tests and portable installs can point it anywhere.
pub fn program_data_root() -> PathBuf {
    std::env::var_os("PROGRAMDATA")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("C:\\ProgramData"))
}

/// `%ProgramData%\S3Drive` -- config plus the default cache root.
pub fn data_dir() -> PathBuf {
    program_data_root().join(DATA_DIR_NAME)
}

/// `%ProgramData%\S3Drive\config.toml`.
pub fn default_config_path() -> PathBuf {
    data_dir().join(s3drive_service::CONFIG_FILE_NAME)
}

/// The file the command should actually use.
pub fn config_path(override_path: Option<&Path>) -> PathBuf {
    override_path.map_or_else(default_config_path, Path::to_path_buf)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn override_wins_over_the_default() {
        let explicit = Path::new("D:/s3drive/test.toml");
        assert_eq!(config_path(Some(explicit)), explicit);
    }

    #[test]
    fn default_path_sits_under_program_data() {
        let path = default_config_path();
        assert!(path.ends_with("S3Drive/config.toml"));
        assert_eq!(
            path.parent().unwrap().parent().unwrap(),
            program_data_root().as_path()
        );
    }
}
