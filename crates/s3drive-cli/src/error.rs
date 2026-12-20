//! Failures surfaced by the CLI, each with the exit code it maps to.
//!
//! Exit codes are part of the contract because scripts drive this binary:
//! 0 success, 1 plain failure (config, io, doctor findings), 3 "the mount
//! engine is not linked into this build" -- a distinct code so a wrapper can
//! tell "not supported yet" apart from "it broke".

use std::path::PathBuf;

use thiserror::Error;

pub const EXIT_FAILURE: u8 = 1;
pub const EXIT_ENGINE_NOT_LINKED: u8 = 3;

#[derive(Debug, Error)]
pub enum CliError {
    #[error("configuration file {path} does not exist; create it or pass --config")]
    ConfigMissing { path: PathBuf },

    #[error("invalid configuration in {path}: {source}")]
    Config {
        path: PathBuf,
        #[source]
        source: s3drive_config::ConfigError,
    },

    #[error("invalid configuration: {0}")]
    ConfigValue(#[from] s3drive_config::ConfigError),

    #[error("cache error: {0}")]
    Cache(#[from] s3drive_cache::CacheError),

    #[error("service error: {0}")]
    Service(#[from] s3drive_service::ServiceError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    Message(String),

    #[error(
        "the mount engine is not linked into this build yet (the filesystem crate has not \
         landed in this workspace), so nothing was mounted for {mount:?}; \
         configuration and the service shell are usable today"
    )]
    EngineNotLinked { mount: String },
}

impl CliError {
    pub fn message(text: impl Into<String>) -> Self {
        Self::Message(text.into())
    }

    pub fn exit_code(&self) -> u8 {
        match self {
            Self::EngineNotLinked { .. } => EXIT_ENGINE_NOT_LINKED,
            _ => EXIT_FAILURE,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn engine_not_linked_has_its_own_exit_code() {
        let error = CliError::EngineNotLinked {
            mount: "production".to_owned(),
        };
        let text = error.to_string();
        assert_eq!(error.exit_code(), EXIT_ENGINE_NOT_LINKED);
        assert!(text.contains("not linked"), "{text}");
        assert!(text.contains("production"), "{text}");
    }

    #[test]
    fn plain_failures_use_exit_one() {
        assert_eq!(CliError::message("nope").exit_code(), EXIT_FAILURE);
    }
}
