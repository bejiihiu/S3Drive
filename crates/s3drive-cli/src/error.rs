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

/// What a successful run tells the process to exit with.
///
/// Almost always [`Outcome::DONE`]. The exception is `s3drive update check`,
/// which keeps the updater's contract: `10` means "a newer release exists", so
/// a scheduler can branch on the code instead of parsing the line above it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Outcome(u8);

impl Outcome {
    pub const DONE: Self = Self(0);

    pub fn new(code: u8) -> Self {
        Self(code)
    }

    pub fn code(self) -> u8 {
        self.0
    }
}

impl Default for Outcome {
    fn default() -> Self {
        Self::DONE
    }
}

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

    #[error("metadata index error: {0}")]
    Metadata(#[from] s3drive_metadata::MetadataError),

    #[error("consistency error: {0}")]
    Consistency(#[from] s3drive_consistency::ConsistencyError),

    #[error("namespace error: {0}")]
    Catalog(#[from] s3drive_catalog::CatalogError),

    #[error("file engine error: {0}")]
    Engine(#[from] s3drive_fs::FsError),

    #[error("object store error: {0}")]
    Store(#[from] s3drive_storage::StorageError),

    /// A refusal of a `pool` verb, with its own exit code (20-24).
    #[error("{0}")]
    Pool(#[from] crate::pool::PoolError),

    /// A pool volume could not be brought up.
    ///
    /// Its own variant because the code matters: exit 4 is "the run happened
    /// and did not reach its target", which is what a wrapper needs to see for
    /// a volume that never appeared. A pool whose catalog will not open, a
    /// member whose sealed keys will not decrypt, a store the pool refuses to
    /// build -- all of them are this, and none of them is ever a half-mounted
    /// volume: the letter does not exist yet when they happen.
    #[error("{0}")]
    PoolMount(String),

    #[error("service error: {0}")]
    Service(#[from] s3drive_service::ServiceError),

    #[cfg(feature = "setup")]
    #[error(transparent)]
    Setup(#[from] s3drive_installer::InstallerError),

    #[cfg(feature = "update")]
    #[error(transparent)]
    Update(#[from] s3drive_updater::UpdateError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    Message(String),

    #[error(
        "the mount engine is not linked into this build: there is no WinFsp host, \
         so nothing was mounted for {mount:?}; rebuild with `--features winfsp-host`"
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
            Self::Pool(error) => error.exit_code(),
            // the same code the rest of the CLI gives a run that started and
            // did not reach its target: nothing was mounted, and a wrapper has
            // to be able to tell that apart from "you typed it wrong"
            Self::PoolMount(_) => crate::EXIT_INCOMPLETE_STEPS,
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
