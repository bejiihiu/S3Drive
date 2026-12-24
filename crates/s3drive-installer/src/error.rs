//! Everything the installer can refuse to do, with the sentence the user gets.

use std::path::PathBuf;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum InstallerError {
    #[error("{action} {path}: {source}")]
    Io {
        action: String,
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("invalid {field}: {message}")]
    InvalidField {
        field: &'static str,
        message: String,
    },

    #[error(transparent)]
    Config(#[from] s3drive_config::ConfigError),

    #[error(transparent)]
    Service(#[from] s3drive_service::ServiceError),

    #[error(
        "installing the background service needs an elevated console: right-click `s3drive.exe` \
         and pick \"Run as administrator\", or choose the logon-task mode, which runs per user \
         and needs no elevation"
    )]
    AdminRequired,

    #[error(
        "{path} already holds a working configuration; run `s3drive setup reconfigure` to change \
         it (add --replace to overwrite it from a fresh install)"
    )]
    AlreadyConfigured { path: PathBuf },

    #[error("S3Drive is not installed under {path}; run `s3drive setup install` first")]
    NotInstalled { path: PathBuf },

    #[error(
        "the Task Scheduler refused the logon task: {detail}. On a machine where on-logon tasks \
         need elevation, rerun this setup as administrator"
    )]
    LogonTask { detail: String },

    #[error("stored credentials: {message}")]
    Credentials { message: String },

    #[error(transparent)]
    KeyFile(#[from] s3drive_credentials::CredentialsError),

    #[error("install manifest {path}: {message}")]
    Manifest { path: PathBuf, message: String },

    #[error("unattended setup file {path}: {message}")]
    Unattended { path: PathBuf, message: String },

    #[error("setup cancelled; nothing was changed")]
    Cancelled,

    #[error("no s3drive.exe found next to the installer; pass --exe <path> to the release binary")]
    MissingSourceBinary,
}

impl InstallerError {
    pub fn io(action: &str, path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        Self::Io {
            action: action.to_owned(),
            path: path.into(),
            source,
        }
    }

    pub fn invalid(field: &'static str, message: impl Into<String>) -> Self {
        Self::InvalidField {
            field,
            message: message.into(),
        }
    }
}
