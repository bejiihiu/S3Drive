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
        "the Task Scheduler refused the logon task: {detail}. The binary, configuration and keys \
         are installed, but the logon task does not exist. Run `s3drive setup install` from an \
         administrator console to finish the install"
    )]
    LogonTask { detail: String },

    #[error("stored credentials: {message}")]
    Credentials { message: String },

    #[error(
        "could not restrict {path} to SYSTEM and Administrators: {detail}. Setup will not store \
         keys anywhere else -- a second location is a second boundary nobody remembers -- so it \
         stops here. Run it elevated (\"Run as administrator\"); if that account still cannot \
         change the directory, take it first with `icacls \"{path}\" /setowner \
         \"BUILTIN\\Administrators\" /T` and run `s3drive setup` again"
    )]
    DataDirectory { path: PathBuf, detail: String },

    #[error(
        "{path} already exists and is owned by {owner}, which is neither SYSTEM nor \
         Administrators nor this account. An account that creates the directory before S3Drive \
         is installed keeps the right to rewrite what is inside it, so setup will not adopt it. \
         From an elevated console, take it with `icacls \"{path}\" /setowner \
         \"BUILTIN\\Administrators\" /T` (or delete the directory), then run `s3drive setup` \
         again"
    )]
    DataDirectorySquatted { path: PathBuf, owner: String },

    #[error(transparent)]
    KeyFile(#[from] s3drive_credentials::CredentialsError),

    #[error("install manifest {path}: {message}")]
    Manifest { path: PathBuf, message: String },

    #[error("unattended setup file {path}: {message}")]
    Unattended { path: PathBuf, message: String },

    #[error("setup cancelled; nothing was changed")]
    Cancelled,

    #[error(
        "WinFsp 2.x runtime not found: no winfsp-x64.dll in %ProgramFiles(x86)%\\WinFsp\\bin, \
         %ProgramFiles%\\WinFsp\\bin or on PATH. The mount host links the DLL at load time, so \
         s3drive.exe cannot start without it. Install WinFsp 2.x from https://winfsp.dev/ and \
         run setup again"
    )]
    WinFspRuntimeMissing,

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
