//! Failures of service management, service runtime and mount gating.

use std::path::PathBuf;

use thiserror::Error;

/// Anything that can go wrong while driving or hosting the Windows service.
#[derive(Debug, Error)]
pub enum ServiceError {
    #[error("service {name:?} is not installed")]
    NotInstalled { name: String },

    #[error("{command} failed with {code:?}: {stderr}")]
    Command {
        command: String,
        code: Option<i32>,
        stderr: String,
    },

    #[error("could not start {command}: {source}")]
    Spawn {
        command: String,
        #[source]
        source: std::io::Error,
    },

    #[error("could not read the service state out of {program:?} output: {output}")]
    UnparsableOutput { program: String, output: String },

    #[error(
        "mounting a drive needs an interactive user session; this process runs in the \
         service session (0), where no drive letters exist -- run `s3drive mount` as the \
         logged-on user instead"
    )]
    InteractiveSessionRequired,

    #[error("service binary {path} does not exist")]
    MissingBinary { path: PathBuf },

    #[error("windows service control error: {0}")]
    Control(String),

    #[error("service io error: {0}")]
    Io(#[from] std::io::Error),
}
