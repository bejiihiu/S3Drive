//! The `s3drive` command line.
//!
//! One module per surface (`config`, `cache`, `status`, `doctor`, `service`,
//! `mount`), a clap tree that only parses, and a dispatcher that turns the
//! parsed command into an exit code. Nothing here holds a live mount or a
//! background thread -- the binary is a short-lived process that talks to the
//! SCM, the cache directory and the config document.

pub mod error;
pub mod paths;

pub use error::{CliError, EXIT_ENGINE_NOT_LINKED, EXIT_FAILURE};
