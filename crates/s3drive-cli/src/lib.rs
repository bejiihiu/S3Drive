//! The `s3drive` command line.
//!
//! One module per surface (`config`, `cache`, `status`, `doctor`, `service`,
//! `mount`), a clap tree that only parses, and a dispatcher that turns the
//! parsed command into an exit code. Nothing here holds a live mount or a
//! background thread -- the binary is a short-lived process that talks to the
//! SCM, the cache directory and the config document.

pub mod cache;
pub mod cli;
pub mod config;
pub mod error;
pub mod paths;

pub use cli::{CacheCommand, Cli, Command, ConfigCommand};
pub use error::{CliError, EXIT_ENGINE_NOT_LINKED, EXIT_FAILURE};

use std::path::{Path, PathBuf};

use cli::Command as Cmd;

/// Run one parsed command. Output goes to stdout; a failure comes back as
/// [`CliError`] and the binary turns its exit code into its own.
pub fn run(cli: Cli) -> Result<(), CliError> {
    let config_path = paths::config_path(cli.config.as_deref());
    match cli.command {
        Cmd::Config(command) => run_config(command, &config_path),
        Cmd::Cache(command) => run_cache(command, &config_path),
    }
}

fn run_config(command: ConfigCommand, config_path: &Path) -> Result<(), CliError> {
    match command {
        ConfigCommand::Validate => print!("{}", config::validate_report(config_path)?),
        ConfigCommand::Show => print!("{}", config::show_report(config_path)?),
    }
    Ok(())
}

fn run_cache(command: CacheCommand, config_path: &Path) -> Result<(), CliError> {
    match command {
        CacheCommand::Inspect { dir } => {
            let root = cache_root(dir.as_deref(), config_path)?;
            print!("{}", cache::inspect_report(&root)?);
        }
        CacheCommand::Clear { dir, yes } => {
            let root = cache_root(dir.as_deref(), config_path)?;
            print!("{}", cache::clear_report(&root, yes)?);
        }
    }
    Ok(())
}

/// Where the cache actually lives for this invocation. An explicit `--dir`
/// skips the config file on purpose: a broken document must not stop an
/// operator from looking at (or trimming) a cache they named themselves.
fn cache_root(dir: Option<&Path>, config_path: &Path) -> Result<PathBuf, CliError> {
    let from_config = if dir.is_some() {
        None
    } else {
        match config::load(config_path) {
            Ok(config) => Some(config.cache.directory),
            Err(CliError::ConfigMissing { .. }) => None,
            Err(error) => return Err(error),
        }
    };
    Ok(cache::resolve_root(dir, from_config.as_deref()))
}
