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
pub mod doctor;
pub mod error;
pub mod paths;
pub mod status;

pub use cli::{CacheCommand, Cli, Command, ConfigCommand};
pub use error::{CliError, EXIT_ENGINE_NOT_LINKED, EXIT_FAILURE};

use std::path::{Path, PathBuf};
use std::time::Duration;

use s3drive_service::ServiceManager;

use cli::Command as Cmd;

/// How long the doctor waits for an endpoint before calling it dead.
const ENDPOINT_TIMEOUT: Duration = Duration::from_secs(3);

/// Run one parsed command. Output goes to stdout; a failure comes back as
/// [`CliError`] and the binary turns its exit code into its own.
pub fn run(cli: Cli) -> Result<(), CliError> {
    let config_path = paths::config_path(cli.config.as_deref());
    match cli.command {
        Cmd::Config(command) => run_config(command, &config_path),
        Cmd::Cache(command) => run_cache(command, &config_path),
        Cmd::Status => run_status(&config_path),
        Cmd::Doctor => run_doctor(&config_path),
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

fn run_status(config_path: &Path) -> Result<(), CliError> {
    let service = service_manager()?;
    let cache = cache_root(None, config_path)?;
    print!("{}", status::report(config_path, &cache, &service));
    Ok(())
}

fn run_doctor(config_path: &Path) -> Result<(), CliError> {
    let report = doctor::run(
        config_path,
        &doctor::Probes {
            drive_letter_free: &|letter| !doctor::drive_letter_in_use(letter),
            probe_endpoint: &|endpoint| doctor::probe_endpoint(endpoint, ENDPOINT_TIMEOUT),
        },
    );
    print!("{}", report.render());
    if report.all_ok() {
        Ok(())
    } else {
        Err(CliError::message(format!(
            "doctor found {} problem(s)",
            report.failures()
        )))
    }
}

fn service_manager() -> Result<ServiceManager, CliError> {
    #[cfg(windows)]
    {
        Ok(ServiceManager::system(s3drive_service::SERVICE_NAME))
    }
    #[cfg(not(windows))]
    {
        Err(CliError::message(
            "service control is only available on Windows",
        ))
    }
}
