//! The `s3drive` command line.
//!
//! One module per surface (`config`, `cache`, `status`, `doctor`, `service`,
//! `mount`), a clap tree that only parses, and a dispatcher that turns the
//! parsed command into an exit code. Nothing here holds a live mount or a
//! background thread -- the binary is a short-lived process that talks to the
//! SCM, the cache directory and the config document.

pub mod cli;
pub mod config;
pub mod error;
pub mod paths;

pub use cli::{Cli, Command, ConfigCommand};
pub use error::{CliError, EXIT_ENGINE_NOT_LINKED, EXIT_FAILURE};

use cli::Command as Cmd;

/// Run one parsed command. Output goes to stdout; a failure comes back as
/// [`CliError`] and the binary turns its exit code into its own.
pub fn run(cli: Cli) -> Result<(), CliError> {
    let config_path = paths::config_path(cli.config.as_deref());
    match cli.command {
        Cmd::Config(command) => run_config(command, &config_path),
    }
}

fn run_config(command: ConfigCommand, config_path: &std::path::Path) -> Result<(), CliError> {
    match command {
        ConfigCommand::Validate => print!("{}", config::validate_report(config_path)?),
        ConfigCommand::Show => print!("{}", config::show_report(config_path)?),
    }
    Ok(())
}
