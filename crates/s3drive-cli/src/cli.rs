//! The clap tree. Parsing only -- no IO, no side effects, so the shape of the
//! command line can be asserted in tests without touching the machine.

use std::path::PathBuf;

use clap::{Parser, Subcommand};

/// Command line entry point.
#[derive(Debug, Parser)]
#[command(
    name = "s3drive",
    version,
    about = "Mount S3 buckets as Windows drives",
    disable_help_subcommand = true
)]
pub struct Cli {
    /// Configuration file to use instead of the machine-wide default.
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Check the configuration document and print its summary.
    #[command(subcommand)]
    Config(ConfigCommand),
}

#[derive(Debug, Subcommand)]
pub enum ConfigCommand {
    /// Parse the document and report the first problem, if any.
    Validate,
    /// Print the effective configuration: defaults, then the file, then the
    /// environment.
    Show,
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use clap::CommandFactory;

    #[test]
    fn config_validate_parses() {
        let cli = Cli::try_parse_from(["s3drive", "config", "validate"]).unwrap();
        assert!(cli.config.is_none());
        assert!(matches!(
            cli.command,
            Command::Config(ConfigCommand::Validate)
        ));
    }

    #[test]
    fn config_show_parses() {
        let cli = Cli::try_parse_from(["s3drive", "config", "show"]).unwrap();
        assert!(matches!(cli.command, Command::Config(ConfigCommand::Show)));
    }

    #[test]
    fn config_path_override_works_before_and_after_the_subcommand() {
        let before = Cli::try_parse_from(["s3drive", "--config", "d:/x.toml", "config", "show"]);
        let after =
            Cli::try_parse_from(["s3drive", "config", "show", "--config", "d:/x.toml"]).unwrap();
        assert_eq!(before.unwrap().config, after.config);
        assert_eq!(after.config.unwrap(), PathBuf::from("d:/x.toml"));
    }

    #[test]
    fn a_command_is_required() {
        assert!(Cli::try_parse_from(["s3drive"]).is_err());
        assert!(Cli::try_parse_from(["s3drive", "config"]).is_err());
    }

    #[test]
    fn the_tree_is_internally_consistent() {
        Cli::command().debug_assert();
    }
}
