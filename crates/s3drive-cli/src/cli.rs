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
    /// Look at or trim the on-disk block cache.
    #[command(subcommand)]
    Cache(CacheCommand),
    /// Config, service and cache on one screen.
    Status,
    /// Pre-flight: config, drive letters, endpoints.
    Doctor,
    /// Install, remove and drive the Windows service.
    #[command(subcommand)]
    Service(ServiceCommand),
    /// Mount a configured bucket as a drive letter.
    Mount {
        /// Mount name from the configuration; optional when only one exists.
        name: Option<String>,
        /// Every configured mount.
        #[arg(long)]
        all: bool,
    },
    /// Take a mounted drive down again.
    Unmount {
        /// Mount name from the configuration; optional when only one exists.
        name: Option<String>,
        /// Every configured mount.
        #[arg(long)]
        all: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum ServiceCommand {
    /// Register the background service with the SCM.
    Install {
        /// Binary to register; defaults to this executable.
        #[arg(long, value_name = "PATH")]
        binary: Option<PathBuf>,
        /// Whether the SCM starts it at boot or only on demand.
        #[arg(long, value_enum, default_value_t = StartMode::Auto)]
        start: StartMode,
        /// Also install the logon task that mounts drives for the user.
        #[arg(long)]
        autostart: bool,
    },
    /// Remove the service and the logon task.
    Uninstall,
    /// Ask the SCM to start the service.
    Start,
    /// Ask the SCM to stop the service.
    Stop,
    /// Print the state the SCM reports.
    Status,
    /// Turn the logon autostart task on or off.
    #[command(subcommand)]
    Autostart(AutostartCommand),
    /// SCM entry point: the service control manager starts the binary with
    /// these arguments, nobody types them.
    #[command(hide = true)]
    Run,
}

#[derive(Debug, Subcommand)]
pub enum AutostartCommand {
    /// Create or update the logon task.
    Enable {
        /// Binary the task launches; defaults to this executable.
        #[arg(long, value_name = "PATH")]
        binary: Option<PathBuf>,
    },
    /// Remove the logon task.
    Disable,
    /// Say whether the logon task exists.
    Status,
}

/// Start mode as the command line spells it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum StartMode {
    /// Start with Windows.
    Auto,
    /// Installed, started by hand.
    Demand,
}

#[derive(Debug, Subcommand)]
pub enum CacheCommand {
    /// Show what the cache directory holds. Read-only.
    Inspect {
        /// Cache root to use instead of the configured one.
        #[arg(long, value_name = "PATH")]
        dir: Option<PathBuf>,
    },
    /// Remove clean blocks. Dirty (staged) and pinned blocks are always kept.
    Clear {
        /// Cache root to use instead of the configured one.
        #[arg(long, value_name = "PATH")]
        dir: Option<PathBuf>,
        /// Confirm that the clean blocks may go.
        #[arg(long)]
        yes: bool,
    },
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

    #[test]
    fn cache_inspect_and_clear_parse() {
        let inspect = Cli::try_parse_from(["s3drive", "cache", "inspect"]).unwrap();
        assert!(matches!(
            inspect.command,
            Command::Cache(CacheCommand::Inspect { dir: None })
        ));
        let clear =
            Cli::try_parse_from(["s3drive", "cache", "clear", "--yes", "--dir", "d:/c"]).unwrap();
        match clear.command {
            Command::Cache(CacheCommand::Clear { dir, yes }) => {
                assert!(yes);
                assert_eq!(dir, Some(PathBuf::from("d:/c")));
            }
            other => panic!("expected cache clear, got {other:?}"),
        }
    }
}
