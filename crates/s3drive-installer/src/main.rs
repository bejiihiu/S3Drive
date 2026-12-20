//! `installer` -- the S3Drive setup program.
//!
//! Parses the command line, resolves which binary to install, and hands
//! everything to the wizard. All the decisions live in the library; this file
//! is argument shapes and an exit code.

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::Result;
use clap::{Parser, Subcommand};
use s3drive_installer::{CmdTerminal, InstallerError, Layout, Scenario, Wizard};

#[derive(Debug, Parser)]
#[command(
    name = "installer",
    version,
    about = "Set up S3Drive: a bucket as a Windows drive, back after every reboot",
    disable_help_subcommand = true
)]
struct Args {
    #[command(subcommand)]
    command: Option<Command>,

    /// Install everything from this file, asking nothing.
    #[arg(long, global = true, value_name = "PATH")]
    unattended: Option<PathBuf>,

    /// Answer yes to the final confirmation (the questions are still asked).
    #[arg(long, global = true)]
    yes: bool,

    /// Install root; defaults to %ProgramData%\S3Drive.
    #[arg(long, global = true, value_name = "PATH")]
    data_dir: Option<PathBuf>,

    /// s3drive.exe to install; defaults to the one next to this program.
    #[arg(long, global = true, value_name = "PATH")]
    exe: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, Subcommand)]
enum Command {
    /// Install S3Drive on this machine.
    Install,
    /// Change the configuration of an installed machine.
    Reconfigure,
    /// Check the installation and restore what went missing.
    Repair,
    /// Remove the service, the logon task and the stored keys.
    Uninstall,
}

impl Command {
    fn scenario(self) -> Scenario {
        match self {
            Self::Install => Scenario::Install,
            Self::Reconfigure => Scenario::Reconfigure,
            Self::Repair => Scenario::Repair,
            Self::Uninstall => Scenario::Uninstall,
        }
    }
}

fn main() -> ExitCode {
    let args = Args::parse();
    match run(args) {
        Ok(0) => ExitCode::SUCCESS,
        Ok(_) => ExitCode::from(2),
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::from(1)
        }
    }
}

#[cfg(windows)]
fn run(args: Args) -> Result<usize> {
    let layout = match args.data_dir.clone() {
        Some(root) => Layout::rooted(root),
        None => Layout::machine(),
    };
    let source = resolve_source(args.exe)?;
    let ctx = s3drive_installer::Context::system(layout, source);
    let mut terminal = CmdTerminal::new();
    let mut wizard = Wizard::new(&mut terminal, &ctx, args.yes);
    let report = match (args.unattended.clone(), args.command) {
        (Some(path), Some(Command::Install) | None) => wizard.run_unattended(path)?,
        (Some(_), Some(_)) => anyhow::bail!("--unattended only applies to install"),
        (None, command) => wizard.run(command.map(Command::scenario))?,
    };
    Ok(report.failed())
}

#[cfg(not(windows))]
fn run(_args: Args) -> Result<usize> {
    anyhow::bail!("S3Drive setup runs on Windows only")
}

/// The binary to install: the one named on the command line, else the
/// `s3drive.exe` next to the installer (that is what a release unpacks), else
/// this very executable, which is the shape a single multi-call exe will take.
fn resolve_source(explicit: Option<PathBuf>) -> Result<PathBuf> {
    if let Some(path) = explicit {
        if !path.is_file() {
            return Err(InstallerError::io(
                "could not find the binary to install at",
                path,
                std::io::Error::from(std::io::ErrorKind::NotFound),
            )
            .into());
        }
        return Ok(path);
    }
    let current = std::env::current_exe()?;
    let beside = current
        .parent()
        .map(|dir| dir.join("s3drive.exe"))
        .unwrap_or_else(|| PathBuf::from("s3drive.exe"));
    if beside.is_file() {
        return Ok(beside);
    }
    if current.is_file() {
        return Ok(current);
    }
    Err(InstallerError::MissingSourceBinary.into())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use clap::CommandFactory;

    #[test]
    fn the_command_tree_is_consistent() {
        Args::command().debug_assert();
    }

    #[test]
    fn no_subcommand_means_the_menu() {
        let args = Args::try_parse_from(["installer"]).unwrap();
        assert!(args.command.is_none());
        assert!(!args.yes);
    }

    #[test]
    fn scenarios_parse_with_the_global_flags_after_them() {
        let args = Args::try_parse_from([
            "installer",
            "install",
            "--yes",
            "--data-dir",
            "D:/s3drive",
            "--unattended",
            "setup.toml",
        ])
        .unwrap();
        assert!(args.yes);
        assert_eq!(args.data_dir, Some(PathBuf::from("D:/s3drive")));
        assert_eq!(args.unattended, Some(PathBuf::from("setup.toml")));
        assert_eq!(
            args.command.map(|command| command.scenario()),
            Some(Scenario::Install)
        );
    }

    #[test]
    fn every_scenario_is_reachable() {
        for (name, expected) in [
            ("install", Scenario::Install),
            ("reconfigure", Scenario::Reconfigure),
            ("repair", Scenario::Repair),
            ("uninstall", Scenario::Uninstall),
        ] {
            let args = Args::try_parse_from(["installer", name]).unwrap();
            assert_eq!(
                args.command.map(|command| command.scenario()),
                Some(expected)
            );
        }
    }

    #[test]
    fn an_explicit_missing_binary_is_refused() {
        let error = resolve_source(Some(PathBuf::from("C:/nope/s3drive.exe"))).unwrap_err();
        assert!(error.to_string().contains("nope"), "{error}");
    }
}
