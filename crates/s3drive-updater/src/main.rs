//! `updater` — the auto-update entry point.
//!
//! Two commands and one exit-code contract, because the service drives this
//! binary from an event: `check` answers 0 when the machine is current and 10
//! when a newer release exists, so the caller can act without parsing output.
//!
//! Argument parsing is hand-rolled: the command line is four tokens wide and
//! the crate's dependency list is deliberately short.

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::Result;
use s3drive_updater::{CheckOutcome, Updater, UpdaterConfig};

/// Nothing to do, or the work finished.
const EXIT_OK: u8 = 0;
/// Something was refused or failed; the message says which.
const EXIT_FAILURE: u8 = 1;
/// The command line did not parse.
const EXIT_USAGE: u8 = 2;
/// `check` found a newer release. Stable, so a scheduler can branch on it.
const EXIT_UPDATE_AVAILABLE: u8 = 10;

const USAGE: &str = "\
updater check [--config <path>]
updater apply [--config <path>] [--dry-run]

  check   ask GitHub for the latest release; exit 10 when one is newer
  apply   download, verify, stop the service, swap the binary, start it again,
          and roll back when the new build fails its health check

  --config <path>  JSON document overriding the built-in defaults
  --dry-run        print what apply would do and touch nothing
  --help           this text
  --version        print the updater version

Exit codes: 0 ok, 1 refused or failed, 2 bad usage, 10 update available.
";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Command {
    Check,
    Apply { dry_run: bool },
    Help,
    Version,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Options {
    command: Command,
    config: Option<PathBuf>,
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let options = match parse(args) {
        Ok(options) => options,
        Err(message) => {
            eprintln!("error: {message}\n\n{USAGE}");
            return ExitCode::from(EXIT_USAGE);
        }
    };
    match run(options) {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::from(EXIT_FAILURE)
        }
    }
}

fn parse(args: impl IntoIterator<Item = String>) -> Result<Options, String> {
    let mut command: Option<String> = None;
    let mut config: Option<PathBuf> = None;
    let mut dry_run = false;
    let mut args = args.into_iter();

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                return Ok(Options {
                    command: Command::Help,
                    config: None,
                });
            }
            "--version" | "-V" => {
                return Ok(Options {
                    command: Command::Version,
                    config: None,
                });
            }
            "--dry-run" => dry_run = true,
            "--config" => {
                let value = args
                    .next()
                    .ok_or_else(|| "--config needs a path".to_owned())?;
                config = Some(PathBuf::from(value));
            }
            other if other.starts_with("--config=") => {
                let value = other.trim_start_matches("--config=");
                if value.is_empty() {
                    return Err("--config needs a path".to_owned());
                }
                config = Some(PathBuf::from(value));
            }
            other if other.starts_with('-') => {
                return Err(format!("unknown option {other}"));
            }
            other => {
                if command.is_some() {
                    return Err(format!("unexpected argument {other}"));
                }
                command = Some(other.to_owned());
            }
        }
    }

    let command = match command.as_deref() {
        Some("check") => {
            if dry_run {
                return Err("--dry-run only applies to `apply`".to_owned());
            }
            Command::Check
        }
        Some("apply") => Command::Apply { dry_run },
        Some(other) => return Err(format!("unknown command {other}")),
        None => return Err("expected `check` or `apply`".to_owned()),
    };
    if dry_run && !matches!(command, Command::Apply { .. }) {
        return Err("--dry-run only applies to `apply`".to_owned());
    }
    Ok(Options { command, config })
}

#[cfg(windows)]
fn run(options: Options) -> Result<u8> {
    let config = match &options.config {
        Some(path) => UpdaterConfig::load(path)?,
        None => UpdaterConfig::default(),
    };
    let updater = Updater::system(config);

    match options.command {
        Command::Help => {
            print!("{USAGE}");
            Ok(EXIT_OK)
        }
        Command::Version => {
            println!("updater {}", env!("CARGO_PKG_VERSION"));
            Ok(EXIT_OK)
        }
        Command::Check => match updater.check()? {
            CheckOutcome::UpToDate { current } => {
                println!("up to date ({current})");
                Ok(EXIT_OK)
            }
            CheckOutcome::Available(plan) => {
                println!(
                    "update available: {} ({}), {} bytes, {}",
                    plan.version, plan.tag, plan.asset.size, plan.asset.digest
                );
                Ok(EXIT_UPDATE_AVAILABLE)
            }
        },
        Command::Apply { dry_run } => {
            let plan = match updater.check()? {
                CheckOutcome::UpToDate { current } => {
                    println!("up to date ({current}); nothing to apply");
                    return Ok(EXIT_OK);
                }
                CheckOutcome::Available(plan) => plan,
            };
            if dry_run {
                println!(
                    "dry run: would install {} ({}), {} bytes from {} into {} and keep the old \
                     binary as {}",
                    plan.version,
                    plan.tag,
                    plan.asset.size,
                    plan.asset.url,
                    updater.config().binary.display(),
                    updater.config().backup().display()
                );
            } else {
                println!(
                    "installing {} ({}): {} bytes, {}",
                    plan.version, plan.tag, plan.asset.size, plan.asset.digest
                );
            }
            let report = updater.apply(&plan, dry_run)?;
            if report.dry_run {
                println!("dry run: nothing was changed");
            } else {
                println!(
                    "updated {} -> {}; the previous binary is kept as {}",
                    report.from,
                    report.to,
                    report.backup.display()
                );
            }
            Ok(EXIT_OK)
        }
    }
}

#[cfg(not(windows))]
fn run(_options: Options) -> Result<u8> {
    anyhow::bail!("the S3Drive updater runs on Windows only")
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|item| (*item).to_owned()).collect()
    }

    #[test]
    fn check_is_the_plain_form() {
        let options = parse(args(&["check"])).unwrap();
        assert_eq!(options.command, Command::Check);
        assert_eq!(options.config, None);
    }

    #[test]
    fn apply_takes_config_and_dry_run_in_any_order() {
        let options = parse(args(&["--config", "C:/updater.json", "apply", "--dry-run"])).unwrap();
        assert_eq!(options.command, Command::Apply { dry_run: true });
        assert_eq!(options.config, Some(PathBuf::from("C:/updater.json")));
    }

    #[test]
    fn an_inline_config_value_works() {
        let options = parse(args(&["check", "--config=C:/updater.json"])).unwrap();
        assert_eq!(options.config, Some(PathBuf::from("C:/updater.json")));
    }

    #[test]
    fn dry_run_is_refused_for_check() {
        assert!(parse(args(&["check", "--dry-run"])).is_err());
    }

    #[test]
    fn an_unknown_command_or_option_is_a_usage_error() {
        assert!(parse(args(&["install"])).is_err());
        assert!(parse(args(&["--frobnicate"])).is_err());
        assert!(parse(Vec::new()).is_err());
        assert!(parse(args(&["check", "extra"])).is_err());
        assert!(parse(args(&["--config"])).is_err());
    }

    #[test]
    fn help_and_version_skip_the_rest() {
        assert_eq!(parse(args(&["--help"])).unwrap().command, Command::Help);
        assert_eq!(parse(args(&["-V"])).unwrap().command, Command::Version);
    }
}
