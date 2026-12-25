//! The updater command line, in the library rather than only in the binary.
//!
//! `updater check` / `updater apply` and `s3drive update check|apply` have to
//! behave the same -- including the exit code a scheduler branches on -- so the
//! parsing, the wording and the exit codes live here and both entry points are
//! thin.

use std::path::PathBuf;

use crate::error::UpdateError;
use crate::{CheckOutcome, Updater, UpdaterConfig};

/// Nothing to do, or the work finished.
pub const EXIT_OK: u8 = 0;
/// Something was refused or failed; the message says which.
pub const EXIT_FAILURE: u8 = 1;
/// The command line did not parse.
pub const EXIT_USAGE: u8 = 2;
/// `check` found a newer release. Stable, so a scheduler can branch on it.
pub const EXIT_UPDATE_AVAILABLE: u8 = 10;

pub const USAGE: &str = "\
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

/// What the command line asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    Check,
    Apply { dry_run: bool },
    Help,
    Version,
}

/// A parsed command line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options {
    pub command: Command,
    pub config: Option<PathBuf>,
}

impl Options {
    pub fn check() -> Self {
        Self {
            command: Command::Check,
            config: None,
        }
    }

    pub fn apply(dry_run: bool) -> Self {
        Self {
            command: Command::Apply { dry_run },
            config: None,
        }
    }

    #[must_use]
    pub fn with_config(mut self, path: Option<PathBuf>) -> Self {
        self.config = path;
        self
    }
}

/// The hand-rolled grammar of the standalone binary: four tokens wide, no
/// clap, because this crate's dependency list is deliberately short.
pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Options, String> {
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

/// Run a parsed command against the machine, printing what it did.
///
/// Returns the exit code the process should use; an error is a refusal, and the
/// caller prints it.
pub fn execute(options: &Options) -> Result<u8, UpdateError> {
    if let Some(code) = output_only(options) {
        return Ok(code);
    }
    execute_with(&updater(options)?, options)
}

/// [`execute`] over an updater the caller built, which is what the tests use so
/// no test touches the network, the service or the file system.
pub fn execute_with(updater: &Updater, options: &Options) -> Result<u8, UpdateError> {
    if let Some(code) = output_only(options) {
        return Ok(code);
    }
    match options.command {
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
                    "dry run: would install {} ({}), {} bytes from {} into {}",
                    plan.version,
                    plan.tag,
                    plan.asset.size,
                    plan.asset.url,
                    updater.config().binary.display()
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
                    "updated {} -> {}; {} is the new build",
                    report.from,
                    report.to,
                    report.binary.display()
                );
            }
            Ok(EXIT_OK)
        }
        // handled above: they print and never touch the machine
        Command::Help | Command::Version => Ok(EXIT_OK),
    }
}

/// The two commands that only print. Split out so neither needs a machine, a
/// config or an updater to answer.
fn output_only(options: &Options) -> Option<u8> {
    match options.command {
        Command::Help => {
            print!("{USAGE}");
            Some(EXIT_OK)
        }
        Command::Version => {
            println!("updater {}", env!("CARGO_PKG_VERSION"));
            Some(EXIT_OK)
        }
        Command::Check | Command::Apply { .. } => None,
    }
}

#[cfg(windows)]
fn updater(options: &Options) -> Result<Updater, UpdateError> {
    let config = match &options.config {
        Some(path) => UpdaterConfig::load(path)?,
        None => UpdaterConfig::default(),
    };
    Ok(Updater::system(config))
}

#[cfg(not(windows))]
fn updater(_options: &Options) -> Result<Updater, UpdateError> {
    Err(UpdateError::Platform {
        what: "the S3Drive updater",
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::health::HealthCheck;
    use crate::http::{HttpClient, HttpRequest, HttpResponse};
    use crate::replace::FileReplacer;
    use crate::service::{ServiceControl, ServiceState};
    use std::path::Path;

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

    // -- what an offline machine answers --------------------------------

    /// The transport seam with no network behind it: every request fails the
    /// way an offline machine does.
    struct Offline;

    impl HttpClient for Offline {
        fn get(&self, _request: &HttpRequest) -> Result<HttpResponse, UpdateError> {
            Err(UpdateError::Transport {
                url: "https://api.github.com/repos/x/y/releases/latest".to_owned(),
                message: "no route to host".to_owned(),
            })
        }
    }

    /// `check` returns before any of these are reached, so they stay silent.
    struct NeverAsked;

    impl ServiceControl for NeverAsked {
        fn state(&self) -> Result<ServiceState, UpdateError> {
            Ok(ServiceState::Running)
        }
        fn stop(&self) -> Result<(), UpdateError> {
            Ok(())
        }
        fn start(&self) -> Result<(), UpdateError> {
            Ok(())
        }
        fn require_elevation(&self) -> Result<(), UpdateError> {
            Ok(())
        }
    }

    impl crate::mounts::MountControl for NeverAsked {
        fn unmount_all(&self) -> Result<(), UpdateError> {
            Ok(())
        }
        fn restart_logon_task(&self) -> Result<(), UpdateError> {
            Ok(())
        }
    }

    impl FileReplacer for NeverAsked {
        fn replace(
            &self,
            _target: &Path,
            _source: &Path,
            _backup: &Path,
        ) -> Result<(), UpdateError> {
            Ok(())
        }

        fn restore(&self, _target: &Path, _backup: &Path) -> Result<(), UpdateError> {
            Ok(())
        }
    }

    impl HealthCheck for NeverAsked {
        fn check(&self, _binary: &Path, _expected: &semver::Version) -> Result<(), UpdateError> {
            Ok(())
        }
    }

    fn offline_updater(name: &str) -> Updater {
        // an installed machine: the state file is absent, so the version comes
        // from the manifest, and only then is the network asked
        let dir = std::env::temp_dir().join(format!("s3drive-updater-cli-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let manifest = dir.join("install-manifest.toml");
        std::fs::write(&manifest, "version = \"0.1.0\"\nautostart = \"service\"\n").unwrap();
        let config = UpdaterConfig {
            binary: dir.join("bin").join("s3drive.exe"),
            manifest,
            state: dir.join("update-state.json"),
            ..UpdaterConfig::default()
        };
        Updater::new(
            config,
            Box::new(Offline),
            Box::new(NeverAsked),
            Box::new(NeverAsked),
            Box::new(NeverAsked),
            Box::new(NeverAsked),
        )
    }

    /// A machine with no network is "could not tell", never "up to date": the
    /// typed error is what the CLI turns into a non-zero exit.
    #[test]
    fn a_check_without_a_network_fails_with_the_transport_error() {
        let updater = offline_updater("check");
        let error = execute_with(&updater, &Options::check()).unwrap_err();
        assert!(
            matches!(error, UpdateError::Transport { .. }),
            "expected a transport error, got {error:?}"
        );
    }

    #[test]
    fn apply_without_a_network_fails_before_downloading() {
        let updater = offline_updater("apply");
        let error = execute_with(&updater, &Options::apply(true)).unwrap_err();
        assert!(
            matches!(error, UpdateError::Transport { .. }),
            "expected a transport error, got {error:?}"
        );
    }
}
