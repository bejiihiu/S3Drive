//! `s3drive unmount`: ask the mounting process to let go of the letter.
//!
//! This half of the command cannot take a volume down by itself -- the host
//! belongs to whoever mounted it -- so it signals that process through the
//! per-mount stop event and waits for the letter to disappear. A name with no
//! listener is an honest "nothing is mounted here", not a failure; a listener
//! that keeps the letter past the deadline is what makes a run incomplete.

use std::path::Path;
use std::time::{Duration, Instant};

use s3drive_service::{RunMode, require_interactive};

use crate::config;
use crate::doctor;
use crate::error::CliError;
use crate::stop;

use super::volumes::{self, VolumeRef};

/// How long unmount waits for the mounting process to release the letter.
pub const UNMOUNT_WAIT: Duration = Duration::from_secs(30);

/// How often it looks. A drive that is coming down either goes within a second
/// or is stuck behind an operation; the interval only decides how quickly the
/// command notices.
const UNMOUNT_POLL: Duration = Duration::from_millis(100);

/// Unmount one configured mount, or every one of them with `--all`.
pub fn unmount(
    config_path: &Path,
    name: Option<&str>,
    all: bool,
) -> Result<UnmountReport, CliError> {
    unmount_in(config_path, name, all, RunMode::detect())
}

/// What an unmount did, one line per mount.
///
/// `idle` is a mount nobody was listening on: nothing to take down, and not a
/// failure — the run asked and the answer was "not mounted". `failed` is a
/// mount that was asked and did not let go of its letter, which is what makes
/// the whole run incomplete.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UnmountReport {
    /// Ready to print.
    pub text: String,
    /// Mounts that were up and came down.
    pub unmounted: usize,
    /// Mounts that had no listener in this session.
    pub idle: usize,
    /// Mounts that were asked and did not release the letter.
    pub failed: usize,
}

impl UnmountReport {
    /// True when at least one mount that was up refused to come down.
    #[must_use]
    pub fn incomplete(&self) -> bool {
        self.failed > 0
    }
}

pub(crate) fn unmount_in(
    config_path: &Path,
    name: Option<&str>,
    all: bool,
    mode: RunMode,
) -> Result<UnmountReport, CliError> {
    let config = config::load(config_path)?;
    let targets = resolve_targets(&config, config_path, name, all)?;
    require_interactive(mode)?;

    let mut report = UnmountReport::default();
    for target in &targets {
        if !stop::trip(&target.name)? {
            report.text.push_str(&format!(
                "{}: nothing is mounted in this session\n",
                target.name
            ));
            report.idle += 1;
            continue;
        }
        // one trip and one wait per volume, in order: a fan-out that waited on
        // all of them at once would report a single number for N drives and
        // leave the user guessing which one is stuck
        match wait_until_released(&target.name, &target.letter) {
            Ok(()) => {
                report
                    .text
                    .push_str(&format!("unmounted {} ({})\n", target.name, target.letter));
                report.unmounted += 1;
            }
            Err(error) => {
                report.text.push_str(&format!("{}: {error}\n", target.name));
                report.failed += 1;
            }
        }
    }

    if report.unmounted == 0 && report.failed == 0 {
        return Err(nothing_mounted(
            &targets,
            all,
            targets.first().map(|target| target.name.as_str()),
        ));
    }
    Ok(report)
}

/// The sentence for "the run had nothing to take down".
fn nothing_mounted(targets: &[VolumeRef], all: bool, first: Option<&str>) -> CliError {
    let listed = targets
        .iter()
        .map(|target| target.name.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    if all {
        return CliError::message(format!(
            "nothing is mounted in this session; a volume is mounted by a running \
             `s3drive mount` process or by the logon task, and neither is here ({listed})"
        ));
    }
    let name = first.unwrap_or_default();
    CliError::message(format!(
        "nothing is mounted as {name:?} in this session; a volume is mounted by a running \
         `s3drive mount {name}` process or by the logon task, and neither is here"
    ))
}

/// Wait for the mounting process to give the letter back.
fn wait_until_released(name: &str, letter: &str) -> Result<(), CliError> {
    let deadline = Instant::now() + UNMOUNT_WAIT;
    while Instant::now() < deadline {
        if !doctor::drive_letter_in_use(letter) {
            return Ok(());
        }
        std::thread::sleep(UNMOUNT_POLL);
    }
    Err(CliError::message(format!(
        "asked {name:?} to unmount, but {letter} is still in use after {}s; an operation may \
         still be finishing. Run `s3drive unmount {name}` again, or stop the process that holds it",
        UNMOUNT_WAIT.as_secs()
    )))
}

/// Which volumes the command is about: the named one, or every configured one
/// with `--all`.
///
/// `--all` takes every configured volume, the pool included, and does not look
/// at `enabled`: a volume that is off for the logon task can still have been
/// mounted by name, and an unmount that skipped it would be a lie.
pub(crate) fn resolve_targets(
    config: &s3drive_config::Config,
    config_path: &Path,
    name: Option<&str>,
    all: bool,
) -> Result<Vec<VolumeRef>, CliError> {
    if !all {
        return Ok(vec![resolve_one(config, config_path, name)?]);
    }
    let volumes = volumes::volumes(config);
    if volumes.is_empty() {
        return Err(CliError::message(format!(
            "{} has no mounts and no [pool] configured",
            config_path.display()
        )));
    }
    Ok(volumes)
}

/// One volume, by name or because it is the only one.
pub(crate) fn resolve_one(
    config: &s3drive_config::Config,
    config_path: &Path,
    name: Option<&str>,
) -> Result<VolumeRef, CliError> {
    let resolved = volumes::resolve(config, config_path, name)?;
    let enabled = volumes::volumes(config)
        .into_iter()
        .find(|volume| volume.name == resolved.name)
        .is_some_and(|volume| volume.enabled);
    Ok(VolumeRef {
        letter: resolved.letter(),
        name: resolved.name,
        enabled,
    })
}
