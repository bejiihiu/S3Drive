//! `s3drive mount` / `s3drive unmount`.
//!
//! `mount` is a foreground process: it builds the engine, mounts the volume,
//! says so, and then waits -- event-driven, on either the stop signal another
//! `s3drive unmount` set or the console's own interrupt. The volume lives in
//! this process, so when it goes, it goes cleanly: mount point away, bridge
//! tripped, admitted work drained, engine token tripped, dispatcher stopped.
//!
//! `unmount` signals that process and waits for the letter to disappear. It
//! cannot take a volume down by itself -- the host belongs to whoever mounted
//! it -- so a name with no listener is an honest "nothing is mounted here".
//!
//! bucket errors are deliberately *not* mount errors: a volume mounts even when
//! the endpoint is unreachable, and the first read fails with a Windows error
//! the application understands. Only a letter that is already taken, a missing
//! runtime and a dispatcher that will not start stop the mount.

use std::path::Path;
use std::time::{Duration, Instant};

use s3drive_service::{RunMode, require_interactive};

use crate::config;
use crate::doctor;
use crate::error::{CliError, Outcome};
use crate::recovery::Recovery;
use crate::stop;
use crate::supervise;

/// How long unmount waits for the mounting process to release the letter.
pub const UNMOUNT_WAIT: Duration = Duration::from_secs(30);

/// How often it looks. A drive that is coming down either goes within a second
/// or is stuck behind an operation; the interval only decides how quickly the
/// command notices.
const UNMOUNT_POLL: Duration = Duration::from_millis(100);

/// Mount one configured mount.
pub fn mount(
    config_path: &Path,
    name: Option<&str>,
    all: bool,
    recovery: Recovery,
) -> Result<MountReport, CliError> {
    mount_in(config_path, name, all, recovery, RunMode::detect())
}

/// What `s3drive mount` did: the text to print and the exit code.
///
/// One mount either mounts or fails with an error; `mount --all` runs a
/// supervisor, and a supervisor finishes even when a volume it started did not
/// come up — that is what the outcome is for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountReport {
    /// Ready to print.
    pub text: String,
    /// The exit code this run deserves.
    pub outcome: Outcome,
}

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

fn mount_in(
    config_path: &Path,
    name: Option<&str>,
    all: bool,
    recovery: Recovery,
    mode: RunMode,
) -> Result<MountReport, CliError> {
    let config = config::load(config_path)?;
    require_interactive(mode)?;
    if all {
        return mount_all(&config, config_path, recovery);
    }
    let name = resolve_name(&config, config_path, name)?;
    let text = live::mount(&config, &name, recovery)?;
    Ok(MountReport {
        text,
        outcome: Outcome::DONE,
    })
}

/// `mount --all`: one child per mount, or this process when there is only one.
/// The supervisor owns the exit code; a single mount fails as an error, exactly
/// like `mount <name>`.
fn mount_all(
    config: &s3drive_config::Config,
    config_path: &Path,
    recovery: Recovery,
) -> Result<MountReport, CliError> {
    let targets = supervisor_targets(config, config_path)?;
    if targets.len() == 1 {
        let text = live::mount(config, &targets[0].name, recovery)?;
        return Ok(MountReport {
            text,
            outcome: Outcome::DONE,
        });
    }
    let spawner = supervise::SystemSpawner::new(config_path, recovery)?;
    let probe = supervise::EventProbe;
    let summary = supervise::Supervisor::system(&spawner, &probe).run(&targets)?;
    Ok(MountReport {
        text: summary.text,
        outcome: Outcome::new(summary.code),
    })
}

/// The mounts `--all` covers: every enabled one, with the letter it will take.
///
/// A disabled mount is skipped here and nowhere else: `s3drive mount <name>`
/// still mounts it, which is how one volume is brought up for a session without
/// editing the document.
fn supervisor_targets(
    config: &s3drive_config::Config,
    config_path: &Path,
) -> Result<Vec<supervise::Target>, CliError> {
    let names = resolve_targets(config, config_path, None, true)?;
    let targets: Vec<supervise::Target> = names
        .into_iter()
        .filter(|name| config.mounts[name].enabled)
        .map(|name| {
            let letter = config.mounts[&name].normalized_drive_letter();
            supervise::Target { name, letter }
        })
        .collect();
    if targets.is_empty() {
        return Err(CliError::message(format!(
            "{} mount(s) are configured but all are disabled; set `enabled = true` under \
             [mounts.<name>] or mount one by name",
            config.mounts.len()
        )));
    }
    Ok(targets)
}

fn unmount_in(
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
        let letter = config.mounts[target].normalized_drive_letter();
        if !stop::trip(target)? {
            report
                .text
                .push_str(&format!("{target}: nothing is mounted in this session\n"));
            report.idle += 1;
            continue;
        }
        // one trip and one wait per mount, in order: a fan-out that waited on
        // all of them at once would report a single number for N drives and
        // leave the user guessing which one is stuck
        match wait_until_released(target, &letter) {
            Ok(()) => {
                report
                    .text
                    .push_str(&format!("unmounted {target} ({letter})\n"));
                report.unmounted += 1;
            }
            Err(error) => {
                report.text.push_str(&format!("{target}: {error}\n"));
                report.failed += 1;
            }
        }
    }

    if report.unmounted == 0 && report.failed == 0 {
        return Err(nothing_mounted(
            &targets,
            all,
            targets.first().map(String::as_str),
        ));
    }
    Ok(report)
}

/// The sentence for "the run had nothing to take down".
fn nothing_mounted(targets: &[String], all: bool, first: Option<&str>) -> CliError {
    if all {
        return CliError::message(format!(
            "nothing is mounted in this session; a volume is mounted by a running \
             `s3drive mount` process or by the logon task, and neither is here ({})",
            targets.join(", ")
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

/// Which mounts the command is about: the named one, or every configured one
/// with `--all`.
fn resolve_targets(
    config: &s3drive_config::Config,
    config_path: &Path,
    name: Option<&str>,
    all: bool,
) -> Result<Vec<String>, CliError> {
    if !all {
        return Ok(vec![resolve_name(config, config_path, name)?]);
    }
    if config.mounts.is_empty() {
        return Err(CliError::message(format!(
            "{} has no mounts configured",
            config_path.display()
        )));
    }
    Ok(config.mounts.keys().cloned().collect())
}

/// Which mount a single-mount command is about: the named one, or the only one
/// there is.
fn resolve_name(
    config: &s3drive_config::Config,
    config_path: &Path,
    name: Option<&str>,
) -> Result<String, CliError> {
    if let Some(name) = name {
        if !config.mounts.contains_key(name) {
            return Err(CliError::message(format!(
                "no mount named {name:?} in {}; configured: {}",
                config_path.display(),
                names(config)
            )));
        }
        return Ok(name.to_owned());
    }
    match config.mounts.len() {
        0 => Err(CliError::message(format!(
            "{} has no mounts configured",
            config_path.display()
        ))),
        1 => Ok(config.mounts.keys().next().cloned().unwrap_or_default()),
        _ => Err(CliError::message(format!(
            "several mounts are configured ({}); name one or pass --all",
            names(config)
        ))),
    }
}

fn names(config: &s3drive_config::Config) -> String {
    config.mounts.keys().cloned().collect::<Vec<_>>().join(", ")
}

/// Why the foreground mount came to an end.
#[cfg(feature = "winfsp-host")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StopReason {
    /// Another `s3drive unmount` set the event.
    Requested,
    /// The console asked the process to stop.
    Interrupted,
    /// The dispatcher died on its own: the driver was unloaded, or the volume
    /// failed. The mount ends and the process exits 1 instead of looking alive.
    Failed,
}

#[cfg(feature = "winfsp-host")]
impl StopReason {
    fn describe(self) -> &'static str {
        match self {
            Self::Requested => "an unmount request",
            Self::Interrupted => "an interrupt",
            Self::Failed => "the loss of the volume's dispatcher",
        }
    }
}

#[cfg(feature = "winfsp-host")]
mod live {
    use s3drive_config::{Config, MountConfig};
    use s3drive_winfsp::mount::{MountRequest, MountedVolume};
    use s3drive_winfsp::state::AdapterLimits;

    use super::{doctor, print_line, stop, wait_for_stop};
    use crate::engine::{self, Layout};
    use crate::error::CliError;
    use crate::recovery::Recovery;

    /// Build, settle, mount, wait, unmount.
    pub fn mount(config: &Config, name: &str, recovery: Recovery) -> Result<String, CliError> {
        let mount = &config.mounts[name];
        let letter = mount.normalized_drive_letter();

        // a letter somebody else holds is the one failure worth finding before
        // touching anything: the engine would open fine and the mount would
        // then fail for a reason the user cannot see
        if doctor::drive_letter_in_use(&letter) {
            return Err(CliError::message(format!(
                "drive {letter} is already in use; umount it first or choose another letter \
                 in [mounts.{name}]"
            )));
        }

        let signal = stop::StopSignal::create(name)?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|error| {
                CliError::message(format!("the local runtime could not start: {error}"))
            })?;
        let layout = Layout::machine();

        // recovery can take a while on a journal an earlier crash left full,
        // and it all happens before the drive letter exists: say so instead of
        // leaving a silent terminal
        if recovery.settles() {
            print_line(&format!(
                "settling the work an earlier run left behind in {name} (Ctrl+C gives up)\n"
            ));
        }

        // the volume appears only once `open` has settled the journal: a drive
        // letter that shows a size nobody can back up is worse than a mount
        // that took a second longer
        let opened = runtime.block_on(engine::open(name, config, mount, &layout, recovery))?;
        print_line(&opened.startup.render());
        if let Some(notice) = &opened.live.notice {
            print_line(notice);
        }

        let request = MountRequest {
            mount_name: name.to_owned(),
            config: mount.clone(),
            engine: opened.live.engine,
            limits: AdapterLimits::from_config(&config.global, mount),
            root_created: opened.live.root_created,
            cancel: opened.live.cancel,
            drain_budget: drain_budget(mount),
        };
        let limits = request.limits;
        let mut volume = MountedVolume::mount(request)
            .map_err(|error| CliError::message(format!("mount {name:?} failed: {error}")))?;

        print_line(&format!(
            "mounted {name} on {} ({} dispatcher threads, {} concurrent operations)\n",
            volume.letter(),
            limits.dispatcher_threads(),
            limits.max_concurrent_requests()
        ));
        print_line(&format!(
            "  waiting for `s3drive unmount {name}` or Ctrl+C\n",
        ));

        let reason = wait_for_stop(&runtime, signal, volume.dispatcher());
        let letter = volume.letter().to_owned();
        let outcome = volume.unmount();
        let mut text = format!("unmounted {name} ({letter}) after {}", reason.describe());
        if !outcome.drained {
            text.push_str("; work was still inside the store and will finish on its own");
        }
        text.push('\n');
        if reason == StopReason::Failed {
            // the letter is released either way, but the run failed: a wrapper
            // (the supervisor, the logon task) must see it
            return Err(CliError::message(format!(
                "{name} on {letter} stopped: the WinFsp dispatcher ended on its own (the driver \
                 was unloaded or the volume failed); the letter is released. Run `s3drive doctor` \
                 and mount it again"
            )));
        }
        Ok(text)
    }

    /// How long unmount waits for admitted work: the commit class plus a
    /// minute, because the store call it covers is the longest one a volume
    /// makes.
    fn drain_budget(mount: &MountConfig) -> std::time::Duration {
        std::time::Duration::from_millis(mount.deadlines.commit_ms)
            + std::time::Duration::from_secs(60)
    }
}

#[cfg(not(feature = "winfsp-host"))]
mod live {
    use s3drive_config::Config;

    use crate::error::CliError;
    use crate::recovery::Recovery;

    /// This build has no host linked in, so there is nothing to mount with.
    pub fn mount(config: &Config, name: &str, _recovery: Recovery) -> Result<String, CliError> {
        let letter = config.mounts[name].normalized_drive_letter();
        Err(CliError::EngineNotLinked {
            mount: format!("{name} ({letter})"),
        })
    }
}

/// Print one line and flush it: a foreground mount has to say it is up before
/// it blocks, or the user is looking at a silent terminal.
#[cfg(feature = "winfsp-host")]
fn print_line(text: &str) {
    use std::io::Write as _;

    print!("{text}");
    let _ = std::io::stdout().flush();
}

/// Wait for a stop signal, an interrupt or a dead dispatcher, whichever comes
/// first.
///
/// the event wait runs on its own thread: `WaitForSingleObject` is a blocking
/// call and parking a runtime worker on it would be a worker this volume can
/// never use. nothing polls; all three sides are event-driven.
#[cfg(feature = "winfsp-host")]
fn wait_for_stop(
    runtime: &tokio::runtime::Runtime,
    signal: stop::StopSignal,
    dispatcher: s3drive_winfsp::state::DispatcherGone,
) -> StopReason {
    let (tell, told) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = signal.wait();
        let _ = tell.send(StopReason::Requested);
    });
    runtime.block_on(async move {
        tokio::select! {
            reason = told => reason.unwrap_or(StopReason::Requested),
            _ = tokio::signal::ctrl_c() => StopReason::Interrupted,
            _ = dispatcher.gone() => StopReason::Failed,
        }
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use std::path::PathBuf;

    const TWO_MOUNTS: &str = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b1"
drive_letter = "S:"

[mounts.archive]
endpoint = "https://s3.example.com"
bucket = "b2"
drive_letter = "T:"
"#;

    const ONE_MOUNT: &str = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b1"
drive_letter = "S:"
"#;

    const TWO_MOUNTS_WITH_ONE_DISABLED: &str = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b1"
drive_letter = "S:"

[mounts.archive]
endpoint = "https://s3.example.com"
bucket = "b2"
drive_letter = "T:"
enabled = false
"#;

    fn temp_config(name: &str, text: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("s3drive-cli-mount-{name}"));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, text).unwrap();
        path
    }

    #[test]
    fn the_only_mount_is_the_default_target() {
        let path = temp_config("only", ONE_MOUNT);
        let config = config::load(&path).unwrap();
        assert_eq!(resolve_name(&config, &path, None).unwrap(), "production");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn several_mounts_need_a_name() {
        let path = temp_config("several", TWO_MOUNTS);
        let config = config::load(&path).unwrap();
        let error = resolve_name(&config, &path, None).unwrap_err();
        assert!(error.to_string().contains("name one"), "{error}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn an_unknown_name_lists_what_there_is() {
        let path = temp_config("unknown", TWO_MOUNTS);
        let config = config::load(&path).unwrap();
        let error = resolve_name(&config, &path, Some("nope")).unwrap_err();
        assert!(error.to_string().contains("archive"), "{error}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn no_mounts_at_all_is_a_plain_failure() {
        let path = temp_config("empty", "[cache]\nmax_size = \"1GiB\"\n");
        let config = config::load(&path).unwrap();
        let error = resolve_name(&config, &path, None).unwrap_err();
        assert_eq!(error.exit_code(), crate::EXIT_FAILURE);
        assert!(error.to_string().contains("no mounts"), "{error}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn all_means_every_configured_mount() {
        let path = temp_config("targets", TWO_MOUNTS);
        let config = config::load(&path).unwrap();
        let targets = resolve_targets(&config, &path, None, true).unwrap();
        assert_eq!(targets, vec!["archive".to_owned(), "production".to_owned()]);
        let one = resolve_targets(&config, &path, Some("production"), false).unwrap();
        assert_eq!(one, vec!["production".to_owned()]);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// A disabled mount is not started by `--all` and is still mountable by
    /// name: the flag decides what the logon task starts, nothing else.
    #[test]
    fn a_disabled_mount_is_skipped_by_all_and_still_mountable_by_name() {
        let path = temp_config("enabled-flag", TWO_MOUNTS_WITH_ONE_DISABLED);
        let config = config::load(&path).unwrap();

        let targets = supervisor_targets(&config, &path).unwrap();
        assert_eq!(targets.len(), 1, "{targets:?}");
        assert_eq!(targets[0].name, "production");
        assert_eq!(targets[0].letter, "S:");

        // by name it is a normal mount: resolution does not look at the flag
        assert_eq!(
            resolve_name(&config, &path, Some("archive")).unwrap(),
            "archive"
        );
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn a_document_where_every_mount_is_disabled_starts_nothing_and_says_why() {
        let all_off = temp_config(
            "enabled-all-off",
            r#"
[mounts.one]
endpoint = "https://s3.example.com"
bucket = "b1"
enabled = false

[mounts.two]
endpoint = "https://s3.example.com"
bucket = "b2"
drive_letter = "T:"
enabled = false
"#,
        );
        let config_off = config::load(&all_off).unwrap();
        let error = supervisor_targets(&config_off, &all_off).unwrap_err();
        assert!(error.to_string().contains("all are disabled"), "{error}");
        assert_eq!(error.exit_code(), crate::EXIT_FAILURE);
        let _ = std::fs::remove_dir_all(all_off.parent().unwrap());
    }

    #[test]
    fn unmounting_a_name_nobody_mounted_says_so() {
        let path = temp_config("unmount", ONE_MOUNT);
        let error = unmount(&path, Some("production"), false).unwrap_err();
        assert!(error.to_string().contains("nothing is mounted"), "{error}");
        assert_eq!(error.exit_code(), crate::EXIT_FAILURE);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// `unmount --all` on a session where nothing listens anywhere is one
    /// honest failure, not a silent success: the caller asked to take drives
    /// down and none were there.
    #[test]
    fn unmounting_everything_on_an_idle_session_is_a_failure() {
        let path = temp_config("unmount-all-idle", TWO_MOUNTS);
        let error = unmount_in(&path, None, true, RunMode::Interactive).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("nothing is mounted"), "{text}");
        assert!(text.contains("archive"), "{text}");
        assert!(text.contains("production"), "{text}");
        assert_eq!(error.exit_code(), crate::EXIT_FAILURE);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// One live mount and one that nobody mounted: the live one comes down,
    /// the idle one is reported as such, and the run is a success.
    #[test]
    fn unmounting_everything_takes_down_what_is_up() {
        // the wait this path runs watches the real drive letters, so the test
        // asks the machine which two are free instead of assuming
        let Some((live_letter, idle_letter)) = two_free_letters() else {
            eprintln!("skipping: this machine has no two free drive letters");
            return;
        };
        let tag = std::process::id();
        let live = format!("live-{tag}");
        let idle = format!("idle-{tag}");
        let path = temp_config(
            "unmount-all-live",
            &format!(
                "[mounts.{live}]\nendpoint = \"https://s3.example.com\"\nbucket = \"b1\"\n\
                 drive_letter = \"{live_letter}\"\n\n\
                 [mounts.{idle}]\nendpoint = \"https://s3.example.com\"\nbucket = \"b2\"\n\
                 drive_letter = \"{idle_letter}\"\n"
            ),
        );
        // the listening end of one mount, as a running `s3drive mount` holds it
        let signal = stop::StopSignal::create(&live).unwrap();
        let report = unmount_in(&path, None, true, RunMode::Interactive).unwrap();
        assert_eq!(report.unmounted, 1, "{}", report.text);
        assert_eq!(report.idle, 1, "{}", report.text);
        assert_eq!(report.failed, 0, "{}", report.text);
        assert!(!report.incomplete());
        assert!(
            report
                .text
                .contains(&format!("unmounted {live} ({live_letter})")),
            "{}",
            report.text
        );
        assert!(
            report.text.contains(&format!("{idle}: nothing is mounted")),
            "{}",
            report.text
        );
        drop(signal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// Two drive letters nothing on this machine holds, for tests that watch
    /// the real letters.
    fn two_free_letters() -> Option<(String, String)> {
        let free: Vec<String> = ('D'..='Z')
            .rev()
            .map(|letter| format!("{letter}:"))
            .filter(|letter| !doctor::drive_letter_in_use(letter))
            .collect();
        match free.as_slice() {
            [first, second, ..] => Some((first.clone(), second.clone())),
            _ => None,
        }
    }

    /// A drive letter belongs to a user's session, and the SCM starts services
    /// in session 0. Both verbs have to say so instead of pretending.
    #[test]
    fn both_verbs_refuse_a_service_session() {
        let path = temp_config("session", ONE_MOUNT);
        let mounting =
            mount_in(&path, None, false, Recovery::default(), RunMode::Service).unwrap_err();
        let unmounting = unmount_in(&path, None, false, RunMode::Service).unwrap_err();
        for error in [mounting, unmounting] {
            assert!(
                matches!(error, CliError::Service(_)),
                "expected the session guard, got {error:?}"
            );
            assert!(
                error.to_string().contains("interactive"),
                "the message says what is wrong: {error}"
            );
        }
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
