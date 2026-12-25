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
use crate::error::CliError;
use crate::recovery::Recovery;
use crate::stop;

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
) -> Result<String, CliError> {
    mount_in(config_path, name, all, recovery, RunMode::detect())
}

/// Unmount one configured mount.
pub fn unmount(config_path: &Path, name: Option<&str>, all: bool) -> Result<String, CliError> {
    unmount_in(config_path, name, all, RunMode::detect())
}

fn mount_in(
    config_path: &Path,
    name: Option<&str>,
    all: bool,
    recovery: Recovery,
    mode: RunMode,
) -> Result<String, CliError> {
    let config = config::load(config_path)?;
    let name = resolve_name(&config, config_path, name, all)?;
    require_interactive(mode)?;
    live::mount(&config, &name, recovery)
}

fn unmount_in(
    config_path: &Path,
    name: Option<&str>,
    all: bool,
    mode: RunMode,
) -> Result<String, CliError> {
    let config = config::load(config_path)?;
    let name = resolve_name(&config, config_path, name, all)?;
    require_interactive(mode)?;

    let letter = config.mounts[&name].normalized_drive_letter();
    if !stop::trip(&name)? {
        return Err(CliError::message(format!(
            "nothing is mounted as {name:?} in this session; a volume is mounted by a running \
             `s3drive mount {name}` process or by the logon task, and neither is here"
        )));
    }
    wait_until_released(&name, &letter)?;
    Ok(format!("unmounted {name} ({letter})\n"))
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

/// Which mount the command is about: the named one, or the only one there is.
fn resolve_name(
    config: &s3drive_config::Config,
    config_path: &Path,
    name: Option<&str>,
    all: bool,
) -> Result<String, CliError> {
    if all {
        return Err(CliError::message(
            "mount one volume at a time: pass the mount name instead of --all",
        ));
    }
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
}

#[cfg(feature = "winfsp-host")]
impl StopReason {
    fn describe(self) -> &'static str {
        match self {
            Self::Requested => "an unmount request",
            Self::Interrupted => "an interrupt",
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
        let mut opened = runtime.block_on(engine::open(name, config, mount, &layout, recovery))?;
        print_line(&opened.startup.render());
        for notice in &opened.live.notices {
            print_line(notice);
        }
        // the lock belongs to this process, not to the engine the adapter
        // drives: it is taken out here so an unmount can give it back
        let lock = opened.live.lock.take();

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
        let mut volume = match MountedVolume::mount(request) {
            Ok(volume) => volume,
            Err(error) => {
                let note = release_lock(&runtime, lock);
                return Err(CliError::message(format!(
                    "mount {name:?} failed: {error}{note}"
                )));
            }
        };

        print_line(&format!(
            "mounted {name} on {} ({} dispatcher threads, {} concurrent operations)\n",
            volume.letter(),
            limits.dispatcher_threads(),
            limits.max_concurrent_requests()
        ));
        print_line(&format!(
            "  waiting for `s3drive unmount {name}` or Ctrl+C\n",
        ));

        let reason = wait_for_stop(&runtime, signal);
        let outcome = volume.unmount();
        let note = release_lock(&runtime, lock);
        let mut text = format!(
            "unmounted {name} ({}) after {}{note}",
            volume.letter(),
            reason.describe()
        );
        if !outcome.drained {
            text.push_str("; work was still inside the store and will finish on its own");
        }
        text.push('\n');
        Ok(text)
    }

    /// Give the namespace back. A lock that will not come off is a warning, not
    /// a failed unmount -- the volume is already down -- but it has to be said:
    /// the object keeps the namespace locked until its TTL runs out.
    fn release_lock(
        runtime: &tokio::runtime::Runtime,
        lock: Option<crate::exclusive::MountLock>,
    ) -> String {
        let Some(lock) = lock else {
            return String::new();
        };
        let key = lock.key().clone();
        let outcome = runtime.block_on(lock.release());
        crate::exclusive::release_note(&key, outcome)
            .map(|note| format!("\n  {note}"))
            .unwrap_or_default()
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

/// Wait for a stop signal or an interrupt, whichever comes first.
///
/// the event wait runs on its own thread: `WaitForSingleObject` is a blocking
/// call and parking a runtime worker on it would be a worker this volume can
/// never use. nothing polls; both sides are event-driven.
#[cfg(feature = "winfsp-host")]
fn wait_for_stop(runtime: &tokio::runtime::Runtime, signal: stop::StopSignal) -> StopReason {
    let (tell, told) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = signal.wait();
        let _ = tell.send(StopReason::Requested);
    });
    runtime.block_on(async move {
        tokio::select! {
            reason = told => reason.unwrap_or(StopReason::Requested),
            _ = tokio::signal::ctrl_c() => StopReason::Interrupted,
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
        assert_eq!(
            resolve_name(&config, &path, None, false).unwrap(),
            "production"
        );
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn several_mounts_need_a_name_and_all_is_not_one() {
        let path = temp_config("several", TWO_MOUNTS);
        let config = config::load(&path).unwrap();
        let error = resolve_name(&config, &path, None, false).unwrap_err();
        assert!(error.to_string().contains("name one"), "{error}");
        let error = resolve_name(&config, &path, None, true).unwrap_err();
        assert!(
            error.to_string().contains("one volume at a time"),
            "{error}"
        );
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn an_unknown_name_lists_what_there_is() {
        let path = temp_config("unknown", TWO_MOUNTS);
        let config = config::load(&path).unwrap();
        let error = resolve_name(&config, &path, Some("nope"), false).unwrap_err();
        assert!(error.to_string().contains("archive"), "{error}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn no_mounts_at_all_is_a_plain_failure() {
        let path = temp_config("empty", "[cache]\nmax_size = \"1GiB\"\n");
        let config = config::load(&path).unwrap();
        let error = resolve_name(&config, &path, None, false).unwrap_err();
        assert_eq!(error.exit_code(), crate::EXIT_FAILURE);
        assert!(error.to_string().contains("no mounts"), "{error}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn unmounting_a_name_nobody_mounted_says_so() {
        let path = temp_config("unmount", ONE_MOUNT);
        let error = unmount(&path, Some("production"), false).unwrap_err();
        assert!(error.to_string().contains("nothing is mounted"), "{error}");
        assert_eq!(error.exit_code(), crate::EXIT_FAILURE);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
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
