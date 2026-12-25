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
//! runtime, a dispatcher that will not start and a namespace another exclusive
//! mount holds stop the mount.

use std::path::Path;

use s3drive_service::{RunMode, require_interactive};

use crate::config;
use crate::error::{CliError, Outcome};
use crate::metrics::ListenOptions;
use crate::recovery::Recovery;
use crate::supervise;
#[cfg(feature = "winfsp-host")]
use crate::{doctor, stop};

mod unmount;

#[cfg(test)]
pub(crate) use unmount::unmount_in;
pub use unmount::{UNMOUNT_WAIT, UnmountReport, unmount};
pub(crate) use unmount::{resolve_name, resolve_targets};

/// Mount one configured mount.
///
/// `listen` asks for a `/metrics` endpoint inside this process; it is a build
/// with the `metrics` feature that can honour it. `rebuild_index` asks for a
/// bucket walk that imports what the index does not know yet, before recovery
/// and before the drive letter exists.
pub fn mount(
    config_path: &Path,
    name: Option<&str>,
    all: bool,
    recovery: Recovery,
    rebuild_index: bool,
    listen: Option<ListenOptions>,
) -> Result<MountReport, CliError> {
    mount_in(
        config_path,
        name,
        all,
        recovery,
        rebuild_index,
        listen,
        RunMode::detect(),
    )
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

fn mount_in(
    config_path: &Path,
    name: Option<&str>,
    all: bool,
    recovery: Recovery,
    rebuild_index: bool,
    listen: Option<ListenOptions>,
    mode: RunMode,
) -> Result<MountReport, CliError> {
    let config = config::load(config_path)?;
    require_interactive(mode)?;
    // a build without the feature cannot honour the request, and mounting
    // without the endpoint it asked for would be a quiet lie
    #[cfg(not(feature = "metrics"))]
    if listen.is_some() {
        return Err(CliError::message(format!(
            "--metrics-listen: {}",
            crate::metrics::NOT_ENABLED
        )));
    }
    if all {
        // one pass per volume, each in its own process: a flag that silently
        // means "every volume" would index a tree nobody asked about
        if rebuild_index {
            return Err(CliError::message(
                "--rebuild-index walks one volume's bucket; mount the volume by name instead \
                 (or run `s3drive namespace rebuild <name>` per volume)",
            ));
        }
        return mount_all(&config, config_path, recovery, listen);
    }
    let name = resolve_name(&config, config_path, name)?;
    let text = live::mount(&config, &name, recovery, rebuild_index, listen)?;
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
    listen: Option<ListenOptions>,
) -> Result<MountReport, CliError> {
    // one endpoint belongs to one volume, and `--all` is a statement about the
    // whole document: refused before anything is started, even when exactly one
    // volume is enabled -- a flag whose meaning depends on how many tables the
    // document happens to have is a flag nobody can predict
    if listen.is_some() {
        return Err(CliError::message(
            "--metrics-listen names one volume's endpoint, and --all means every enabled volume; \
             mount a volume by name with its own address instead",
        ));
    }
    let targets = supervisor_targets(config, config_path)?;
    if targets.len() == 1 {
        let text = live::mount(config, &targets[0].name, recovery, false, listen)?;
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

    use super::{ListenOptions, StopReason, doctor, print_line, stop, wait_for_stop};
    use crate::engine::{self, Layout};
    use crate::error::CliError;
    use crate::recovery::Recovery;

    /// Build, settle, mount, wait, unmount.
    pub fn mount(
        config: &Config,
        name: &str,
        recovery: Recovery,
        rebuild_index: bool,
        listen: Option<ListenOptions>,
    ) -> Result<String, CliError> {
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

        // before the engine, before the letter: a port somebody else holds or
        // an address that would put this machine's counters on the network is
        // refused while nothing is mounted yet
        let endpoint = start_endpoint(listen)?;
        // a build without the feature has nothing here, and `mount_in` has
        // already refused the flag: the placeholder is only to keep one shape
        #[cfg(not(feature = "metrics"))]
        let _ = endpoint;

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
        if rebuild_index {
            print_line(&format!(
                "walking the bucket behind {name} to import what the index does not know yet \
                 (Ctrl+C stops the walk; the import so far stays)\n"
            ));
        }

        // the volume appears only once `open` has settled the journal: a drive
        // letter that shows a size nobody can back up is worse than a mount
        // that took a second longer
        let mut opened = runtime.block_on(engine::open(
            name,
            config,
            mount,
            &layout,
            recovery,
            rebuild_index,
        ))?;
        print_line(&opened.startup.render());
        for notice in &opened.live.notices {
            print_line(notice);
        }
        // the lock belongs to this process, not to the engine the adapter
        // drives: it is taken out here so an unmount can give it back
        let lock = opened.live.lock.take();
        // the clean-close half of the catalog needs the engine after the
        // adapter is done with it
        let engine = std::sync::Arc::clone(&opened.live.engine);

        let request = MountRequest {
            mount_name: name.to_owned(),
            letter: letter.clone(),
            namespace: mount.namespace,
            numbers: s3drive_winfsp::volume::VolumeNumbers::Fixed(mount.shape()),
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
        #[cfg(feature = "metrics")]
        announce_endpoint(endpoint.as_ref());
        print_line(&format!(
            "  waiting for `s3drive unmount {name}` or Ctrl+C\n",
        ));

        let reason = wait_for_stop(&runtime, signal, volume.dispatcher());
        let letter = volume.letter().to_owned();
        let outcome = volume.unmount();
        let note = release_lock(&runtime, lock);
        #[cfg(feature = "metrics")]
        stop_endpoint(endpoint);
        let catalog = close_catalog(&runtime, name, &engine);
        let mut text = format!(
            "unmounted {name} ({letter}) after {}{note}",
            reason.describe()
        );
        if !outcome.drained {
            text.push_str("; work was still inside the store and will finish on its own");
        }
        text.push_str(&catalog);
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

    /// Snapshot the namespace catalog, now that the volume is down.
    ///
    /// This is the clean-close half of the control plane: one object a restore
    /// can read the whole managed tree from. A native mount has no catalog, and
    /// says nothing; a failed snapshot is worth a line, because the catalog is
    /// then only as fresh as the last mutation that landed.
    fn close_catalog(
        runtime: &tokio::runtime::Runtime,
        name: &str,
        engine: &s3drive_fs::FileEngine,
    ) -> String {
        let misses = engine
            .catalog()
            .and_then(|catalog| catalog.summary())
            .map(|summary| format!("\n  {summary}"))
            .unwrap_or_default();
        match runtime.block_on(engine.catalog_snapshot()) {
            Ok(count) => format!(
                "{misses}\n  namespace catalog: snapshot of {} written",
                s3drive_catalog::count(count as u64, "entry", "entries")
            ),
            Err(s3drive_catalog::CatalogError::NotWired) => misses,
            Err(error) => format!(
                "{misses}\n  warning: {name}'s namespace snapshot did not land ({error}); the \
                 per-entry records still describe the last mutation of each entry"
            ),
        }
    }

    /// How long unmount waits for admitted work: the commit class plus a
    /// minute, because the store call it covers is the longest one a volume
    /// makes.
    fn drain_budget(mount: &MountConfig) -> std::time::Duration {
        std::time::Duration::from_millis(mount.deadlines.commit_ms)
            + std::time::Duration::from_secs(60)
    }

    /// The endpoint a `metrics` build was asked for. It is bound here -- before
    /// the engine and before the letter, so a port somebody else holds is
    /// refused while nothing is mounted yet -- but it is not announced: the
    /// docs promise `mounted` first, then `serving metrics`, and a line that
    /// comes before the volume exists claims something that can still fail.
    /// A build without the feature never gets here: `mount_in` refuses the
    /// flag, because mounting without the endpoint it asked for is a quiet
    /// lie.
    #[cfg(feature = "metrics")]
    fn start_endpoint(
        listen: Option<ListenOptions>,
    ) -> Result<Option<crate::metrics::Endpoint>, CliError> {
        let Some(listen) = listen else {
            return Ok(None);
        };
        Ok(Some(crate::metrics::serve_in_background(
            listen.addr,
            listen.allow_remote,
        )?))
    }

    /// Say where the endpoint landed, once the volume it counts is up.
    #[cfg(feature = "metrics")]
    fn announce_endpoint(endpoint: Option<&crate::metrics::Endpoint>) {
        let Some(endpoint) = endpoint else {
            return;
        };
        print_line(&format!(
            "serving metrics on http://{}/metrics\n",
            endpoint.local_addr()
        ));
    }

    #[cfg(not(feature = "metrics"))]
    fn start_endpoint(_listen: Option<ListenOptions>) -> Result<Option<()>, CliError> {
        Ok(None)
    }

    /// Take the endpoint down with the volume. A join that goes wrong is a
    /// warning, not a failed unmount: the letter is already released and the
    /// thread is what it is.
    #[cfg(feature = "metrics")]
    fn stop_endpoint(endpoint: Option<crate::metrics::Endpoint>) {
        let Some(endpoint) = endpoint else { return };
        let addr = endpoint.local_addr();
        match endpoint.shutdown() {
            Ok(()) => print_line(&format!("stopped serving metrics on {addr}\n")),
            Err(error) => print_line(&format!(
                "warning: the metrics endpoint on {addr} did not stop cleanly: {error}\n"
            )),
        }
    }
}

#[cfg(not(feature = "winfsp-host"))]
mod live {
    use s3drive_config::Config;

    use crate::error::CliError;
    use crate::metrics::ListenOptions;
    use crate::recovery::Recovery;

    /// This build has no host linked in, so there is nothing to mount with.
    pub fn mount(
        config: &Config,
        name: &str,
        _recovery: Recovery,
        _rebuild_index: bool,
        _listen: Option<ListenOptions>,
    ) -> Result<String, CliError> {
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
mod tests;
