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
mod volumes;

#[cfg(test)]
pub(crate) use unmount::resolve_targets;
#[cfg(test)]
pub(crate) use unmount::unmount_in;
pub use unmount::{UNMOUNT_WAIT, UnmountReport, unmount};
#[cfg(test)]
pub(crate) use volumes::resolve as resolve_volume;
pub(crate) use volumes::volumes;

/// The flags one `mount` run carries, folded into one value.
///
/// They travel together because they answer one question -- "which volume, and
/// may this process write it" -- and a function that took them apart would be
/// eight arguments of which four are `bool`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Options<'a> {
    /// `--all`: every enabled volume, each in its own process.
    pub all: bool,
    /// `--readonly`: a pool volume this process cannot write.
    pub readonly: bool,
    /// `--cache`: refused, because the cache is one budget under `[cache]`.
    pub cache: Option<&'a str>,
}

/// Mount one configured volume: a `[mounts.<name>]` table, or the pool.
///
/// `listen` asks for a `/metrics` endpoint inside this process; it is a build
/// with the `metrics` feature that can honour it. `rebuild_index` asks for a
/// bucket walk that imports what the index does not know yet, before recovery
/// and before the drive letter exists.
pub fn mount(
    config_path: &Path,
    name: Option<&str>,
    options: Options<'_>,
    recovery: Recovery,
    rebuild_index: bool,
    listen: Option<ListenOptions>,
) -> Result<MountReport, CliError> {
    mount_in(
        config_path,
        name,
        options,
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
    options: Options<'_>,
    recovery: Recovery,
    rebuild_index: bool,
    listen: Option<ListenOptions>,
    mode: RunMode,
) -> Result<MountReport, CliError> {
    let config = config::load(config_path)?;
    require_interactive(mode)?;
    // the cache is one budget for the whole product, and the document is where
    // it lives: a per-volume number would be a second one nobody pays for
    if options.cache.is_some() {
        return Err(CliError::message(
            "--cache is not a per-volume budget: the cache is configured once, under [cache] in \
             the configuration file (`max_size`, `directory`, `block_size`, `cache_mode` per \
             mount). Set it there and mount again",
        ));
    }
    // a build without the feature cannot honour the request, and mounting
    // without the endpoint it asked for would be a quiet lie
    #[cfg(not(feature = "metrics"))]
    if listen.is_some() {
        return Err(CliError::message(format!(
            "--metrics-listen: {}",
            crate::metrics::NOT_ENABLED
        )));
    }
    if options.all {
        // one pass per volume, each in its own process: a flag that silently
        // means "every volume" would index a tree nobody asked about
        if rebuild_index {
            return Err(CliError::message(
                "--rebuild-index walks one volume's bucket; mount the volume by name instead \
                 (or run `s3drive namespace rebuild <name>` per volume)",
            ));
        }
        if options.readonly {
            return Err(CliError::message(
                "--readonly applies to one volume's mount; `--all` starts each volume with the \
                 mode its own document states. Mount the volume by name to override it",
            ));
        }
        return mount_all(&config, config_path, recovery, listen);
    }
    let resolved = volumes::resolve(&config, config_path, name)?;
    // `--readonly` is a pool flag: a `[mounts.<name>]` table states its own
    // `consistency`, and a second truth on the command line is not one
    if options.readonly && !resolved.is_pool() {
        return Err(CliError::message(format!(
            "--readonly applies to a pool: [mounts.{}] states its own `consistency`, so set \
             `consistency = \"readonly\"` there and mount again",
            resolved.name
        )));
    }
    let text = live::mount(
        config_path,
        &config,
        &resolved,
        recovery,
        rebuild_index,
        listen,
        options.readonly,
    )?;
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
    let targets = supervisor_targets(config)?;
    if targets.len() == 1 {
        let only = &targets[0];
        let resolved = volumes::resolve(config, config_path, Some(&only.name))?;
        let text = live::mount(
            config_path,
            config,
            &resolved,
            recovery,
            false,
            listen,
            false,
        )?;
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

/// The volumes `--all` covers: every enabled one, mounts and the pool alike,
/// with the letter each will take.
///
/// A disabled volume is skipped here and nowhere else: `s3drive mount <name>`
/// still mounts it, which is how one volume is brought up for a session without
/// editing the document.
fn supervisor_targets(config: &s3drive_config::Config) -> Result<Vec<supervise::Target>, CliError> {
    let enabled: Vec<volumes::VolumeRef> = volumes::volumes(config)
        .into_iter()
        .filter(|volume| volume.enabled)
        .collect();
    if enabled.is_empty() {
        return Err(CliError::message(format!(
            "{} mount(s) are configured but all are disabled; set `enabled = true` under \
             [mounts.<name>] (or [pool]) or mount one by name",
            volumes::volumes(config).len()
        )));
    }
    Ok(enabled
        .into_iter()
        .map(|volume| supervise::Target {
            name: volume.name,
            letter: volume.letter,
        })
        .collect())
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
    use std::path::Path;
    use std::sync::Arc;

    use s3drive_config::{Config, MountConfig, PoolConfig};
    use s3drive_winfsp::mount::{MountRequest, MountedVolume};
    use s3drive_winfsp::state::AdapterLimits;
    use s3drive_winfsp::volume::VolumeNumbers;

    use super::volumes::{Resolved, Target};
    use super::{ListenOptions, StopReason, doctor, print_line, stop, wait_for_stop};
    use crate::engine::{self, Layout, Opened};
    use crate::error::CliError;
    use crate::recovery::Recovery;

    /// What a built volume has to say to the adapter, whichever kind it is.
    struct Volume {
        /// The letter it takes.
        letter: String,
        /// Managed or native: the one namespace fact a callback reads.
        namespace: s3drive_config::NamespaceMode,
        /// Where total and free come from: the document, or a pool's ledger.
        numbers: VolumeNumbers,
        /// Concurrency, thread count and per-class deadlines.
        limits: AdapterLimits,
        /// How long unmount waits for admitted work.
        drain_budget: std::time::Duration,
    }

    /// Build, settle, mount, wait, unmount.
    pub fn mount(
        config_path: &Path,
        config: &Config,
        resolved: &Resolved<'_>,
        recovery: Recovery,
        rebuild_index: bool,
        listen: Option<ListenOptions>,
        readonly: bool,
    ) -> Result<String, CliError> {
        let name = resolved.name.as_str();
        let letter = resolved.letter();

        // a letter somebody else holds is the one failure worth finding before
        // touching anything: the engine would open fine and the mount would
        // then fail for a reason the user cannot see
        if doctor::drive_letter_in_use(&letter) {
            return Err(CliError::message(format!(
                "drive {letter} is already in use; umount it first or choose another letter \
                 in the volume's configuration"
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
        let mut opened = match &resolved.target {
            Target::Mount(mount) => runtime.block_on(engine::open(
                name,
                config,
                mount,
                &layout,
                recovery,
                rebuild_index,
            ))?,
            Target::Pool(pool) => mount_pool(
                &runtime,
                config_path,
                name,
                pool,
                config,
                &layout,
                recovery,
                rebuild_index,
                readonly,
            )?,
        };
        if let Some(pool) = &opened.pool
            && let Some(recovery) = &pool.recovery
        {
            print_line(recovery);
        }
        print_line(&opened.startup.render());
        for notice in &opened.live.notices {
            print_line(notice);
        }
        // the lock belongs to this process, not to the engine the adapter
        // drives: it is taken out here so an unmount can give it back
        let lock = opened.live.lock.take();
        // the clean-close half of the catalog needs the engine after the
        // adapter is done with it
        let engine = Arc::clone(&opened.live.engine);

        let volume = describe(config, resolved, &opened)?;
        let request = MountRequest {
            mount_name: name.to_owned(),
            letter: volume.letter,
            namespace: volume.namespace,
            numbers: volume.numbers,
            engine: opened.live.engine,
            limits: volume.limits,
            root_created: opened.live.root_created,
            cancel: opened.live.cancel,
            drain_budget: volume.drain_budget,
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
        let control = close_pool(&runtime, name, opened.pool.as_ref());
        let mut text = format!(
            "unmounted {name} ({letter}) after {}{note}",
            reason.describe()
        );
        if !outcome.drained {
            text.push_str("; work was still inside the store and will finish on its own");
        }
        text.push_str(&catalog);
        text.push_str(&control);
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

    /// Write the pool's off-machine copy of the catalog, now that the volume is down.
    ///
    /// This is the other clean-close half: one snapshot a machine that loses this one
    /// reads before replaying the control records. A pool whose control member has no
    /// chain key wrote no records and has nothing to snapshot, and the mount already
    /// said so at start-up.
    fn close_pool(
        runtime: &tokio::runtime::Runtime,
        name: &str,
        pool: Option<&crate::engine::PoolOpening>,
    ) -> String {
        let Some(pool) = pool else {
            return String::new();
        };
        let now_ms = crate::pool::now_ms();
        match runtime.block_on(pool.store.close(now_ms, pool.cancel.clone())) {
            Ok(()) => format!(
                "\n  chunk catalog: signed snapshot of the pool catalog written (journal behind: {})",
                pool.store.journal_behind()
            ),
            Err(note) => format!(
                "\n  warning: {name}'s chunk catalog snapshot did not land ({note}); the records \
                 still describe the last mutation that committed (journal behind: {})",
                pool.store.journal_behind()
            ),
        }
    }

    /// How long unmount waits for admitted work: the commit class plus a
    /// minute, because the store call it covers is the longest one a volume
    /// makes.
    fn drain_budget(mount: Option<&MountConfig>) -> std::time::Duration {
        let commit_ms = mount.map_or_else(
            || s3drive_config::DeadlineConfig::default().commit_ms,
            |mount| mount.deadlines.commit_ms,
        );
        std::time::Duration::from_millis(commit_ms) + std::time::Duration::from_secs(60)
    }

    /// Open a pool: the engine over the federated store, with the pool's own
    /// journal settled first.
    ///
    /// The order is the whole point, again: the pool catalog's intents settle
    /// before the fs journal that describes them, and both happen before the
    /// drive letter exists. `readonly` makes this mount settle nothing, which
    /// `engine::open_pool` refuses to do over an open journal.
    #[allow(clippy::too_many_arguments)]
    fn mount_pool(
        runtime: &tokio::runtime::Runtime,
        config_path: &Path,
        name: &str,
        pool: &PoolConfig,
        config: &Config,
        layout: &Layout,
        recovery: Recovery,
        rebuild_index: bool,
        readonly: bool,
    ) -> Result<Opened, CliError> {
        if rebuild_index {
            return Err(CliError::message(
                "--rebuild-index walks one bucket; a pool's object plane is its catalog, and a \
                 key walk over several members is not what an index rebuild means. Mount the pool \
                 without it",
            ));
        }
        if readonly && recovery.sweeps() {
            return Err(CliError::message(
                "--sweep removes leftovers and --readonly writes nothing: ask for one of them. \
                 Mount the pool once without --readonly to settle it",
            ));
        }
        runtime.block_on(engine::open_pool(
            name,
            pool,
            config,
            layout,
            recovery,
            readonly,
            config_path,
        ))
    }

    /// What the adapter is told about a built volume.
    fn describe(
        config: &Config,
        resolved: &Resolved<'_>,
        opened: &Opened,
    ) -> Result<Volume, CliError> {
        let letter = resolved.letter();
        match (&resolved.target, &opened.pool) {
            (Target::Mount(mount), _) => Ok(Volume {
                letter,
                namespace: mount.namespace,
                numbers: VolumeNumbers::Fixed(mount.shape()),
                limits: AdapterLimits::from_config(&config.global, mount),
                drain_budget: drain_budget(Some(mount)),
            }),
            (Target::Pool(_), Some(pool)) => {
                // `Capacity` is the pool's ledger view; the adapter only needs
                // the numbers it answers with
                let ledger: Arc<crate::engine::pool::Capacity> = Arc::clone(&pool.capacity);
                let capacity: Arc<dyn s3drive_winfsp::volume::VolumeCapacity> = ledger;
                Ok(Volume {
                    letter,
                    // a pool is catalog-addressed: its keys are the catalog's,
                    // not a path in a bucket
                    namespace: s3drive_config::NamespaceMode::Managed,
                    numbers: VolumeNumbers::Live(pool.shape.clone(), capacity),
                    // the pool document states no thread count or deadline, so
                    // the build's defaults apply and the global cap still holds
                    limits: AdapterLimits::pool(&config.global),
                    drain_budget: drain_budget(None),
                })
            }
            (Target::Pool(_), None) => Err(CliError::PoolMount(format!(
                "{} was opened as a pool mount and came back without a capacity source; this is a \
                 bug, nothing was mounted",
                resolved.name
            ))),
        }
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
    use std::path::Path;

    use s3drive_config::Config;

    use super::volumes::Resolved;
    use crate::error::CliError;
    use crate::metrics::ListenOptions;
    use crate::recovery::Recovery;

    /// This build has no host linked in, so there is nothing to mount with.
    pub fn mount(
        _config_path: &Path,
        _config: &Config,
        resolved: &Resolved<'_>,
        _recovery: Recovery,
        _rebuild_index: bool,
        _listen: Option<ListenOptions>,
        _readonly: bool,
    ) -> Result<String, CliError> {
        Err(CliError::EngineNotLinked {
            mount: format!("{} ({})", resolved.name, resolved.letter()),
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
