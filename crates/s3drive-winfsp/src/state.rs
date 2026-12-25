//! The state every callback of one mounted volume shares, plus the FILETIME
//! conversion both directions.
//!
//! there is one [`AdapterState`] per mount. it owns what the adapter needs and
//! nothing more: the namespace mode (the one document fact a callback reads),
//! the values derived once from a volume shape (the label, the serial number,
//! total and free), and the engine. a pool is a volume with no `[mounts.<name>]`
//! table at all, so the adapter is handed those facts rather than the document
//! they came from. callbacks never recompute what the mount layer decided, and
//! they never ask the bucket how big it is.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use s3drive_config::{MountConfig, NamespaceMode};
use s3drive_fs::FileEngine;

use crate::limits::{DEFAULT_MAX_CONCURRENT_REQUESTS, Deadlines};
use crate::volume::{VolumeNumbers, VolumeSettings};

#[cfg(feature = "winfsp-host")]
use crate::admission::BridgeConfig;

/// The ceilings one mounted volume runs under, read from the configuration
/// document once so every layer below agrees on them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterLimits {
    max_concurrent_requests: usize,
    dispatcher_threads: u32,
    deadlines: Deadlines,
}

impl AdapterLimits {
    /// The limits a mount gets from the document: the global concurrency cap,
    /// this mount's dispatcher thread count and its per-class deadlines.
    #[must_use]
    pub fn from_config(global: &s3drive_config::root::GlobalConfig, mount: &MountConfig) -> Self {
        Self {
            max_concurrent_requests: usize::try_from(global.max_concurrent_requests)
                .unwrap_or(usize::MAX),
            dispatcher_threads: mount.dispatcher_threads,
            deadlines: Deadlines::from_config(&mount.deadlines),
        }
    }

    /// The limits the configuration layer would default to, for callers that
    /// have a [`MountConfig`] and no document around it.
    #[must_use]
    pub fn defaults_for(mount: &MountConfig) -> Self {
        Self {
            max_concurrent_requests: DEFAULT_MAX_CONCURRENT_REQUESTS,
            dispatcher_threads: mount.dispatcher_threads,
            deadlines: Deadlines::from_config(&mount.deadlines),
        }
    }

    /// The limits a pool volume runs under.
    ///
    /// `[pool]` has no `dispatcher_threads` key and no `[pool.deadlines]` table
    /// (the document refuses keys nothing reads), so a pool takes the defaults
    /// this build ships, under the same global concurrency cap a mount gets.
    #[must_use]
    pub fn pool(global: &s3drive_config::root::GlobalConfig) -> Self {
        Self {
            max_concurrent_requests: usize::try_from(global.max_concurrent_requests)
                .unwrap_or(usize::MAX),
            dispatcher_threads: s3drive_config::mount::DEFAULT_DISPATCHER_THREADS,
            deadlines: Deadlines::default(),
        }
    }

    /// How many operations may be inside the store together.
    #[must_use]
    pub fn max_concurrent_requests(&self) -> usize {
        self.max_concurrent_requests
    }

    /// How many dispatcher threads the host starts.
    #[must_use]
    pub fn dispatcher_threads(&self) -> u32 {
        self.dispatcher_threads
    }

    /// The per-class operation budgets.
    #[must_use]
    pub fn deadlines(&self) -> Deadlines {
        self.deadlines
    }

    /// The bridge built from these limits. its queue holds one waiting request
    /// per admitted one, which is what keeps a burst a status instead of memory
    /// growth.
    #[cfg(feature = "winfsp-host")]
    #[must_use]
    pub(crate) fn bridge_config(&self) -> BridgeConfig {
        BridgeConfig::default()
            .with_admission_limit(self.max_concurrent_requests)
            .with_deadlines(self.deadlines)
    }
}

impl Default for AdapterLimits {
    fn default() -> Self {
        Self {
            max_concurrent_requests: DEFAULT_MAX_CONCURRENT_REQUESTS,
            dispatcher_threads: s3drive_config::mount::DEFAULT_DISPATCHER_THREADS,
            deadlines: Deadlines::default(),
        }
    }
}

/// The signal that tells a mount's process its dispatcher is gone.
///
/// One per volume, cloned into whoever waits. The framework calls
/// `dispatcher_stopped(normally = false)` from its own thread when the driver
/// was unloaded or the volume failed; without a signal like this the process
/// sits on the unmount event forever and a dead volume looks alive.
///
/// Only an *abnormal* stop trips it. A normal stop is what an unmount or a
/// Ctrl+C produces, and those already have their own channel.
#[derive(Clone, Debug, Default)]
pub struct DispatcherGone(tokio_util::sync::CancellationToken);

impl DispatcherGone {
    /// A signal nobody has tripped yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Trip it. Every clone observes the same event, and it stays tripped.
    pub fn trip(&self) {
        self.0.cancel();
    }

    /// Whether it has been tripped.
    #[must_use]
    pub fn is_gone(&self) -> bool {
        self.0.is_cancelled()
    }

    /// Resolves once the dispatcher is gone, for a `select!` that also waits on
    /// a stop event.
    pub async fn gone(&self) {
        self.0.cancelled().await;
    }
}

#[cfg(test)]
mod gone_tests {
    #![allow(clippy::unwrap_used)]

    use super::DispatcherGone;

    #[test]
    fn a_signal_starts_untripped_and_stays_tripped_once_tripped() {
        let signal = DispatcherGone::new();
        assert!(!signal.is_gone());
        let clone = signal.clone();
        assert!(!clone.is_gone(), "a clone starts where the original was");
        signal.trip();
        assert!(signal.is_gone());
        assert!(clone.is_gone(), "one volume, one event: clones share it");
    }

    #[test]
    fn a_wait_returns_once_the_signal_is_tripped() {
        let signal = DispatcherGone::new();
        let waiter = signal.clone();
        let handle = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(waiter.gone());
        });
        signal.trip();
        handle.join().unwrap();
    }
}

/// 100 ns ticks between the FILETIME epoch (1601-01-01) and the unix epoch.
pub const FILETIME_UNIX_EPOCH: u64 = 116_444_736_000_000_000;
const TICKS_PER_SECOND: u64 = 10_000_000;
const NANOS_PER_TICK: u128 = 100;
const NANOS_PER_SECOND: u64 = 1_000_000_000;

/// Timestamps cross the winfsp boundary as FILETIME: ticks of 100 ns since
/// 1601-01-01. everything below 100 ns is truncated, which is what the format
/// can carry.
#[must_use]
pub fn filetime_from_system_time(time: SystemTime) -> u64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(after) => FILETIME_UNIX_EPOCH.saturating_add(duration_to_ticks(after)),
        Err(before) => FILETIME_UNIX_EPOCH.saturating_sub(duration_to_ticks(before.duration())),
    }
}

/// The inverse of [`filetime_from_system_time`], clamped rather than panicking
/// on a tick count outside what `SystemTime` can represent.
#[must_use]
pub fn system_time_from_filetime(ticks: u64) -> SystemTime {
    let nanos = (i128::from(ticks) - i128::from(FILETIME_UNIX_EPOCH)) * NANOS_PER_TICK as i128;
    let offset = Duration::from_nanos(u64::try_from(nanos.unsigned_abs()).unwrap_or(u64::MAX));
    let converted = if nanos >= 0 {
        UNIX_EPOCH.checked_add(offset)
    } else {
        UNIX_EPOCH.checked_sub(offset)
    };
    converted.unwrap_or(UNIX_EPOCH)
}

fn duration_to_ticks(span: Duration) -> u64 {
    span.as_secs()
        .saturating_mul(TICKS_PER_SECOND)
        .saturating_add(u64::from(span.subsec_nanos()) / (NANOS_PER_SECOND / TICKS_PER_SECOND))
}

/// Everything one mount shares with its callbacks.
pub struct AdapterState {
    mount_name: String,
    namespace: NamespaceMode,
    volume: VolumeSettings,
    engine: Arc<FileEngine>,
    limits: AdapterLimits,
    /// Tripped when the dispatcher dies abnormally, which ends the process that
    /// owns this volume.
    dispatcher: DispatcherGone,
    /// The hop to the adapter's runtime. built on first use, because the state
    /// is handed out before the host exists and callbacks are the first thing
    /// that need somewhere to run.
    #[cfg(feature = "winfsp-host")]
    bridge: std::sync::OnceLock<Option<Arc<crate::bridge::Bridge>>>,
}

impl AdapterState {
    /// Build the shared state from a validated mount configuration, sized by
    /// the defaults the configuration layer would apply.
    ///
    /// `root_created` is the root entry's creation time: the volume date
    /// Windows shows is a real value, not a magic constant.
    #[must_use]
    pub fn new(
        config: MountConfig,
        mount_name: impl Into<String>,
        engine: Arc<FileEngine>,
        root_created: SystemTime,
    ) -> Self {
        Self::with_limits(
            config,
            mount_name,
            engine,
            root_created,
            AdapterLimits::default(),
        )
    }

    /// [`AdapterState::new`] with the limits this mount was configured with.
    /// the mount lifecycle passes [`AdapterLimits::from_config`]; nothing else
    /// builds a bridge with an invented budget.
    #[must_use]
    pub fn with_limits(
        config: MountConfig,
        mount_name: impl Into<String>,
        engine: Arc<FileEngine>,
        root_created: SystemTime,
        limits: AdapterLimits,
    ) -> Self {
        Self::with_numbers(
            config.namespace,
            VolumeNumbers::Fixed(config.shape()),
            mount_name,
            engine,
            root_created,
            limits,
        )
    }

    /// The same, for a volume whose document is not a `[mounts.<name>]` table
    /// (a pool): the namespace and the total/free source are handed over
    /// already decided, so no endpoint or bucket is invented for the adapter.
    #[must_use]
    pub fn with_numbers(
        namespace: NamespaceMode,
        numbers: VolumeNumbers,
        mount_name: impl Into<String>,
        engine: Arc<FileEngine>,
        root_created: SystemTime,
        limits: AdapterLimits,
    ) -> Self {
        let mount_name = mount_name.into();
        let volume = numbers.settings(&mount_name, root_created);
        Self {
            mount_name,
            namespace,
            volume,
            engine,
            limits,
            dispatcher: DispatcherGone::new(),
            #[cfg(feature = "winfsp-host")]
            bridge: std::sync::OnceLock::new(),
        }
    }

    /// The signal that ends the process when this volume's dispatcher dies.
    #[must_use]
    pub fn dispatcher(&self) -> &DispatcherGone {
        &self.dispatcher
    }

    /// The limits this mount was built with.
    #[must_use]
    pub fn limits(&self) -> AdapterLimits {
        self.limits
    }

    /// Name of the mount in the configuration, `[mounts.<name>]`.
    #[must_use]
    pub fn mount_name(&self) -> &str {
        &self.mount_name
    }

    /// The namespace mode this volume was mounted with.
    ///
    /// The one document fact a callback reads: managed keys are id-like, native
    /// keys are path-shaped, and rename is only possible in the first.
    #[must_use]
    pub fn namespace(&self) -> NamespaceMode {
        self.namespace
    }

    /// Values derived from the configuration, as WinFsp asks for them.
    #[must_use]
    pub fn volume(&self) -> &VolumeSettings {
        &self.volume
    }

    /// The engine this volume drives.
    #[must_use]
    pub fn engine(&self) -> &Arc<FileEngine> {
        &self.engine
    }

    /// The bridge to the adapter's runtime, built on first use.
    ///
    /// one runtime per mount, built here rather than by each callback: the
    /// synchronous callbacks park on it and the async ones are spawned onto it,
    /// and two runtimes would mean two worker pools for one volume. `None` means
    /// the runtime refused to start, which turns every io callback into a
    /// refusal instead of a panic.
    #[cfg(feature = "winfsp-host")]
    #[must_use]
    pub(crate) fn bridge(&self) -> Option<Arc<crate::bridge::Bridge>> {
        self.bridge
            .get_or_init(
                || match crate::bridge::Bridge::start(self.limits.bridge_config()) {
                    Ok(bridge) => Some(Arc::new(bridge)),
                    Err(error) => {
                        tracing::error!(
                            mount = %self.mount_name,
                            %error,
                            "adapter runtime failed to start; every io callback will refuse"
                        );
                        None
                    }
                },
            )
            .clone()
    }

    /// Trip the bridge for good: parked callers are released, the queue is
    /// closed, and anything that arrives afterwards is refused instead of
    /// waiting on a volume that is going away.
    ///
    /// the volume lifecycle calls this from `dispatcher_stopped` and from
    /// unmount. a bridge that was never built has nothing to shut down, and
    /// building one just to close it would start a runtime for nothing.
    #[cfg(feature = "winfsp-host")]
    pub fn shutdown(&self) {
        if let Some(Some(bridge)) = self.bridge.get() {
            bridge.shutdown();
        }
    }

    /// Attach a bridge somebody else owns and drives.
    ///
    /// the host never calls this: it lets [`AdapterState::bridge`] build the one
    /// runtime the mount gets. tests do, because a test callback has to hop onto
    /// the runtime the test itself is running on.
    #[cfg(all(test, feature = "winfsp-host"))]
    #[must_use]
    pub(crate) fn with_bridge(self, bridge: Arc<crate::bridge::Bridge>) -> Self {
        let _ = self.bridge.set(Some(bridge));
        self
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn at(seconds: u64, nanos: u32) -> SystemTime {
        UNIX_EPOCH + Duration::new(seconds, nanos)
    }

    #[test]
    fn the_unix_epoch_is_the_fixed_offset() {
        assert_eq!(
            filetime_from_system_time(UNIX_EPOCH),
            116_444_736_000_000_000
        );
        assert_eq!(
            system_time_from_filetime(116_444_736_000_000_000),
            UNIX_EPOCH
        );
    }

    #[test]
    fn roundtrips_after_1970() {
        let time = at(1_700_000_000, 500_000_000);
        let ticks = filetime_from_system_time(time);
        assert_eq!(system_time_from_filetime(ticks), time);
    }

    #[test]
    fn roundtrips_before_1970() {
        let time = at(0, 0) - Duration::from_secs(86_400 * 365 * 30);
        let ticks = filetime_from_system_time(time);
        assert!(ticks < FILETIME_UNIX_EPOCH);
        assert_eq!(system_time_from_filetime(ticks), time);
    }

    #[test]
    fn roundtrips_past_2038() {
        let time = at(4_102_444_800, 0); // 2100-01-01
        assert_eq!(
            system_time_from_filetime(filetime_from_system_time(time)),
            time
        );
    }

    #[test]
    fn sub_tick_precision_is_truncated() {
        let time = at(1_700_000_000, 99);
        assert_eq!(
            filetime_from_system_time(time),
            filetime_from_system_time(at(1_700_000_000, 0))
        );
        let time = at(1_700_000_000, 100);
        assert_eq!(
            filetime_from_system_time(time),
            filetime_from_system_time(at(1_700_000_000, 0)) + 1
        );
    }

    #[test]
    fn out_of_range_ticks_clamp_instead_of_panicking() {
        let _ = system_time_from_filetime(u64::MAX);
        let _ = system_time_from_filetime(0);
    }

    #[test]
    fn limits_come_from_the_document() {
        let config = s3drive_config::Config::from_toml_str(
            "[global]\nmax_concurrent_requests = 7\n\
             [mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
             namespace = \"native\"\ndispatcher_threads = 3\n\
             [mounts.work.deadlines]\nmetadata_ms = 5000\nio_ms = 60000\ncommit_ms = 600000\n",
        )
        .unwrap();
        let limits = AdapterLimits::from_config(&config.global, &config.mounts["work"]);
        assert_eq!(limits.max_concurrent_requests(), 7);
        assert_eq!(limits.dispatcher_threads(), 3);
        assert_eq!(
            limits.deadlines().for_class(crate::limits::Class::Metadata),
            Duration::from_secs(5)
        );
        assert_eq!(
            limits.deadlines().for_class(crate::limits::Class::Commit),
            Duration::from_secs(600)
        );
    }

    #[test]
    fn the_defaults_match_what_the_config_layer_would_write() {
        let config = s3drive_config::Config::from_toml_str(
            "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
             namespace = \"native\"\n",
        )
        .unwrap();
        let limits = AdapterLimits::defaults_for(&config.mounts["work"]);
        assert_eq!(
            limits.max_concurrent_requests(),
            DEFAULT_MAX_CONCURRENT_REQUESTS
        );
        assert_eq!(limits.dispatcher_threads(), 8);
        assert_eq!(limits.deadlines(), Deadlines::default());
    }
}
