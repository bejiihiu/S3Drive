//! The state every callback of one mounted volume shares, plus the FILETIME
//! conversion both directions.
//!
//! there is one [`AdapterState`] per mount. it owns the validated mount
//! configuration, the values derived from it once (volume settings, the label,
//! the serial number) and the engine. callbacks never recompute what the
//! configuration already decided, and they never ask the bucket how big it is.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use s3drive_config::MountConfig;
use s3drive_fs::FileEngine;

use crate::volume::VolumeSettings;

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
    config: MountConfig,
    volume: VolumeSettings,
    engine: Arc<FileEngine>,
    /// The hop to the adapter's runtime. built on first use, because the state
    /// is handed out before the host exists and callbacks are the first thing
    /// that need somewhere to run.
    #[cfg(feature = "winfsp-host")]
    bridge: std::sync::OnceLock<Option<Arc<crate::bridge::Bridge>>>,
}

impl AdapterState {
    /// Build the shared state from a validated mount configuration.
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
        let mount_name = mount_name.into();
        let volume = VolumeSettings::from_mount(&config, &mount_name, root_created);
        Self {
            mount_name,
            config,
            volume,
            engine,
            #[cfg(feature = "winfsp-host")]
            bridge: std::sync::OnceLock::new(),
        }
    }

    /// Name of the mount in the configuration, `[mounts.<name>]`.
    #[must_use]
    pub fn mount_name(&self) -> &str {
        &self.mount_name
    }

    /// The mount configuration this state was built from.
    #[must_use]
    pub fn config(&self) -> &MountConfig {
        &self.config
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
            .get_or_init(|| {
                match crate::bridge::Bridge::start(crate::admission::BridgeConfig::default()) {
                    Ok(bridge) => Some(Arc::new(bridge)),
                    Err(error) => {
                        tracing::error!(
                            mount = %self.mount_name,
                            %error,
                            "adapter runtime failed to start; every io callback will refuse"
                        );
                        None
                    }
                }
            })
            .clone()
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
}
