//! The state every callback of one mounted volume shares, plus the FILETIME
//! conversion both directions.
//!
//! there is one [`AdapterState`] per mount. it owns the validated mount
//! configuration, the values derived from it once (volume settings, the label,
//! the serial number) and the engine. callbacks never recompute what the
//! configuration already decided, and they never ask the bucket how big it is.

use std::future::Future;
use std::sync::Arc;
use std::sync::mpsc::RecvTimeoutError;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use s3drive_config::MountConfig;
use s3drive_fs::FileEngine;
use tokio::runtime::Handle;

use crate::ntstatus::AdapterError;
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

/// How long a callback may wait for a metadata operation.
///
/// open, create, listing, times, rename: every one of those is a local index
/// read or one index transaction. a call that outlives this is not slow, it is
/// stuck, and a Windows application is better served by a status than by a
/// dispatcher thread that never comes back.
pub const METADATA_DEADLINE: Duration = Duration::from_secs(30);

/// How long a callback may wait for an operation that reaches the object store
/// (finishing a delete, committing on the way out).
///
/// deliberately below the driver's own IRP timeout: the application gets a
/// status it can report, and the work finishes into a dropped reply.
pub const STORE_DEADLINE: Duration = Duration::from_secs(120);

/// Hand `work` to `runtime` and park the calling thread until it answers.
///
/// the synchronous callbacks run on WinFsp dispatcher threads. parking one of
/// those on a channel is the contract; *running* the work on it is not — the
/// crate warns that a task polled on the dispatching thread may deadlock, and
/// `block_on` refuses to work at all when it finds a runtime context. so the
/// work is spawned and the caller waits with a deadline. on expiry the caller
/// returns and the task finishes into a dropped reply, which is safe because a
/// synchronous callback owns no kernel buffer beyond the call.
///
/// the queue, the semaphore and the reply bookkeeping belong to the bridge;
/// this is the one-way wait underneath them.
///
/// # Errors
///
/// [`AdapterError::ShuttingDown`] when no runtime is installed or the one we
/// have is already shut down, [`AdapterError::Deadline`] when the deadline
/// expires first.
pub fn dispatch_and_wait<T, F>(
    runtime: Option<&Handle>,
    operation: &'static str,
    deadline: Duration,
    work: F,
) -> Result<T, AdapterError>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let Some(runtime) = runtime else {
        return Err(AdapterError::ShuttingDown);
    };
    let (reply, wait) = std::sync::mpsc::sync_channel(1);
    // `Handle::spawn` panics when the runtime has been shut down, and a panic
    // in a callback surfaces as `STATUS_NONCONTINUABLE_EXCEPTION`. a dropped
    // runtime is a status, not an exception.
    let spawned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.spawn(async move {
            let outcome = work.await;
            // the caller may be gone already; the work still ran to the end
            let _ = reply.send(outcome);
        });
    }));
    if spawned.is_err() {
        return Err(AdapterError::ShuttingDown);
    }
    match wait.recv_timeout(deadline) {
        Ok(value) => Ok(value),
        Err(RecvTimeoutError::Timeout) => Err(AdapterError::Deadline { operation }),
        // the task was dropped before it replied: the runtime is gone
        Err(RecvTimeoutError::Disconnected) => Err(AdapterError::ShuttingDown),
    }
}

/// Everything one mount shares with its callbacks.
pub struct AdapterState {
    mount_name: String,
    config: MountConfig,
    volume: VolumeSettings,
    engine: Arc<FileEngine>,
    /// Where this mount's async work runs. `None` until the host installs one:
    /// a context built for a test has no runtime, and callbacks then refuse
    /// rather than pretend the work happened.
    runtime: Option<Handle>,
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
            runtime: None,
        }
    }

    /// Point this state at the runtime its async work runs on.
    ///
    /// the mount does this once, before the host starts, so every callback from
    /// then on can hop through [`AdapterState::wait_for_engine`].
    #[must_use]
    pub fn with_runtime(mut self, runtime: Handle) -> Self {
        self.runtime = Some(runtime);
        self
    }

    /// Hand one engine call to the runtime and wait for its answer.
    ///
    /// # Errors
    ///
    /// as [`dispatch_and_wait`].
    pub fn wait_for_engine<T, F>(
        &self,
        operation: &'static str,
        deadline: Duration,
        work: F,
    ) -> Result<T, AdapterError>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        dispatch_and_wait(self.runtime.as_ref(), operation, deadline, work)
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

    /// The runtime this mount's async work runs on, once the host set one.
    #[must_use]
    pub fn runtime(&self) -> Option<&Handle> {
        self.runtime.as_ref()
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn work_runs_on_the_runtime_and_the_answer_comes_back() {
        let value = dispatch_and_wait(
            Some(&Handle::current()),
            "getattr",
            METADATA_DEADLINE,
            async {
                // a real hop: this future is polled by a worker, not by the caller
                tokio::task::yield_now().await;
                7_u8
            },
        )
        .expect("a trivial future answers");
        assert_eq!(value, 7);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_late_answer_is_a_deadline_and_the_work_still_finishes() {
        let finished = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = std::sync::Arc::clone(&finished);
        let error = dispatch_and_wait(
            Some(&Handle::current()),
            "list",
            Duration::from_millis(10),
            async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
            },
        )
        .expect_err("10 ms is not enough for a 300 ms sleep");
        assert!(matches!(
            error,
            AdapterError::Deadline { operation: "list" }
        ));
        // the caller gave up; the task was not cancelled and still ran out
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(finished.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn without_a_runtime_the_call_is_refused_not_panicked() {
        let error = dispatch_and_wait::<u8, _>(None, "open", METADATA_DEADLINE, async { 1 })
            .expect_err("no runtime, no answer");
        assert!(matches!(error, AdapterError::ShuttingDown));
    }

    #[test]
    fn a_dead_runtime_is_a_shutdown_status() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("test runtime");
        let handle = runtime.handle().clone();
        runtime.shutdown_background();
        let error = dispatch_and_wait(Some(&handle), "getattr", METADATA_DEADLINE, async { 1_u8 })
            .expect_err("the runtime is gone");
        assert!(matches!(error, AdapterError::ShuttingDown));
    }
}
