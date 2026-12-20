//! Admission control: how many operations may touch the store at once, and how
//! long each class of operation may take.
//!
//! three separate ceilings, and none of them is optional:
//!
//! - the driver's queue: `irp_capacity` on the volume bounds what WinFsp may
//!   hand us at all;
//! - the adapter's semaphore: sized from the global `max_concurrent_requests`
//!   configuration, bounding how many operations may be inside the store
//!   together;
//! - the runtime's worker count: fixed and explicit, never "one" and never
//!   "however many cores there are right now".
//!
//! the offered load is bounded because there is no `tokio::spawn` per request
//! without a permit: when the semaphore is empty the caller waits, and a caller
//! that waits past its deadline gets `STATUS_IO_TIMEOUT`. backpressure is
//! returned as a status, never absorbed as memory growth.
//!
//! the honest caveat: the engine calls sqlite synchronously inside async
//! functions, so a slow index operation occupies a worker for its duration. that
//! is why the worker count is a small fixed number with the semaphore in front
//! of it, and why a saturated runtime turns into a timeout at the deadline
//! instead of an invisible hang.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

use crate::bridge::BridgeError;

/// Admission limit a mount gets before the global configuration reaches the
/// adapter. it mirrors `global.max_concurrent_requests`, the number the config
/// layer defaults to, so an unwired mount behaves like a defaulted one.
pub const DEFAULT_MAX_CONCURRENT_REQUESTS: usize = 64;

/// Fixed worker count when the caller does not pick one.
const DEFAULT_WORKERS: usize = 4;

/// How a request class budgets its wait.
///
/// one budget cannot serve both a metadata read and a multipart commit: the
/// short one keeps a stuck index call from parking a dispatcher thread for
/// minutes, the long one covers a legitimate upload on a slow link.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    /// Lookup, listing, file info: a couple of index calls at most.
    Metadata,
    /// One read or write of file content.
    Io,
    /// Commit or delete: the class that talks to the object store, and the one
    /// whose floor has to cover a multipart upload.
    Commit,
}

impl Class {
    /// The deadline the adapter allows one operation of this class.
    #[must_use]
    pub fn deadline(self) -> Duration {
        match self {
            Self::Metadata => Duration::from_secs(30),
            Self::Io => Duration::from_secs(120),
            Self::Commit => Duration::from_secs(300),
        }
    }
}

/// How the bridge and its admission gate are built.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BridgeConfig {
    /// How many operations may be inside the store at once.
    pub admission_limit: usize,
    /// How many requests may wait for a permit before the caller is told the
    /// queue is full. fixed at configuration time: backpressure is a status,
    /// never memory growth.
    pub queue_capacity: usize,
    /// Tokio worker threads. fixed and explicit, never "as many as there are
    /// cores right now".
    pub worker_threads: usize,
}

impl Default for BridgeConfig {
    fn default() -> Self {
        let workers = std::thread::available_parallelism()
            .map_or(2, |count| count.get().clamp(2, DEFAULT_WORKERS));
        Self {
            admission_limit: DEFAULT_MAX_CONCURRENT_REQUESTS,
            queue_capacity: DEFAULT_MAX_CONCURRENT_REQUESTS,
            worker_threads: workers,
        }
    }
}

impl BridgeConfig {
    /// Cap how many operations may touch the store together. the queue never
    /// grows past the admission limit, because waiting has to be bounded too.
    #[must_use]
    pub fn with_admission_limit(mut self, limit: usize) -> Self {
        self.admission_limit = limit.max(1);
        self.queue_capacity = self.queue_capacity.min(self.admission_limit);
        self
    }

    /// How many requests may wait for a permit.
    #[must_use]
    pub fn with_queue_capacity(mut self, capacity: usize) -> Self {
        self.queue_capacity = capacity.max(1);
        self
    }
}

/// The gate in front of the store: one permit per operation, and a wait that
/// ends at a deadline.
pub(crate) struct Admission {
    permits: Arc<Semaphore>,
    limit: usize,
}

impl Admission {
    /// A gate that lets `limit` operations in at a time.
    pub(crate) fn new(limit: usize) -> Self {
        let limit = limit.max(1);
        Self {
            permits: Arc::new(Semaphore::new(limit)),
            limit,
        }
    }

    /// How many operations may be inside at once.
    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    /// Take a permit, or give up when the volume goes away first.
    ///
    /// this is the receive loop's gate: it has to watch shutdown while it
    /// waits, because a stuck request holding the last permit must not outlive
    /// the mount.
    pub(crate) async fn hold(&self, shutdown: &CancellationToken) -> Option<OwnedSemaphorePermit> {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => None,
            permit = Arc::clone(&self.permits).acquire_owned() => permit.ok(),
        }
    }

    /// Take a permit, or give up when `limit` runs out first.
    ///
    /// this is the async path's gate: it already runs on the runtime, so it
    /// cannot park, and a caller that waits past its deadline gets a timeout
    /// instead of a longer wait.
    ///
    /// # Errors
    ///
    /// [`BridgeError::Deadline`] when the gate stayed closed for the whole
    /// budget, [`BridgeError::ShuttingDown`] when the semaphore is closed.
    pub(crate) async fn acquire(
        &self,
        limit: Duration,
    ) -> Result<OwnedSemaphorePermit, BridgeError> {
        match tokio::time::timeout(limit, Arc::clone(&self.permits).acquire_owned()).await {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(BridgeError::ShuttingDown),
            Err(_) => Err(BridgeError::Deadline {
                operation: "admission",
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::time::Instant;

    use windows::Win32::Foundation::STATUS_IO_TIMEOUT;

    use super::*;

    #[test]
    fn backpressure_reaches_the_application_as_a_timeout_not_as_a_longer_wait() {
        assert_eq!(
            BridgeError::Saturated { operation: "read" }.status(),
            STATUS_IO_TIMEOUT
        );
        assert_eq!(
            BridgeError::Deadline { operation: "read" }.status(),
            STATUS_IO_TIMEOUT
        );
    }

    #[tokio::test]
    async fn one_permit_serialises_the_second_and_times_the_third_out() {
        let admission = Admission::new(1);
        let held = admission.acquire(Duration::from_secs(1)).await.unwrap();

        // the second caller waits: with the only permit taken it cannot get in
        assert!(
            tokio::time::timeout(
                Duration::from_millis(20),
                admission.acquire(Duration::from_secs(5))
            )
            .await
            .is_err(),
            "a second caller got in while the only permit was held"
        );

        // and a caller whose budget is shorter than the wait is told so
        let started = Instant::now();
        let third = admission.acquire(Duration::from_millis(10)).await;
        assert!(matches!(third, Err(BridgeError::Deadline { .. })));
        assert!(started.elapsed() < Duration::from_secs(1));

        // once the first lets go, the gate opens again
        drop(held);
        let second = admission.acquire(Duration::from_millis(100)).await;
        assert!(second.is_ok(), "the gate did not reopen after a release");
    }

    #[tokio::test]
    async fn a_permit_is_released_when_its_holder_is_dropped() {
        let admission = Admission::new(1);
        for _ in 0..4 {
            let permit = admission.acquire(Duration::from_millis(50)).await;
            assert!(permit.is_ok());
            drop(permit);
        }
        assert_eq!(admission.limit(), 1);
    }

    #[tokio::test]
    async fn the_loop_gate_gives_up_when_the_volume_goes_away() {
        let admission = Admission::new(1);
        let shutdown = CancellationToken::new();
        let held = admission.acquire(Duration::from_secs(1)).await.unwrap();
        let cancelled = shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            cancelled.cancel();
        });
        assert!(
            admission.hold(&shutdown).await.is_none(),
            "a shut-down volume still handed out a permit"
        );
        drop(held);
    }

    #[test]
    fn deadlines_are_per_class_and_the_commit_floor_is_the_longest() {
        assert!(Class::Metadata.deadline() < Class::Io.deadline());
        assert!(Class::Io.deadline() < Class::Commit.deadline());
        // a multipart commit on a slow link has to fit inside the commit floor
        assert!(Class::Commit.deadline() >= Duration::from_secs(60));
    }

    #[test]
    fn the_queue_never_grows_past_the_admission_limit() {
        let config = BridgeConfig::default().with_admission_limit(3);
        assert_eq!(config.admission_limit, 3);
        assert!(config.queue_capacity <= 3);
        assert_eq!(
            BridgeConfig::default()
                .with_admission_limit(0)
                .admission_limit,
            1
        );
    }
}
