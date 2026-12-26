//! The byte throttle: bounded concurrency plus a token bucket on bytes per second.
//!
//! The bucket is [`governor`]'s GCRA, driven by a clock that reads
//! [`tokio::time::Instant`] instead of the wall clock. That one choice is what
//! makes the throttle testable without waiting in real time
//! (`#[tokio::test(start_paused = true)]` moves the clock the bucket sees) and,
//! more importantly, it means the throttle **never sleeps on its own timer**: when
//! an operation has to wait, [`Throttle::acquire`] computes the wait from the
//! bucket and sleeps on the tokio timer, cancellation-aware. There is no background
//! task, no ticker, and nothing runs while no operation waits.
//!
//! Call [`Throttle::acquire`] once per unit of I/O (a read window), not once per
//! object: a request bigger than the burst can never be admitted and is refused as
//! unfillable.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use governor::clock::{Clock, Reference};
use governor::middleware::NoOpMiddleware;
use governor::nanos::Nanos;
use governor::state::InMemoryState;
use governor::state::direct::NotKeyed;
use governor::{Quota, RateLimiter};
use thiserror::Error;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

/// The default concurrency: two moves in flight, each holding a read buffer.
pub const DEFAULT_MAX_CONCURRENT: u32 = 2;
/// The default rate: 64 MiB/s of egress.
pub const DEFAULT_BYTES_PER_SECOND: u64 = 64 * 1024 * 1024;

/// The knobs a throttle is built from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThrottleConfig {
    /// How many operations may be in flight at once.
    pub max_concurrent: u32,
    /// The sustained byte rate, in bytes per second.
    pub bytes_per_second: u64,
    /// How many bytes may be taken in one go before the bucket has to refill. A
    /// single [`Throttle::acquire`] may not exceed it.
    pub burst_bytes: u64,
    /// The operation budget for the whole run, if any. `None` means unlimited.
    pub max_ops: Option<u64>,
}

impl ThrottleConfig {
    /// A throttle at the given concurrency and rate, with a one-second burst and no
    /// op budget.
    pub fn new(max_concurrent: u32, bytes_per_second: u64) -> Self {
        Self {
            max_concurrent,
            bytes_per_second,
            burst_bytes: bytes_per_second,
            max_ops: None,
        }
    }

    /// Set the burst size.
    #[must_use]
    pub fn with_burst(mut self, burst_bytes: u64) -> Self {
        self.burst_bytes = burst_bytes;
        self
    }

    /// Set the operation budget.
    #[must_use]
    pub fn with_max_ops(mut self, max_ops: u64) -> Self {
        self.max_ops = Some(max_ops);
        self
    }
}

impl Default for ThrottleConfig {
    fn default() -> Self {
        Self {
            max_concurrent: DEFAULT_MAX_CONCURRENT,
            bytes_per_second: DEFAULT_BYTES_PER_SECOND,
            burst_bytes: DEFAULT_BYTES_PER_SECOND,
            max_ops: None,
        }
    }
}

/// Why a throttle could not be built from its config.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ThrottleConfigError {
    /// Concurrency must be at least one.
    #[error("max_concurrent must be at least 1")]
    ZeroConcurrency,
    /// The rate does not fit the token bucket's 32-bit cell count.
    #[error("bytes_per_second must be between 1 and {max}, got {got}")]
    RateOutOfRange {
        /// the largest representable rate.
        got: u64,
        /// the ceiling.
        max: u64,
    },
    /// The burst does not fit the token bucket's 32-bit cell count.
    #[error("burst_bytes must be between 1 and {max}, got {got}")]
    BurstOutOfRange {
        /// the burst asked for.
        got: u64,
        /// the ceiling.
        max: u64,
    },
}

/// What went wrong while acquiring.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ThrottleError {
    /// The caller cancelled before a permit was granted.
    #[error("the operation was cancelled while waiting for its turn")]
    Cancelled,
    /// Every operation the run is allowed has already been taken.
    #[error("the run reached its operation budget")]
    BudgetExhausted,
    /// A single request is larger than the burst, so it could never be admitted.
    #[error("{bytes} bytes exceed the throttle's burst of {burst}; acquire per I/O chunk")]
    Unfillable {
        /// the request size.
        bytes: u64,
        /// the configured burst.
        burst: u64,
    },
    /// The semaphore was closed (it is never closed by this type).
    #[error("the throttle is closed")]
    Closed,
}

/// A granted slot: holding it means one operation is in flight. Dropping it frees
/// the concurrency slot.
#[derive(Debug)]
pub struct Permit {
    _permit: OwnedSemaphorePermit,
}

/// A byte-per-second throttle with a concurrency bound and an optional op budget.
pub struct Throttle {
    permits: Arc<Semaphore>,
    limiter: Arc<Limiter>,
    burst: u64,
    max_concurrent: u32,
    ops: Option<OpsBudget>,
}

impl std::fmt::Debug for Throttle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Throttle")
            .field("max_concurrent", &self.max_concurrent)
            .field("burst_bytes", &self.burst)
            .field("available_permits", &self.permits.available_permits())
            .field("ops", &self.ops)
            .finish_non_exhaustive()
    }
}

impl Throttle {
    /// Build a throttle from its config.
    ///
    /// # Errors
    ///
    /// [`ThrottleConfigError`] when concurrency is zero or the rate or burst does
    /// not fit the token bucket's 32-bit cells.
    pub fn new(config: ThrottleConfig) -> Result<Self, ThrottleConfigError> {
        if config.max_concurrent == 0 {
            return Err(ThrottleConfigError::ZeroConcurrency);
        }
        let ceiling = u64::from(u32::MAX);
        let rate = NonZeroU32::new(u32::try_from(config.bytes_per_second).unwrap_or(0)).ok_or(
            ThrottleConfigError::RateOutOfRange {
                got: config.bytes_per_second,
                max: ceiling,
            },
        )?;
        let burst = NonZeroU32::new(u32::try_from(config.burst_bytes).unwrap_or(0)).ok_or(
            ThrottleConfigError::BurstOutOfRange {
                got: config.burst_bytes,
                max: ceiling,
            },
        )?;
        let quota = Quota::per_second(rate).allow_burst(burst);
        Ok(Self {
            permits: Arc::new(Semaphore::new(config.max_concurrent as usize)),
            limiter: Arc::new(RateLimiter::direct_with_clock(quota, TokioClock)),
            burst: config.burst_bytes,
            max_concurrent: config.max_concurrent,
            ops: config.max_ops.map(OpsBudget::new),
        })
    }

    /// Take one concurrency slot and `bytes` of the byte budget, returning a permit
    /// that releases the slot when dropped.
    ///
    /// The wait (if any) is a single sleep on the tokio timer, cancelled the moment
    /// `cancel` fires. A request larger than the burst is refused, never queued
    /// forever.
    ///
    /// # Errors
    ///
    /// [`ThrottleError::Cancelled`], [`ThrottleError::Unfillable`], or
    /// [`ThrottleError::Closed`].
    pub async fn acquire(
        &self,
        bytes: u64,
        cancel: &CancellationToken,
    ) -> Result<Permit, ThrottleError> {
        if cancel.is_cancelled() {
            return Err(ThrottleError::Cancelled);
        }
        if bytes > self.burst {
            return Err(ThrottleError::Unfillable {
                bytes,
                burst: self.burst,
            });
        }

        let permit = self.take_slot(cancel).await?;
        self.wait_bytes(bytes, cancel).await?;
        Ok(Permit { _permit: permit })
    }

    /// Take one concurrency slot and charge `bytes` in burst-sized steps, so an
    /// operation bigger than the burst (a whole piece, a read-back) can still be
    /// admitted. The slot is held across the whole charge; dropping the permit
    /// frees it.
    ///
    /// # Errors
    ///
    /// as [`Throttle::acquire`].
    pub async fn acquire_bytes(
        &self,
        bytes: u64,
        cancel: &CancellationToken,
    ) -> Result<Permit, ThrottleError> {
        if cancel.is_cancelled() {
            return Err(ThrottleError::Cancelled);
        }
        let permit = self.take_slot(cancel).await?;
        let mut left = bytes;
        while left > 0 {
            let step = left.min(self.burst);
            self.wait_bytes(step, cancel).await?;
            left -= step;
        }
        Ok(Permit { _permit: permit })
    }

    async fn take_slot(
        &self,
        cancel: &CancellationToken,
    ) -> Result<OwnedSemaphorePermit, ThrottleError> {
        let semaphore = Arc::clone(&self.permits);
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(ThrottleError::Cancelled),
            acquired = semaphore.acquire_owned() => acquired.map_err(|_| ThrottleError::Closed),
        }
    }

    async fn wait_bytes(
        &self,
        bytes: u64,
        cancel: &CancellationToken,
    ) -> Result<(), ThrottleError> {
        if bytes == 0 {
            return Ok(());
        }
        let cells = NonZeroU32::new(u32::try_from(bytes).unwrap_or(u32::MAX)).ok_or(
            ThrottleError::Unfillable {
                bytes,
                burst: self.burst,
            },
        )?;
        loop {
            match self.limiter.check_n(cells) {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(not_until)) => {
                    let wait = not_until.wait_time_from(TokioClock.now());
                    tokio::select! {
                        biased;
                        () = cancel.cancelled() => return Err(ThrottleError::Cancelled),
                        () = tokio::time::sleep(wait) => {}
                    }
                }
                Err(_) => {
                    return Err(ThrottleError::Unfillable {
                        bytes,
                        burst: self.burst,
                    });
                }
            }
        }
    }

    /// Take one operation from the run's op budget, if there is one.
    ///
    /// # Errors
    ///
    /// [`ThrottleError::BudgetExhausted`] when the budget is spent.
    pub fn take_op(&self) -> Result<(), ThrottleError> {
        match &self.ops {
            Some(ops) => ops.take(),
            None => Ok(()),
        }
    }

    /// How many concurrency slots are free right now.
    pub fn available_permits(&self) -> usize {
        self.permits.available_permits()
    }

    /// How many operations the run may still take, if there is an op budget.
    pub fn remaining_ops(&self) -> Option<u64> {
        self.ops.as_ref().map(OpsBudget::remaining)
    }

    /// The configured concurrency, for a caller that wants to size its own buffers.
    pub fn max_concurrent(&self) -> u32 {
        self.max_concurrent
    }

    /// The configured burst, for a caller that wants to know the largest chunk it
    /// may ask for.
    pub fn burst_bytes(&self) -> u64 {
        self.burst
    }
}

/// A run-wide operation budget shared across concurrent moves.
#[derive(Debug)]
struct OpsBudget {
    limit: u64,
    used: AtomicU64,
}

impl OpsBudget {
    fn new(limit: u64) -> Self {
        Self {
            limit,
            used: AtomicU64::new(0),
        }
    }

    fn take(&self) -> Result<(), ThrottleError> {
        let mut current = self.used.load(Ordering::Relaxed);
        loop {
            if current >= self.limit {
                return Err(ThrottleError::BudgetExhausted);
            }
            match self.used.compare_exchange_weak(
                current,
                current + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(seen) => current = seen,
            }
        }
    }

    fn remaining(&self) -> u64 {
        self.limit.saturating_sub(self.used.load(Ordering::Relaxed))
    }
}

/// governor's bucket, on tokio's clock so a paused runtime moves it.
type Limiter = RateLimiter<NotKeyed, InMemoryState, TokioClock, NoOpMiddleware<TokioInstant>>;

/// A `tokio::time::Instant` newtype that governor's GCRA can measure against.
///
/// It has to be a newtype: `Reference` is governor's trait and
/// `tokio::time::Instant` is somebody else's type, so the impl cannot be written
/// directly.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct TokioInstant(tokio::time::Instant);

impl std::ops::Add<Nanos> for TokioInstant {
    type Output = Self;

    fn add(self, other: Nanos) -> Self {
        Self(self.0 + Duration::from_nanos(other.as_u64()))
    }
}

impl Reference for TokioInstant {
    fn duration_since(&self, earlier: Self) -> Nanos {
        Nanos::from(self.0.saturating_duration_since(earlier.0))
    }

    fn saturating_sub(&self, duration: Nanos) -> Self {
        let step = Duration::from_nanos(duration.as_u64());
        match self.0.checked_sub(step) {
            Some(instant) => Self(instant),
            None => *self,
        }
    }
}

/// The clock the bucket reads: tokio's, so `start_paused` works and the wait is on
/// the same timeline the sleep is.
#[derive(Clone, Copy, Debug, Default)]
struct TokioClock;

impl Clock for TokioClock {
    type Instant = TokioInstant;

    fn now(&self) -> Self::Instant {
        TokioInstant(tokio::time::Instant::now())
    }
}
