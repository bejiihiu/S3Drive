//! A logical clock for the member fleet.
//!
//! Nothing in a fleet test may read the wall clock: a test that asks "did the
//! member's `last_modified` skew by two hours" has to be able to say what
//! "now" is. This clock starts at a fixed instant and only ever moves forward
//! when a call charges its latency to it, so the same sequence of calls on the
//! same seed produces the same timestamps on every machine and every run.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// First millisecond the fleet ever sees. Deliberately not "now": a value far
/// enough in the past that a skewed member still lands in a sane calendar.
pub const EPOCH_MS: u64 = 1_700_000_000_000;

/// A monotonic millisecond counter with no relation to the host clock.
#[derive(Debug)]
pub struct LogicalClock {
    millis: AtomicU64,
}

impl LogicalClock {
    /// A clock that starts at `millis`.
    #[must_use]
    pub fn starting_at(millis: u64) -> Self {
        Self {
            millis: AtomicU64::new(millis),
        }
    }

    /// A clock shared by every member of one fleet.
    #[must_use]
    pub fn shared() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// The current instant, in milliseconds since the unix epoch.
    #[must_use]
    pub fn now_ms(&self) -> u64 {
        self.millis.load(Ordering::SeqCst)
    }

    /// Move the clock forward by `millis` and return the new instant. This is
    /// what a call's latency knob charges: the cost is recorded, not slept.
    pub fn advance(&self, millis: u64) -> u64 {
        self.millis.fetch_add(millis, Ordering::SeqCst) + millis
    }
}

impl Default for LogicalClock {
    fn default() -> Self {
        Self::starting_at(EPOCH_MS)
    }
}
