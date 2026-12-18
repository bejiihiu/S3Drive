//! The one centralized retry policy: exponential backoff, equal jitter,
//! a hard cap, cancellation-aware sleeping.
//!
//! Retries must not multiply across layers (adapter policy times SDK policy
//! times transfer-manager policy), so callers route every retry through
//! [`retry`] with a single attempt budget and configure the layers below
//! them to not retry on their own. Sleeps use the tokio timer driver; there
//! is no polling and no busy loop anywhere in here.

use std::future::Future;
use std::time::Duration;

use rand::RngExt as _;
use thiserror::Error;
use tokio_util::sync::CancellationToken;

/// Why a [`RetryPolicy`] was rejected.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum RetryPolicyError {
    #[error("max_attempts must be at least 1, got {0}")]
    ZeroAttempts(u32),
    #[error("backoff multiplier must be at least 1, got {0}")]
    ZeroMultiplier(u32),
    #[error(
        "max_backoff ({max_backoff:?}) must not be below initial_backoff ({initial_backoff:?})"
    )]
    CapBelowInitial {
        initial_backoff: Duration,
        max_backoff: Duration,
    },
}

/// Exponential backoff policy with a single total attempt budget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Total attempts per logical operation, first try included.
    pub max_attempts: u32,
    /// Delay before the first retry (before jitter).
    pub initial_backoff: Duration,
    /// Hard ceiling for any single delay (before jitter).
    pub max_backoff: Duration,
    /// Growth factor applied per attempt.
    pub multiplier: u32,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(30),
            multiplier: 2,
        }
    }
}

impl RetryPolicy {
    /// Build and validate a policy.
    pub fn new(
        max_attempts: u32,
        initial_backoff: Duration,
        max_backoff: Duration,
        multiplier: u32,
    ) -> Result<Self, RetryPolicyError> {
        let policy = Self {
            max_attempts,
            initial_backoff,
            max_backoff,
            multiplier,
        };
        policy.validate()?;
        Ok(policy)
    }

    pub fn validate(&self) -> Result<(), RetryPolicyError> {
        if self.max_attempts == 0 {
            return Err(RetryPolicyError::ZeroAttempts(self.max_attempts));
        }
        if self.multiplier == 0 {
            return Err(RetryPolicyError::ZeroMultiplier(self.multiplier));
        }
        if self.max_backoff < self.initial_backoff {
            return Err(RetryPolicyError::CapBelowInitial {
                initial_backoff: self.initial_backoff,
                max_backoff: self.max_backoff,
            });
        }
        Ok(())
    }

    /// Exponential delay before `attempt` (1-based), capped at `max_backoff`,
    /// before jitter. Attempt 1 yields `initial_backoff`.
    pub fn backoff_for_attempt(&self, attempt: u32) -> Duration {
        let mut delay = self.initial_backoff;
        for _ in 1..attempt.max(1) {
            delay = delay
                .checked_mul(self.multiplier.max(1))
                .unwrap_or(Duration::MAX);
            if delay >= self.max_backoff {
                return self.max_backoff;
            }
        }
        delay.min(self.max_backoff)
    }

    /// Delay for `attempt` with equal jitter: half of the capped exponential
    /// delay is fixed, the other half scales with `fraction` in `[0, 1)`.
    /// That keeps every delay at or above half the exponential value instead
    /// of collapsing towards zero like full jitter can.
    pub fn backoff_with_jitter(&self, attempt: u32, fraction: f64) -> Duration {
        let capped = self.backoff_for_attempt(attempt);
        let fraction = fraction.clamp(0.0, 1.0);
        let fixed = capped / 2;
        // capped - fixed is the jitter range; scale it by the fraction.
        // mul_f64 panics on overflow, so absurd policies (max_backoff near
        // Duration::MAX) short-circuit to the capped value instead.
        let jitter_range = capped - fixed;
        if jitter_range > Duration::MAX / 2 {
            capped
        } else {
            fixed + jitter_range.mul_f64(fraction)
        }
    }

    /// Production delay for `attempt`, with real randomness for the jitter part.
    pub fn next_backoff(&self, attempt: u32) -> Duration {
        let fraction = rand::rng().random_range(0.0..1.0);
        self.backoff_with_jitter(attempt, fraction)
    }
}

/// Failure of [`retry`]: either cancelled, or the operation with its last error.
#[derive(Debug)]
pub enum RetryError<E> {
    Cancelled,
    /// Budget exhausted or a non-retryable error: carries the last error seen.
    Failed(E),
}

impl<E> RetryError<E> {
    pub fn into_inner(self) -> Option<E> {
        match self {
            Self::Cancelled => None,
            Self::Failed(error) => Some(error),
        }
    }
}

/// Run `operation` until it succeeds, fails non-retryably, the attempt budget
/// runs out, or `token` is cancelled while sleeping between attempts.
///
/// `is_retryable` decides per error: permanent failures (auth, precondition,
/// not-found, bad digest) must return `false` so they are never retried.
pub async fn retry<T, E, F, Fut>(
    policy: &RetryPolicy,
    token: &CancellationToken,
    mut is_retryable: impl FnMut(&E) -> bool,
    mut operation: F,
) -> Result<T, RetryError<E>>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let max_attempts = policy.max_attempts.max(1);
    let mut attempt: u32 = 1;
    loop {
        if token.is_cancelled() {
            return Err(RetryError::Cancelled);
        }
        match operation().await {
            Ok(value) => return Ok(value),
            Err(error) => {
                if attempt >= max_attempts || !is_retryable(&error) {
                    return Err(RetryError::Failed(error));
                }
                let delay = policy.next_backoff(attempt);
                tokio::select! {
                    () = token.cancelled() => return Err(RetryError::Cancelled),
                    () = tokio::time::sleep(delay) => {}
                }
                attempt += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[tokio::test]
    async fn succeeds_after_transient_failures() {
        let calls = Arc::new(AtomicUsize::new(0));
        let policy = RetryPolicy::default();
        let token = CancellationToken::new();
        let result = retry(
            &policy,
            &token,
            |_| true,
            || {
                let calls = Arc::clone(&calls);
                async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    if n < 3 {
                        Err(format!("transient {n}"))
                    } else {
                        Ok(n)
                    }
                }
            },
        )
        .await;
        assert_eq!(result.unwrap(), 3);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn permanent_error_is_not_retried() {
        let calls = Arc::new(AtomicUsize::new(0));
        let policy = RetryPolicy::default();
        let token = CancellationToken::new();
        let result: Result<(), RetryError<String>> = retry(
            &policy,
            &token,
            |_| false,
            || {
                let calls = Arc::clone(&calls);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err("permanent".to_owned())
                }
            },
        )
        .await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(matches!(result, Err(RetryError::Failed(e)) if e == "permanent"));
    }

    #[tokio::test]
    async fn budget_is_respected() {
        let calls = Arc::new(AtomicUsize::new(0));
        let policy = RetryPolicy {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(2),
            multiplier: 2,
        };
        let token = CancellationToken::new();
        let result: Result<(), RetryError<String>> = retry(
            &policy,
            &token,
            |_| true,
            || {
                let calls = Arc::clone(&calls);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err("always".to_owned())
                }
            },
        )
        .await;
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(matches!(result, Err(RetryError::Failed(e)) if e == "always"));
    }

    #[tokio::test]
    async fn cancelled_token_never_starts() {
        let calls = Arc::new(AtomicUsize::new(0));
        let policy = RetryPolicy::default();
        let token = CancellationToken::new();
        token.cancel();
        let result: Result<(), RetryError<String>> = retry(
            &policy,
            &token,
            |_| true,
            || {
                let calls = Arc::clone(&calls);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            },
        )
        .await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(matches!(result, Err(RetryError::Cancelled)));
    }

    #[test]
    fn backoff_grows_and_caps() {
        let policy = RetryPolicy::default();
        assert_eq!(policy.backoff_for_attempt(1), Duration::from_millis(250));
        assert_eq!(policy.backoff_for_attempt(2), Duration::from_millis(500));
        assert_eq!(policy.backoff_for_attempt(3), Duration::from_secs(1));
        assert_eq!(policy.backoff_for_attempt(100), Duration::from_secs(30));
        assert_eq!(policy.backoff_for_attempt(0), Duration::from_millis(250));
    }

    #[test]
    fn jitter_stays_within_equal_jitter_bounds() {
        let policy = RetryPolicy::default();
        // fraction 0 -> fixed half; fraction 1 -> full capped value.
        assert_eq!(
            policy.backoff_with_jitter(2, 0.0),
            Duration::from_millis(250)
        );
        assert_eq!(
            policy.backoff_with_jitter(2, 1.0),
            Duration::from_millis(500)
        );
        let mid = policy.backoff_with_jitter(2, 0.5);
        assert!(
            mid >= Duration::from_millis(250) && mid <= Duration::from_millis(500),
            "mid jitter {mid:?} out of bounds"
        );
    }

    #[test]
    fn invalid_policies_are_rejected() {
        assert_eq!(
            RetryPolicy::new(0, Duration::from_millis(1), Duration::from_secs(1), 2),
            Err(RetryPolicyError::ZeroAttempts(0))
        );
        assert_eq!(
            RetryPolicy::new(3, Duration::from_secs(2), Duration::from_secs(1), 2),
            Err(RetryPolicyError::CapBelowInitial {
                initial_backoff: Duration::from_secs(2),
                max_backoff: Duration::from_secs(1),
            })
        );
    }
}
