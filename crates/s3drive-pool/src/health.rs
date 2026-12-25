//! Member health: the axis that moves on evidence.
//!
//! Health answers "can we talk to it, and is it taking writes right now". It is
//! separate from the lifecycle axis (`Attached … Detached`), which only moves by
//! an explicit command — see [`crate::MemberLifecycle`]. Conflating the two is
//! how a member that is both draining and offline becomes unrepresentable.
//!
//! The tracker never reads a clock. Every outcome carries the `Instant` its
//! failure happened at, and the caller decides what "now" is.

use std::fmt;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// How a member is doing, as far as anybody has observed.
///
/// `ReadOnly` and `Full` are not health trend: they are facts about what the
/// member will accept (a provider that refuses writes, a member with no room
/// left), and nothing here can infer them from an error rate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MemberHealth {
    /// answering, and the error rate is under the thresholds.
    Healthy,
    /// answering, but slow or failing more than the thresholds allow.
    Degraded,
    /// not answering at all.
    Offline,
    /// readable, refusing every write.
    ReadOnly,
    /// readable, with no room for a new object.
    Full,
}

impl MemberHealth {
    /// May a *new* object land here?
    pub fn accepts_placement(self) -> bool {
        matches!(self, MemberHealth::Healthy | MemberHealth::Degraded)
    }

    /// May a read be served from here? Everything except a silent member;
    /// `Full` and `ReadOnly` still hold bytes, and so does a draining one.
    pub fn serves_reads(self) -> bool {
        !matches!(self, MemberHealth::Offline)
    }

    /// May a conditional write land here? A member that is not answering, is
    /// read-only or is full cannot confirm `If-Match`/`If-None-Match`, so the
    /// condition would be decoration.
    pub fn serves_conditional_writes(self) -> bool {
        matches!(self, MemberHealth::Healthy | MemberHealth::Degraded)
    }

    /// The label used in status output and in the catalog.
    pub fn as_str(self) -> &'static str {
        match self {
            MemberHealth::Healthy => "healthy",
            MemberHealth::Degraded => "degraded",
            MemberHealth::Offline => "offline",
            MemberHealth::ReadOnly => "read_only",
            MemberHealth::Full => "full",
        }
    }
}

impl fmt::Display for MemberHealth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The class of a failed call. The class decides whether it counts as a fault
/// at all: a `404` is an object fact, not a member problem.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    /// connection refused, DNS failure, reset connection.
    Transport,
    /// the call did not answer inside its deadline.
    Timeout,
    /// the provider asked us to slow down (`503 SlowDown`, `429`).
    Throttled,
    /// the provider answered 5xx.
    Server,
    /// credentials or policy refused the call.
    AccessDenied,
    /// the request itself was wrong (4xx that is not a condition failure).
    Client,
    /// the object is not there. Not a member fault: the member answered.
    NotFound,
}

impl ErrorKind {
    /// Whether this outcome says something about the member's health.
    ///
    /// `NotFound` is deliberately excluded: a member that answers "no such
    /// object" is working, and counting it would take a healthy member offline
    /// because somebody asked for a missing key.
    pub fn counts_as_fault(self) -> bool {
        !matches!(self, ErrorKind::NotFound)
    }

    /// The label used in status output.
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorKind::Transport => "transport",
            ErrorKind::Timeout => "timeout",
            ErrorKind::Throttled => "throttled",
            ErrorKind::Server => "server",
            ErrorKind::AccessDenied => "access_denied",
            ErrorKind::Client => "client",
            ErrorKind::NotFound => "not_found",
        }
    }
}

/// One thing that happened to a member, as the caller observed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthOutcome {
    /// A call succeeded and took this long.
    Ok {
        /// round-trip time of the call.
        latency: Duration,
    },
    /// A call failed; `at` is when.
    Err {
        /// what kind of failure it was.
        kind: ErrorKind,
        /// when it happened.
        at: Instant,
    },
}

/// The thresholds that turn an error rate into a state.
///
/// `half_life_samples` is the weight of one sample's past: after that many
/// samples, a sample counts half as much as it did. Defaults are one incident
/// per ten calls to degrade and one in two to go offline, at 20 samples of
/// memory and 2 s of latency.
#[derive(Debug, Clone, PartialEq)]
pub struct HealthConfig {
    /// Sample-based EWMA half-life, in samples. Must be positive.
    pub half_life_samples: f64,
    /// Error rate at or above which a member is `Degraded`.
    pub degraded_error_rate: f64,
    /// Error rate at or above which a member is `Offline`.
    pub offline_error_rate: f64,
    /// EWMA latency at or above which a member is `Degraded`.
    pub degraded_latency: Duration,
    /// Consecutive successes needed to leave a non-healthy state. One success
    /// is not a recovery: an outage that ends badly usually ends with one good
    /// response first.
    pub recovery_successes: u32,
}

impl Default for HealthConfig {
    fn default() -> Self {
        Self {
            half_life_samples: 20.0,
            degraded_error_rate: 0.10,
            offline_error_rate: 0.50,
            degraded_latency: Duration::from_secs(2),
            recovery_successes: 3,
        }
    }
}

/// Why a health configuration was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq)]
pub enum HealthConfigError {
    #[error("half_life_samples is {value}, it must be a positive number of samples")]
    HalfLife { value: f64 },
    #[error("{name} is {value}, it must be between 0 and 1")]
    Rate { name: &'static str, value: f64 },
    #[error("recovery_successes is 0; recovery has to take at least one success")]
    RecoveryWithoutSuccesses,
}

impl HealthConfig {
    /// Check the numbers before a tracker is built from them. A half-life of
    /// zero would make the EWMA weight `NaN`, which is not a threshold anybody
    /// can reason about.
    pub fn validate(&self) -> Result<(), HealthConfigError> {
        if !self.half_life_samples.is_finite() || self.half_life_samples <= 0.0 {
            return Err(HealthConfigError::HalfLife {
                value: self.half_life_samples,
            });
        }
        for (name, value) in [
            ("degraded_error_rate", self.degraded_error_rate),
            ("offline_error_rate", self.offline_error_rate),
        ] {
            if !(0.0..=1.0).contains(&value) {
                return Err(HealthConfigError::Rate { name, value });
            }
        }
        if self.recovery_successes == 0 {
            return Err(HealthConfigError::RecoveryWithoutSuccesses);
        }
        Ok(())
    }
}

/// Turns a stream of outcomes into a [`MemberHealth`].
///
/// Two exponentially weighted averages — error rate and latency — with an
/// explicit sample half-life, plus the consecutive counters that make recovery
/// gradual in both directions. No timer, no clock read, no background task: the
/// caller feeds outcomes and reads a state.
#[derive(Debug, Clone)]
pub struct HealthTracker {
    config: HealthConfig,
    alpha: f64,
    error_rate: f64,
    latency_micros: Option<f64>,
    samples: u64,
    consecutive_successes: u32,
    consecutive_failures: u32,
    state: MemberHealth,
    last_failure_at: Option<Instant>,
}

impl Default for HealthTracker {
    fn default() -> Self {
        Self::from_config(HealthConfig::default())
    }
}

impl HealthTracker {
    /// A tracker with the default thresholds.
    pub fn new() -> Self {
        Self::default()
    }

    /// A tracker with caller-chosen thresholds.
    pub fn with_config(config: HealthConfig) -> Result<Self, HealthConfigError> {
        config.validate()?;
        Ok(Self::from_config(config))
    }

    fn from_config(config: HealthConfig) -> Self {
        let alpha = 1.0 - 0.5f64.powf(1.0 / config.half_life_samples);
        Self {
            config,
            alpha,
            error_rate: 0.0,
            latency_micros: None,
            samples: 0,
            consecutive_successes: 0,
            consecutive_failures: 0,
            state: MemberHealth::Healthy,
            last_failure_at: None,
        }
    }

    /// Feed one observation and recompute the state.
    ///
    /// `NotFound` is recorded as nothing at all: it is evidence about an
    /// object, not about the member.
    pub fn record(&mut self, outcome: HealthOutcome) {
        match outcome {
            HealthOutcome::Ok { latency } => {
                self.samples += 1;
                self.consecutive_successes += 1;
                self.consecutive_failures = 0;
                self.error_rate = ewma(self.error_rate, 0.0, self.alpha);
                let micros = latency.as_secs_f64() * 1_000_000.0;
                let previous = self.latency_micros.unwrap_or(micros);
                self.latency_micros = Some(ewma(previous, micros, self.alpha));
            }
            HealthOutcome::Err { kind, at } => {
                if kind.counts_as_fault() {
                    self.samples += 1;
                    self.consecutive_failures += 1;
                    self.consecutive_successes = 0;
                    self.error_rate = ewma(self.error_rate, 1.0, self.alpha);
                    self.last_failure_at = Some(at);
                }
            }
        }
        self.state = self.classify();
    }

    /// The current verdict. Only ever `Healthy`, `Degraded` or `Offline`:
    /// `ReadOnly` and `Full` come from evidence this tracker cannot see.
    pub fn state(&self) -> MemberHealth {
        self.state
    }

    /// The weighted error rate in `0.0..=1.0`.
    pub fn error_rate(&self) -> f64 {
        self.error_rate
    }

    /// The weighted latency, once at least one success has been seen.
    pub fn latency(&self) -> Option<Duration> {
        self.latency_micros
            .map(|micros| Duration::from_micros(micros.max(0.0) as u64))
    }

    /// How many fault samples the averages are built on.
    pub fn samples(&self) -> u64 {
        self.samples
    }

    /// Successes in a row, the currency recovery is paid in.
    pub fn consecutive_successes(&self) -> u32 {
        self.consecutive_successes
    }

    /// Faults in a row.
    pub fn consecutive_failures(&self) -> u32 {
        self.consecutive_failures
    }

    /// When the last counted fault happened.
    pub fn last_failure_at(&self) -> Option<Instant> {
        self.last_failure_at
    }

    /// The thresholds in force.
    pub fn config(&self) -> &HealthConfig {
        &self.config
    }

    fn classify(&self) -> MemberHealth {
        if self.samples == 0 {
            return MemberHealth::Healthy;
        }
        if self.error_rate >= self.config.offline_error_rate {
            return MemberHealth::Offline;
        }
        if self.error_rate >= self.config.degraded_error_rate {
            return MemberHealth::Degraded;
        }
        let slow = self.latency_micros.is_some_and(|micros| {
            micros >= self.config.degraded_latency.as_secs_f64() * 1_000_000.0
        });
        if slow {
            return MemberHealth::Degraded;
        }
        if self.state != MemberHealth::Healthy
            && self.consecutive_successes < self.config.recovery_successes
        {
            return MemberHealth::Degraded;
        }
        MemberHealth::Healthy
    }
}

fn ewma(previous: f64, sample: f64, alpha: f64) -> f64 {
    previous + alpha * (sample - previous)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn failed(kind: ErrorKind) -> HealthOutcome {
        HealthOutcome::Err {
            kind,
            at: Instant::now(),
        }
    }

    fn ok(millis: u64) -> HealthOutcome {
        HealthOutcome::Ok {
            latency: Duration::from_millis(millis),
        }
    }

    /// Half-life one sample makes the weight exactly one half, which turns
    /// every expectation below into arithmetic instead of a range.
    fn sharp() -> HealthTracker {
        HealthTracker::with_config(HealthConfig {
            half_life_samples: 1.0,
            degraded_error_rate: 0.5,
            offline_error_rate: 0.7,
            degraded_latency: Duration::from_secs(2),
            recovery_successes: 3,
        })
        .unwrap()
    }

    #[test]
    fn an_untouched_member_is_healthy() {
        assert_eq!(HealthTracker::new().state(), MemberHealth::Healthy);
        assert_eq!(HealthTracker::new().samples(), 0);
    }

    #[test]
    fn the_half_life_is_honoured_exactly() {
        let mut tracker = sharp();
        tracker.record(failed(ErrorKind::Transport));
        assert!((tracker.error_rate() - 0.5).abs() < 1e-9);
        tracker.record(failed(ErrorKind::Transport));
        assert!((tracker.error_rate() - 0.75).abs() < 1e-9);
        tracker.record(ok(10));
        assert!((tracker.error_rate() - 0.375).abs() < 1e-9);
    }

    #[test]
    fn one_failure_is_not_a_degraded_member() {
        let mut tracker = HealthTracker::new();
        tracker.record(failed(ErrorKind::Timeout));
        assert_eq!(tracker.state(), MemberHealth::Healthy);
        assert_eq!(tracker.consecutive_failures(), 1);
        assert!(tracker.last_failure_at().is_some());
    }

    #[test]
    fn sustained_failures_take_a_member_offline() {
        let mut tracker = sharp();
        tracker.record(failed(ErrorKind::Transport));
        assert_eq!(tracker.state(), MemberHealth::Degraded);
        tracker.record(failed(ErrorKind::Transport));
        assert_eq!(tracker.state(), MemberHealth::Offline);
    }

    #[test]
    fn a_slow_member_is_degraded_even_with_no_errors() {
        let mut tracker = HealthTracker::with_config(HealthConfig {
            half_life_samples: 1.0,
            degraded_latency: Duration::from_millis(100),
            ..HealthConfig::default()
        })
        .unwrap();
        tracker.record(ok(500));
        assert_eq!(tracker.error_rate(), 0.0);
        assert_eq!(tracker.state(), MemberHealth::Degraded);
        assert_eq!(tracker.latency(), Some(Duration::from_millis(500)));
    }

    #[test]
    fn recovery_needs_consecutive_successes_not_one() {
        let mut tracker = sharp();
        tracker.record(failed(ErrorKind::Transport));
        assert_eq!(tracker.state(), MemberHealth::Degraded);

        tracker.record(ok(5));
        assert_eq!(tracker.consecutive_successes(), 1);
        assert_eq!(
            tracker.state(),
            MemberHealth::Degraded,
            "one success is not a recovery"
        );
        tracker.record(ok(5));
        assert_eq!(tracker.state(), MemberHealth::Degraded);
        tracker.record(ok(5));
        assert_eq!(tracker.consecutive_successes(), 3);
        assert_eq!(tracker.state(), MemberHealth::Healthy);
    }

    #[test]
    fn a_not_found_is_not_a_fault() {
        let mut tracker = sharp();
        for _ in 0..10 {
            tracker.record(failed(ErrorKind::NotFound));
        }
        assert_eq!(tracker.state(), MemberHealth::Healthy);
        assert_eq!(tracker.samples(), 0);
        assert_eq!(tracker.consecutive_failures(), 0);
        assert_eq!(tracker.error_rate(), 0.0);
        assert!(tracker.last_failure_at().is_none());
        assert!(!ErrorKind::NotFound.counts_as_fault());
        assert!(ErrorKind::Transport.counts_as_fault());
    }

    #[test]
    fn a_bad_configuration_is_refused() {
        assert_eq!(
            HealthTracker::with_config(HealthConfig {
                half_life_samples: 0.0,
                ..HealthConfig::default()
            })
            .err(),
            Some(HealthConfigError::HalfLife { value: 0.0 })
        );
        assert_eq!(
            HealthConfig {
                degraded_error_rate: 1.5,
                ..HealthConfig::default()
            }
            .validate()
            .err(),
            Some(HealthConfigError::Rate {
                name: "degraded_error_rate",
                value: 1.5
            })
        );
        assert_eq!(
            HealthConfig {
                recovery_successes: 0,
                ..HealthConfig::default()
            }
            .validate()
            .err(),
            Some(HealthConfigError::RecoveryWithoutSuccesses)
        );
    }

    #[test]
    fn health_states_carry_the_three_rules() {
        let placement: Vec<MemberHealth> = [
            MemberHealth::Healthy,
            MemberHealth::Degraded,
            MemberHealth::Offline,
            MemberHealth::ReadOnly,
            MemberHealth::Full,
        ]
        .into_iter()
        .filter(|health| health.accepts_placement())
        .collect();
        assert_eq!(placement, [MemberHealth::Healthy, MemberHealth::Degraded]);

        let reads: Vec<MemberHealth> = [
            MemberHealth::Healthy,
            MemberHealth::Degraded,
            MemberHealth::Offline,
            MemberHealth::ReadOnly,
            MemberHealth::Full,
        ]
        .into_iter()
        .filter(|health| health.serves_reads())
        .collect();
        assert_eq!(
            reads,
            [
                MemberHealth::Healthy,
                MemberHealth::Degraded,
                MemberHealth::ReadOnly,
                MemberHealth::Full
            ]
        );

        assert!(MemberHealth::Healthy.serves_conditional_writes());
        assert!(MemberHealth::Degraded.serves_conditional_writes());
        assert!(!MemberHealth::ReadOnly.serves_conditional_writes());
        assert!(!MemberHealth::Full.serves_conditional_writes());
        assert!(!MemberHealth::Offline.serves_conditional_writes());
    }
}
