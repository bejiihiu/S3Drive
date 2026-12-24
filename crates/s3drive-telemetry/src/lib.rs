//! Process-wide `tracing` setup and the metric surface.
//!
//! One call site: the application entry point calls [`init`] (or
//! [`init_from_env`]) once at startup. The subscriber is the synchronous
//! `fmt` writer behind a per-line lock -- correct for a service writing to
//! a file at info volume, and the idle cost is exactly zero when nothing
//! logs. The `non_blocking` writer is deliberately not used: it buys a
//! background thread plus a log queue, i.e. an unbounded-RSS-growth path
//! and idle wakeups, in exchange for smoothing log bursts we do not have.
//! If log volume ever demands it, it must come back with a drops-on-full
//! bounded channel policy, not a bare queue.
//!
//! Metrics are the second half: [`metrics`] owns every metric name and the
//! counters that go with them, recorded through the `metrics` facade. No
//! recorder installed means no-op, which is why library crates can emit
//! unconditionally behind their own `metrics` feature. Rendering a Prometheus
//! scrape needs the `prometheus` feature and is still pull-only: see
//! [`metrics::prometheus`].

use thiserror::Error;
use tracing_subscriber::filter::EnvFilter;

pub mod metrics;

/// Why telemetry setup failed.
#[derive(Debug, Error)]
pub enum TelemetryError {
    #[error("invalid log filter directive {directive:?}: {message}")]
    InvalidFilter { directive: String, message: String },
    #[error("tracing subscriber is already initialized")]
    AlreadyInitialized,
}

/// Settings for [`init`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TelemetryConfig {
    /// `EnvFilter` directive string (`info`, `s3drive=debug`, ...).
    /// Empty means `info`.
    pub filter_directive: String,
    /// Emit JSON lines instead of the human fmt format (service-to-file).
    pub json_logs: bool,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            filter_directive: "info".to_owned(),
            json_logs: false,
        }
    }
}

impl TelemetryConfig {
    /// Build from the environment: `RUST_LOG` for the filter directive
    /// (falling back to `info`), `S3DRIVE_LOG_JSON=1` / `=true` for JSON.
    pub fn from_env() -> Self {
        let filter_directive = std::env::var("RUST_LOG")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "info".to_owned());
        let json_logs = std::env::var("S3DRIVE_LOG_JSON")
            .map(|value| value == "1" || value.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        Self {
            filter_directive,
            json_logs,
        }
    }
}

/// Parse a filter directive without installing anything. Validation happens
/// here so a bad directive fails at startup with a clear error instead of
/// silently logging everything (or nothing).
pub fn parse_filter(directive: &str) -> Result<EnvFilter, TelemetryError> {
    let directive = if directive.trim().is_empty() {
        "info"
    } else {
        directive
    };
    EnvFilter::try_new(directive).map_err(|source| TelemetryError::InvalidFilter {
        directive: directive.to_owned(),
        message: source.to_string(),
    })
}

/// Install the global subscriber. Call exactly once, at process start;
/// a second call errors instead of panicking.
pub fn init(config: &TelemetryConfig) -> Result<(), TelemetryError> {
    let filter = parse_filter(&config.filter_directive)?;
    // the json and fmt builders are different types, so the flag picks a
    // branch instead of mutating one builder in place.
    let result = if config.json_logs {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(true)
            .with_thread_names(false)
            .with_file(false)
            .with_line_number(false)
            .json()
            .try_init()
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(true)
            .with_thread_names(false)
            .with_file(false)
            .with_line_number(false)
            .try_init()
    };
    result.map_err(|_| TelemetryError::AlreadyInitialized)
}

/// [`init`] with [`TelemetryConfig::from_env`].
pub fn init_from_env() -> Result<(), TelemetryError> {
    init(&TelemetryConfig::from_env())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn parses_valid_directives() {
        assert!(parse_filter("info").is_ok());
        assert!(parse_filter("s3drive=debug,s3drive_storage=trace").is_ok());
        assert!(parse_filter("").is_ok()); // empty falls back to info
        assert!(parse_filter("   ").is_ok());
    }

    #[test]
    fn rejects_garbage_directives() {
        assert!(matches!(
            parse_filter("==not a filter=="),
            Err(TelemetryError::InvalidFilter { .. })
        ));
    }

    #[test]
    fn defaults_are_info_text() {
        let config = TelemetryConfig::default();
        assert_eq!(config.filter_directive, "info");
        assert!(!config.json_logs);
    }
}
