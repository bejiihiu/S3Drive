//! Separate test binary on purpose: installing the global subscriber is a
//! once-per-process operation, so it gets its own process and this single
//! test is the only thing running in it.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_telemetry::{TelemetryConfig, TelemetryError, init};

#[test]
fn init_installs_once_and_reports_second_call() {
    init(&TelemetryConfig::default()).unwrap();
    assert!(matches!(
        init(&TelemetryConfig::default()),
        Err(TelemetryError::AlreadyInitialized)
    ));
}
