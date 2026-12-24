//! The metric hooks the update cycle calls.
//!
//! Two call sites, one each: [`crate::Updater::check`] and
//! [`crate::Updater::apply`]. Both observe the *outcome* of the whole cycle
//! rather than every step inside it, because the interesting question for an
//! operator is "how many checks ran, how many found something, how often did a
//! machine roll back" -- not "how many HTTP requests happened".
//!
//! With the `metrics` feature off both helpers are the identity function.

#[cfg(feature = "metrics")]
mod imp {
    use s3drive_telemetry::metrics::Metrics;

    use crate::error::UpdateError;
    use crate::{ApplyReport, CheckOutcome};

    /// Every check counts; `available` only when the answer was "there is a
    /// newer release". "Could not tell" is an error upstream and is neither.
    pub(crate) fn check(result: &Result<CheckOutcome, UpdateError>) {
        let metrics = Metrics::new();
        metrics.updater_check();
        if matches!(result, Ok(CheckOutcome::Available(_))) {
            metrics.updater_available();
        }
    }

    /// A cycle that left the new binary running is `applied`; one that put the
    /// previous binary back is a `rollback`. Any other failure moved nothing.
    pub(crate) fn apply(result: &Result<ApplyReport, UpdateError>) {
        let metrics = Metrics::new();
        match result {
            Ok(_) => metrics.updater_applied(),
            Err(UpdateError::RolledBack { .. } | UpdateError::RollbackFailed { .. }) => {
                metrics.updater_rollback();
            }
            Err(_) => {}
        }
    }
}

#[cfg(not(feature = "metrics"))]
mod imp {
    use crate::error::UpdateError;
    use crate::{ApplyReport, CheckOutcome};

    pub(crate) fn check(_result: &Result<CheckOutcome, UpdateError>) {}

    pub(crate) fn apply(_result: &Result<ApplyReport, UpdateError>) {}
}

pub(crate) use imp::{apply, check};

#[cfg(all(test, feature = "metrics"))]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::path::PathBuf;

    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use semver::Version;

    use super::*;
    use crate::asset::{AssetSpec, Digest};
    use crate::{ApplyReport, CheckOutcome, UpdatePlan};

    fn plan() -> UpdatePlan {
        UpdatePlan {
            version: Version::new(0, 2, 0),
            tag: "v0.2.0".to_owned(),
            asset: AssetSpec {
                name: "s3drive.exe".to_owned(),
                url: "https://example.invalid/s3drive.exe".to_owned(),
                size: 1,
                digest: Digest::from_bytes([0; 32]),
            },
        }
    }

    fn report(dry_run: bool) -> ApplyReport {
        ApplyReport {
            from: Version::new(0, 1, 0),
            to: Version::new(0, 2, 0),
            binary: PathBuf::from("s3drive.exe"),
            backup: PathBuf::from("s3drive.exe.prev"),
            dry_run,
        }
    }

    #[test]
    fn a_check_and_an_apply_are_counted_by_outcome() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            check(&Ok(CheckOutcome::Available(plan())));
            check(&Ok(CheckOutcome::UpToDate {
                current: Version::new(0, 2, 0),
            }));
            check(&Err(crate::error::UpdateError::RateLimited {
                url: "https://api.github.com".to_owned(),
            }));
            apply(&Ok(report(false)));
            apply(&Err(crate::error::UpdateError::RolledBack {
                version: "0.2.0".to_owned(),
                detail: "the new binary did not start".to_owned(),
            }));
        });

        let snapshot = snapshotter.snapshot().into_vec();
        let count = |name: &str| -> u64 {
            snapshot
                .iter()
                .filter(|(key, ..)| key.key().name() == name)
                .map(|(_, _, _, value)| match value {
                    DebugValue::Counter(count) => *count,
                    other => panic!("expected a counter, got {other:?}"),
                })
                .sum()
        };

        assert_eq!(count("s3drive_updater_checks_total"), 3);
        assert_eq!(
            count("s3drive_updater_available_total"),
            1,
            "only the check that found a release counts as available"
        );
        assert_eq!(count("s3drive_updater_applied_total"), 1);
        assert_eq!(count("s3drive_updater_rollbacks_total"), 1);
    }
}
