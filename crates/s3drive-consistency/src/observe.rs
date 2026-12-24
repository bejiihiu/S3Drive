//! The metric hooks this crate's two sweeps call.
//!
//! Recovery is the only place that knows how a pass ended, and the orphan
//! collector the only place that knows what it actually removed, so the
//! classification lives here and not in the telemetry crate. With the `metrics`
//! feature off both helpers are the identity function.
//!
//! One pass, one observation set: a recovery pass emits its verdicts once, at
//! the end, never per journal operation.

#[cfg(feature = "metrics")]
mod imp {
    use s3drive_telemetry::metrics::{ConsistencyOutcome, Metrics};

    use crate::error::Result;
    use crate::orphan::OrphanReport;
    use crate::recovery::{RecoveryAction, RecoveryReport};

    /// What a recovery pass settled, skipped, or failed to do at all.
    ///
    /// `recovered` is every action that settled an operation -- resumed, closed,
    /// discarded, abandoned, or an upload aborted. `skipped` is what the policy
    /// deliberately left for a later pass (a fresh or undatable upload). A pass
    /// that errored is a `failed`, once, and nothing else: it will be retried.
    pub(crate) fn recovery(result: &Result<RecoveryReport>) {
        let metrics = Metrics::new();
        let report = match result {
            Ok(report) => report,
            Err(_) => {
                metrics.consistency_recovery(ConsistencyOutcome::Failed, 1);
                return;
            }
        };
        let mut recovered = 0u64;
        let mut skipped = 0u64;
        for action in report.actions() {
            match action {
                RecoveryAction::RetainedFreshUpload { .. }
                | RecoveryAction::RetainedUndatedUpload { .. } => skipped += 1,
                _ => recovered += 1,
            }
        }
        metrics.consistency_recovery(ConsistencyOutcome::Recovered, recovered);
        metrics.consistency_recovery(ConsistencyOutcome::Skipped, skipped);
    }

    /// How many orphans a sweep actually removed.
    pub(crate) fn orphans(report: &OrphanReport) {
        Metrics::new().consistency_orphans_removed(report.removed().len() as u64);
    }
}

#[cfg(not(feature = "metrics"))]
mod imp {
    use crate::error::Result;
    use crate::orphan::OrphanReport;
    use crate::recovery::RecoveryReport;

    pub(crate) fn recovery(_result: &Result<RecoveryReport>) {}

    pub(crate) fn orphans(_report: &OrphanReport) {}
}

pub(crate) use imp::{orphans, recovery};
