//! The metric hooks the engine's public entry points call.
//!
//! With the `metrics` feature off, every helper here is the identity function
//! or a zero-sized placeholder: the calls cost nothing, and the engine code
//! that uses them has no `cfg` of its own. With the feature on, each helper
//! pushes into the process metric surface, which stays a no-op until a recorder
//! is installed.
//!
//! What is *not* counted, on purpose: metadata lookups, per-block reads inside
//! one call, and every internal retry. The counters here answer "how often does
//! the adapter ask for this and how often does it fail", not "how busy is the
//! machine".

/// The mapping from an engine failure to the coarse class label. Lives here,
/// not in the telemetry crate: this is the only crate that knows its variants.
#[cfg(feature = "metrics")]
mod imp {
    use std::time::Instant;

    use s3drive_telemetry::metrics::{ErrorClass, GaugeGuard, Metrics, RecoveryOutcome};

    use crate::error::{FsError, Result};
    use crate::recovery::RecoveryReport;

    /// Which bucket an engine failure belongs to.
    pub(crate) fn class_of(error: &FsError) -> ErrorClass {
        match error {
            FsError::Conflict { .. } => ErrorClass::Conflict,
            FsError::Storage(_) => ErrorClass::Storage,
            FsError::Metadata(_) => ErrorClass::Metadata,
            FsError::Index(_) => ErrorClass::Index,
            FsError::Cache(_) => ErrorClass::Cache,
            FsError::Core(_) => ErrorClass::Core,
            FsError::Io(_) | FsError::Staging { .. } => ErrorClass::Io,
            // the conflict area is a directory on the local disk: a commit that
            // became a conflict and then could not park its bytes is a local
            // file failure, not a store or index one
            FsError::ConflictArea(_) => ErrorClass::Io,
            FsError::StagingCorrupt { .. } => ErrorClass::Corrupt,
            FsError::NotAFile { .. }
            | FsError::NotADirectory { .. }
            | FsError::InvalidConfig(_)
            | FsError::DeletePending { .. }
            | FsError::NotFound { .. }
            | FsError::HandleClosed
            | FsError::NotWritable { .. }
            | FsError::WriteOverflow { .. } => ErrorClass::Request,
            FsError::ConditionalWritesUnavailable { .. }
            | FsError::MultipartUnavailable { .. }
            | FsError::TooManyParts { .. }
            | FsError::Unsupported(_) => ErrorClass::Unsupported,
            FsError::Cancelled => ErrorClass::Cancelled,
            FsError::Timeout { .. } => ErrorClass::Timeout,
        }
    }

    /// An engine failure, by class.
    pub(crate) fn error(error: &FsError) {
        Metrics::new().fs_error(class_of(error));
    }

    /// An open: counted when it succeeded, or counted as a failure of its own
    /// class when it did not.
    pub(crate) fn open<T>(result: Result<T>) -> Result<T> {
        match &result {
            Ok(_) => Metrics::new().fs_open(),
            Err(error) => Metrics::new().fs_error(class_of(error)),
        }
        result
    }

    /// A write that can fail with a conflict but commits nothing of its own
    /// (a delete, a deferred delete finish).
    pub(crate) fn write<T>(result: Result<T>) -> Result<T> {
        if let Err(error) = &result {
            let metrics = Metrics::new();
            if error.is_conflict() {
                metrics.fs_conflict();
            }
            metrics.fs_error(class_of(error));
        }
        result
    }

    /// A commit attempt: latency always, the success counter only on `Ok`.
    pub(crate) fn commit<T>(started: Instant, result: Result<T>) -> Result<T> {
        let metrics = Metrics::new();
        metrics.fs_commit_finished(result.is_ok(), started.elapsed());
        if let Err(error) = &result {
            if error.is_conflict() {
                metrics.fs_conflict();
            }
            metrics.fs_error(class_of(error));
        }
        result
    }

    /// What one offline recovery pass settled.
    pub(crate) fn recovery(report: &RecoveryReport) {
        let metrics = Metrics::new();
        let count = |items: usize| items as u64;
        metrics.fs_recovery(RecoveryOutcome::Resumed, count(report.resumed.len()));
        metrics.fs_recovery(RecoveryOutcome::RolledBack, count(report.rolled_back.len()));
        metrics.fs_recovery(RecoveryOutcome::Conflict, count(report.conflicts.len()));
        metrics.fs_recovery(RecoveryOutcome::Deferred, count(report.deferred.len()));
        metrics.fs_recovery(RecoveryOutcome::Purged, count(report.purged.len()));
        metrics.fs_recovery(RecoveryOutcome::Cleaned, count(report.cleaned.len()));
        metrics.fs_recovery(RecoveryOutcome::Failed, count(report.failed.len()));
    }

    /// Count one engine call as in flight until the guard drops.
    pub(crate) fn inflight() -> GaugeGuard {
        Metrics::new().fs_op_started()
    }

    /// A content read that came back (`Some(bytes)`) or failed (`None`).
    pub(crate) fn read_finished(bytes: Option<u64>, started: Instant) {
        Metrics::new().fs_read_finished(bytes, started.elapsed());
    }

    /// A content write that came back (`Some(bytes)`) or failed (`None`).
    pub(crate) fn write_finished(bytes: Option<u64>, started: Instant) {
        Metrics::new().fs_write_finished(bytes, started.elapsed());
    }

    /// One metadata lookup against the index.
    pub(crate) fn metadata(started: Instant) {
        Metrics::new().fs_metadata_finished(started.elapsed());
    }

    /// One commit queued for upload, counted until the guard drops.
    pub(crate) fn upload_queued() -> GaugeGuard {
        Metrics::new().fs_upload_queued()
    }

    /// One multipart part on the wire, counted until the guard drops.
    pub(crate) fn upload_active() -> GaugeGuard {
        Metrics::new().fs_upload_active()
    }
}

#[cfg(not(feature = "metrics"))]
mod imp {
    use std::time::Instant;

    use crate::error::{FsError, Result};
    use crate::recovery::RecoveryReport;

    /// Placeholder that records nothing and costs no bytes.
    pub(crate) struct InFlight;

    pub(crate) fn error(_error: &FsError) {}

    pub(crate) fn open<T>(result: Result<T>) -> Result<T> {
        result
    }

    pub(crate) fn write<T>(result: Result<T>) -> Result<T> {
        result
    }

    pub(crate) fn commit<T>(_started: Instant, result: Result<T>) -> Result<T> {
        result
    }

    pub(crate) fn recovery(_report: &RecoveryReport) {}

    pub(crate) fn inflight() -> InFlight {
        InFlight
    }

    pub(crate) fn read_finished(_bytes: Option<u64>, _started: Instant) {}

    pub(crate) fn write_finished(_bytes: Option<u64>, _started: Instant) {}

    pub(crate) fn metadata(_started: Instant) {}

    pub(crate) fn upload_queued() -> InFlight {
        InFlight
    }

    pub(crate) fn upload_active() -> InFlight {
        InFlight
    }
}

pub(crate) use imp::{
    commit, error, inflight, metadata, open, read_finished, recovery, upload_active, upload_queued,
    write, write_finished,
};

#[cfg(all(test, feature = "metrics"))]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::time::Instant;

    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use s3drive_namespace::{EntryId, Revision};

    use super::*;
    use crate::error::FsError;

    #[test]
    fn failures_are_classified_and_counted() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            // an open that worked
            open::<()>(Ok(())).unwrap();
            // an open that did not: the class decides the label
            open::<()>(Err(FsError::NotAFile { id: EntryId::new() })).unwrap_err();
            // a commit conflict: counted twice, once as a conflict, once as a
            // failure of class conflict
            commit::<()>(
                Instant::now(),
                Err(FsError::Conflict {
                    entry: EntryId::new(),
                    base: Revision::none(),
                    copies: None,
                }),
            )
            .unwrap_err();
            // a write that is not a commit: no latency sample
            write::<()>(Err(FsError::Unsupported("not here".to_owned()))).unwrap_err();
            // a commit that became a conflict and then could not park its
            // bytes: a local file failure, because the conflict area is a
            // directory on this machine
            error(&FsError::ConflictArea(Box::new(
                s3drive_consistency::ConsistencyError::Cancelled,
            )));
        });

        let snapshot = snapshotter.snapshot().into_vec();
        let read = |name: &str| -> Vec<(String, u64)> {
            snapshot
                .iter()
                .filter(|(key, ..)| key.key().name() == name)
                .map(|(key, _, _, value)| {
                    let labels = key
                        .key()
                        .labels()
                        .map(|label| format!("{}={}", label.key(), label.value()))
                        .collect::<Vec<_>>()
                        .join(",");
                    let count = match value {
                        DebugValue::Counter(count) => *count,
                        DebugValue::Histogram(values) => values.len() as u64,
                        other => panic!("unexpected value {other:?}"),
                    };
                    (labels, count)
                })
                .collect()
        };

        assert_eq!(read("s3drive_fs_opens_total"), vec![(String::new(), 1)]);
        assert_eq!(read("s3drive_fs_conflicts_total"), vec![(String::new(), 1)]);
        assert_eq!(
            read("s3drive_fs_commit_seconds"),
            vec![(String::new(), 1)],
            "a failed commit still gets a latency sample"
        );

        let errors = read("s3drive_fs_errors_total");
        assert!(errors.contains(&("class=request".to_owned(), 1)));
        assert!(errors.contains(&("class=conflict".to_owned(), 1)));
        assert!(errors.contains(&("class=unsupported".to_owned(), 1)));
        assert!(
            errors.contains(&("class=io".to_owned(), 1)),
            "a conflict area that refused the copy is a local file failure: {errors:?}"
        );
    }
}
