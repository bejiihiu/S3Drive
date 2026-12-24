//! The `metrics` build: one recorder for the process, the payload on demand.

use std::sync::{Mutex, OnceLock, PoisonError};

use s3drive_telemetry::metrics::{Metrics, Prometheus};

use super::serve;
use crate::cli::MetricsArgs;
use crate::error::{CliError, Outcome};

/// The process-wide recorder.
///
/// `Prometheus::install` takes the one global slot and there is no way to read
/// the handle back out of it, so the handle is kept here: a second caller gets
/// a clone of the same recorder instead of `AlreadyInstalled`. That is what
/// makes installing idempotent without giving up the crate-level contract that
/// one process has one recorder.
static RECORDER: OnceLock<Mutex<Option<Prometheus>>> = OnceLock::new();

pub fn run(args: &MetricsArgs) -> Result<Outcome, CliError> {
    let recorder = recorder()?;
    match args.serve {
        Some(addr) => serve::run(addr, args.allow_remote, recorder),
        None => {
            print!("{}", scrape(&recorder));
            Ok(Outcome::DONE)
        }
    }
}

/// Install the recorder, or hand back the one already installed.
pub fn recorder() -> Result<Prometheus, CliError> {
    let slot = RECORDER.get_or_init(|| Mutex::new(None));
    // poisoning would mean a previous caller died holding the lock with a
    // half-built recorder; the value in it is still a valid `Option`
    let mut installed = slot.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(recorder) = installed.as_ref() {
        return Ok(recorder.clone());
    }
    let recorder = Prometheus::install().map_err(|error| {
        CliError::message(format!("the metrics recorder did not install: {error}"))
    })?;
    *installed = Some(recorder.clone());
    Ok(recorder)
}

/// Begin recording without letting a metrics problem stop the command.
pub fn start_best_effort() {
    if let Err(error) = recorder() {
        eprintln!("warning: metrics are not recorded: {error}");
    }
}

/// The scrape payload, counting the hand-out itself.
///
/// Samples recorded before the recorder exists are dropped, so a fresh process
/// would render an empty page; the counter makes the difference between "the
/// endpoint is answering and nothing has happened yet" and "the endpoint is
/// dead" visible in the payload.
pub fn scrape(recorder: &Prometheus) -> String {
    Metrics::new().scrape_rendered();
    recorder.render()
}
