//! Optional Prometheus rendering, behind the `prometheus` feature.
//!
//! [`Prometheus::install`] builds the exporter's recorder, registers it with
//! `metrics::set_global_recorder` exactly once, and hands back a handle whose
//! [`Prometheus::render`] produces the scrape payload in the Prometheus text
//! format. Nothing else happens: no listener, no thread, no interval. A process
//! that is idle spends nothing on this.
//!
//! The HTTP listener the exporter can also run (`with_http_listener`, its own
//! `http-listener` feature) is deliberately **not** wired here: it spawns a
//! server and a runtime to drive it, which is a background thread and belongs
//! to whoever decides to pay for it, not to a telemetry crate. `render()` is
//! enough for a process that already answers requests, and enough for a test.
//!
//! `run_upkeep` is likewise the caller's decision: histogram buckets and idle
//! series are only expired when something asks, so a process with a slow
//! histogram can call [`Prometheus::upkeep`] from a loop it already runs.

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use thiserror::Error;

/// Upper bounds, in seconds, shared by every histogram on the surface (commit,
/// content io, metadata lookup). Real Prometheus buckets instead of a summary:
/// the scrape stays aggregatable and `histogram_quantile` works on it.
pub const SECONDS_BUCKETS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
];

/// Why the recorder could not be installed.
#[derive(Debug, Error)]
pub enum PrometheusError {
    /// A global recorder is already installed. Only one is allowed per process,
    /// and that is a startup ordering bug, not something to retry.
    #[error("a global metrics recorder is already installed")]
    AlreadyInstalled,
    /// The exporter refused its configuration.
    #[error("prometheus exporter configuration: {0}")]
    Build(String),
}

/// A handle to the installed recorder: render the scrape, or run upkeep.
///
/// Cloning is cheap and the handle is `Send + Sync`, so a server can hold one
/// per worker.
#[derive(Debug, Clone)]
pub struct Prometheus {
    handle: PrometheusHandle,
}

impl Prometheus {
    /// Install the global recorder and return the handle.
    ///
    /// Call this once, at process start, before anything worth counting
    /// happens: samples recorded before the recorder exists are dropped by the
    /// facade, not buffered.
    ///
    /// # Errors
    ///
    /// [`PrometheusError::AlreadyInstalled`] when another recorder got there
    /// first.
    pub fn install() -> Result<Self, PrometheusError> {
        let recorder = PrometheusBuilder::new()
            .set_buckets(SECONDS_BUCKETS)
            .map_err(|error| PrometheusError::Build(error.to_string()))?
            .build_recorder();
        let handle = recorder.handle();
        metrics::set_global_recorder(recorder).map_err(|_| PrometheusError::AlreadyInstalled)?;
        Ok(Self { handle })
    }

    /// The scrape payload: every recorded family in Prometheus text format.
    #[must_use]
    pub fn render(&self) -> String {
        self.handle.render()
    }

    /// Expire idle series and drain histogram buckets. Safe to call as often as
    /// the caller likes; frequent calls are wasted work, not a correctness
    /// problem.
    pub fn upkeep(&self) {
        self.handle.run_upkeep();
    }
}
