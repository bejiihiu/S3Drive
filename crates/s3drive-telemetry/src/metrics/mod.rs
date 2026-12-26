//! The metric surface of the process: named counters, gauges and histograms,
//! recorded through the [`metrics`] facade.
//!
//! ## one library owns the names
//!
//! A metric name is a public interface: dashboards and alerts are written
//! against it. So every name lives in [`names`] and every emission lives in
//! [`Metrics`]. A crate that wants to count something depends on this crate
//! behind its own `metrics` feature (off by default) and calls one method; it
//! never spells a name out and never picks its own cardinality.
//!
//! Cardinality is closed by construction: no metric here carries a per-key, per-
//! path or per-bucket label. The only labels are `class` (one of a fixed list of
//! failure kinds) and `outcome` (one of a fixed list of recovery verdicts).
//!
//! ## nothing happens unless a process asks
//!
//! - No recorder installed: every call is a no-op. Library crates and tests do
//!   not need to know whether metrics are wanted.
//! - Recorder installed: every call is a push into it. No thread is started, no
//!   timer is armed, an idle process spends nothing.
//! - Rendering the scrape payload needs the `prometheus` feature (off by
//!   default); see the `prometheus` module.
//!
//! Counters that a crate already keeps in atomics stay authoritative there --
//! this surface mirrors them, it is not the source of truth.

pub mod facade;
pub mod names;

#[cfg(feature = "prometheus")]
pub mod prometheus;

pub use facade::{
    ChunkTxnOutcome, ConsistencyOutcome, ErrorClass, GaugeGuard, Metrics, RecoveryOutcome,
};

#[cfg(feature = "prometheus")]
pub use prometheus::{Prometheus, PrometheusError};

#[cfg(test)]
mod tests;
