//! Chunk garbage collector: explicit mark and sweep over the pool catalog, plus
//! the orphan-metadata pass over the control plane.
//!
//! The collector's public surface is here: [`GcCtx`] is everything a pass needs
//! and [`mark`] is the first phase (design §5.8). Sweep and the orphan metadata
//! pass follow in the same crate.
//!
//! # No timers, no daemon
//!
//! Every pass runs on the caller's task, is bounded and checks the caller's
//! cancellation token. There is no hidden second connection and no clock:
//! `now_ms` always comes from the caller.

#![warn(missing_docs)]

mod errors;
mod mark;

use std::sync::{Arc, Mutex};

use s3drive_catalog::pool::PoolCatalog;
use s3drive_storage::ObjectStore;
use s3drive_transaction::ChunkControlPlane;

pub use errors::GcError;
pub use mark::mark;

/// What the mark pass leaves for the sweep: the candidate count and the
/// logical bytes behind it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GcPlan {
    /// Rows in `chunk_gc_candidates` after the pass.
    pub candidates: u64,
    /// Σ `bytes_estimate` of those rows (logical chunk bytes).
    pub bytes: u64,
}

/// Everything a GC pass reads and writes.
///
/// The catalog is behind a [`Mutex`] because every catalog door needs `&mut`
/// for a transaction; the collector only holds the lock for one short
/// synchronous statement and drops it before any member or control-plane call.
pub struct GcCtx<'a> {
    /// The pool catalog (chunk tables and the capacity ledger).
    pub catalog: &'a Mutex<PoolCatalog>,
    /// The control plane: key layout and the bounded manifest/head listing.
    pub control: &'a ChunkControlPlane,
    /// The pinned control member's adapter: `head`/`delete` of control objects.
    pub control_store: Arc<dyn ObjectStore>,
}
