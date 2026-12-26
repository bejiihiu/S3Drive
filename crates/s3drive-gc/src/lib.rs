//! Chunk garbage collector: explicit mark and sweep over the pool catalog, plus
//! the orphan-metadata pass over the control plane.
//!
//! # What lives here
//!
//! - [`mark`] records every unreachable chunk as a candidate (design §5.8);
//! - [`sweep`] deletes due candidates after the grace period: it re-checks
//!   reachability inside an `IMMEDIATE` snapshot, deletes each piece through
//!   [`PieceDeleter`] under the etag the catalog recorded, confirms every piece
//!   in the catalog in the same transaction as the ledger delta, and only then
//!   removes the chunk row; it finishes with the orphan metadata pass;
//! - [`sweep_orphan_metadata`] removes manifests and heads under the control
//!   plane prefix that no catalog row owns any more and that are older than the
//!   grace, each guarded by the listed etag.
//!
//! # No timers, no daemon
//!
//! Every pass runs on the caller's task, is bounded and checks the caller's
//! cancellation token. `sweep` is meant to run under the pool's exclusive
//! writer lock (design §5.8); the collector does not take that lock itself.
//!
//! # Fields
//!
//! [`GcCtx`] is everything a pass needs: the catalog behind one mutex (short
//! synchronous transactions, never held across an await), the chunk store as a
//! [`PieceDeleter`], the control plane (key layout and bounded listing) and the
//! control member's adapter (head/delete of control objects). There is no
//! hidden second connection and no clock: `now_ms` always comes from the caller.

#![warn(missing_docs)]

mod errors;
mod mark;
mod observe;
mod orphans;
mod sweep;

use std::sync::{Arc, Mutex};

use s3drive_catalog::pool::PoolCatalog;
use s3drive_storage::ObjectStore;
use s3drive_transaction::ChunkControlPlane;

pub use errors::GcError;
pub use mark::mark;
pub use orphans::sweep_orphan_metadata;
pub use sweep::{
    DeferReason, GcLimits, PieceDeleteOutcome, PieceDeleteRequest, PieceDeleter, sweep,
};

/// What the mark pass leaves for the sweep: the candidate count and the
/// logical bytes behind it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GcPlan {
    /// Rows in `chunk_gc_candidates` after the pass.
    pub candidates: u64,
    /// Σ `bytes_estimate` of those rows (logical chunk bytes).
    pub bytes: u64,
}

/// What one sweep run did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GcReport {
    /// Chunks the run marked; a sweep starts from an existing mark, so `0`.
    pub marked: u64,
    /// Chunk rows removed after all their pieces were confirmed deleted.
    pub swept_chunks: u64,
    /// Piece rows removed after the member confirmed the object is gone.
    pub swept_pieces: u64,
    /// Logical chunk bytes freed by the removed chunk rows.
    pub bytes_freed: u64,
    /// Candidates that turned out reachable again on the re-check and were
    /// unmarked instead of swept.
    pub protected_again: u64,
    /// Candidates left for a later run (missing etag, unavailable member, a
    /// piece that changed under its condition, a partial shard delete, a hard
    /// failure).
    pub deferred: u64,
    /// Hard failures met on the way (a [`PieceDeleteOutcome::Failed`], a piece
    /// that refused to settle); the candidate stays and the run goes on.
    pub errors: u64,
    /// Orphan manifests removed from the control plane.
    pub orphan_manifests: u64,
    /// Orphan heads removed from the control plane.
    pub orphan_heads: u64,
}

/// Everything a GC pass reads and writes.
///
/// The catalog is behind a [`Mutex`] because every catalog door needs `&mut`
/// for a transaction; the collector only holds the lock for one short
/// synchronous statement and drops it before any member or control-plane call.
pub struct GcCtx<'a> {
    /// The pool catalog (chunk tables and the capacity ledger).
    pub catalog: &'a Mutex<PoolCatalog>,
    /// The chunk store's conditional delete half.
    pub pieces: Arc<dyn PieceDeleter>,
    /// The control plane: key layout and the bounded manifest/head listing.
    pub control: &'a ChunkControlPlane,
    /// The pinned control member's adapter: `head`/`delete` of control objects.
    pub control_store: Arc<dyn ObjectStore>,
}
