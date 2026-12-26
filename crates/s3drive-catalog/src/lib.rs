//! Namespace discovery and the control-plane catalog in the bucket.
//!
//! Two directions, one crate, because they are the same conversation between
//! the local index and the objects a bucket already holds.
//!
//! ## Discovery: bucket -> index ([`discovery`])
//!
//! A mount starts with an empty local index, so a bucket that existed before
//! S3Drive did looks like an empty volume. [`discovery::rebuild`] walks the
//! bucket's key prefixes and imports what it finds into the index: native
//! mounts get their 1:1 key-to-path tree, managed mounts get a count of what
//! lives under their service prefix and a count of foreign objects. Keys a
//! Windows volume cannot represent are counted, never renamed or dropped
//! silently.
//!
//! ## The catalog: index -> bucket ([`mirror`], [`restore()`])
//!
//! In managed mode file data objects are opaque blobs named by entry id, so
//! the tree exists only where the index says it does — and the index is local.
//! The catalog closes that hole: every namespace mutation writes a small JSON
//! record to `<service prefix>/catalog/entries/<id>.json`, and a clean unmount
//! writes the whole tree to `<service prefix>/catalog/snapshot.json`.
//! [`restore()`] rebuilds an empty index from those records, keeping the entry
//! ids (the data objects are keyed by them) and refusing to guess when the
//! snapshot and the per-entry records disagree.
//!
//! ## The pool catalog: object identity -> physical locations ([`federation`])
//!
//! A storage pool is several buckets seen as one volume, so the map from a pool
//! object to the copies of its bytes is shared by every mount of that pool and
//! outlives them. It gets its own SQLite file and its own schema:
//! [`federation::PoolCatalog`]. Nothing here reuses the mount's index, and the
//! discovery / mirror side above is untouched by it.
//!
//! ## The chunk catalog: rows and vocabulary of schema v3 ([`pool`])
//!
//! Schema v3 adds the chunk model (chunk files, generations, refs, chunks,
//! pieces, the piece journal, transactions, uploads, snapshots, GC candidates)
//! additively next to the whole-object tables. [`pool::model`] holds one row
//! mapper per chunk table and the enum spellings; the chunk statements land on
//! top of it and ride the same [`federation::PoolCatalog`] doors, never a second
//! connection or open path.
//!
//! ## Adopting catalog keys into a pool's index ([`pool_index`])
//!
//! A pool mount's tree is its own index, and a managed entry names its data
//! object by entry id; the catalog knows objects by key, and an imported,
//! attached or restored object keeps the member's name. [`pool_index`] bridges
//! the two: [`adopt_object`] creates an index entry bound to an existing catalog
//! key (`entries.object_key` holds that key; managed mode only, never under the
//! service prefix), and [`rebuild_pool_index`] walks the catalog in bounded,
//! cancellable pages and adopts what the index does not know yet. A path the
//! index already holds for a different key is a counted conflict, never an
//! overwrite. Files created through the mount still get id-shaped keys — read
//! the module doc for why that needs no second path-to-key rule.
//!
//! ## what this crate is not
//!
//! - no timers and no threads: every entry point is an explicit call, and the
//!   long ones ([`discovery::rebuild`]) take the usual cancellation token;
//! - no policy about *when* discovery runs: the CLI decides, because "index
//!   the whole bucket" is a decision with a bill attached;
//! - no rewriting of existing entries: a rebuild imports what the index does
//!   not know yet and leaves the rest alone;
//! - no placement or rebalancing: [`federation`] stores what those crates decide,
//!   it does not decide for them.

#![warn(missing_docs)]

pub mod discovery;
mod entry;
pub mod error;
pub mod federation;
pub mod legacy_v2;
pub mod mirror;
pub mod pool;
pub mod pool_index;
pub mod restore;

pub use discovery::{RebuildOptions, RebuildProgress, RebuildReport, rebuild};
pub use entry::{CATALOG_FORMAT_VERSION, CatalogEntry, CatalogSnapshot, SNAPSHOT_FORMAT_VERSION};
pub use error::{CatalogError, Result};
pub use mirror::CatalogMirror;
pub use pool_index::{
    AdoptOutcome, AdoptResult, CatalogObject, PoolRebuildOptions, PoolRebuildProgress,
    PoolRebuildReport, adopt_object, rebuild_pool_index,
};
pub use restore::{RestoreReport, RestoreSource, restore};

/// `1 file` / `3 files`: the counts these reports print, spelled the way a
/// person reads them.
#[must_use]
pub fn count(n: u64, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}
