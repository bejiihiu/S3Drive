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
//! ## The chunk catalog: the pool catalog of schema v3 ([`pool`])
//!
//! A storage pool is several buckets seen as one volume, so the map from a pool
//! file to its chunks and the pieces of their bytes is shared by every mount of
//! that pool and outlives them. It gets its own SQLite file and its own schema:
//! [`pool::PoolCatalog`], chunk-only since schema v3. [`pool::model`] holds one
//! row mapper per table and the enum spellings; the statement modules land on
//! top of it.
//!
//! ## Adopting catalog keys into a pool's index ([`pool_index`])
//!
//! A pool mount's tree is its own index; [`pool_index`] walks live
//! `chunk_files` rows and adopts foreign keys at their logical paths or refreshes
//! managed entries from the chunk catalog's size and revision.
//!
//! ## what this crate is not
//!
//! - no timers and no threads: every entry point is an explicit call, and the
//!   long ones ([`discovery::rebuild`]) take the usual cancellation token;
//! - no policy about *when* discovery runs: the CLI decides, because "index
//!   the whole bucket" is a decision with a bill attached;
//! - no rewriting of existing entries: a rebuild imports what the index does
//!   not know yet and leaves the rest alone;
//! - no placement or rebalancing: [`pool`] stores what those crates decide,
//!   it does not decide for them.

#![warn(missing_docs)]

pub mod discovery;
mod entry;
pub mod error;
pub mod legacy_v2;
pub mod mirror;
pub mod pool;
pub mod pool_index;
pub mod restore;

pub use discovery::{RebuildOptions, RebuildProgress, RebuildReport, rebuild};
pub use entry::{CATALOG_FORMAT_VERSION, CatalogEntry, CatalogSnapshot, SNAPSHOT_FORMAT_VERSION};
pub use error::{CatalogError, Result};
pub use mirror::CatalogMirror;
pub use pool::{PoolCatalog, PoolMeta};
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
