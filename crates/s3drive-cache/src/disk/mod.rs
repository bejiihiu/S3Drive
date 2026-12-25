//! L2 on disk: one file per block plus a text sidecar, with the resource
//! bookkeeping of those files delegated to `cachegirl`.
//!
//! Layout: `<cache root>/<INSTANCE_ID>/<NAMESPACE>/<fp>.bin` for the data,
//! `<fp>.meta` beside it, where `fp` is the BLAKE3 fingerprint of the block
//! key. The directory shape is not ours to pick -- cachegirl materializes a
//! file resource at `root/<instance>/<namespace>/<name>` and hands back that
//! path -- so the cache adopts the crate's convention instead of writing
//! data the registry does not know about. Writes stay atomic (tmp file in
//! the same dir, sync, rename over), so a crash mid-write leaves either the
//! old block or a stray tmp -- never a torn block under the real name. The
//! sidecar carries the key, the block length, its BLAKE3 hex and the
//! dirty/pinned flags; reads verify the hash and treat a mismatch as a miss
//! (files deleted, counter bumped), never as data.
//!
//! Division of labour:
//!
//! - **cachegirl owns** the registration of every block file (one resource
//!   per file, created through the namespace so the registry sees it),
//!   leases ("While at least one lease is held, the resource cannot be
//!   physically deleted" -- docs.rs, verbatim), instance-scoped crash
//!   recovery with a fixed instance id, and the blocking-pool offload of
//!   the filesystem calls (`AsyncNamespace`).
//! - **this crate keeps** the BLAKE3 sidecars and the read-path verify,
//!   the atomic tmp+rename write, and the LRU eviction with a byte budget
//!   that is hard for clean blocks and best effort under protection,
//!   because that is a cache-shaped policy: cachegirl's cleanup is
//!   TTL/priority driven and runs when the application asks for it.
//!
//! What is deliberately *not* delegated:
//!
//! - **The byte quota.** cachegirl's quota is checked at creation against
//!   the requested size, and the file create path passes no size hint, so
//!   `NamespaceQuota` cannot refuse an oversized block. The budget stays
//!   ours: insert-driven eviction, exact byte total, hard for clean blocks
//!   and best effort under protection -- dirty and pinned are never touched.
//! - **Cleanup passes.** We never call `cleanup_expired`; nothing here runs
//!   on a timer. Eviction on insert is the only reclaimer.
//! - **The index.** A plain `HashMap` under an `RwLock`, rebuilt by
//!   scanning sidecars at open -- O(entries) startup, hashes verify lazily
//!   on read. With hundreds of thousands of blocks that scan stops being
//!   cute; the persistent index is the metadata crate's wave. Recorded
//!   debt, deliberately not solved here so the crate stays usable
//!   standalone.
//!
//! Persistence across restarts: the sidecar is the source of truth for
//! key/len/hash/flags, so dirty and pinned state survives a crash with no
//! registry at all. cachegirl's instance id is fixed, which keeps our
//! directory "the current instance" -- recovery never removes it, while it
//! does reclaim instance dirs left behind by other crashed runs.
//! Registrations themselves are per-process: cachegirl mints a resource
//! handle only in its own create path, so blocks adopted from a previous
//! run's sidecars are served and evicted normally but carry no lease until
//! the block is written again.
//!
//! Where each piece lives: `entry` is a block record and its sidecar, `io`
//! the read/write/remove paths, `evict` the LRU budget, `pin` the offline
//! pin/unpin pass a command line runs without an engine, `scan` both the
//! startup index rebuild and the offline inspect/clear reports, `resource`
//! the cachegirl seam.

mod entry;
mod evict;
mod io;
mod layout;
mod pin;
mod resource;
mod scan;

#[cfg(test)]
mod tests;

pub use pin::{PinAction, PinReport, pin_file_blocks_in_dir};
pub use scan::{CacheClearReport, CacheDirReport, clear_cache_dir_clean, inspect_cache_dir};

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use cachegirl::{AsyncNamespace, AsyncTempManager, Registry};

use crate::error::CacheError;
use crate::key::BlockKey;
use crate::metrics::CacheMetrics;

use entry::{DiskEntry, DiskIndex};

/// Instance id for the cachegirl manager. Fixed on purpose: the cache
/// directory has to stay "the current instance" across restarts, which is
/// what makes startup recovery leave our staged data alone while it still
/// reclaims instance dirs left behind by other (crashed) ids.
const INSTANCE_ID: &str = "s3drive-cache-v1";

/// The single cachegirl namespace all block files live in.
const NAMESPACE: &str = "blocks";

/// Where a cache root keeps the block files: cachegirl materializes the
/// `blocks` namespace at `<root>/<INSTANCE_ID>/blocks/`, so inspection reads
/// exactly the files the engine writes.
fn blocks_dir(root: &Path) -> PathBuf {
    root.join(INSTANCE_ID).join(NAMESPACE)
}

/// The disk layer. Cheap to share behind `Arc`; all mutating methods take
/// `&self` and lock internally for short, IO-free critical sections.
pub(crate) struct DiskCache {
    data_dir: PathBuf,
    capacity_bytes: u64,
    index: RwLock<DiskIndex>,
    access_seq: AtomicU64,
    manager: AsyncTempManager,
    namespace: AsyncNamespace,
    registry: Arc<Registry>,
    metrics: Arc<CacheMetrics>,
}

impl DiskCache {
    /// Open (create if needed) the cache rooted at `root`. cachegirl runs
    /// recovery with `OnStartup`: instance dirs whose lock names a dead
    /// process (or an aged lockless dir) are reclaimed; ours -- under the
    /// fixed [`INSTANCE_ID`] -- never is, so staged dirty data survives.
    ///
    /// `block_size` is part of the layout, not a runtime preference: block
    /// files are named by index, so a directory written with another size
    /// describes different offsets. Such a directory is dropped first (see the
    /// `layout` module) -- its blocks are re-downloadable, and a wrong block is
    /// not.
    pub(crate) async fn open(
        root: impl Into<PathBuf>,
        capacity_bytes: u64,
        block_size: u64,
        metrics: Arc<CacheMetrics>,
    ) -> Result<Self, CacheError> {
        let root = root.into();
        layout::prepare(&root, block_size).await?;
        let manager = resource::open_manager(root).await?;
        let data_dir = manager.root().join(INSTANCE_ID).join(NAMESPACE);
        tokio::fs::create_dir_all(&data_dir).await?;
        let (namespace, registry) = resource::open_namespace(&manager).await?;
        let cache = Self {
            data_dir,
            capacity_bytes,
            index: RwLock::new(DiskIndex::default()),
            access_seq: AtomicU64::new(0),
            manager,
            namespace,
            registry,
            metrics,
        };
        cache.scan().await?;
        Ok(cache)
    }

    /// Clean shutdown: drop the instance lock file. The instance directory
    /// itself stays -- the cache is persistent by design.
    fn shutdown(&self) {
        // sync on purpose: this runs from `Drop`, where there is no future
        // to await, and all it does is unlink one lock file
        let _ = self.manager.as_inner().shutdown();
    }

    pub(crate) fn data_path(&self, key: &BlockKey) -> PathBuf {
        self.data_dir.join(format!("{}.bin", key.fingerprint()))
    }

    fn meta_path(&self, key: &BlockKey) -> PathBuf {
        self.data_dir.join(format!("{}.meta", key.fingerprint()))
    }

    /// The cachegirl resource name for a block's data file.
    fn resource_name(key: &BlockKey) -> String {
        format!("{}.bin", key.fingerprint())
    }

    fn read_index(&self) -> RwLockReadGuard<'_, DiskIndex> {
        self.index.read().unwrap_or_else(|p| p.into_inner())
    }

    fn write_index(&self) -> RwLockWriteGuard<'_, DiskIndex> {
        self.index.write().unwrap_or_else(|p| p.into_inner())
    }

    fn next_seq(&self) -> u64 {
        self.access_seq.fetch_add(1, Ordering::Relaxed) + 1
    }

    fn take_entry(&self, key: &BlockKey) -> Option<DiskEntry> {
        self.write_index().take(key)
    }

    pub(crate) fn contains(&self, key: &BlockKey) -> bool {
        self.read_index().map.contains_key(key)
    }

    /// `(dirty, pinned, len)` for a key, if indexed.
    pub(crate) fn peek(&self, key: &BlockKey) -> Option<(bool, bool, u64)> {
        self.read_index()
            .map
            .get(key)
            .map(|e| (e.dirty, e.pinned, e.len))
    }

    pub(crate) fn total_bytes(&self) -> u64 {
        self.read_index().total_bytes
    }

    /// Disk bytes held by pinned blocks.
    pub(crate) fn pinned_bytes(&self) -> u64 {
        self.read_index()
            .map
            .values()
            .filter(|entry| entry.pinned)
            .map(|entry| entry.len)
            .sum()
    }

    /// Every key the index holds for one file, whatever revision it was
    /// minted for. Pinning and unpinning are about "this file", so a block
    /// cached under an older revision is included: it is on the user's disk
    /// either way.
    pub(crate) fn keys_of_file(&self, file_id: s3drive_core::FileId) -> Vec<BlockKey> {
        self.read_index()
            .map
            .keys()
            .filter(|key| key.file_id() == file_id)
            .cloned()
            .collect()
    }

    pub(crate) fn entry_count(&self) -> usize {
        self.read_index().map.len()
    }

    pub(crate) fn touch(&self, key: &BlockKey) {
        let seq = self.next_seq();
        if let Some(entry) = self.write_index().map.get_mut(key) {
            entry.last_access = seq;
        }
    }
}

impl Drop for DiskCache {
    /// Close the cachegirl instance when the cache goes away: the lock file
    /// must not survive a clean teardown. Failure here is not worth a panic
    /// -- the next open overwrites the lock anyway.
    fn drop(&mut self) {
        self.shutdown();
    }
}
