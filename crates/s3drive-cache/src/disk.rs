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

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::SystemTime;

use bytes::Bytes;
use cachegirl::{
    AsyncNamespace, AsyncTempManager, CreateOptions, FileResource, Ownership, RecoveryPolicy,
    Registry,
};
use s3drive_core::{Etag, FileId};
use tokio::io::AsyncWriteExt;

use crate::error::CacheError;
use crate::key::BlockKey;
use crate::metrics::CacheMetrics;

/// Instance id for the cachegirl manager. Fixed on purpose: the cache
/// directory has to stay "the current instance" across restarts, which is
/// what makes startup recovery leave our staged data alone while it still
/// reclaims instance dirs left behind by other (crashed) ids.
const INSTANCE_ID: &str = "s3drive-cache-v1";

/// The single cachegirl namespace all block files live in.
const NAMESPACE: &str = "blocks";

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone)]
struct DiskEntry {
    len: u64,
    blake3_hex: String,
    dirty: bool,
    pinned: bool,
    last_access: u64,
    /// cachegirl handle for a block this run registered. Adopted blocks
    /// (indexed from a previous run's sidecar) have none: the crate mints
    /// handles only in its own create path, and re-creating over an
    /// existing file is refused by design.
    resource: Option<FileResource>,
}

#[derive(Debug, Default)]
struct DiskIndex {
    map: HashMap<BlockKey, DiskEntry>,
    total_bytes: u64,
}

impl DiskIndex {
    /// Insert an entry, keeping the byte total honest on overwrite.
    fn insert(&mut self, key: BlockKey, entry: DiskEntry) {
        self.total_bytes = self.total_bytes.saturating_add(entry.len);
        if let Some(previous) = self.map.insert(key, entry) {
            self.total_bytes = self.total_bytes.saturating_sub(previous.len);
        }
    }

    /// Remove an entry and take its bytes off the total.
    fn take(&mut self, key: &BlockKey) -> Option<DiskEntry> {
        let entry = self.map.remove(key)?;
        self.total_bytes = self.total_bytes.saturating_sub(entry.len);
        Some(entry)
    }
}

/// What a parsed sidecar says.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedMeta {
    key: BlockKey,
    len: u64,
    blake3_hex: String,
    dirty: bool,
    pinned: bool,
}

fn format_sidecar(key: &BlockKey, len: u64, blake3_hex: &str, dirty: bool, pinned: bool) -> String {
    let flags = match (dirty, pinned) {
        (true, true) => "dirty,pinned",
        (true, false) => "dirty",
        (false, true) => "pinned",
        (false, false) => "-",
    };
    format!(
        "v=1\nfile_id={}\netag={}\nversion_id={}\nblock_index={}\nlen={len}\nblake3={blake3_hex}\nflags={flags}\n",
        key.file_id(),
        key.etag().map_or("", |e| e.as_str()),
        key.version_id().unwrap_or(""),
        key.block_index(),
    )
}

fn parse_sidecar(text: &str) -> Option<ParsedMeta> {
    let mut file_id = None;
    let mut etag: Option<Option<Etag>> = None;
    let mut version_id: Option<Option<String>> = None;
    let mut block_index = None;
    let mut len = None;
    let mut blake3_hex: Option<String> = None;
    let mut dirty = false;
    let mut pinned = false;
    for line in text.lines() {
        let Some((name, value)) = line.split_once('=') else {
            continue;
        };
        match name {
            "file_id" => {
                file_id = Some(FileId::from_uuid(uuid::Uuid::parse_str(value).ok()?));
            }
            "etag" => {
                etag = Some(if value.is_empty() {
                    None
                } else {
                    Some(Etag::new(value).ok()?)
                });
            }
            "version_id" => {
                version_id = Some(if value.is_empty() {
                    None
                } else {
                    Some(value.to_owned())
                });
            }
            "block_index" => block_index = Some(value.parse::<u64>().ok()?),
            "len" => len = Some(value.parse::<u64>().ok()?),
            "blake3" => {
                let hex = value.trim().to_ascii_lowercase();
                if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return None;
                }
                blake3_hex = Some(hex);
            }
            "flags" => {
                for flag in value.split(',') {
                    match flag {
                        "dirty" => dirty = true,
                        "pinned" => pinned = true,
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    Some(ParsedMeta {
        key: BlockKey::new(
            file_id?,
            s3drive_core::Revision {
                etag: etag?,
                version_id: version_id?,
            },
            block_index?,
        ),
        len: len?,
        blake3_hex: blake3_hex?,
        dirty,
        pinned,
    })
}

async fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), CacheError> {
    let parent = path.parent().ok_or_else(|| {
        CacheError::InvalidRequest(format!("path {} has no parent", path.display()))
    })?;
    let file_name = path
        .file_name()
        .map_or_else(|| "block".to_owned(), |n| n.to_string_lossy().into_owned());
    let tmp = parent.join(format!(
        "{file_name}.tmp-{}-{}",
        std::process::id(),
        TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    {
        let mut file = tokio::fs::File::create(&tmp).await?;
        file.write_all(bytes).await?;
        file.sync_all().await?;
    }
    // rename over an existing destination fails on windows, so replace
    // explicitly: unlink, then rename. The brief gap is fine -- readers
    // treat a missing file as a miss and in-process writers are serialised
    // by the caller holding the key's flight/index lock discipline.
    match tokio::fs::rename(&tmp, path).await {
        Ok(()) => Ok(()),
        Err(first) => {
            let _ = tokio::fs::remove_file(path).await;
            tokio::fs::rename(&tmp, path)
                .await
                .map_err(|_| CacheError::Io(first))
        }
    }
}

async fn remove_quietly(path: &Path) {
    let _ = tokio::fs::remove_file(path).await;
}

/// Map a cachegirl error onto the cache error type. Registration, lease and
/// backend failures are bookkeeping problems, not fetch failures, so they
/// land in the internal variant with the crate's message preserved.
fn internal(e: cachegirl::Error) -> CacheError {
    CacheError::Internal(e.to_string())
}

/// What came of trying to unlink one block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Freed {
    /// Record gone, physical files unlinked.
    Removed,
    /// A lease held the file: nothing was touched, the record went
    /// `PendingCleanup` and the block stays where it is.
    Deferred,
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
    pub(crate) async fn open(
        root: impl Into<PathBuf>,
        capacity_bytes: u64,
        metrics: Arc<CacheMetrics>,
    ) -> Result<Self, CacheError> {
        let manager = AsyncTempManager::builder()
            .root(root.into())
            .create_if_missing(true)
            .instance_id(INSTANCE_ID)
            .recovery_policy(RecoveryPolicy::OnStartup)
            .cleanup_on_start(true)
            .build()
            .await
            .map_err(internal)?;
        let data_dir = manager.root().join(INSTANCE_ID).join(NAMESPACE);
        tokio::fs::create_dir_all(&data_dir).await?;
        let namespace = manager.namespace(NAMESPACE).await.map_err(internal)?;
        let registry = manager.registry();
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

    pub(crate) fn entry_count(&self) -> usize {
        self.read_index().map.len()
    }

    pub(crate) fn touch(&self, key: &BlockKey) {
        let seq = self.next_seq();
        if let Some(entry) = self.write_index().map.get_mut(key) {
            entry.last_access = seq;
        }
    }

    /// Read and verify one block. Corruption (hash or length mismatch) is a
    /// miss with the files deleted and the counter bumped -- never an
    /// error, never the bad bytes.
    ///
    /// A lease is taken for the duration of the read, which is what makes
    /// insert-driven eviction stand down instead of unlink the file from
    /// under us (see [`Self::free_entry`]).
    pub(crate) async fn get(&self, key: &BlockKey) -> Result<Option<Bytes>, CacheError> {
        let (expected, _lease) = {
            let index = self.read_index();
            let Some(entry) = index.map.get(key) else {
                return Ok(None);
            };
            let lease = entry.resource.as_ref().and_then(|r| r.acquire().ok());
            ((entry.len, entry.blake3_hex.clone()), lease)
        };
        let path = self.data_path(key);
        let bytes = match tokio::fs::read(&path).await {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                self.take_entry(key);
                return Ok(None);
            }
            Err(e) => return Err(CacheError::Io(e)),
        };
        let actual_hex = blake3::hash(&bytes).to_hex().to_string();
        if actual_hex != expected.1 || bytes.len() as u64 != expected.0 {
            self.metrics.hash_failure();
            self.remove(key).await?;
            return Ok(None);
        }
        self.touch(key);
        Ok(Some(Bytes::from(bytes)))
    }

    /// Atomically store one block (data file first, sidecar second; a crash
    /// between them leaves an orphan the next scan deletes) and register
    /// the data file with cachegirl.
    pub(crate) async fn put(
        &self,
        key: &BlockKey,
        data: &[u8],
        dirty: bool,
        pinned: bool,
    ) -> Result<(), CacheError> {
        let len = data.len() as u64;
        if len > self.capacity_bytes {
            return Err(CacheError::BlockTooLarge {
                key: key.clone(),
                len: data.len(),
                limit: self.capacity_bytes,
            });
        }
        let hex = blake3::hash(data).to_hex().to_string();
        let path = self.data_path(key);
        let previous = self.take_entry(key);
        let (registered, freshly_registered) = match previous.and_then(|entry| entry.resource) {
            // Already registered by this run: the name is ours, rewrite in
            // place and keep the handle (a reader mid-lease keeps its file).
            Some(resource) => (resource, false),
            None => {
                // First write here, or a block adopted from a previous run:
                // cachegirl creates with create_new, so the path has to be
                // free before it can be handed to the registry.
                remove_quietly(&path).await;
                (self.register(key).await?, true)
            }
        };
        // Bookkeeping from here on: a failure must not leave a live record
        // pointing at half a block, so a registration made just now is
        // rolled back. An older block is left for the read-path verify.
        let finished = async {
            write_atomic(&path, data).await?;
            self.namespace
                .refresh_size(registered.id())
                .await
                .map_err(internal)?;
            let sidecar = format_sidecar(key, len, &hex, dirty, pinned);
            write_atomic(&self.meta_path(key), sidecar.as_bytes()).await
        }
        .await;
        if let Err(e) = finished {
            if freshly_registered {
                let _ = self.namespace.release(registered.id()).await;
                remove_quietly(&path).await;
                remove_quietly(&self.meta_path(key)).await;
            }
            return Err(e);
        }
        let seq = self.next_seq();
        self.write_index().insert(
            key.clone(),
            DiskEntry {
                len,
                blake3_hex: hex,
                dirty,
                pinned,
                last_access: seq,
                resource: Some(registered),
            },
        );
        Ok(())
    }

    /// Create (and register) the block's data file, checking that cachegirl
    /// really put it where the rest of this module looks for it.
    async fn register(&self, key: &BlockKey) -> Result<FileResource, CacheError> {
        let resource = self
            .namespace
            .create_file_with(
                &Self::resource_name(key),
                CreateOptions::new().ownership(Ownership::Leased),
            )
            .await
            .map_err(internal)?;
        let expected = self.data_path(key);
        if resource.path() != expected {
            let placed = resource.path().to_path_buf();
            let _ = self.namespace.release(resource.id()).await;
            return Err(CacheError::Internal(format!(
                "cachegirl placed the block at {} where the cache expects {}",
                placed.display(),
                expected.display()
            )));
        }
        Ok(resource)
    }

    /// Update dirty/pinned flags and persist them in the sidecar. Returns
    /// whether the key was present at all.
    pub(crate) async fn set_flags(
        &self,
        key: &BlockKey,
        dirty: Option<bool>,
        pinned: Option<bool>,
    ) -> Result<bool, CacheError> {
        let current = {
            let index = self.read_index();
            let Some(entry) = index.map.get(key) else {
                return Ok(false);
            };
            (
                entry.len,
                entry.blake3_hex.clone(),
                entry.dirty,
                entry.pinned,
            )
        };
        let new_dirty = dirty.unwrap_or(current.2);
        let new_pinned = pinned.unwrap_or(current.3);
        if new_dirty != current.2 || new_pinned != current.3 {
            let meta = format_sidecar(key, current.0, &current.1, new_dirty, new_pinned);
            write_atomic(&self.meta_path(key), meta.as_bytes()).await?;
            if let Some(entry) = self.write_index().map.get_mut(key) {
                entry.dirty = new_dirty;
                entry.pinned = new_pinned;
            }
        }
        Ok(true)
    }

    /// Remove unconditionally (the caller already decided this key goes).
    /// Explicit invalidation outranks a lease: the block is gone as far as
    /// callers are concerned, so the files are unlinked either way.
    pub(crate) async fn remove(&self, key: &BlockKey) -> Result<bool, CacheError> {
        let entry = self.take_entry(key);
        if let Some(resource) = entry.as_ref().and_then(|e| e.resource.as_ref()) {
            // Best effort: a deferred release only leaves a stale record
            // behind, and nothing in this crate runs a cleanup pass that
            // could act on it.
            let _ = self.namespace.release(resource.id()).await;
        }
        remove_quietly(&self.data_path(key)).await;
        remove_quietly(&self.meta_path(key)).await;
        Ok(entry.is_some())
    }

    /// Unregister one block and unlink its files. cachegirl refuses to
    /// delete a resource while a lease is held, and that verdict is
    /// respected here: a block being read stays put until the read is done.
    async fn free_entry(&self, key: &BlockKey, entry: &DiskEntry) -> Result<Freed, CacheError> {
        if let Some(resource) = &entry.resource {
            let destroyed = self
                .namespace
                .release(resource.id())
                .await
                .map_err(internal)?;
            if !destroyed && self.registry.get(resource.id()).is_ok() {
                return Ok(Freed::Deferred);
            }
        }
        remove_quietly(&self.data_path(key)).await;
        remove_quietly(&self.meta_path(key)).await;
        Ok(Freed::Removed)
    }

    /// Evict least-recently-used clean, unpinned blocks until the tracked
    /// size fits the budget or nothing evictable is left. Runs on insert
    /// only -- no timer, no background thread, ever.
    pub(crate) async fn evict_to_budget(&self) -> Result<usize, CacheError> {
        let candidates: Vec<(u64, BlockKey)> = {
            let index = self.read_index();
            if index.total_bytes <= self.capacity_bytes {
                return Ok(0);
            }
            let mut candidates: Vec<(u64, BlockKey)> = index
                .map
                .iter()
                .filter(|(_, e)| !e.dirty && !e.pinned)
                .map(|(k, e)| (e.last_access, k.clone()))
                .collect();
            candidates.sort_by_key(|(seq, _)| *seq);
            candidates
        };
        let mut evicted = 0;
        for (_, key) in candidates {
            if self.read_index().total_bytes <= self.capacity_bytes {
                break;
            }
            let Some(entry) = self.take_entry(&key) else {
                continue;
            };
            match self.free_entry(&key, &entry).await {
                Ok(Freed::Removed) => {
                    evicted += 1;
                    self.metrics.eviction();
                }
                Ok(Freed::Deferred) => {
                    // someone is reading it: put it back, a later insert
                    // gets another chance
                    self.write_index().insert(key, entry);
                }
                Err(e) => {
                    self.write_index().insert(key, entry);
                    return Err(e);
                }
            }
        }
        Ok(evicted)
    }

    /// Rebuild the index from disk. Sidecars are trusted for size/flags/
    /// hash; data hashes verify lazily on read. Anything malformed,
    /// orphaned or tmp is deleted. O(entries) -- see the module docs.
    ///
    /// Blocks adopted from a previous run are indexed without a cachegirl
    /// handle: they are served and evicted exactly like fresh ones, just
    /// unregistered until the block is written again.
    async fn scan(&self) -> Result<(), CacheError> {
        let mut found: Vec<(SystemTime, BlockKey, DiskEntry)> = Vec::new();
        match scan_dir(&self.data_dir, &mut found).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(CacheError::Io(e)),
        }
        found.sort_by_key(|(mtime, _, _)| *mtime);
        let mut index = self.write_index();
        for (seq, (_, key, entry)) in found.into_iter().enumerate() {
            index.insert(
                key,
                DiskEntry {
                    // oldest mtime first, so LRU order survives a restart
                    last_access: seq as u64 + 1,
                    ..entry
                },
            );
        }
        self.access_seq
            .store(index.map.len() as u64, Ordering::Relaxed);
        Ok(())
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

/// Snapshot of a cache directory read straight off disk, without opening an
/// engine (an engine needs a fetcher and block config just to answer "what
/// is in here"). This scan is read-only -- unlike [`DiskCache::scan`] it
/// never deletes orphans, it only counts them, so an operator can look
/// before anything is cleaned up.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CacheDirReport {
    /// Whether the cache root existed at all.
    pub exists: bool,
    /// Valid `.meta`+`.bin` pairs (sidecar parses, fingerprint matches the
    /// file stem, data length matches the sidecar).
    pub entries: usize,
    /// Valid entries that are neither dirty nor pinned.
    pub clean_entries: usize,
    /// Valid entries flagged dirty (staged data, never evictable).
    pub dirty_entries: usize,
    /// Valid entries flagged pinned. An entry that is both counts here and
    /// in `dirty_entries`.
    pub pinned_entries: usize,
    /// `.meta` files that failed validation (unparseable sidecar, stem
    /// mismatch, missing data file, or length mismatch).
    pub malformed_entries: usize,
    /// `.bin` files with no `.meta` beside them.
    pub orphan_data_files: usize,
    /// Sum of every `.bin` file size in the block directory (the actual data
    /// bytes on disk; sidecars are not counted).
    pub total_bytes: u64,
    /// Data bytes belonging to valid clean entries.
    pub clean_bytes: u64,
    /// Data bytes belonging to valid dirty-or-pinned entries.
    pub protected_bytes: u64,
}

/// Outcome of [`clear_cache_dir_clean`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CacheClearReport {
    /// Clean valid entries whose files were removed.
    pub removed_entries: usize,
    /// Data bytes freed (sum of the removed entries' data lengths).
    pub removed_bytes: u64,
    /// Valid dirty/pinned entries deliberately left untouched.
    pub skipped_protected: usize,
    /// Malformed entries deliberately left untouched for inspection.
    pub skipped_malformed: usize,
}

struct CollectedEntry {
    meta_path: PathBuf,
    data_path: PathBuf,
    parsed: Option<ParsedMeta>,
    data_len: u64,
}

/// Where a cache root keeps the block files: cachegirl materializes the
/// `blocks` namespace at `<root>/<INSTANCE_ID>/blocks/`, so inspection reads
/// exactly the files the engine writes.
fn blocks_dir(root: &Path) -> PathBuf {
    root.join(INSTANCE_ID).join(NAMESPACE)
}

fn collect_cache_dir(root: &Path) -> Result<(CacheDirReport, Vec<CollectedEntry>), CacheError> {
    let mut report = CacheDirReport::default();
    if !root.exists() {
        return Ok((report, Vec::new()));
    }
    report.exists = true;
    let blocks = blocks_dir(root);
    if !blocks.exists() {
        return Ok((report, Vec::new()));
    }
    let mut collected = Vec::new();
    let mut files: Vec<PathBuf> = Vec::new();
    for entry in std::fs::read_dir(&blocks)? {
        files.push(entry?.path());
    }
    files.sort();
    let meta_stems: HashSet<String> = files
        .iter()
        .filter(|p| p.extension().is_some_and(|e| e == "meta"))
        .filter_map(|p| p.file_stem().map(|s| s.to_string_lossy().into_owned()))
        .collect();
    for path in &files {
        if path.extension().is_some_and(|e| e == "bin") {
            let len = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
            report.total_bytes += len;
            let stem = path
                .file_stem()
                .map_or_else(String::new, |s| s.to_string_lossy().into_owned());
            if !meta_stems.contains(&stem) {
                report.orphan_data_files += 1;
            }
        }
    }
    for meta_path in files
        .iter()
        .filter(|p| p.extension().is_some_and(|e| e == "meta"))
    {
        let stem = meta_path
            .file_stem()
            .map_or_else(String::new, |s| s.to_string_lossy().into_owned());
        let data_path = meta_path.with_extension("bin");
        let parsed = std::fs::read_to_string(meta_path)
            .ok()
            .and_then(|text| parse_sidecar(&text));
        let data_len = std::fs::metadata(&data_path).map(|m| m.len()).unwrap_or(0);
        let entry = CollectedEntry {
            meta_path: meta_path.clone(),
            data_path,
            parsed,
            data_len,
        };
        let classification = entry.parsed.as_ref().and_then(|parsed| {
            let valid = parsed.key.fingerprint() == stem
                && entry.data_path.exists()
                && entry.data_len == parsed.len;
            valid.then_some((parsed.len, parsed.dirty, parsed.pinned))
        });
        match classification {
            Some((len, dirty, pinned)) => {
                report.entries += 1;
                if dirty || pinned {
                    report.protected_bytes += len;
                    if dirty {
                        report.dirty_entries += 1;
                    }
                    if pinned {
                        report.pinned_entries += 1;
                    }
                } else {
                    report.clean_entries += 1;
                    report.clean_bytes += len;
                }
            }
            None => report.malformed_entries += 1,
        }
        collected.push(entry);
    }
    Ok((report, collected))
}

/// Read-only statistics for the cache rooted at `root` -- the same directory
/// [`DiskCache::open`] takes, whose block files live one level down under
/// `<root>/<INSTANCE_ID>/blocks/`. Missing roots report `exists: false` with
/// zeroes instead of an error -- an empty cache is a normal state.
pub fn inspect_cache_dir(root: impl AsRef<Path>) -> Result<CacheDirReport, CacheError> {
    Ok(collect_cache_dir(root.as_ref())?.0)
}

/// Remove every valid clean entry under `root` and nothing else. Dirty
/// (staged, not yet uploaded) and pinned blocks are left exactly as they
/// are, and malformed entries are left for a human to look at -- clearing a
/// cache must never be how staged user data gets lost.
///
/// No engine needs to be open for this, and a live one is not corrupted by
/// it: cachegirl's registry is per-process bookkeeping, the deleted blocks
/// simply read as misses there. Staged work is the only thing that would be
/// unrecoverable, and it is exactly what the dirty/pinned check spares.
pub fn clear_cache_dir_clean(root: impl AsRef<Path>) -> Result<CacheClearReport, CacheError> {
    let (_report, entries) = collect_cache_dir(root.as_ref())?;
    let mut clear = CacheClearReport::default();
    for entry in entries {
        let Some(parsed) = entry.parsed.as_ref() else {
            clear.skipped_malformed += 1;
            continue;
        };
        let stem = entry
            .meta_path
            .file_stem()
            .map_or_else(String::new, |s| s.to_string_lossy().into_owned());
        let valid = parsed.key.fingerprint() == stem
            && entry.data_path.exists()
            && entry.data_len == parsed.len;
        if !valid {
            clear.skipped_malformed += 1;
            continue;
        }
        if parsed.dirty || parsed.pinned {
            clear.skipped_protected += 1;
            continue;
        }
        match std::fs::remove_file(&entry.meta_path) {
            Ok(()) => {
                clear.removed_entries += 1;
                clear.removed_bytes += parsed.len;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(CacheError::Io(e)),
        }
        // Data goes second and best-effort: a leftover orphan .bin is
        // visible in the next inspect, a removed block is never half-back.
        let _ = std::fs::remove_file(&entry.data_path);
    }
    Ok(clear)
}

async fn scan_dir(
    dir: &Path,
    found: &mut Vec<(SystemTime, BlockKey, DiskEntry)>,
) -> std::io::Result<()> {
    let mut entries = tokio::fs::read_dir(dir).await?;
    let mut files: Vec<PathBuf> = Vec::new();
    while let Ok(Some(entry)) = entries.next_entry().await {
        files.push(entry.path());
    }
    let meta_stems: std::collections::HashSet<String> = files
        .iter()
        .filter(|p| p.extension().is_some_and(|e| e == "meta"))
        .filter_map(|p| p.file_stem().map(|s| s.to_string_lossy().into_owned()))
        .collect();
    for path in &files {
        let name = path
            .file_name()
            .map_or_else(String::new, |n| n.to_string_lossy().into_owned());
        if name.contains(".tmp-") {
            remove_quietly(path).await;
            continue;
        }
        if path.extension().is_some_and(|e| e == "bin") {
            let stem = path
                .file_stem()
                .map_or_else(String::new, |s| s.to_string_lossy().into_owned());
            if !meta_stems.contains(&stem) {
                remove_quietly(path).await;
            }
        }
    }
    for meta_path in files
        .iter()
        .filter(|p| p.extension().is_some_and(|e| e == "meta"))
    {
        let stem = meta_path
            .file_stem()
            .map_or_else(String::new, |s| s.to_string_lossy().into_owned());
        let data_path = meta_path.with_extension("bin");
        let parsed = match tokio::fs::read_to_string(meta_path).await {
            Ok(text) => parse_sidecar(&text),
            Err(_) => None,
        };
        let valid = parsed.as_ref().is_some_and(|p| p.key.fingerprint() == stem);
        let Some(parsed) = parsed.filter(|_| valid) else {
            remove_quietly(meta_path).await;
            remove_quietly(&data_path).await;
            continue;
        };
        let Ok(meta) = tokio::fs::metadata(&data_path).await else {
            remove_quietly(meta_path).await;
            continue;
        };
        if meta.len() != parsed.len {
            remove_quietly(meta_path).await;
            remove_quietly(&data_path).await;
            continue;
        }
        let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        found.push((
            mtime,
            parsed.key,
            DiskEntry {
                len: parsed.len,
                blake3_hex: parsed.blake3_hex,
                dirty: parsed.dirty,
                pinned: parsed.pinned,
                last_access: 0,
                resource: None,
            },
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::metrics::CacheMetrics as Metrics;
    use s3drive_core::FileId;

    fn key(etag: &str, idx: u64) -> BlockKey {
        BlockKey::new(
            FileId::from_uuid(uuid::Uuid::from_bytes([7u8; 16])),
            s3drive_core::Revision::from_etag(Etag::new(etag).unwrap()),
            idx,
        )
    }

    fn root() -> PathBuf {
        std::env::temp_dir().join(format!("s3drive-disk-test-{}", FileId::new_v7()))
    }

    fn metrics() -> Arc<Metrics> {
        Arc::new(Metrics::default())
    }

    #[test]
    fn sidecar_roundtrips() {
        let k = key("\"etag-1\"", 5);
        let hex = blake3::hash(b"payload").to_hex().to_string();
        let text = format_sidecar(&k, 7, &hex, true, false);
        let parsed = parse_sidecar(&text).unwrap();
        assert_eq!(parsed.key, k);
        assert_eq!(parsed.len, 7);
        assert_eq!(parsed.blake3_hex, hex);
        assert!(parsed.dirty && !parsed.pinned);
    }

    #[test]
    fn sidecar_rejects_garbage() {
        assert!(parse_sidecar("").is_none());
        assert!(parse_sidecar("file_id=not-a-uuid\n").is_none());
        assert!(parse_sidecar("blake3=xyz\n").is_none());
    }

    #[tokio::test]
    async fn cache_dir_report_counts_clean_dirty_and_pinned() {
        let root = std::env::temp_dir().join(format!("s3drive-inspect-test-{}", FileId::new_v7()));
        let metrics = Arc::new(Metrics::default());
        let disk = DiskCache::open(&root, 1024, metrics).await.unwrap();
        let clean = key("\"c\"", 0);
        let dirty = key("\"c\"", 1);
        let pinned = key("\"c\"", 2);
        disk.put(&clean, b"12345678", false, false).await.unwrap();
        disk.put(&dirty, b"12345678", true, false).await.unwrap();
        disk.put(&pinned, b"12345678", false, true).await.unwrap();

        let report = inspect_cache_dir(&root).unwrap();
        assert!(report.exists);
        assert_eq!(report.entries, 3);
        assert_eq!(report.clean_entries, 1);
        assert_eq!(report.dirty_entries, 1);
        assert_eq!(report.pinned_entries, 1);
        assert_eq!(report.malformed_entries, 0);
        assert_eq!(report.orphan_data_files, 0);
        assert_eq!(report.total_bytes, 24);
        assert_eq!(report.clean_bytes, 8);
        assert_eq!(report.protected_bytes, 16);

        let cleared = clear_cache_dir_clean(&root).unwrap();
        assert_eq!(cleared.removed_entries, 1);
        assert_eq!(cleared.removed_bytes, 8);
        assert_eq!(cleared.skipped_protected, 2);
        assert_eq!(cleared.skipped_malformed, 0);

        // dirty + pinned survive, the clean pair is gone.
        let after = inspect_cache_dir(&root).unwrap();
        assert_eq!(after.entries, 2);
        assert_eq!(after.clean_entries, 0);
        assert_eq!(after.orphan_data_files, 0);
        assert_eq!(after.total_bytes, 16);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn cache_dir_report_flags_orphans_and_garbage() {
        let root = std::env::temp_dir().join(format!("s3drive-inspect-bad-{}", FileId::new_v7()));
        let blocks = blocks_dir(&root);
        std::fs::create_dir_all(&blocks).unwrap();
        // .bin with no sidecar beside it.
        std::fs::write(blocks.join("deadbeef.bin"), b"orphan").unwrap();
        // sidecar that does not parse.
        std::fs::write(blocks.join("garbage.meta"), b"not a sidecar").unwrap();
        std::fs::write(blocks.join("garbage.bin"), b"x").unwrap();

        let report = inspect_cache_dir(&root).unwrap();
        assert_eq!(report.entries, 0);
        assert_eq!(report.orphan_data_files, 1);
        assert_eq!(report.malformed_entries, 1);
        assert_eq!(report.total_bytes, 7);

        // clearing leaves malformed entries alone for inspection.
        let cleared = clear_cache_dir_clean(&root).unwrap();
        assert_eq!(cleared.removed_entries, 0);
        assert_eq!(cleared.skipped_malformed, 1);
        assert!(blocks.join("garbage.meta").exists());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn cache_dir_report_on_missing_root_is_empty_not_error() {
        let root = std::env::temp_dir().join(format!("s3drive-inspect-none-{}", FileId::new_v7()));
        let report = inspect_cache_dir(&root).unwrap();
        assert!(!report.exists);
        assert_eq!(report.entries, 0);
        let cleared = clear_cache_dir_clean(&root).unwrap();
        assert_eq!(cleared.removed_entries, 0);
    }

    #[tokio::test]
    async fn put_get_evict_cycle() {
        let root = root();
        let disk = DiskCache::open(&root, 16, metrics()).await.unwrap();
        let a = key("\"a\"", 0);
        let b = key("\"a\"", 1);
        let c = key("\"a\"", 2);
        disk.put(&a, b"aaaaaaaa", false, false).await.unwrap();
        disk.put(&b, b"bbbbbbbb", true, false).await.unwrap();
        assert_eq!(
            disk.get(&a).await.unwrap().unwrap(),
            Bytes::from_static(b"aaaaaaaa")
        );
        disk.put(&c, b"cccccccc", false, false).await.unwrap();
        disk.evict_to_budget().await.unwrap();
        // a is LRU-clean, b is dirty -- the dirty binary must survive.
        assert!(disk.contains(&b));
        assert!(disk.total_bytes() <= 16);
        drop(disk);
        let _ = tokio::fs::remove_dir_all(&root).await;
    }

    #[tokio::test]
    async fn oversized_block_is_refused_before_touching_disk() {
        let root = root();
        // capacity smaller than the block about to be stored
        let disk = DiskCache::open(&root, 8, metrics()).await.unwrap();
        let big = key("\"q\"", 0);
        let err = disk.put(&big, b"way-too-long-payload", false, false).await;
        assert!(matches!(err, Err(CacheError::BlockTooLarge { .. })));
        assert_eq!(disk.entry_count(), 0);
        drop(disk);
        let _ = tokio::fs::remove_dir_all(&root).await;
    }

    #[tokio::test]
    async fn shutdown_then_reopen_adopts_sidecars() {
        let root = root();
        {
            let disk = DiskCache::open(&root, 64, metrics()).await.unwrap();
            disk.put(&key("\"r\"", 0), b"persist-me", true, false)
                .await
                .unwrap();
            drop(disk);
        }
        let disk2 = DiskCache::open(&root, 64, metrics()).await.unwrap();
        let (dirty, pinned, len) = disk2.peek(&key("\"r\"", 0)).unwrap();
        assert!(
            dirty && !pinned && len == 10,
            "sidecar flags must survive restart"
        );
        let data = disk2.get(&key("\"r\"", 0)).await.unwrap().unwrap();
        assert_eq!(data, Bytes::from_static(b"persist-me"));
        drop(disk2);
        let _ = tokio::fs::remove_dir_all(&root).await;
    }

    #[tokio::test]
    async fn rewrite_of_an_adopted_block_reregisters_it() {
        let root = root();
        let k = key("\"s\"", 0);
        {
            let disk = DiskCache::open(&root, 64, metrics()).await.unwrap();
            disk.put(&k, b"first-write", false, false).await.unwrap();
            drop(disk);
        }
        // adopted: indexed, but the registration died with the process
        let disk2 = DiskCache::open(&root, 64, metrics()).await.unwrap();
        assert!(disk2.contains(&k));
        // rewriting has to free the name first -- cachegirl creates with
        // create_new and would refuse the existing path
        disk2.put(&k, b"second-write", true, false).await.unwrap();
        assert_eq!(
            disk2.get(&k).await.unwrap().unwrap(),
            Bytes::from_static(b"second-write")
        );
        assert!(disk2.peek(&k).unwrap().0, "flags follow the rewrite");
        drop(disk2);
        let _ = tokio::fs::remove_dir_all(&root).await;
    }

    #[tokio::test]
    async fn eviction_defers_a_block_held_by_a_reader() {
        let root = root();
        let disk = DiskCache::open(&root, 8, metrics()).await.unwrap();
        let a = key("\"t\"", 0);
        let b = key("\"t\"", 1);
        disk.put(&a, b"aaaaaaaa", false, false).await.unwrap();
        let lease = {
            let index = disk.read_index();
            index
                .map
                .get(&a)
                .and_then(|e| e.resource.as_ref())
                .expect("a registered block has a handle")
                .acquire()
                .expect("no destruction is in flight")
        };
        disk.put(&b, b"bbbbbbbb", false, false).await.unwrap();
        assert_eq!(
            disk.evict_to_budget().await.unwrap(),
            1,
            "the reader's block is skipped, the other clean block pays"
        );
        assert!(disk.contains(&a), "a leased block must not be evicted");
        assert!(disk.data_path(&a).is_file());
        assert!(!disk.contains(&b));
        assert_eq!(disk.total_bytes(), 8);

        // once the lease is gone the block is ordinary eviction fodder again
        drop(lease);
        let c = key("\"t\"", 2);
        disk.put(&c, b"cccccccc", false, false).await.unwrap();
        assert_eq!(disk.evict_to_budget().await.unwrap(), 1);
        assert!(
            !disk.contains(&a),
            "the LRU block goes once the lease is gone"
        );
        assert!(!disk.data_path(&a).is_file());
        assert_eq!(disk.total_bytes(), 8);
        drop(disk);
        let _ = tokio::fs::remove_dir_all(&root).await;
    }

    #[tokio::test]
    async fn invalidate_outranks_a_lease() {
        let root = root();
        let disk = DiskCache::open(&root, 64, metrics()).await.unwrap();
        let a = key("\"u\"", 0);
        disk.put(&a, b"aaaaaaaa", true, false).await.unwrap();
        let lease = {
            let index = disk.read_index();
            index
                .map
                .get(&a)
                .and_then(|e| e.resource.as_ref())
                .unwrap()
                .acquire()
                .unwrap()
        };
        assert!(disk.remove(&a).await.unwrap());
        assert!(!disk.contains(&a));
        assert!(
            !disk.data_path(&a).is_file(),
            "explicit removal is not deferred"
        );
        drop(lease);
        drop(disk);
        let _ = tokio::fs::remove_dir_all(&root).await;
    }
}
