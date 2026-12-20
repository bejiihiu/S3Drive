//! L2 on disk: one file per block plus a text sidecar.
//!
//! Layout: `blocks/<fp[0..2]>/<fp>.bin` for data, `<fp>.meta` for the
//! sidecar, where `fp` is the BLAKE3 fingerprint of the block key. Writes
//! are atomic (tmp file in the same dir, sync, rename over), so a crash
//! mid-write leaves either the old block or a stray tmp file -- never a
//! torn block under the real name. The sidecar carries the key itself, the
//! block length, its BLAKE3 hex and the dirty/pinned flags; reads verify
//! the hash and treat a mismatch as a miss (file deleted, counter bumped),
//! never as data.
//!
//! The in-memory index at open is built by scanning the directory and
//! reading every sidecar -- O(entries) startup, no data hashing (hashes
//! verify lazily on read). With hundreds of thousands of cached blocks
//! that scan stops being cute; a persistent index is the metadata crate's
//! wave. Recorded debt, deliberately not solved by bolting on a second DB
//! here: this crate stays usable standalone and the scan is the honest
//! price until the SQLite index lands.
//!
//! Index choice: a plain `HashMap` under an `RwLock`, not moka. Eviction
//! here needs enumeration, per-entry dirty/pinned skipping and an exact
//! byte total; moka offers none of those (its size is an estimate and it
//! cannot be told to spare specific entries). LRU order is a monotonic
//! access sequence number per entry, updated on access -- no timers, no
//! background anything; eviction runs on insert only.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::SystemTime;

use bytes::Bytes;
use s3drive_core::{Etag, FileId};
use tokio::io::AsyncWriteExt;

use crate::error::CacheError;
use crate::key::BlockKey;
use crate::metrics::CacheMetrics;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone)]
struct DiskEntry {
    len: u64,
    blake3_hex: String,
    dirty: bool,
    pinned: bool,
    last_access: u64,
}

#[derive(Debug, Default)]
struct DiskIndex {
    map: HashMap<BlockKey, DiskEntry>,
    total_bytes: u64,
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

/// The disk layer. Cheap to share behind `Arc`; all mutating methods take
/// `&self` and lock internally for short, IO-free critical sections.
pub(crate) struct DiskCache {
    blocks_dir: PathBuf,
    capacity_bytes: u64,
    index: RwLock<DiskIndex>,
    access_seq: AtomicU64,
    metrics: std::sync::Arc<CacheMetrics>,
}

impl DiskCache {
    pub(crate) async fn open(
        root: impl Into<PathBuf>,
        capacity_bytes: u64,
        metrics: std::sync::Arc<CacheMetrics>,
    ) -> Result<Self, CacheError> {
        let root = root.into();
        let blocks_dir = root.join("blocks");
        tokio::fs::create_dir_all(&blocks_dir).await?;
        let cache = Self {
            blocks_dir,
            capacity_bytes,
            index: RwLock::new(DiskIndex::default()),
            access_seq: AtomicU64::new(0),
            metrics,
        };
        cache.scan().await?;
        Ok(cache)
    }

    pub(crate) fn data_path(&self, key: &BlockKey) -> PathBuf {
        let fp = key.fingerprint();
        self.blocks_dir.join(&fp[..2]).join(format!("{fp}.bin"))
    }

    fn meta_path(&self, key: &BlockKey) -> PathBuf {
        let fp = key.fingerprint();
        self.blocks_dir.join(&fp[..2]).join(format!("{fp}.meta"))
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
    pub(crate) async fn get(&self, key: &BlockKey) -> Result<Option<Bytes>, CacheError> {
        let expected = {
            let index = self.read_index();
            let Some(entry) = index.map.get(key) else {
                return Ok(None);
            };
            (entry.len, entry.blake3_hex.clone())
        };
        let path = self.data_path(key);
        let bytes = match tokio::fs::read(&path).await {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                self.drop_from_index(key);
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
    /// between them leaves an orphan the next scan deletes).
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
        let fp = key.fingerprint();
        tokio::fs::create_dir_all(self.blocks_dir.join(&fp[..2])).await?;
        let hex = blake3::hash(data).to_hex().to_string();
        write_atomic(&self.data_path(key), data).await?;
        let meta = format_sidecar(key, len, &hex, dirty, pinned);
        write_atomic(&self.meta_path(key), meta.as_bytes()).await?;
        let seq = self.next_seq();
        let mut index = self.write_index();
        if let Some(old) = index.map.remove(key) {
            index.total_bytes -= old.len;
        }
        index.total_bytes += len;
        index.map.insert(
            key.clone(),
            DiskEntry {
                len,
                blake3_hex: hex,
                dirty,
                pinned,
                last_access: seq,
            },
        );
        Ok(())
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

    fn drop_from_index(&self, key: &BlockKey) -> bool {
        let mut index = self.write_index();
        match index.map.remove(key) {
            Some(entry) => {
                index.total_bytes -= entry.len;
                true
            }
            None => false,
        }
    }

    /// Remove unconditionally (caller already decided this key goes).
    pub(crate) async fn remove(&self, key: &BlockKey) -> Result<bool, CacheError> {
        let removed = self.drop_from_index(key);
        remove_quietly(&self.data_path(key)).await;
        remove_quietly(&self.meta_path(key)).await;
        Ok(removed)
    }

    /// Evict least-recently-used clean, unpinned blocks until the tracked
    /// size fits the budget or only protected blocks remain. Runs on insert
    /// only -- no timer, no background thread, ever.
    pub(crate) async fn evict_to_budget(&self) -> Result<usize, CacheError> {
        let mut evicted = 0;
        loop {
            let victim = {
                let mut index = self.write_index();
                if index.total_bytes <= self.capacity_bytes {
                    break;
                }
                let victim = index
                    .map
                    .iter()
                    .filter(|(_, e)| !e.dirty && !e.pinned)
                    .min_by_key(|(_, e)| e.last_access)
                    .map(|(k, _)| k.clone());
                let Some(victim) = victim else {
                    break;
                };
                match index.map.remove(&victim) {
                    Some(entry) => {
                        index.total_bytes -= entry.len;
                        victim
                    }
                    None => break,
                }
            };
            remove_quietly(&self.data_path(&victim)).await;
            remove_quietly(&self.meta_path(&victim)).await;
            evicted += 1;
            self.metrics.eviction();
        }
        Ok(evicted)
    }

    /// Rebuild the index from disk. Sidecars are trusted for size/flags/
    /// hash; data hashes verify lazily on read. Anything malformed,
    /// orphaned or tmp is deleted. O(entries) -- see module docs (debt).
    async fn scan(&self) -> Result<(), CacheError> {
        let mut found: Vec<(SystemTime, BlockKey, DiskEntry)> = Vec::new();
        let mut shard_entries = match tokio::fs::read_dir(&self.blocks_dir).await {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(CacheError::Io(e)),
        };
        while let Ok(Some(shard)) = shard_entries.next_entry().await {
            let shard_path = shard.path();
            if !shard_path.is_dir() {
                continue;
            }
            scan_shard(&shard_path, &mut found).await?;
        }
        found.sort_by_key(|(mtime, _, _)| *mtime);
        let mut index = self.write_index();
        for (seq, (_, key, entry)) in found.into_iter().enumerate() {
            let seq = seq as u64 + 1;
            if let Some(old) = index.map.remove(&key) {
                index.total_bytes -= old.len;
            }
            index.total_bytes += entry.len;
            index.map.insert(
                key,
                DiskEntry {
                    last_access: seq,
                    ..entry
                },
            );
        }
        let max_seq = index.map.values().map(|e| e.last_access).max().unwrap_or(0);
        self.access_seq.store(max_seq, Ordering::Relaxed);
        Ok(())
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
    /// Sum of every `.bin` file size in the shard dirs (the actual data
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

fn collect_cache_dir(root: &Path) -> Result<(CacheDirReport, Vec<CollectedEntry>), CacheError> {
    let mut report = CacheDirReport::default();
    let blocks_dir = root.join("blocks");
    if !root.exists() {
        return Ok((report, Vec::new()));
    }
    report.exists = true;
    if !blocks_dir.exists() {
        return Ok((report, Vec::new()));
    }
    let mut collected = Vec::new();
    let mut dirs: Vec<PathBuf> = Vec::new();
    for entry in std::fs::read_dir(&blocks_dir)? {
        let path = entry?.path();
        if path.is_dir() {
            dirs.push(path);
        }
    }
    dirs.sort();
    for shard in dirs {
        let mut files: Vec<PathBuf> = Vec::new();
        for entry in std::fs::read_dir(&shard)? {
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
    }
    Ok((report, collected))
}

/// Read-only statistics for the cache rooted at `root` (the directory that
/// contains the `blocks/` shard tree). Missing roots report `exists: false`
/// with zeroes instead of an error -- an empty cache is a normal state.
pub fn inspect_cache_dir(root: impl AsRef<Path>) -> Result<CacheDirReport, CacheError> {
    Ok(collect_cache_dir(root.as_ref())?.0)
}

/// Remove every valid clean entry under `root` and nothing else. Dirty
/// (staged, not yet uploaded) and pinned blocks are left exactly as they
/// are, and malformed entries are left for a human to look at -- clearing a
/// cache must never be how staged user data gets lost.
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

async fn scan_shard(
    shard_path: &Path,
    found: &mut Vec<(SystemTime, BlockKey, DiskEntry)>,
) -> Result<(), CacheError> {
    let mut dir = tokio::fs::read_dir(shard_path).await?;
    let mut files: Vec<PathBuf> = Vec::new();
    while let Ok(Some(entry)) = dir.next_entry().await {
        files.push(entry.path());
    }
    let meta_stems: HashSet<String> = files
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
    use std::sync::Arc;

    fn key(etag: &str, idx: u64) -> BlockKey {
        BlockKey::new(
            FileId::from_uuid(uuid::Uuid::from_bytes([7u8; 16])),
            s3drive_core::Revision::from_etag(Etag::new(etag).unwrap()),
            idx,
        )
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
        let shard = root.join("blocks").join("aa");
        std::fs::create_dir_all(&shard).unwrap();
        // .bin with no sidecar beside it.
        std::fs::write(shard.join("deadbeef.bin"), b"orphan").unwrap();
        // sidecar that does not parse.
        std::fs::write(shard.join("garbage.meta"), b"not a sidecar").unwrap();
        std::fs::write(shard.join("garbage.bin"), b"x").unwrap();

        let report = inspect_cache_dir(&root).unwrap();
        assert_eq!(report.entries, 0);
        assert_eq!(report.orphan_data_files, 1);
        assert_eq!(report.malformed_entries, 1);
        assert_eq!(report.total_bytes, 7);

        // clearing leaves malformed entries alone for inspection.
        let cleared = clear_cache_dir_clean(&root).unwrap();
        assert_eq!(cleared.removed_entries, 0);
        assert_eq!(cleared.skipped_malformed, 1);
        assert!(shard.join("garbage.meta").exists());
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
        let root = std::env::temp_dir().join(format!("s3drive-disk-test-{}", FileId::new_v7()));
        let metrics = Arc::new(Metrics::default());
        let disk = DiskCache::open(&root, 16, metrics).await.unwrap();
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
        // a is LRU-clean (touched before c landed? get touched a, then c is
        // newest) -- either way the dirty b binary must survive.
        assert!(disk.contains(&b));
        assert!(disk.total_bytes() <= 16);
        let _ = tokio::fs::remove_dir_all(&root).await;
    }
}
