//! Scanning the block directory, in both directions: the startup index
//! rebuild (which deletes what is malformed or orphaned) and the read-only
//! inspect/clear reports an operator uses without opening a cache engine.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use crate::error::CacheError;
use crate::key::BlockKey;

use super::DiskCache;
use super::blocks_dir;
use super::entry::{DiskEntry, ParsedMeta, parse_sidecar};
use super::io::remove_quietly;

impl DiskCache {
    /// Rebuild the index from disk. Sidecars are trusted for size/flags/
    /// hash; data hashes verify lazily on read. Anything malformed,
    /// orphaned or tmp is deleted. O(entries) -- see the module docs.
    ///
    /// Blocks adopted from a previous run are indexed without a cachegirl
    /// handle: they are served and evicted exactly like fresh ones, just
    /// unregistered until the block is written again.
    pub(super) async fn scan(&self) -> Result<(), CacheError> {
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

/// Snapshot of a cache directory read straight off disk, without opening an
/// engine (an engine needs a fetcher and block config just to answer "what
/// is in here"). This scan is read-only -- unlike the engine's own scan
/// (`DiskCache::scan`) it never deletes orphans, it only counts them, so an
/// operator can look before anything is cleaned up.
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
    /// Data bytes belonging to valid pinned entries. An entry that is both
    /// dirty and pinned counts here too: it is held on purpose, not just until
    /// its flush.
    pub pinned_bytes: u64,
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
                        report.pinned_bytes += len;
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
/// `DiskCache::open` takes, whose block files live one level down under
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
