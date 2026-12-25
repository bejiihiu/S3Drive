//! Selective pinning: keeping the blocks of chosen files on disk on purpose.
//!
//! One meaning, two callers: a mount's `pins` list keeps a path warm from the
//! moment the volume appears, and `s3drive cache pin` does the same by hand.
//! Both end up flipping the sidecar's `pinned` flag, which is the flag
//! eviction already refuses to cross -- so this is not a second policy, it is
//! the existing one aimed at the blocks a person cares about. Dirty blocks are
//! left alone on a pin: staged bytes are protected by the dirty flag already,
//! and a pin would outlive the flush that is supposed to hand the block back to
//! eviction.
//!
//! This module works on the directory, without an engine. The CLI has no
//! fetcher and no store, and it needs neither: the sidecars are the source of
//! truth for key, length and flags, which is exactly what a pin changes. A
//! running engine keeps its own copy of the flags in memory, so a pin made
//! while a volume is mounted is picked up at the next mount -- and a block the
//! engine rewrites keeps the flag it saw, so the two never disagree about
//! bytes, only about who noticed first.

use std::collections::HashSet;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use s3drive_core::FileId;

use crate::error::CacheError;

use super::blocks_dir;
use super::entry::{ParsedMeta, format_sidecar, parse_sidecar};

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Which way the flag goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PinAction {
    /// Keep the blocks: eviction stops at them.
    Pin,
    /// Hand the blocks back to eviction.
    Unpin,
}

/// What one pass over a set of files did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PinReport {
    /// Blocks of the requested files found on disk.
    pub blocks: usize,
    /// Blocks whose flag actually moved.
    pub changed: usize,
    /// Blocks already in the requested state.
    pub unchanged: usize,
    /// Dirty blocks a pin left alone: staged bytes are protected anyway.
    pub skipped_dirty: usize,
    /// Data bytes the found blocks hold. On a pin this is what the cache now
    /// refuses to evict; on an unpin it is what became evictable again (dirty
    /// blocks in it stay protected by their own flag).
    pub bytes: u64,
}

impl PinReport {
    /// Whether the pass found anything of the files it was pointed at.
    #[must_use]
    pub fn matched_anything(&self) -> bool {
        self.blocks > 0
    }
}

/// Pin or unpin every block of `files` sitting in the cache rooted at `root`.
///
/// Sidecars that do not validate exactly like [`super::inspect_cache_dir`]
/// wants them are skipped, never repaired: a malformed entry is a human's
/// problem to look at, not a place to write a flag into.
pub fn pin_file_blocks_in_dir(
    root: impl AsRef<Path>,
    action: PinAction,
    files: &[FileId],
) -> Result<PinReport, CacheError> {
    let mut report = PinReport::default();
    if files.is_empty() {
        return Ok(report);
    }
    let wanted: HashSet<FileId> = files.iter().copied().collect();
    let blocks = blocks_dir(root.as_ref());
    let entries = match std::fs::read_dir(&blocks) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(report),
        Err(e) => return Err(CacheError::Io(e)),
    };
    let mut sidecars: Vec<PathBuf> = entries
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.extension().is_some_and(|ext| ext == "meta"))
        .collect();
    sidecars.sort();
    for sidecar in sidecars {
        let stem = sidecar
            .file_stem()
            .map_or_else(String::new, |s| s.to_string_lossy().into_owned());
        let Some(text) = std::fs::read_to_string(&sidecar).ok() else {
            continue;
        };
        let Some(parsed) = parse_sidecar(&text) else {
            continue;
        };
        if parsed.key.fingerprint() != stem || !wanted.contains(&parsed.key.file_id()) {
            continue;
        }
        // the data has to be there, and be the length the sidecar claims --
        // the same gate inspect and clear use, so pinning cannot keep a
        // record of a block that is already gone
        let data = sidecar.with_extension("bin");
        let Ok(meta) = std::fs::metadata(&data) else {
            continue;
        };
        if meta.len() != parsed.len {
            continue;
        }
        report.blocks += 1;
        report.bytes += parsed.len;
        let pinned = match action {
            PinAction::Pin if parsed.pinned => {
                report.unchanged += 1;
                continue;
            }
            PinAction::Pin if parsed.dirty => {
                report.skipped_dirty += 1;
                continue;
            }
            PinAction::Pin => true,
            PinAction::Unpin if !parsed.pinned => {
                report.unchanged += 1;
                continue;
            }
            PinAction::Unpin => false,
        };
        write_sidecar(&sidecar, &parsed, pinned)?;
        report.changed += 1;
    }
    Ok(report)
}

/// Rewrite one sidecar with a new pin flag, atomically: a tmp file beside it,
/// sync, then a rename over the real name. A crash leaves the old flag, never a
/// half-written sidecar that the next scan would read as a broken block.
fn write_sidecar(path: &Path, parsed: &ParsedMeta, pinned: bool) -> Result<(), CacheError> {
    let text = format_sidecar(
        &parsed.key,
        parsed.len,
        &parsed.blake3_hex,
        parsed.dirty,
        pinned,
    );
    let parent = path.parent().ok_or_else(|| {
        CacheError::InvalidRequest(format!("sidecar {} has no parent", path.display()))
    })?;
    let name = path.file_name().map_or_else(
        || "block.meta".to_owned(),
        |n| n.to_string_lossy().into_owned(),
    );
    let tmp = parent.join(format!(
        "{name}.tmp-{}-{}",
        std::process::id(),
        TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
    }
    if std::fs::rename(&tmp, path).is_ok() {
        return Ok(());
    }
    // rename over an existing file fails on windows, so replace explicitly
    let _ = std::fs::remove_file(path);
    std::fs::rename(&tmp, path).map_err(CacheError::Io)?;
    Ok(())
}
