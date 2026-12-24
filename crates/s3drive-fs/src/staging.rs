//! The local staging copy of one entry's pending bytes.
//!
//! one staging file per entry, opened read+write and never truncated while a
//! handle is open. dirty ranges are *block aligned* on purpose: the read
//! path then only has to ask "is this block's start inside a dirty range",
//! and the answer is never a half-localized block. a block becomes dirty in
//! two ways -- a write that touches it, or a truncate that grows or cuts
//! through it -- and before either happens the block's committed bytes are
//! pulled in (see `io::localize_block`), so a dirty block always holds the
//! complete content the file should have there.
//!
//! durability order for a write is: bytes to the file, `sync_data`, and only
//! then the ranges in the metadata registry. recording before syncing would
//! let a crash leave a "dirty" range full of holes, which recovery would
//! happily upload as the user's data. the reverse (bytes synced, ranges not
//! recorded) just loses a write nobody was told about.
//!
//! the registry is not trusted blindly in the other direction either: a file
//! that is *shorter* than its row says lost bytes it once had, and `adopt`
//! refuses it rather than stretching it back. the size in the row was true
//! when it was written; a file that disagrees now was damaged from outside,
//! and filling the gap with zeros would hand the bucket invented content.

use std::path::{Path, PathBuf};

use bytes::Bytes;
use s3drive_core::ByteRange;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

use crate::error::{FsError, Result, staging_io};

/// Is `block_start` inside any dirty range? ranges are block aligned and
/// merged, so a hit on the block's first byte means the whole block is local.
pub(crate) fn covers_block(dirty: &[ByteRange], block_start: u64) -> bool {
    dirty.iter().any(|range| range.contains(block_start))
}

/// Mark blocks `first..=last` (inclusive indices) dirty, coalescing.
pub(crate) fn mark_blocks(dirty: &mut Vec<ByteRange>, first: u64, last: u64, block_size: u64) {
    if last < first {
        return;
    }
    let start = first.saturating_mul(block_size);
    let end = last
        .saturating_add(1)
        .saturating_mul(block_size)
        .saturating_sub(1);
    let mut spans: Vec<(u64, u64)> = dirty
        .iter()
        .map(|range| (range.start(), range.end_inclusive().unwrap_or(u64::MAX)))
        .collect();
    spans.push((start, end));
    spans.sort_unstable();
    let mut merged: Vec<(u64, u64)> = Vec::with_capacity(spans.len());
    for (start, end) in spans {
        match merged.last_mut() {
            Some((_, last_end)) if start <= last_end.saturating_add(1) => {
                *last_end = (*last_end).max(end);
            }
            _ => merged.push((start, end)),
        }
    }
    *dirty = merged
        .into_iter()
        .filter_map(|(start, end)| ByteRange::new(start, end).ok())
        .collect();
}

/// Drop ranges that start at or past `size`: those blocks are gone.
pub(crate) fn trim_to_size(dirty: &mut Vec<ByteRange>, size: u64) {
    dirty.retain(|range| range.start() < size);
}

/// Pending local content for one entry.
pub(crate) struct Staging {
    /// Where the bytes live.
    pub(crate) path: PathBuf,
    /// Open file handle; positional io is seek+read on purpose (one file per
    /// entry, and every operation on it holds the entry lock anyway).
    pub(crate) file: tokio::fs::File,
    /// Logical size the file will have when committed.
    pub(crate) size: u64,
    /// Block-aligned, sorted, non-overlapping ranges that owe the bucket.
    pub(crate) dirty: Vec<ByteRange>,
    /// Size as last written to the staging registry; recovering from an
    /// unchanged size skips a redundant sqlite commit per write.
    pub(crate) persisted_size: u64,
}

impl Staging {
    /// Fresh staging file for `size` bytes: all holes, nothing dirty yet.
    pub(crate) async fn create(path: PathBuf, size: u64) -> Result<Self> {
        let file = open_rw(&path).await?;
        file.set_len(size).await.map_err(|e| staging_io(&path, e))?;
        Ok(Self {
            path,
            file,
            size,
            dirty: Vec::new(),
            persisted_size: size,
        })
    }

    /// Take over a staging file left by an earlier run: size and dirty
    /// ranges come from the registry, which recorded them only after
    /// syncing, so they describe bytes that are really there.
    ///
    /// "really there" is checked against the file itself: a file that lost
    /// bytes since (a cleaner, a bad sector) is refused with
    /// [`FsError::StagingCorrupt`] instead of being stretched back to the
    /// recorded size. stretching it would turn the gap into zeros, and those
    /// zeros would be uploaded as the user's content. stray bytes *past* the
    /// recorded size are the other, harmless direction -- a crash between
    /// `set_len` and the registry write -- so they are cut off.
    ///
    /// # Errors
    ///
    /// [`FsError::StagingCorrupt`] when the file is shorter than the
    /// registry says, [`FsError::Staging`] for io failures.
    pub(crate) async fn adopt(path: PathBuf, size: u64, dirty: Vec<ByteRange>) -> Result<Self> {
        let file = open_rw(&path).await?;
        let actual = file
            .metadata()
            .await
            .map_err(|e| staging_io(&path, e))?
            .len();
        if actual < size {
            return Err(FsError::StagingCorrupt {
                path,
                expected: size,
                actual,
            });
        }
        if actual > size {
            // the row is the truth about what this file is *supposed* to
            // hold: a crash between `set_len` and the registry write leaves
            // stray bytes past the recorded size, and they are not content.
            file.set_len(size).await.map_err(|e| staging_io(&path, e))?;
        }
        Ok(Self {
            path,
            file,
            size,
            dirty,
            persisted_size: size,
        })
    }

    /// Is the block starting at `block_start` held locally?
    pub(crate) fn is_dirty(&self, block_start: u64) -> bool {
        covers_block(&self.dirty, block_start)
    }

    /// True when nothing owes the bucket: no dirty block, no size change.
    pub(crate) fn is_pristine(&self, committed_size: u64) -> bool {
        self.dirty.is_empty() && self.size == committed_size
    }

    /// Mark blocks `first..=last` (inclusive indices) dirty.
    pub(crate) fn mark_dirty(&mut self, first: u64, last: u64, block_size: u64) {
        mark_blocks(&mut self.dirty, first, last, block_size);
    }

    /// Forget dirty ranges past a new size.
    pub(crate) fn trim_dirty(&mut self, size: u64) {
        trim_to_size(&mut self.dirty, size);
    }

    /// Read `len` bytes at `offset`, zero-padded if the file ends early
    /// (holes read as zeros anyway; this only covers a short tail).
    pub(crate) async fn read_block(&mut self, offset: u64, len: u64) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let want = usize::try_from(len).map_err(|_| {
            FsError::InvalidConfig(format!("block length {len} does not fit usize"))
        })?;
        let mut buf = vec![0u8; want];
        self.file
            .seek(std::io::SeekFrom::Start(offset))
            .await
            .map_err(|e| staging_io(&self.path, e))?;
        let mut filled = 0;
        while filled < want {
            let read = self
                .file
                .read(&mut buf[filled..])
                .await
                .map_err(|e| staging_io(&self.path, e))?;
            if read == 0 {
                break;
            }
            filled += read;
        }
        Ok(Bytes::from(buf))
    }

    /// Write bytes at an offset, growing the logical size if needed.
    pub(crate) async fn write_at(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.file
            .seek(std::io::SeekFrom::Start(offset))
            .await
            .map_err(|e| staging_io(&self.path, e))?;
        self.file
            .write_all(data)
            .await
            .map_err(|e| staging_io(&self.path, e))?;
        let end = offset.saturating_add(data.len() as u64);
        if end > self.size {
            self.size = end;
        }
        Ok(())
    }

    /// Set the logical size (truncate, or extend with zeros).
    pub(crate) async fn set_len(&mut self, size: u64) -> Result<()> {
        self.file
            .set_len(size)
            .await
            .map_err(|e| staging_io(&self.path, e))?;
        self.size = size;
        Ok(())
    }

    /// Flush the file's bytes to the device before anyone records them as
    /// recoverable.
    pub(crate) async fn sync(&mut self) -> Result<()> {
        self.file
            .sync_data()
            .await
            .map_err(|e| staging_io(&self.path, e))
    }
}

async fn open_rw(path: &Path) -> Result<tokio::fs::File> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| staging_io(parent, e))?;
    }
    tokio::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)
        .await
        .map_err(|e| staging_io(path, e))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn temp_path(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "s3drive-fs-staging-{tag}-{}-{}.bin",
            std::process::id(),
            uuid::Uuid::now_v7()
        ))
    }

    #[test]
    fn dirty_ranges_coalesce_and_stay_block_aligned() {
        let mut dirty = Vec::new();
        mark_blocks(&mut dirty, 2, 3, 16);
        mark_blocks(&mut dirty, 4, 4, 16);
        assert_eq!(dirty.len(), 1, "adjacent blocks coalesce");
        assert_eq!(dirty[0].start(), 32);
        assert_eq!(dirty[0].end_inclusive(), Some(79));

        mark_blocks(&mut dirty, 0, 0, 16);
        assert_eq!(dirty.len(), 2, "a gap keeps them apart");
        assert!(covers_block(&dirty, 0));
        assert!(!covers_block(&dirty, 16));
        assert!(covers_block(&dirty, 32));

        trim_to_size(&mut dirty, 80);
        assert_eq!(dirty.len(), 2);
        trim_to_size(&mut dirty, 32);
        assert_eq!(
            dirty.len(),
            1,
            "ranges starting past the new size are dropped"
        );
        assert_eq!(dirty[0].start(), 0);
        trim_to_size(&mut dirty, 0);
        assert!(
            dirty.is_empty(),
            "a zero-sized file has no dirty block left"
        );
    }

    #[tokio::test]
    async fn write_read_roundtrip_across_holes() {
        let path = temp_path("roundtrip");
        let mut staging = Staging::create(path.clone(), 0).await.unwrap();
        staging.write_at(4, b"hello").await.unwrap();
        assert_eq!(staging.size, 9);
        let block = staging.read_block(0, 16).await.unwrap();
        assert_eq!(&block[..4], &[0, 0, 0, 0]);
        assert_eq!(&block[4..9], b"hello");
        assert_eq!(&block[9..], &[0u8; 7]);
        staging.set_len(32).await.unwrap();
        assert_eq!(staging.size, 32);
        staging.sync().await.unwrap();
        let _ = tokio::fs::remove_file(&path).await;
    }

    /// A file that lost bytes after the registry recorded its size is not
    /// "the row plus zeros": it is refused, and the file is left untouched.
    #[tokio::test]
    async fn adopt_refuses_a_file_that_lost_bytes() {
        let path = temp_path("adopt-short");
        {
            let mut staging = Staging::create(path.clone(), 32).await.unwrap();
            staging.write_at(0, b"0123456789abcdef").await.unwrap();
            staging.sync().await.unwrap();
        }
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(4)
            .unwrap();

        let error = Staging::adopt(path.clone(), 32, Vec::new())
            .await
            .err()
            .expect("a file shorter than the registry cannot be adopted");
        assert!(
            matches!(
                error,
                FsError::StagingCorrupt {
                    expected: 32,
                    actual: 4,
                    ..
                }
            ),
            "got {error:?}"
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            4,
            "a refused file is not stretched to the recorded size"
        );
        let _ = tokio::fs::remove_file(&path).await;
    }

    /// The harmless direction: stray bytes past the recorded size (a crash
    /// between `set_len` and the registry write) are cut off.
    #[tokio::test]
    async fn adopt_trims_bytes_past_the_recorded_size() {
        let path = temp_path("adopt-long");
        {
            let mut staging = Staging::create(path.clone(), 32).await.unwrap();
            staging.write_at(0, b"0123456789abcdef").await.unwrap();
            staging.sync().await.unwrap();
        }
        let mut adopted = Staging::adopt(path.clone(), 8, Vec::new()).await.unwrap();
        assert_eq!(adopted.size, 8);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 8);
        assert_eq!(
            adopted.read_block(0, 8).await.unwrap().as_ref(),
            b"01234567"
        );
        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn pristine_only_when_size_matches() {
        let path = temp_path("pristine");
        let mut staging = Staging::create(path.clone(), 10).await.unwrap();
        assert!(staging.is_pristine(10));
        assert!(!staging.is_pristine(11), "a size change owes a commit");
        staging.mark_dirty(0, 0, 16);
        assert!(!staging.is_pristine(10), "a dirty block owes a commit");
        let _ = tokio::fs::remove_file(&path).await;
    }
}
