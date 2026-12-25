//! Reading and writing bytes: the block math that decides what comes from
//! staging, what comes through the cache, and what a partial write has to
//! pull in first.
//!
//! the invariant everything here leans on: a dirty block holds its complete
//! content in staging, a clean block's content is exactly what the committed
//! revision has (zeros where the committed object is shorter). one write
//! can therefore be assembled block by block without ever asking "is this
//! half-mine".
//!
//! whether staging may be read at all is the caller's question, not this
//! module's: `read_range` serves whatever staging it is handed, and the handle
//! decides (a writer, or somebody reading while a writer holds the entry --
//! see [`crate::engine::OpenEntry::staging_visible_to`]).

use bytes::{Bytes, BytesMut};
use s3drive_core::{ByteRange, FileId};
use s3drive_namespace::EntryKind;

use crate::engine::{Inner, OpenState};
use crate::error::{FsError, Result};
use crate::staging::Staging;

/// Offsets and lengths travel as `u64` and get indexed as `usize`. a value
/// that does not fit is an error, not a zero-length slice: a silent `0` here
/// reads the wrong bytes out of an otherwise valid block.
fn slice_index(value: u64, what: &'static str) -> Result<usize> {
    usize::try_from(value).map_err(|_| FsError::InvalidConfig(format!("{what} does not fit usize")))
}

impl Inner {
    /// The staging file for `entry`, created (and registered) on first use.
    ///
    /// # Errors
    ///
    /// staging io and metadata failures.
    pub(crate) async fn staging_mut<'a>(
        &self,
        entry: &s3drive_namespace::EntryRecord,
        state: &'a mut OpenState,
    ) -> Result<&'a mut Staging> {
        if state.staging.is_none() {
            let path = self.staging_path(entry.id);
            let staging = Staging::create(path, entry.size).await?;
            {
                let mut index = self.index.lock().await;
                index.register_staging(
                    &staging.path,
                    Some(entry.id),
                    staging.size,
                    std::time::SystemTime::now(),
                )?;
            }
            state.staging = Some(staging);
        }
        state.staging.as_mut().ok_or_else(|| {
            FsError::Unsupported("staging disappeared right after it was created".to_owned())
        })
    }

    /// Make the staged bytes durable *and* recoverable: sync the file, then
    /// record the ranges. the order is the whole crash story, see the module
    /// docs of `staging`.
    ///
    /// # Errors
    ///
    /// staging io and metadata failures.
    pub(crate) async fn persist_staging(
        &self,
        entry_id: s3drive_namespace::EntryId,
        staging: &mut Staging,
    ) -> Result<()> {
        staging.sync().await?;
        let now = std::time::SystemTime::now();
        let mut index = self.index.lock().await;
        if staging.persisted_size != staging.size {
            index.register_staging(&staging.path, Some(entry_id), staging.size, now)?;
            staging.persisted_size = staging.size;
        }
        index.mark_staging_dirty(&staging.path, staging.dirty.clone(), now)?;
        Ok(())
    }

    /// Read `len` bytes at `offset` from the file's logical content.
    ///
    /// This is the engine's own read: the commit's part assembly uses it to
    /// pull staged bytes back out, so it is not what the operator's read
    /// throughput is measured on. [`Inner::read_range_counted`] wraps it for
    /// the handle paths.
    pub(crate) async fn read_range(
        &self,
        entry: &s3drive_namespace::EntryRecord,
        mut staging: Option<&mut Staging>,
        offset: u64,
        len: usize,
    ) -> Result<Bytes> {
        let _inflight = crate::observe::inflight();
        let size = staging.as_ref().map_or(entry.size, |s| s.size);
        if len == 0 || offset >= size {
            return Ok(Bytes::new());
        }
        let end = size.min(offset.saturating_add(len as u64));
        let block_size = self.block_size;
        let first = offset / block_size;
        let last = (end - 1) / block_size;
        let want = usize::try_from(end - offset)
            .map_err(|_| FsError::InvalidConfig("range does not fit usize".to_owned()))?;
        let mut out = BytesMut::with_capacity(want);
        let mut index = first;
        loop {
            let block_start = index * block_size;
            let block_len = block_size.min(size - block_start);
            let block = match staging.as_mut() {
                Some(staging) if staging.is_dirty(block_start) => {
                    staging.read_block(block_start, block_len).await?
                }
                _ => {
                    self.read_committed_block(entry, block_start, block_len)
                        .await?
                }
            };
            let lo = slice_index(offset.saturating_sub(block_start), "offset")?;
            let hi = slice_index(
                end.min(block_start + block_len) - block_start,
                "block range",
            )?;
            if hi > lo {
                let have = block.len().min(hi);
                if have > lo {
                    out.extend_from_slice(&block[lo..have]);
                }
                if have < hi {
                    // the committed object ends inside this block (or the
                    // block is a hole): the missing tail is zeros.
                    out.resize(out.len() + (hi - have), 0);
                }
            }
            if index == last {
                break;
            }
            index += 1;
        }
        Ok(out.freeze())
    }

    /// [`Inner::read_range`] as the adapter asks for it: one latency sample,
    /// and the bytes counted when the read came back. The commit's part
    /// assembly calls `read_range` directly, so uploading a file does not show
    /// up as somebody reading it.
    pub(crate) async fn read_range_counted(
        &self,
        entry: &s3drive_namespace::EntryRecord,
        staging: Option<&mut Staging>,
        offset: u64,
        len: usize,
    ) -> Result<Bytes> {
        let started = std::time::Instant::now();
        let result = self.read_range(entry, staging, offset, len).await;
        crate::observe::read_finished(
            result.as_ref().ok().map(|bytes| bytes.len() as u64),
            started,
        );
        result
    }

    /// One block of committed content, clamped to the entry's committed size
    /// and zero-filled when there is nothing to read there.
    async fn read_committed_block(
        &self,
        entry: &s3drive_namespace::EntryRecord,
        block_start: u64,
        want: u64,
    ) -> Result<Bytes> {
        if want == 0 {
            return Ok(Bytes::new());
        }
        let revision = crate::metadata::storage_revision(&entry.revision)?;
        if revision.etag.is_none() || block_start >= entry.size {
            let len = usize::try_from(want)
                .map_err(|_| FsError::InvalidConfig("block does not fit usize".to_owned()))?;
            return Ok(Bytes::from(vec![0u8; len]));
        }
        let end = block_start
            .saturating_add(want)
            .saturating_sub(1)
            .min(entry.size - 1);
        let range = ByteRange::new(block_start, end)?;
        let file_id = FileId::from_uuid(entry.id.as_uuid());
        Ok(self
            .cache
            .get_range(file_id, &revision, range, &self.cancel)
            .await?)
    }

    /// Pull a block's committed bytes into staging so a partial overwrite
    /// keeps them, then mark the block local.
    async fn localize_block(
        &self,
        entry: &s3drive_namespace::EntryRecord,
        staging: &mut Staging,
        block_index: u64,
    ) -> Result<()> {
        let block_start = block_index * self.block_size;
        let base = self
            .read_committed_block(entry, block_start, self.block_size)
            .await?;
        staging.write_at(block_start, &base).await?;
        staging.mark_dirty(block_index, block_index, self.block_size);
        Ok(())
    }

    /// Write bytes at an arbitrary offset, Windows style: no append-only
    /// assumptions, no "the file is only ever rewritten front to back".
    ///
    /// # Errors
    ///
    /// staging io failures, committed-block read failures, offset overflow.
    pub(crate) async fn write_locked(
        &self,
        entry: &s3drive_namespace::EntryRecord,
        state: &mut OpenState,
        offset: u64,
        data: &[u8],
    ) -> Result<usize> {
        let started = std::time::Instant::now();
        let result = self.write_staged(entry, state, offset, data).await;
        crate::observe::write_finished(
            result.as_ref().ok().map(|written| *written as u64),
            started,
        );
        result
    }

    /// The write itself: everything [`Inner::write_locked`] promises minus the
    /// measurement around it.
    async fn write_staged(
        &self,
        entry: &s3drive_namespace::EntryRecord,
        state: &mut OpenState,
        offset: u64,
        data: &[u8],
    ) -> Result<usize> {
        let _inflight = crate::observe::inflight();
        if entry.kind != EntryKind::File {
            return Err(FsError::NotAFile { id: entry.id });
        }
        let written = data.len() as u64;
        let end = offset.checked_add(written).ok_or(FsError::WriteOverflow {
            offset,
            len: data.len(),
        })?;
        let block_size = self.block_size;
        let staging = self.staging_mut(entry, state).await?;
        if data.is_empty() {
            return Ok(0);
        }
        let new_size = staging.size.max(end);
        let first = offset / block_size;
        let last = (end - 1) / block_size;
        let mut index = first;
        loop {
            let block_start = index * block_size;
            if !staging.is_dirty(block_start) {
                // bytes of this block the write does not replace still have
                // to survive, and only the committed object has them.
                let block_end = block_start.saturating_add(block_size).min(new_size);
                let replaced = block_start >= offset && block_end <= end;
                let has_base = block_start < entry.size;
                if !replaced && has_base {
                    self.localize_block(entry, staging, index).await?;
                }
            }
            if index == last {
                break;
            }
            index += 1;
        }
        staging.write_at(offset, data).await?;
        if new_size > staging.size {
            staging.set_len(new_size).await?;
        }
        staging.mark_dirty(first, last, block_size);
        self.persist_staging(entry.id, staging).await?;
        Ok(data.len())
    }

    /// Truncate or extend. extending marks the new bytes dirty (they are
    /// zeros the bucket does not have yet); shrinking cuts the ranges and
    /// localizes the block the new end falls inside so the bytes before it
    /// are the committed ones.
    ///
    /// # Errors
    ///
    /// staging io and metadata failures.
    pub(crate) async fn truncate_locked(
        &self,
        entry: &s3drive_namespace::EntryRecord,
        state: &mut OpenState,
        new_size: u64,
    ) -> Result<()> {
        if entry.kind != EntryKind::File {
            return Err(FsError::NotAFile { id: entry.id });
        }
        let block_size = self.block_size;
        let staging = self.staging_mut(entry, state).await?;
        let old_size = staging.size;
        if new_size == old_size {
            return Ok(());
        }
        // the block the old or new end sits in has committed bytes on one
        // side of the cut; localize it before the cut moves anything.
        let edge = if new_size < old_size {
            new_size
        } else {
            old_size
        };
        if edge > 0 {
            let block_index = (edge - 1) / block_size;
            let block_start = block_index * block_size;
            let partial = block_start.saturating_add(block_size) > edge;
            if partial && !staging.is_dirty(block_start) && block_start < entry.size {
                self.localize_block(entry, staging, block_index).await?;
            }
        }
        staging.set_len(new_size).await?;
        if new_size < old_size {
            staging.trim_dirty(new_size);
        } else if new_size > old_size {
            let first = old_size / block_size;
            let last = (new_size - 1) / block_size;
            staging.mark_dirty(first, last, block_size);
        }
        self.persist_staging(entry.id, staging).await?;
        Ok(())
    }
}
