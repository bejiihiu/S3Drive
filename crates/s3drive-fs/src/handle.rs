//! One open file: a cursor, an access mode, and the shared staging state of
//! the entry behind it.
//!
//! several handles on the same file are normal on Windows, and they must see
//! each other's writes. they do, because the staging file and its dirty set
//! belong to the *entry*, not to the handle -- the handle only adds a cursor
//! and an access mode. that also means a write through one handle is
//! immediately readable through another, without a flush in between.
//!
//! dropping a handle without closing it is a bug in the caller: the staging
//! bytes survive (recovery can still commit them) but nothing commits on
//! drop, because `Drop` cannot await and a commit is a network operation.
//! the warning is the honest signal.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use bytes::Bytes;
use s3drive_namespace::EntryId;

use crate::engine::{Inner, OpenEntry};
use crate::error::{FsError, Result};

/// How a handle may use the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    /// Metadata and content reads only.
    Read,
    /// Writes only (the engine still reads committed blocks internally, but
    /// the caller cannot ask for content).
    Write,
    /// Both.
    ReadWrite,
}

impl Access {
    /// Whether writes are allowed through this handle.
    #[must_use]
    pub fn can_write(self) -> bool {
        matches!(self, Self::Write | Self::ReadWrite)
    }

    /// Whether reads are allowed through this handle.
    #[must_use]
    pub fn can_read(self) -> bool {
        matches!(self, Self::Read | Self::ReadWrite)
    }
}

/// An open file. cheap to keep around; every call goes through the engine's
/// shared state.
pub struct FileHandle {
    pub(crate) inner: Arc<Inner>,
    pub(crate) open: Arc<OpenEntry>,
    pub(crate) entry: EntryId,
    access: Access,
    cursor: AtomicU64,
    closed: AtomicBool,
}

impl FileHandle {
    pub(crate) fn new(
        inner: Arc<Inner>,
        open: Arc<OpenEntry>,
        entry: EntryId,
        access: Access,
    ) -> Self {
        open.handles.fetch_add(1, Ordering::SeqCst);
        Self {
            inner,
            open,
            entry,
            access,
            cursor: AtomicU64::new(0),
            closed: AtomicBool::new(false),
        }
    }

    /// The entry this handle refers to.
    #[must_use]
    pub fn entry_id(&self) -> EntryId {
        self.entry
    }

    /// The access mode the handle was opened with.
    #[must_use]
    pub fn access(&self) -> Access {
        self.access
    }

    /// Current cursor position.
    #[must_use]
    pub fn position(&self) -> u64 {
        self.cursor.load(Ordering::SeqCst)
    }

    /// Move the cursor (Windows `SetFilePointer`).
    pub fn set_position(&self, offset: u64) {
        self.cursor.store(offset, Ordering::SeqCst);
    }

    /// Read up to `len` bytes at the cursor and advance it by what was read.
    ///
    /// # Errors
    ///
    /// [`FsError::HandleClosed`], io/storage failures.
    pub async fn read(&self, len: usize) -> Result<Bytes> {
        if !self.access.can_read() {
            return Err(FsError::Unsupported(
                "handle opened write-only cannot read".to_owned(),
            ));
        }
        let offset = self.position();
        let bytes = self.read_at(offset, len).await?;
        self.cursor
            .store(offset.saturating_add(bytes.len() as u64), Ordering::SeqCst);
        Ok(bytes)
    }

    /// Read up to `len` bytes at `offset`. a read at or past EOF is empty,
    /// never an error -- that is what a Windows caller expects.
    ///
    /// # Errors
    ///
    /// [`FsError::HandleClosed`], committed-block read failures.
    pub async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.ensure_open()?;
        let entry = self.inner.entry(self.entry).await?;
        let mut state = self.open.state.lock().await;
        self.inner
            .read_range(&entry, state.staging.as_mut(), offset, len)
            .await
    }

    /// Write at the cursor and advance it.
    ///
    /// # Errors
    ///
    /// [`FsError::HandleClosed`], [`FsError::NotWritable`], staging failures.
    pub async fn write(&self, data: &[u8]) -> Result<usize> {
        let offset = self.position();
        let written = self.write_at(offset, data).await?;
        self.cursor
            .store(offset.saturating_add(written as u64), Ordering::SeqCst);
        Ok(written)
    }

    /// Write bytes at an arbitrary offset, extending the file if needed.
    ///
    /// # Errors
    ///
    /// [`FsError::HandleClosed`], [`FsError::NotWritable`], staging failures.
    pub async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.ensure_open()?;
        if !self.access.can_write() {
            return Err(FsError::NotWritable { id: self.entry });
        }
        let entry = self.inner.entry(self.entry).await?;
        let mut state = self.open.state.lock().await;
        self.inner
            .write_locked(&entry, &mut state, offset, data)
            .await
    }

    /// Truncate or extend the file.
    ///
    /// # Errors
    ///
    /// [`FsError::HandleClosed`], [`FsError::NotWritable`], staging failures.
    pub async fn truncate(&self, size: u64) -> Result<()> {
        self.ensure_open()?;
        if !self.access.can_write() {
            return Err(FsError::NotWritable { id: self.entry });
        }
        let entry = self.inner.entry(self.entry).await?;
        let mut state = self.open.state.lock().await;
        self.inner.truncate_locked(&entry, &mut state, size).await
    }

    /// Commit staged bytes to the bucket now, keeping the handle open. after
    /// a successful flush the handle starts a fresh staging on the next
    /// write.
    ///
    /// # Errors
    ///
    /// [`FsError::Conflict`] when the object moved (staging is kept),
    /// storage and metadata failures.
    pub async fn flush(&self) -> Result<()> {
        self.ensure_open()?;
        if !self.access.can_write() {
            // nothing to flush: a read-only handle never stages anything.
            return Ok(());
        }
        let entry = self.inner.entry(self.entry).await?;
        let mut state = self.open.state.lock().await;
        self.inner.commit_locked(&entry, &mut state).await?;
        Ok(())
    }

    /// Close the handle. the last close commits what is staged and, for an
    /// entry marked delete-pending, finishes the delete.
    ///
    /// # Errors
    ///
    /// as [`FileHandle::flush`], plus delete failures.
    pub async fn close(self) -> Result<()> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let remaining = self
            .open
            .handles
            .fetch_sub(1, Ordering::SeqCst)
            .saturating_sub(1);
        if remaining > 0 {
            return Ok(());
        }
        let result = self.inner.finalize(&self.open).await;
        self.inner.forget_entry(self.entry).await;
        result
    }

    fn ensure_open(&self) -> Result<()> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(FsError::HandleClosed);
        }
        Ok(())
    }
}

impl Drop for FileHandle {
    fn drop(&mut self) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        let remaining = self
            .open
            .handles
            .fetch_sub(1, Ordering::SeqCst)
            .saturating_sub(1);
        if remaining > 0 {
            return;
        }
        // no commit here on purpose: a commit is a network round trip and
        // `Drop` cannot await. the staged bytes are still on disk and the
        // registry still knows about them.
        tracing::warn!(
            entry = %self.entry,
            "file handle dropped without close; staged bytes stay uncommitted"
        );
    }
}
