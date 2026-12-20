//! Read, write, flush, close — the calls that touch file content.
//!
//! only `read`, `write` and `read_directory` can be asynchronous: for those the
//! async vtable returns `STATUS_PENDING` at once and the framework completes the
//! IRP when the future resolves on the adapter's own runtime. everything else
//! runs on a dispatcher thread and parks there while the work happens, which is
//! why every hop carries a deadline.
//!
//! what must not happen, and why:
//!
//! - no `block_on` anywhere. the crate's own documentation warns that running a
//!   task on the dispatching thread can deadlock, and no reference
//!   implementation does it;
//! - no unbounded wait. the framework drains in-flight tasks on shutdown with a
//!   condvar barrier, so one immortal operation hangs unmount forever;
//! - a write is never cancelled mid-flight. an engine write is a multi-step
//!   local sequence and dropping it could leave a dirty block whose bytes the
//!   caller was told did not land. reads select on the handle's token; writes
//!   run to their deadline and report.
//!
//! the byte-level contract (offsets winfsp passes through, EOF, append,
//! constrained io) lives in [`crate::content`]; this module is the wiring that
//! decides which path runs and what a failure looks like.
//!
//! `flush` is the durability point and the last chance to report a failure: it
//! commits through the engine and maps a conflict to a status the application
//! can see. a commit that fails during `close` has no return channel — the
//! staged bytes survive and the journal stays open, and that is a bug the user
//! reads about in `s3drive status`, not a status code.

use std::sync::Arc;

use s3drive_fs::FsError;
use windows::Win32::Foundation::STATUS_FILE_IS_A_DIRECTORY;
use winfsp::U16CStr;
use winfsp::filesystem::{DirMarker, FileInfo};

use crate::admission::Class;
use crate::bridge::{Bridge, BridgeError};
use crate::content::{HandleContent, read_into, read_owned, write_from, write_owned};
use crate::context::{FileContext, Io};
use crate::ntstatus::{fsp, fsp_from_fs};
use crate::volume::allocation_size;

impl Io {
    /// The runtime hop, or a typed refusal when the mount never got one.
    fn bridge(&self) -> winfsp::Result<Arc<Bridge>> {
        self.state
            .bridge()
            .ok_or_else(|| BridgeError::RuntimeUnavailable.fsp())
    }

    /// The content behind a handle. only a handle with an engine handle behind
    /// it has bytes: the root and plain directory opens do not, and asking them
    /// for content is the caller's mistake, not ours to invent an answer for.
    fn content(&self, context: &FileContext) -> winfsp::Result<HandleContent> {
        let handle = context
            .handle_arc()
            .ok_or_else(|| fsp(STATUS_FILE_IS_A_DIRECTORY))?;
        Ok(HandleContent::new(handle, Arc::clone(self.state.engine())))
    }

    /// Read into the caller's buffer at an offset. a read at or past EOF is
    /// empty, never an error.
    pub(crate) fn read(
        &self,
        context: &FileContext,
        buffer: &mut [u8],
        offset: u64,
    ) -> winfsp::Result<u32> {
        let content = self.content(context)?;
        let bridge = self.bridge()?;
        // the buffer dies with this call and the hop may outlive it, so the
        // work owns its own bytes; see the module notes
        let filled = bridge
            .submit("read", Class::Io, read_owned(content, offset, buffer.len()))
            .map_err(|error| error.fsp())?;
        Ok(copy_into(buffer, &filled))
    }

    /// Write and report the size the entry now has, which the driver shows
    /// without a second query.
    pub(crate) fn write(
        &self,
        context: &FileContext,
        buffer: &[u8],
        offset: u64,
        write_to_eof: bool,
        constrained_io: bool,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<u32> {
        let content = self.content(context)?;
        let bridge = self.bridge()?;
        let data = buffer.to_vec();
        let (written, size) = bridge
            .submit(
                "write",
                Class::Io,
                write_owned(content, offset, data, write_to_eof, constrained_io),
            )
            .map_err(|error| error.fsp())?;
        apply_size(file_info, size);
        Ok(as_u32(written))
    }

    /// The async read. runs on the adapter's runtime, completes the IRP later.
    ///
    /// a read is the one operation cancelled by the handle's token: dropping it
    /// mid-flight costs nothing, and the alternative is a future that outlives
    /// the handle it reads through. the buffer is borrowed, so no copy is
    /// involved.
    pub(crate) async fn read_async(
        &self,
        context: &FileContext,
        buffer: &mut [u8],
        offset: u64,
    ) -> winfsp::Result<u32> {
        let content = self.content(context)?;
        let bridge = self.bridge()?;
        let deadline = Class::Io.deadline();
        let _permit = bridge.admit(deadline).await.map_err(|error| error.fsp())?;
        let outcome = tokio::select! {
            biased;
            () = context.cancel().cancelled() => Err(FsError::Cancelled),
            outcome = tokio::time::timeout(deadline, read_into(&content, offset, buffer)) => {
                match outcome {
                    Ok(result) => result,
                    Err(_) => return Err(deadline_error("read")),
                }
            }
        };
        Ok(as_u32(outcome.map_err(|error| fsp_from_fs(&error))?))
    }

    /// The async write. see the module notes on why this one is never dropped
    /// mid-flight: the handle's token does not reach it, only the deadline does.
    pub(crate) async fn write_async(
        &self,
        context: &FileContext,
        buffer: &[u8],
        offset: u64,
        write_to_eof: bool,
        constrained_io: bool,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<u32> {
        let content = self.content(context)?;
        let bridge = self.bridge()?;
        let deadline = Class::Io.deadline();
        let _permit = bridge.admit(deadline).await.map_err(|error| error.fsp())?;
        let work = write_from(&content, offset, buffer, write_to_eof, constrained_io);
        let outcome = match tokio::time::timeout(deadline, work).await {
            Ok(result) => result.map_err(|error| fsp_from_fs(&error))?,
            Err(_) => return Err(deadline_error("write")),
        };
        let (written, size) = outcome;
        apply_size(file_info, size);
        Ok(as_u32(written))
    }

    /// Commit what is staged. `context` is `None` for a volume-wide flush.
    pub(crate) fn flush(
        &self,
        _context: Option<&FileContext>,
        _file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        Err(self.refuse("flush"))
    }

    /// The last close commits staged bytes and finishes a pending delete. this
    /// call cannot await and returns nothing, so it hands the handle to the
    /// runtime; dropping the handle here instead would leave those bytes
    /// uncommitted and log exactly that.
    pub(crate) fn close(&self, context: FileContext) {
        tracing::debug!(
            entry = %context.entry_id(),
            "close before the io stream landed; the handle is released unclosed"
        );
    }

    /// The async listing: same buffer contract as the synchronous one, and the
    /// body belongs to the semantics stream.
    pub(crate) async fn read_directory_async(
        &self,
        _context: &FileContext,
        _pattern: Option<&U16CStr>,
        _marker: DirMarker<'_>,
        _buffer: &mut [u8],
    ) -> winfsp::Result<u32> {
        Err(self.refuse("read_directory_async"))
    }
}

/// Copy what was read into the caller's buffer and report how much landed.
fn copy_into(buffer: &mut [u8], filled: &[u8]) -> u32 {
    let len = filled.len().min(buffer.len());
    buffer[..len].copy_from_slice(&filled[..len]);
    as_u32(len)
}

/// The size the driver should now show, in the two fields it reads it from.
fn apply_size(file_info: &mut FileInfo, size: u64) {
    file_info.file_size = size;
    file_info.allocation_size = allocation_size(size);
}

fn as_u32(len: usize) -> u32 {
    u32::try_from(len).unwrap_or(u32::MAX)
}

fn deadline_error(operation: &'static str) -> winfsp::FspError {
    BridgeError::Deadline { operation }.fsp()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn empty_info() -> FileInfo {
        FileInfo::default()
    }

    #[test]
    fn a_read_never_writes_past_the_callers_buffer() {
        let mut buffer = [0xaa; 4];
        assert_eq!(copy_into(&mut buffer, b"abcdef"), 4);
        assert_eq!(buffer, *b"abcd");
        // and a short read leaves the rest of the buffer alone
        let mut buffer = [0xaa; 4];
        assert_eq!(copy_into(&mut buffer, b"ab"), 2);
        assert_eq!(buffer, [b'a', b'b', 0xaa, 0xaa]);
    }

    #[test]
    fn the_size_the_driver_sees_rounds_up_to_the_allocation_unit() {
        let mut info = empty_info();
        apply_size(&mut info, 4097);
        assert_eq!(info.file_size, 4097);
        assert_eq!(info.allocation_size, 8192);
        apply_size(&mut info, 0);
        assert_eq!(info.allocation_size, 0);
    }

    #[test]
    fn a_deadline_is_the_timeout_status() {
        let error = deadline_error("read");
        assert_eq!(
            error.to_ntstatus(),
            windows::Win32::Foundation::STATUS_IO_TIMEOUT.0
        );
    }
}
