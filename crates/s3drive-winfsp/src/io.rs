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
//! `flush` is the durability point and the last chance to report a failure: it
//! commits through the engine and maps a conflict to a status the application
//! can see. a commit that fails during `close` has no return channel — the
//! staged bytes survive and the journal stays open, and that is a bug the user
//! reads about in `s3drive status`, not a status code.

use winfsp::U16CStr;
use winfsp::filesystem::{DirMarker, FileInfo};

use crate::context::{FileContext, Io};

impl Io {
    /// Read into the caller's buffer at an offset. a read at or past EOF is
    /// empty, never an error.
    pub(crate) fn read(
        &self,
        _context: &FileContext,
        _buffer: &mut [u8],
        _offset: u64,
    ) -> winfsp::Result<u32> {
        Err(self.refuse("read"))
    }

    /// Write and report the size the entry now has, which the driver shows
    /// without a second query.
    pub(crate) fn write(
        &self,
        _context: &FileContext,
        _buffer: &[u8],
        _offset: u64,
        _write_to_eof: bool,
        _constrained_io: bool,
        _file_info: &mut FileInfo,
    ) -> winfsp::Result<u32> {
        Err(self.refuse("write"))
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

    /// The async read. runs on the adapter's runtime, completes the IRP later.
    pub(crate) async fn read_async(
        &self,
        _context: &FileContext,
        _buffer: &mut [u8],
        _offset: u64,
    ) -> winfsp::Result<u32> {
        Err(self.refuse("read_async"))
    }

    /// The async write. see the module notes on why this one is never dropped
    /// mid-flight.
    pub(crate) async fn write_async(
        &self,
        _context: &FileContext,
        _buffer: &[u8],
        _offset: u64,
        _write_to_eof: bool,
        _constrained_io: bool,
        _file_info: &mut FileInfo,
    ) -> winfsp::Result<u32> {
        Err(self.refuse("write_async"))
    }

    /// The async listing: same buffer contract as the synchronous one.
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
