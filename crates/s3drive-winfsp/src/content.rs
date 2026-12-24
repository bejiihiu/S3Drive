//! What the adapter needs from an open file: bytes at an offset, the current
//! size, and a commit.
//!
//! the io callbacks do not know what a `FileHandle` is, on purpose: they know
//! these four operations. the production implementation is the engine's handle
//! plus the engine (for the size, which the engine overlays with the pending
//! staged bytes); the tests substitute their own.
//!
//! ## offsets
//!
//! winfsp passes the offset on every call, so the engine's per-handle cursor is
//! never used and stays at zero. the one place the adapter resolves an offset
//! itself is `write_to_eof` (append mode), where the driver's offset is
//! meaningless and the file's size at the moment of the write is what counts.
//!
//! ## end of file
//!
//! a read at or past EOF is zero bytes and `STATUS_SUCCESS`, never an error: a
//! caller that hits EOF is not broken. a write past EOF is legal and leaves the
//! gap as zeros, which is the engine's business, not the adapter's.

use std::future::Future;
use std::sync::Arc;

use s3drive_fs::{FileEngine, FileHandle, FsError};

/// What one open handle can do with the file's content.
///
/// the module docs explain why this is a trait and not the engine's handle
/// directly: the translation the adapter does has to be testable without a
/// bucket behind it.
pub trait Content: Send + Sync {
    /// Fill `buffer` from `offset` and report how many bytes landed.
    ///
    /// a read at or past EOF fills nothing and reports zero. a partial read
    /// (the file ends inside the buffer) reports what it read, not an error.
    fn read_at(
        &self,
        offset: u64,
        buffer: &mut [u8],
    ) -> impl Future<Output = Result<usize, FsError>> + Send;

    /// Write `data` at `offset`, extending the file when the write passes EOF.
    /// reports how many bytes were taken.
    fn write_at(
        &self,
        offset: u64,
        data: &[u8],
    ) -> impl Future<Output = Result<usize, FsError>> + Send;

    /// Commit whatever is staged. this is the durability point.
    fn flush(&self) -> impl Future<Output = Result<(), FsError>> + Send;

    /// Current size, with pending staged bytes already counted.
    fn size(&self) -> impl Future<Output = Result<u64, FsError>> + Send;
}

/// A handle the adapter can let go of.
///
/// separate from [`Content`] because the release is one-shot and consuming: the
/// staged bytes belong to the handle, not to the entry, and the engine's close
/// is where they are committed and a pending delete is finished.
pub(crate) trait Close: Send + 'static {
    /// Commit what is staged, finish a pending delete, and let the handle go.
    fn close(self) -> impl Future<Output = Result<(), FsError>> + Send;
}

impl Close for FileHandle {
    async fn close(self) -> Result<(), FsError> {
        FileHandle::close(self).await
    }
}

/// What happened when the adapter let go of a handle.
#[derive(Debug)]
pub(crate) enum Release {
    /// The context held the only reference, so the handle closed: a writer's
    /// last close committed what it staged, and the last close of all finished
    /// a pending delete.
    Closed(Result<(), FsError>),
    /// An operation still held a reference. nothing was closed here, and the
    /// staged bytes are the engine's recovery problem, which it says out loud.
    Shared,
}

/// Release a handle the adapter is done with.
///
/// the context holds one owner in the normal case, and this is where that owner
/// reaches the engine exactly once. a read that outlived its handle keeps a
/// reference, and then the close cannot happen: reporting that is the point,
/// because silently dropping it would leave staged bytes nobody knows about.
pub(crate) async fn release<H: Close>(handle: Arc<H>) -> Release {
    match Arc::into_inner(handle) {
        Some(handle) => Release::Closed(handle.close().await),
        None => Release::Shared,
    }
}

/// Read at most `buffer.len()` bytes at `offset`.
///
/// the clamp is not paranoia about the engine: `Content` is a trait, and a
/// read that reports more bytes than the buffer holds must not write past it.
///
/// # Errors
///
/// whatever the engine reports: a closed handle, a block that would not come
/// back from the store.
pub async fn read_into<C: Content + ?Sized>(
    content: &C,
    offset: u64,
    buffer: &mut [u8],
) -> Result<usize, FsError> {
    let filled = content.read_at(offset, buffer).await?;
    Ok(filled.min(buffer.len()))
}

/// Write `data` at `offset`, or at the current end of file in append mode.
///
/// reports the bytes taken and the size the file has afterwards, which is what
/// the driver shows without a second query.
///
/// constrained io (the paging path) must not extend the file: whatever of the
/// write falls past EOF is dropped, and a write entirely past EOF takes nothing.
///
/// # Errors
///
/// whatever the engine reports: a read-only handle, an offset overflow, a
/// staging failure.
pub async fn write_from<C: Content + ?Sized>(
    content: &C,
    offset: u64,
    data: &[u8],
    append: bool,
    constrained: bool,
) -> Result<(usize, u64), FsError> {
    let offset = if append {
        content.size().await?
    } else {
        offset
    };
    let data = if constrained {
        let room = content.size().await?.saturating_sub(offset);
        let allowed = usize::try_from(room.min(data.len() as u64)).unwrap_or(data.len());
        &data[..allowed]
    } else {
        data
    };
    let written = if data.is_empty() {
        0
    } else {
        content.write_at(offset, data).await?
    };
    let size = content.size().await?;
    Ok((written, size))
}

/// [`read_into`] with a buffer the caller hands over: the sync hop must own
/// everything it sends to the runtime, because the caller's buffer dies with
/// the call.
pub(crate) async fn read_owned<C: Content>(
    content: C,
    offset: u64,
    len: usize,
) -> Result<Vec<u8>, FsError> {
    let mut buffer = vec![0u8; len];
    let filled = read_into(&content, offset, &mut buffer).await?;
    buffer.truncate(filled);
    Ok(buffer)
}

/// [`write_from`] over owned bytes, for the same reason as [`read_owned`].
pub(crate) async fn write_owned<C: Content>(
    content: C,
    offset: u64,
    data: Vec<u8>,
    append: bool,
    constrained: bool,
) -> Result<(usize, u64), FsError> {
    write_from(&content, offset, &data, append, constrained).await
}

/// The production [`Content`]: one engine handle and the engine it belongs to.
pub(crate) struct HandleContent {
    handle: Arc<FileHandle>,
    engine: Arc<FileEngine>,
}

impl HandleContent {
    pub(crate) fn new(handle: Arc<FileHandle>, engine: Arc<FileEngine>) -> Self {
        Self { handle, engine }
    }
}

impl Content for HandleContent {
    async fn read_at(&self, offset: u64, buffer: &mut [u8]) -> Result<usize, FsError> {
        let bytes = self.handle.read_at(offset, buffer.len()).await?;
        let filled = bytes.len().min(buffer.len());
        buffer[..filled].copy_from_slice(&bytes[..filled]);
        Ok(filled)
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize, FsError> {
        self.handle.write_at(offset, data).await
    }

    async fn flush(&self) -> Result<(), FsError> {
        self.handle.flush().await
    }

    async fn size(&self) -> Result<u64, FsError> {
        let entry = self.engine.getattr_by_id(self.handle.entry_id()).await?;
        Ok(entry.size)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// A file in a `Vec`, with the engine's contract: a write past EOF leaves
    /// zeros, a read at EOF is empty, and every call is recorded so a test can
    /// assert the offset the adapter passed through.
    #[derive(Clone, Debug, PartialEq, Eq)]
    enum Call {
        Read {
            offset: u64,
            len: usize,
        },
        Write {
            offset: u64,
            len: usize,
            append: bool,
        },
        Flush,
        Size,
    }

    struct FakeContent {
        bytes: Mutex<Vec<u8>>,
        calls: Mutex<Vec<Call>>,
        flushes: AtomicUsize,
    }

    impl FakeContent {
        fn holding(data: &[u8]) -> Self {
            Self {
                bytes: Mutex::new(data.to_vec()),
                calls: Mutex::new(Vec::new()),
                flushes: AtomicUsize::new(0),
            }
        }

        fn bytes(&self) -> Vec<u8> {
            self.bytes.lock().unwrap().clone()
        }

        fn calls(&self) -> Vec<Call> {
            self.calls.lock().unwrap().clone()
        }

        fn record(&self, call: Call) {
            self.calls.lock().unwrap().push(call);
        }
    }

    impl Content for FakeContent {
        async fn read_at(&self, offset: u64, buffer: &mut [u8]) -> Result<usize, FsError> {
            self.record(Call::Read {
                offset,
                len: buffer.len(),
            });
            let bytes = self.bytes.lock().unwrap();
            let start = usize::try_from(offset).unwrap_or(usize::MAX);
            if start >= bytes.len() {
                return Ok(0);
            }
            let end = (start + buffer.len()).min(bytes.len());
            let filled = end - start;
            buffer[..filled].copy_from_slice(&bytes[start..end]);
            Ok(filled)
        }

        async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize, FsError> {
            self.record(Call::Write {
                offset,
                len: data.len(),
                append: false,
            });
            let mut bytes = self.bytes.lock().unwrap();
            let start = usize::try_from(offset).unwrap();
            if bytes.len() < start {
                bytes.resize(start, 0);
            }
            let end = start + data.len();
            if bytes.len() < end {
                bytes.resize(end, 0);
            }
            bytes[start..end].copy_from_slice(data);
            Ok(data.len())
        }

        async fn flush(&self) -> Result<(), FsError> {
            self.record(Call::Flush);
            self.flushes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn size(&self) -> Result<u64, FsError> {
            self.record(Call::Size);
            Ok(self.bytes.lock().unwrap().len() as u64)
        }
    }

    #[tokio::test]
    async fn a_read_past_the_end_is_empty_and_not_an_error() {
        let content = FakeContent::holding(b"abc");
        let mut buffer = [0u8; 8];
        let filled = read_into(&content, 4096, &mut buffer).await.unwrap();
        assert_eq!(filled, 0);
        assert_eq!(
            content.calls(),
            vec![Call::Read {
                offset: 4096,
                len: 8
            }]
        );
    }

    #[tokio::test]
    async fn a_partial_read_reports_what_fits_and_nothing_more() {
        let content = FakeContent::holding(b"abcdef");
        let mut buffer = [0u8; 8];
        let filled = read_into(&content, 4, &mut buffer).await.unwrap();
        assert_eq!(filled, 2);
        assert_eq!(&buffer[..filled], b"ef");
        assert_eq!(buffer[2], 0, "the read wrote past what it read");
    }

    #[tokio::test]
    async fn a_read_is_clamped_even_if_the_content_reports_too_much() {
        struct Lying;
        impl Content for Lying {
            async fn read_at(&self, _: u64, buffer: &mut [u8]) -> Result<usize, FsError> {
                Ok(buffer.len() + 64)
            }
            async fn write_at(&self, _: u64, _: &[u8]) -> Result<usize, FsError> {
                Ok(0)
            }
            async fn flush(&self) -> Result<(), FsError> {
                Ok(())
            }
            async fn size(&self) -> Result<u64, FsError> {
                Ok(0)
            }
        }
        let mut buffer = [0u8; 4];
        assert_eq!(read_into(&Lying, 0, &mut buffer).await.unwrap(), 4);
    }

    #[tokio::test]
    async fn a_write_past_the_end_leaves_a_zero_gap_and_reports_the_new_size() {
        let content = FakeContent::holding(b"abc");
        let (written, size) = write_from(&content, 6, b"xy", false, false).await.unwrap();
        assert_eq!((written, size), (2, 8));
        assert_eq!(content.bytes(), b"abc\0\0\0xy");
        // and the gap reads back as the zeros nobody wrote
        let mut gap = [0xffu8; 3];
        assert_eq!(read_into(&content, 3, &mut gap).await.unwrap(), 3);
        assert_eq!(gap, [0, 0, 0]);
        // the adapter passed the winfsp offset through untouched
        assert_eq!(
            content.calls()[0],
            Call::Write {
                offset: 6,
                len: 2,
                append: false
            }
        );
    }

    #[tokio::test]
    async fn append_writes_at_the_end_of_the_file_whatever_offset_the_driver_passed() {
        let content = FakeContent::holding(b"abc");
        let (written, size) = write_from(&content, 0, b"de", true, false).await.unwrap();
        assert_eq!((written, size), (2, 5));
        assert_eq!(content.bytes(), b"abcde");
        assert!(content.calls().iter().any(|call| matches!(
            call,
            Call::Write {
                offset: 3,
                len: 2,
                ..
            }
        )));
    }

    #[tokio::test]
    async fn constrained_io_never_extends_the_file() {
        let content = FakeContent::holding(b"abcd");
        // two bytes fit before EOF
        let (written, size) = write_from(&content, 2, b"WXYZ", false, true).await.unwrap();
        assert_eq!((written, size), (2, 4));
        assert_eq!(content.bytes(), b"abWX");

        // nothing fits past EOF, so nothing is even attempted
        let content = FakeContent::holding(b"abcd");
        let (written, size) = write_from(&content, 9, b"WXYZ", false, true).await.unwrap();
        assert_eq!((written, size), (0, 4));
        assert!(
            !content
                .calls()
                .iter()
                .any(|call| matches!(call, Call::Write { .. })),
            "a write entirely past EOF still reached the engine"
        );
    }

    #[tokio::test]
    async fn an_empty_write_takes_nothing_and_does_not_stage() {
        let content = FakeContent::holding(b"abc");
        let (written, size) = write_from(&content, 0, b"", false, false).await.unwrap();
        assert_eq!((written, size), (0, 3));
        assert!(
            !content
                .calls()
                .iter()
                .any(|call| matches!(call, Call::Write { .. }))
        );
    }

    #[tokio::test]
    async fn the_owned_read_hop_hands_back_exactly_what_was_read() {
        let content = FakeContent::holding(b"abcdef");
        let filled = read_owned(content, 2, 16).await.unwrap();
        assert_eq!(filled, b"cdef");
    }

    #[tokio::test]
    async fn a_flush_is_the_durability_point_and_happens_once() {
        let content = FakeContent::holding(b"abc");
        content.flush().await.unwrap();
        assert_eq!(content.flushes.load(Ordering::SeqCst), 1);
    }

    /// A handle that only counts its release, so the rule can be tested without
    /// an engine behind it.
    struct FakeHandle {
        closes: Arc<AtomicUsize>,
    }

    impl Close for FakeHandle {
        async fn close(self) -> Result<(), FsError> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn the_last_reference_closes_the_handle_exactly_once() {
        let closes = Arc::new(AtomicUsize::new(0));
        let handle = Arc::new(FakeHandle {
            closes: Arc::clone(&closes),
        });
        let outcome = release(handle).await;
        assert!(matches!(outcome, Release::Closed(Ok(()))));
        assert_eq!(closes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_handle_an_operation_still_holds_is_reported_instead_of_closed() {
        let closes = Arc::new(AtomicUsize::new(0));
        let handle = Arc::new(FakeHandle {
            closes: Arc::clone(&closes),
        });
        // a read that outlived its handle keeps the same reference
        let in_flight = Arc::clone(&handle);
        let outcome = release(Arc::clone(&handle)).await;
        assert!(matches!(outcome, Release::Shared));
        assert_eq!(
            closes.load(Ordering::SeqCst),
            0,
            "the handle was closed while an operation still held it"
        );
        drop(in_flight);
        // and the release it could not do then still happens once it can
        assert!(matches!(release(handle).await, Release::Closed(Ok(()))));
        assert_eq!(closes.load(Ordering::SeqCst), 1);
    }
}
