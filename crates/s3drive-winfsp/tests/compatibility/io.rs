//! Read, write and the hop they run through, without mounting anything.
//!
//! two halves:
//!
//! - the bridge: a request comes back from the runtime, a shutdown releases a
//!   caller that is still waiting and refuses what comes after it, and the
//!   admission limit is what the configuration said it is;
//! - the byte contract every read and write goes through: an offset is passed
//!   through untouched, EOF is empty rather than an error, append resolves at
//!   the end of the file, constrained io never extends it, and a gap nobody
//!   wrote reads back as zeros.
//!
//! deadlines shorter than a request class are a crate-internal knob, so the
//! expiry cases live in the unit tests next to the scheduler they exercise; what
//! is here is the contract an outside caller can see.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use s3drive_fs::FsError;
use s3drive_winfsp::admission::{BridgeConfig, Class};
use s3drive_winfsp::bridge::{Bridge, BridgeError};
use s3drive_winfsp::content::{Content, read_into, write_from};

fn bridge() -> Bridge {
    Bridge::start(BridgeConfig {
        admission_limit: 2,
        queue_capacity: 2,
        worker_threads: 2,
        ..BridgeConfig::default()
    })
    .expect("the adapter runtime starts")
}

#[test]
fn a_request_comes_back_with_its_answer_from_the_runtime() {
    let bridge = bridge();
    let caller = thread::current().id();
    let answer = bridge
        .submit("answer", Class::Metadata, async move {
            // the hop really happened: this is not the caller's thread
            assert_ne!(thread::current().id(), caller);
            Ok(7 * 6)
        })
        .expect("the request is answered");
    assert_eq!(answer, 42);
}

#[test]
fn a_shutdown_releases_a_caller_and_refuses_the_next_request() {
    let bridge = bridge();
    let running = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&running);
    thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            bridge.submit("pending", Class::Io, async move {
                flag.store(true, Ordering::SeqCst);
                // never resolves: only the shutdown can get this caller out
                std::future::pending::<()>().await;
                Ok(())
            })
        });
        let started = std::time::Instant::now();
        while !running.load(Ordering::SeqCst) {
            assert!(
                started.elapsed() < std::time::Duration::from_secs(10),
                "the request never reached the runtime"
            );
            thread::sleep(std::time::Duration::from_millis(5));
        }
        bridge.shutdown();
        let outcome = waiter.join().expect("the caller returns");
        assert!(matches!(outcome, Err(BridgeError::ShuttingDown)));
    });
    assert!(
        matches!(
            bridge.submit("after", Class::Metadata, async { Ok(()) }),
            Err(BridgeError::ShuttingDown)
        ),
        "a shut-down bridge accepted a request"
    );
}

#[test]
fn the_admission_limit_is_the_one_the_configuration_asked_for() {
    assert_eq!(bridge().admission_limit(), 2);
    assert_eq!(
        Bridge::start(BridgeConfig {
            admission_limit: 1,
            queue_capacity: 1,
            worker_threads: 1,
            ..BridgeConfig::default()
        })
        .expect("the adapter runtime starts")
        .admission_limit(),
        1
    );
}

#[test]
fn every_request_class_carries_a_deadline_and_commits_get_the_longest() {
    assert!(Class::Metadata.deadline() < Class::Io.deadline());
    assert!(Class::Io.deadline() < Class::Commit.deadline());
    assert!(Class::Commit.deadline() >= std::time::Duration::from_secs(60));
}

/// A file in a `Vec` with the engine's contract, plus a record of every call so
/// a test can see exactly what the adapter asked for.
struct FakeContent {
    bytes: Mutex<Vec<u8>>,
    writes: AtomicUsize,
}

impl FakeContent {
    fn holding(data: &[u8]) -> Arc<Self> {
        Arc::new(Self {
            bytes: Mutex::new(data.to_vec()),
            writes: AtomicUsize::new(0),
        })
    }

    fn bytes(&self) -> Vec<u8> {
        self.bytes.lock().expect("the fake is not poisoned").clone()
    }
}

impl Content for FakeContent {
    async fn read_at(&self, offset: u64, buffer: &mut [u8]) -> Result<usize, FsError> {
        let bytes = self.bytes.lock().expect("the fake is not poisoned");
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
        self.writes.fetch_add(1, Ordering::SeqCst);
        let mut bytes = self.bytes.lock().expect("the fake is not poisoned");
        let start = usize::try_from(offset).expect("the test writes at a small offset");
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
        Ok(())
    }

    async fn size(&self) -> Result<u64, FsError> {
        Ok(self.bytes.lock().expect("the fake is not poisoned").len() as u64)
    }
}

#[tokio::test]
async fn a_read_past_the_end_is_empty_and_not_an_error() {
    let content = FakeContent::holding(b"abc");
    let mut buffer = [0u8; 16];
    assert_eq!(read_into(&*content, 4096, &mut buffer).await.unwrap(), 0);
}

#[tokio::test]
async fn a_partial_read_reports_what_fits_and_leaves_the_rest_alone() {
    let content = FakeContent::holding(b"abcdef");
    let mut buffer = [0xffu8; 8];
    let filled = read_into(&*content, 4, &mut buffer).await.unwrap();
    assert_eq!(filled, 2);
    assert_eq!(&buffer[..2], b"ef");
    assert_eq!(buffer[2], 0xff, "the read wrote past what it read");
}

#[tokio::test]
async fn a_write_past_the_end_leaves_a_zero_gap_the_caller_can_read_back() {
    let content = FakeContent::holding(b"abc");
    let (written, size) = write_from(&*content, 5, b"xy", false, false).await.unwrap();
    assert_eq!((written, size), (2, 7));
    assert_eq!(content.bytes(), b"abc\0\0xy");
}

#[tokio::test]
async fn append_ignores_the_drivers_offset_and_writes_at_the_end() {
    let content = FakeContent::holding(b"abc");
    let (written, size) = write_from(&*content, 0, b"de", true, false).await.unwrap();
    assert_eq!((written, size), (2, 5));
    assert_eq!(content.bytes(), b"abcde");
}

#[tokio::test]
async fn constrained_io_never_extends_the_file() {
    let content = FakeContent::holding(b"abcd");
    let (written, size) = write_from(&*content, 2, b"WXYZ", false, true)
        .await
        .unwrap();
    assert_eq!((written, size), (2, 4));
    assert_eq!(content.bytes(), b"abWX");

    // entirely past EOF: nothing is even attempted
    let content = FakeContent::holding(b"abcd");
    let (written, size) = write_from(&*content, 8, b"WXYZ", false, true)
        .await
        .unwrap();
    assert_eq!((written, size), (0, 4));
    assert_eq!(content.writes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn an_empty_write_stages_nothing() {
    let content = FakeContent::holding(b"abc");
    let (written, size) = write_from(&*content, 0, b"", false, false).await.unwrap();
    assert_eq!((written, size), (0, 3));
    assert_eq!(content.writes.load(Ordering::SeqCst), 0);
}

/// The trait is public so a caller can bring its own content; the contract it
/// has to keep is written down here as well as in the docs.
#[tokio::test]
async fn buffering_a_read_never_trusts_content_that_reports_too_much() {
    struct Lying;
    impl Content for Lying {
        async fn read_at(&self, _: u64, buffer: &mut [u8]) -> Result<usize, FsError> {
            Ok(buffer.len() * 4)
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
