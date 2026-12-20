//! The crate's compatibility tests.
//!
//! two halves: the bridge and the byte contract, which need no WinFsp runtime at
//! all, and the live mount tests in [`live`], which need the driver installed, a
//! free drive letter and `S3DRIVE_LIVE_MOUNT=1`. the live half talks to the
//! volume through `std::fs` so the test cannot agree with a broken adapter by
//! construction.

#![cfg(feature = "winfsp-host")]
// a test asserts; unwrapping the thing under test is the assertion
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod io;
mod live;
mod support;
