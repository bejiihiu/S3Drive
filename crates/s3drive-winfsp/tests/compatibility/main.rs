//! The crate's tests that need no WinFsp runtime: the bridge, the byte contract
//! and the admission limits, driven through the public surface only.
//!
//! a live mount is a different job in a different file: it needs the driver
//! installed and a free drive letter, and it talks to the volume through
//! `std::fs` so the test cannot agree with a broken adapter by construction.

#![cfg(feature = "winfsp-host")]
// a test asserts; unwrapping the thing under test is the assertion
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod io;
