//! The crate's compatibility tests.
//!
//! two halves: the bridge and the byte contract, which need no WinFsp runtime at
//! all, and the live mount tests, which need the driver installed, a free drive
//! letter and `S3DRIVE_LIVE_MOUNT=1`. the live half talks to the volume through
//! `std::fs`, `Command` and the Win32 calls an installer or a game makes, so the
//! test cannot agree with a broken adapter by construction.
//!
//! the live half is one target with several subjects, so `cargo test --test
//! compatibility` is the whole live matrix: `live_harness` is the mount they all
//! share, `live` is the mount/content/listings surface, `live_meta` is the
//! metadata Windows asks about separately (share modes, timestamps, attributes,
//! security, memory mapping) and `live_lifecycle` is the volume going away under
//! an application.

#![cfg(feature = "winfsp-host")]
// a test asserts; unwrapping the thing under test is the assertion
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod io;
mod live;
mod live_harness;
mod live_lifecycle;
mod live_meta;
mod support;
