//! Shared harness for the bench targets: nothing here ships, but everything
//! here has to be honest, or the numbers lie.
//!
//! [`fake`] is the object store substitute: one bucket in memory that really
//! enforces conditional writes and really runs the multipart lifecycle, so a
//! commit measured through it does the same walks the production path does,
//! minus the wire. Real latency (S3, WinFsp) is measured elsewhere and is
//! deliberately not simulated here.

#![allow(clippy::unwrap_used, clippy::expect_used)]

pub mod fake;
