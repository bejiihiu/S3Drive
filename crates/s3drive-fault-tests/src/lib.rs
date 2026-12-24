//! Fault-injection tests for the storage core: crash windows, corruption and
//! races. Nothing here is production code — the crate carries a fake object
//! store that can be told to break in specific, deterministic ways plus a
//! "world" (sqlite metadata, staging directory, block cache) that can be
//! mounted, crashed and mounted again.
//!
//! Run with `cargo test -p s3drive-fault-tests`. The one test that kills a
//! real child process is gated behind `S3DRIVE_FAULT_PROCESS=1`: it needs a
//! stable environment and would only add noise to an ordinary run.

pub mod support;
