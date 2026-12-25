//! Fault-injection tests for the storage core: crash windows, corruption and
//! races. Nothing here is production code — the crate carries a fake object
//! store that can be told to break in specific, deterministic ways plus a
//! "world" (sqlite metadata, staging directory, block cache) that can be
//! mounted, crashed and mounted again.
//!
//! Run with `cargo test -p s3drive-fault-tests`. Three groups are gated
//! behind environment variables because they need a host that can express the
//! fault; without the gate they print why they were skipped and pass, so an
//! ordinary run stays green everywhere:
//!
//! - `S3DRIVE_FAULT_PROCESS=1` -- kills a real child process (needs a stable
//!   environment and would only add noise elsewhere);
//! - `S3DRIVE_FAULT_ACL=1` -- denies write access to the cache/staging
//!   directories with `icacls` (the deny is removed again on drop);
//! - `S3DRIVE_FAULT_VOLUME=<path>` -- fills a *small* volume until the disk
//!   reports full, then checks the engine says so typed.

pub mod fleet;
pub mod support;
