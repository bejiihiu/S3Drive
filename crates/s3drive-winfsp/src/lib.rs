//! The WinFsp adapter: the only crate in the workspace that knows what a
//! callback is.
//!
//! it turns WinFsp's callbacks into operations on the file engine, and the
//! engine's typed errors back into NTSTATUS. it owns no storage logic and no
//! retry budget: every failure it can see is already typed underneath, and its
//! job is to translate, not to interpret.
//!
//! ## what is here
//!
//! - [`ntstatus`]: one exhaustive table from engine errors to status codes;
//! - [`volume`]: volume parameters and volume info derived from configuration;
//! - [`state`]: the per-mount state every callback reads, and the FILETIME
//!   conversion both ways;
//! - with the `winfsp-host` feature: the `context` module with the single
//!   implementation of `FileSystemContext`/`AsyncFileSystemContext`, and the
//!   modules the semantics and I/O work fills in.
//!
//! ## the seam rule
//!
//! `FileSystemContext` can only be implemented once, so it is implemented once,
//! in `context`, and every method body there is a one-line forward to an
//! inherent method of the same name on `semantics`, `io` or `mount_state`. the
//! forwards are fixed here; the bodies live in the module that owns the
//! behaviour. that is what lets the name, directory, security, disposition,
//! rename and I/O work proceed in parallel without three people editing one
//! struct.
//!
//! `names`, `dir`, `fileinfo`, `security`, `disposition` and `rename` own the
//! synchronous semantics; `bridge`, `content`, `io` and `admission` own the
//! dispatcher-to-runtime path. `mount` owns the host lifecycle; `volume` and
//! `ntstatus` own the values and the status table.
//!
//! ## two rules the callbacks live under
//!
//! a panic in a callback reaches the application as
//! `STATUS_NONCONTINUABLE_EXCEPTION`, so no callback path unwraps anything. and
//! `FspError::IO` panics on an `io::ErrorKind` the crate does not know, so every
//! failure goes through [`ntstatus`] instead of wrapping a raw io error.

#![warn(missing_docs)]

pub mod limits;
pub mod ntstatus;
pub mod state;
pub mod volume;

#[cfg(feature = "winfsp-host")]
pub mod context;
#[cfg(feature = "winfsp-host")]
pub mod mount;

#[cfg(feature = "winfsp-host")]
pub mod admission;
#[cfg(feature = "winfsp-host")]
pub mod bridge;
#[cfg(feature = "winfsp-host")]
pub mod content;
#[cfg(feature = "winfsp-host")]
pub mod dir;
#[cfg(feature = "winfsp-host")]
pub mod disposition;
#[cfg(feature = "winfsp-host")]
pub mod fileinfo;
#[cfg(feature = "winfsp-host")]
pub mod io;
#[cfg(feature = "winfsp-host")]
pub mod names;
#[cfg(feature = "winfsp-host")]
pub mod rename;
#[cfg(feature = "winfsp-host")]
pub mod security;

#[cfg(feature = "winfsp-host")]
pub use context::{AdapterContext, FileContext};
