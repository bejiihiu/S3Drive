//! The adapter's own failures onto NTSTATUS.
//!
//! two rules from the research work are easy to forget and expensive to debug:
//!
//! - status constants are taken from the `windows` crate, never typed as hex.
//!   a hand-typed code once surfaced as `os error -2147483645` instead of
//!   end-of-file.
//! - nothing here goes through [`winfsp::FspError::IO`]. that conversion panics
//!   on an `io::ErrorKind` the crate does not know, and a panic in a callback
//!   reaches the application as `STATUS_NONCONTINUABLE_EXCEPTION`.

use windows::Win32::Foundation::{
    NTSTATUS, STATUS_CANCELLED, STATUS_IO_TIMEOUT, STATUS_NOT_SUPPORTED,
};

/// Something the adapter itself decided, as opposed to something the engine
/// reported. kept apart from the engine's error type so "we refused" and "the
/// store broke" cannot be confused in a trace.
#[derive(Debug, thiserror::Error)]
pub enum AdapterError {
    /// The call ran out of its per-operation deadline before the work finished.
    ///
    /// the work is left to finish on its own; the callback owning no kernel
    /// buffer any more, dropping the reply is safe.
    #[error("{operation} exceeded its deadline")]
    Deadline {
        /// Operation that timed out, for the trace.
        operation: &'static str,
    },
    /// The dispatcher went away while the call was in flight, or the mount is
    /// shutting down.
    #[error("the volume is shutting down")]
    ShuttingDown,
    /// The adapter does not do this. today that is every callback whose stream
    /// has not filled its body in yet, and permanently the features this
    /// volume declares unsupported (streams, reparse points, attributes).
    #[error("not supported by this adapter: {what}")]
    Unsupported {
        /// Callback or feature that refused, for the trace.
        what: &'static str,
    },
}

/// The status an application sees for something the adapter decided.
pub fn status_for_adapter(error: &AdapterError) -> NTSTATUS {
    match error {
        AdapterError::Deadline { .. } => STATUS_IO_TIMEOUT,
        AdapterError::ShuttingDown => STATUS_CANCELLED,
        AdapterError::Unsupported { .. } => STATUS_NOT_SUPPORTED,
    }
}

/// Wrap a status as the error the winfsp traits expect.
#[cfg(feature = "winfsp-host")]
#[must_use]
pub fn fsp(status: NTSTATUS) -> winfsp::FspError {
    winfsp::FspError::NTSTATUS(status.0)
}

/// The typed refusal for a callback that is not implemented (yet, or at all).
#[cfg(feature = "winfsp-host")]
#[must_use]
pub fn unsupported(what: &'static str) -> winfsp::FspError {
    fsp(status_for_adapter(&AdapterError::Unsupported { what }))
}
