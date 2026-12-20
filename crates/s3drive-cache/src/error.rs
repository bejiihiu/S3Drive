//! Cache failures. Fetch problems arrive typed from the fetcher (transient
//! vs permanent matters for retry classification), io problems stay io, and
//! an offline miss is its own variant on purpose: callers must be able to
//! tell "not downloaded yet, network is off" apart from a real failure
//! without string matching.

use thiserror::Error;

use crate::fetcher::BlockFetchError;
use crate::key::BlockKey;
use s3drive_core::CoreError;

/// Failures of a cache operation.
#[derive(Debug, Error)]
pub enum CacheError {
    #[error("operation cancelled")]
    Cancelled,

    #[error(
        "offline mode: block {key} is not cached locally and network fetch is disabled \
         (offline only serves what was already downloaded; it does not promise sync)"
    )]
    OfflineMiss { key: BlockKey },

    #[error("invalid cache configuration: {0}")]
    InvalidConfig(String),

    #[error("block for {key} is {len} bytes, over the {limit}-byte capacity")]
    BlockTooLarge {
        key: BlockKey,
        len: usize,
        limit: u64,
    },

    #[error("invalid cache request: {0}")]
    InvalidRequest(String),

    #[error("fetcher returned {got} bytes for a {expected}-byte block range")]
    InvalidFetchSize { expected: u64, got: usize },

    #[error("block fetch failed: {0}")]
    Fetch(#[from] BlockFetchError),

    #[error("core type error: {0}")]
    Core(#[from] CoreError),

    /// Internal resource-bookkeeping failure (cachegirl registry, quota or
    /// backend layer). These are never fetch failures and never corrupt
    /// data -- they mean the bookkeeping side could not complete.
    #[error("cache bookkeeping error: {0}")]
    Internal(String),

    #[error("cache io error: {0}")]
    Io(#[from] std::io::Error),
}
