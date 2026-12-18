//! The network side of the cache, behind a trait.
//!
//! The cache owns placement, integrity and coalescing; the fetcher owns the
//! wire. A provider adapter implements this over a range GET (the storage
//! layer's job, not this crate's), ideally with the conditional headers for
//! `request.revision()` so a changed object cannot sneak stale bytes in.
//! Errors come back classified -- transient vs permanent is what lets the
//! centralized retry util in `s3drive-utils` decide, exactly once.

use std::future::Future;
use std::pin::Pin;

use bytes::Bytes;
use s3drive_core::{ByteRange, FileId, Revision};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

/// Boxed future returned by [`BlockFetcher`] methods (dyn-compatible
/// without another dependency layer, same reasoning as the storage trait).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Why a fetch failed, classified for retry decisions.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum BlockFetchError {
    #[error("fetch cancelled")]
    Cancelled,
    #[error("block not found at the provider")]
    NotFound,
    #[error("transient fetch failure: {0}")]
    Transient(String),
    #[error("permanent fetch failure: {0}")]
    Permanent(String),
}

impl BlockFetchError {
    /// Transient is the only retryable class. Not-found, permanent and
    /// cancelled must never be retried by the centralized util.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Transient(_))
    }
}

/// One block fetch: which block, of which revision, which byte range to ask
/// the provider for (the range is the whole block; a short answer is only
/// legitimate at EOF).
#[derive(Debug, Clone)]
pub struct FetchRequest {
    file_id: FileId,
    revision: Revision,
    range: ByteRange,
    block_index: u64,
}

impl FetchRequest {
    pub fn new(file_id: FileId, revision: Revision, range: ByteRange, block_index: u64) -> Self {
        Self {
            file_id,
            revision,
            range,
            block_index,
        }
    }

    pub fn file_id(&self) -> FileId {
        self.file_id
    }

    pub fn revision(&self) -> &Revision {
        &self.revision
    }

    pub fn range(&self) -> ByteRange {
        self.range
    }

    pub fn block_index(&self) -> u64 {
        self.block_index
    }
}

/// Fetches one block range from the provider. Implementations must honour
/// `token` promptly and return at most `request.range()` bytes (fewer only
/// at EOF); oversize answers are rejected by the cache.
pub trait BlockFetcher: Send + Sync {
    fn fetch_block<'a>(
        &'a self,
        request: &'a FetchRequest,
        token: CancellationToken,
    ) -> BoxFuture<'a, Result<Bytes, BlockFetchError>>;
}
