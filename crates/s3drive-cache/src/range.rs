//! Assembling a byte range out of whole blocks.
//!
//! A range read is a handful of independent block reads plus one splice, and
//! the interesting decisions are all in the "how many at once" and "in what
//! order" -- which is why they live here and not in the engine's main flow.
//!
//! - **Concurrency**: each block gets a permit from the engine's range
//!   semaphore (`fetch_concurrency`, default 4). That is how many block
//!   fetches one range may have on the wire, and also the extra RAM it may
//!   hold: `fetch_concurrency * block_size` on top of the bytes asked for.
//!   Read-ahead runs inside the permit its own block already holds, so it
//!   never takes a second one.
//! - **Order**: the blocks are joined in index order, so the assembled bytes
//!   are the same on every run and the first failure is the caller's, not
//!   whichever block happened to lose the race.
//! - **Single-flight**: every block goes through `get_block`, so a range and a
//!   single-block read of the same bytes share the same flight, the same disk
//!   layer and the same L1 entry.

use bytes::{Bytes, BytesMut};
use futures_util::future::try_join_all;
use s3drive_core::{ByteRange, FileId, Revision};
use tokio_util::sync::CancellationToken;

use crate::engine::CacheEngine;
use crate::error::CacheError;
use crate::key::BlockKey;

impl CacheEngine {
    /// Assemble `range` from the blocks it covers. See the module docs for the
    /// concurrency, ordering and RAM story.
    pub(crate) async fn assemble_range(
        &self,
        file_id: FileId,
        revision: &Revision,
        range: ByteRange,
        token: &CancellationToken,
    ) -> Result<Bytes, CacheError> {
        let end = range.end_inclusive().ok_or_else(|| {
            CacheError::InvalidRequest("open-ended ranges cannot be assembled".into())
        })?;
        let block_size = self.config().block_size;
        let first = range.start() / block_size;
        let last = end / block_size;

        let blocks = (first..=last).map(|index| async move {
            let key = BlockKey::new(file_id, revision.clone(), index);
            let _permit =
                self.range_semaphore.acquire().await.map_err(|_| {
                    CacheError::Internal("the range semaphore was closed".to_owned())
                })?;
            self.get_block(&key, token).await
        });
        let blocks = try_join_all(blocks).await?;

        let mut out = BytesMut::with_capacity(
            usize::try_from(range.len().unwrap_or(0)).unwrap_or(usize::MAX),
        );
        for (step, block) in blocks.iter().enumerate() {
            let index = first + step as u64;
            let block_start = index * block_size;
            let lo = range.start().max(block_start) - block_start;
            let hi = (end + 1).min(block_start + block.data.len() as u64) - block_start;
            if hi > lo {
                let lo_usize = usize::try_from(lo).unwrap_or(usize::MAX);
                let hi_usize = usize::try_from(hi).unwrap_or(usize::MAX);
                out.extend_from_slice(&block.data[lo_usize..hi_usize]);
            }
        }
        Ok(out.freeze())
    }
}
