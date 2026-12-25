//! Explicit warming with bounded concurrency.
//!
//! The caller drives this and can cancel it; there is no background task.
//! At most `config.prefetch_concurrency` fetches are in flight (semaphore
//! permits) and at most that many tasks exist in the join set, so the task
//! list is never unbounded. Already-cached blocks are counted, not refetched.

use std::sync::Arc;

use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::engine::{BlockData, BlockSource, CacheEngine};
use crate::error::CacheError;
use crate::key::BlockKey;

/// Outcome of one `prefetch` call. Cancellation is reported here rather
/// than as an error: whatever got warmed stays warmed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PrefetchReport {
    pub requested: usize,
    pub fetched_from_network: usize,
    /// Bytes the fetched blocks carried. What the network moved at the block
    /// level: already-cached blocks contribute nothing, and a short last block
    /// contributes what it actually is.
    pub fetched_bytes: u64,
    pub already_cached: usize,
    pub failed: usize,
    pub cancelled: bool,
}

/// Warm the given blocks with bounded concurrency: at most
/// `config.prefetch_concurrency` fetches in flight (semaphore permits),
/// at most that many spawned tasks (windowed join set -- the task list
/// is never unbounded). Already-cached blocks are counted, not
/// refetched. Cancellation stops new launches and reports partial
/// progress instead of failing the call.
pub(crate) async fn prefetch(
    engine: &Arc<CacheEngine>,
    keys: Vec<BlockKey>,
    token: &CancellationToken,
) -> PrefetchReport {
    let mut report = PrefetchReport {
        requested: keys.len(),
        ..PrefetchReport::default()
    };
    if token.is_cancelled() {
        report.cancelled = true;
        return report;
    }
    let concurrency = engine.config().prefetch_concurrency.max(1);
    let mut set: JoinSet<Result<BlockData, CacheError>> = JoinSet::new();
    let mut iter = keys.into_iter();
    let mut exhausted = false;
    while !exhausted || !set.is_empty() {
        while !exhausted && set.len() < concurrency {
            if token.is_cancelled() {
                report.cancelled = true;
                exhausted = true;
                break;
            }
            let Some(key) = iter.next() else {
                exhausted = true;
                break;
            };
            let engine = Arc::clone(engine);
            let semaphore = Arc::clone(&engine.prefetch_semaphore);
            let task_token = token.clone();
            set.spawn(async move {
                let Ok(_permit) = semaphore.acquire_owned().await else {
                    return Err(CacheError::Cancelled);
                };
                engine.get_block(&key, &task_token).await
            });
        }
        let Some(joined) = set.join_next().await else {
            break;
        };
        match joined {
            Ok(Ok(block)) => match block.source {
                BlockSource::Network => {
                    report.fetched_from_network += 1;
                    let bytes = block.data.len() as u64;
                    report.fetched_bytes += bytes;
                    engine.metrics.prefetch(bytes);
                }
                BlockSource::Memory | BlockSource::Disk => report.already_cached += 1,
            },
            Ok(Err(CacheError::Cancelled)) => {
                report.cancelled = true;
                report.failed += 1;
            }
            Ok(Err(_)) => report.failed += 1,
            Err(_) => report.failed += 1,
        }
        if token.is_cancelled() {
            report.cancelled = true;
        }
    }
    if token.is_cancelled() {
        report.cancelled = true;
    }
    report
}
