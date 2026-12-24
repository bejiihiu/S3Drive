//! The disk layer, as the engine sees it: optional by design.
//!
//! L2 has one job -- keep blocks across restarts -- and it is never the layer
//! that decides whether a byte can be served: the bucket and the network are.
//! So the engine treats the cache directory as a resource it may not get: when
//! the directory cannot be opened the engine opens anyway and runs L1 plus the
//! network, reads keep working and the volume mounts. Only an operation whose
//! whole purpose is disk durability -- an explicit `put_block` of staged data
//! -- is refused, because silently dropping those bytes would lose work.
//!
//! A fault that arrives *after* the mount is a different shape: the directory
//! stops taking writes, the volume filled up, somebody truncated a block. The
//! L2 is still there and individual operations fail. Those are counted and
//! logged once, and never handed to a reader -- see `CacheEngine::store_fetched`
//! and `CacheEngine::block_from_disk`.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::config::CacheConfig;
use crate::disk::DiskCache;
use crate::error::CacheError;
use crate::key::BlockKey;
use crate::metrics::CacheMetrics;

pub(crate) struct L2 {
    /// `None` when the block directory could not be opened at startup.
    disk: Option<Arc<DiskCache>>,
    /// Why there is no disk layer, kept for the refusal message.
    problem: Option<String>,
    /// The first non-fatal fault logs a warn, the rest drop to debug: a broken
    /// directory fires once per block, and a log storm during an outage is its
    /// own outage.
    fault_logged: AtomicBool,
}

impl L2 {
    /// Open the disk layer, degrading instead of failing: `root` being
    /// unusable costs the engine its L2, not the mount. One warn says why.
    pub(crate) async fn open(
        root: impl Into<PathBuf>,
        config: &CacheConfig,
        metrics: Arc<CacheMetrics>,
    ) -> Self {
        match DiskCache::open(root, config.l2_capacity_bytes, config.block_size, metrics).await {
            Ok(disk) => Self {
                disk: Some(Arc::new(disk)),
                problem: None,
                fault_logged: AtomicBool::new(false),
            },
            Err(error) => {
                tracing::warn!(
                    %error,
                    "block cache is running without its disk layer: reads are served from \
                     L1 and the network, and nothing read-through is persisted"
                );
                Self {
                    disk: None,
                    problem: Some(error.to_string()),
                    fault_logged: AtomicBool::new(false),
                }
            }
        }
    }

    /// The disk layer, when the engine has one.
    pub(crate) fn disk(&self) -> Option<&DiskCache> {
        self.disk.as_deref()
    }

    pub(crate) fn available(&self) -> bool {
        self.disk.is_some()
    }

    /// The refusal for an operation that needs the disk layer to mean
    /// anything: with no layer there is nowhere durable to put staged bytes
    /// and no flag to set or clear, so a silent `Ok(false)` would read as
    /// "nothing to do" when the truth is "there is no disk to do it on".
    pub(crate) fn unavailable(&self) -> CacheError {
        CacheError::Internal(format!(
            "the cache has no disk layer ({}): blocks cannot be stored, flagged or \
             protected on disk",
            self.problem.as_deref().unwrap_or("not opened")
        ))
    }

    /// Record a fault that cost the cache and nothing else.
    pub(crate) fn fault(&self, operation: &'static str, key: &BlockKey, error: &CacheError) {
        if self.fault_logged.swap(true, Ordering::Relaxed) {
            tracing::debug!(operation, %key, %error, "block cache disk layer fault");
        } else {
            tracing::warn!(
                operation,
                %key,
                %error,
                "block cache disk layer fault: the cache took the hit, not the caller; \
                 further faults log at debug"
            );
        }
    }
}
