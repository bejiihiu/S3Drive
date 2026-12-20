//! Eviction: the LRU order and the byte budget.
//!
//! Runs on insert only -- no timer, no background thread, ever. The budget is
//! hard for clean blocks and best effort under protection: dirty and pinned
//! blocks are never candidates, so a cache full of staged data is allowed to
//! sit over the limit rather than lose work. A lease defers an eviction for
//! the same reason -- the file a reader holds stays put.

use crate::error::CacheError;
use crate::key::BlockKey;

use super::DiskCache;
use super::entry::DiskEntry;
use super::io::remove_quietly;
use super::resource::internal;

/// What came of trying to unlink one block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Freed {
    /// Record gone, physical files unlinked.
    Removed,
    /// A lease held the file: nothing was touched, the record went
    /// `PendingCleanup` and the block stays where it is.
    Deferred,
}

impl DiskCache {
    /// Unregister one block and unlink its files. cachegirl refuses to
    /// delete a resource while a lease is held, and that verdict is
    /// respected here: a block being read stays put until the read is done.
    async fn free_entry(&self, key: &BlockKey, entry: &DiskEntry) -> Result<Freed, CacheError> {
        if let Some(resource) = &entry.resource {
            let destroyed = self
                .namespace
                .release(resource.id())
                .await
                .map_err(internal)?;
            if !destroyed && self.registry.get(resource.id()).is_ok() {
                return Ok(Freed::Deferred);
            }
        }
        remove_quietly(&self.data_path(key)).await;
        remove_quietly(&self.meta_path(key)).await;
        Ok(Freed::Removed)
    }

    /// Evict least-recently-used clean, unpinned blocks until the tracked
    /// size fits the budget or nothing evictable is left. Runs on insert
    /// only -- no timer, no background thread, ever.
    pub(crate) async fn evict_to_budget(&self) -> Result<usize, CacheError> {
        let candidates: Vec<(u64, BlockKey)> = {
            let index = self.read_index();
            if index.total_bytes <= self.capacity_bytes {
                return Ok(0);
            }
            let mut candidates: Vec<(u64, BlockKey)> = index
                .map
                .iter()
                .filter(|(_, e)| !e.dirty && !e.pinned)
                .map(|(k, e)| (e.last_access, k.clone()))
                .collect();
            candidates.sort_by_key(|(seq, _)| *seq);
            candidates
        };
        let mut evicted = 0;
        for (_, key) in candidates {
            if self.read_index().total_bytes <= self.capacity_bytes {
                break;
            }
            let Some(entry) = self.take_entry(&key) else {
                continue;
            };
            match self.free_entry(&key, &entry).await {
                Ok(Freed::Removed) => {
                    evicted += 1;
                    self.metrics.eviction();
                }
                Ok(Freed::Deferred) => {
                    // someone is reading it: put it back, a later insert
                    // gets another chance
                    self.write_index().insert(key, entry);
                }
                Err(e) => {
                    self.write_index().insert(key, entry);
                    return Err(e);
                }
            }
        }
        Ok(evicted)
    }
}
