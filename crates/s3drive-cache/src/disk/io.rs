//! Reading, writing and removing block files.
//!
//! Writes are atomic: a tmp file next to the target, sync, then a rename over
//! the real name (unlink first, because rename over a file fails on Windows).
//! A reader that loses that race sees a missing file and treats it as a miss,
//! which is why the brief gap is acceptable.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use tokio::io::AsyncWriteExt;

use crate::error::CacheError;
use crate::key::BlockKey;

use super::DiskCache;
use super::entry::{DiskEntry, format_sidecar};
use super::resource::internal;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

pub(super) async fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), CacheError> {
    let parent = path.parent().ok_or_else(|| {
        CacheError::InvalidRequest(format!("path {} has no parent", path.display()))
    })?;
    let file_name = path
        .file_name()
        .map_or_else(|| "block".to_owned(), |n| n.to_string_lossy().into_owned());
    let tmp = parent.join(format!(
        "{file_name}.tmp-{}-{}",
        std::process::id(),
        TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    {
        let mut file = tokio::fs::File::create(&tmp).await?;
        file.write_all(bytes).await?;
        file.sync_all().await?;
    }
    // rename over an existing destination fails on windows, so replace
    // explicitly: unlink, then rename. The brief gap is fine -- readers
    // treat a missing file as a miss and in-process writers are serialised
    // by the caller holding the key's flight/index lock discipline.
    match tokio::fs::rename(&tmp, path).await {
        Ok(()) => Ok(()),
        Err(first) => {
            let _ = tokio::fs::remove_file(path).await;
            tokio::fs::rename(&tmp, path)
                .await
                .map_err(|_| CacheError::Io(first))
        }
    }
}

pub(super) async fn remove_quietly(path: &Path) {
    let _ = tokio::fs::remove_file(path).await;
}

impl DiskCache {
    /// Read and verify one block. Corruption (hash or length mismatch) is a
    /// miss with the files deleted and the counter bumped -- never an
    /// error, never the bad bytes.
    ///
    /// A lease is taken for the duration of the read, which is what makes
    /// insert-driven eviction stand down instead of unlink the file from
    /// under us (`evict::free_entry` is the side that respects it).
    pub(crate) async fn get(&self, key: &BlockKey) -> Result<Option<Bytes>, CacheError> {
        let (expected, _lease) = {
            let index = self.read_index();
            let Some(entry) = index.map.get(key) else {
                return Ok(None);
            };
            let lease = entry.resource.as_ref().and_then(|r| r.acquire().ok());
            ((entry.len, entry.blake3_hex.clone()), lease)
        };
        let path = self.data_path(key);
        let bytes = match tokio::fs::read(&path).await {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                self.take_entry(key);
                return Ok(None);
            }
            Err(e) => return Err(CacheError::Io(e)),
        };
        let actual_hex = blake3::hash(&bytes).to_hex().to_string();
        if actual_hex != expected.1 || bytes.len() as u64 != expected.0 {
            self.metrics.hash_failure();
            self.remove(key).await?;
            return Ok(None);
        }
        self.touch(key);
        Ok(Some(Bytes::from(bytes)))
    }

    /// Atomically store one block (data file first, sidecar second; a crash
    /// between them leaves an orphan the next scan deletes) and register
    /// the data file with cachegirl.
    pub(crate) async fn put(
        &self,
        key: &BlockKey,
        data: &[u8],
        dirty: bool,
        pinned: bool,
    ) -> Result<(), CacheError> {
        let len = data.len() as u64;
        if len > self.capacity_bytes {
            return Err(CacheError::BlockTooLarge {
                key: key.clone(),
                len: data.len(),
                limit: self.capacity_bytes,
            });
        }
        let hex = blake3::hash(data).to_hex().to_string();
        let path = self.data_path(key);
        let previous = self.take_entry(key);
        let (registered, freshly_registered) = match previous.and_then(|entry| entry.resource) {
            // Already registered by this run: the name is ours, rewrite in
            // place and keep the handle (a reader mid-lease keeps its file).
            Some(resource) => (resource, false),
            None => {
                // First write here, or a block adopted from a previous run:
                // cachegirl creates with create_new, so the path has to be
                // free before it can be handed to the registry.
                remove_quietly(&path).await;
                (self.register(key).await?, true)
            }
        };
        // Bookkeeping from here on: a failure must not leave a live record
        // pointing at half a block, so a registration made just now is
        // rolled back. An older block is left for the read-path verify.
        let finished = async {
            write_atomic(&path, data).await?;
            self.namespace
                .refresh_size(registered.id())
                .await
                .map_err(internal)?;
            let sidecar = format_sidecar(key, len, &hex, dirty, pinned);
            write_atomic(&self.meta_path(key), sidecar.as_bytes()).await
        }
        .await;
        if let Err(e) = finished {
            if freshly_registered {
                let _ = self.namespace.release(registered.id()).await;
                remove_quietly(&path).await;
                remove_quietly(&self.meta_path(key)).await;
            }
            return Err(e);
        }
        let seq = self.next_seq();
        self.write_index().insert(
            key.clone(),
            DiskEntry {
                len,
                blake3_hex: hex,
                dirty,
                pinned,
                last_access: seq,
                resource: Some(registered),
            },
        );
        Ok(())
    }

    /// Update dirty/pinned flags and persist them in the sidecar. Returns
    /// whether the key was present at all.
    pub(crate) async fn set_flags(
        &self,
        key: &BlockKey,
        dirty: Option<bool>,
        pinned: Option<bool>,
    ) -> Result<bool, CacheError> {
        let current = {
            let index = self.read_index();
            let Some(entry) = index.map.get(key) else {
                return Ok(false);
            };
            (
                entry.len,
                entry.blake3_hex.clone(),
                entry.dirty,
                entry.pinned,
            )
        };
        let new_dirty = dirty.unwrap_or(current.2);
        let new_pinned = pinned.unwrap_or(current.3);
        if new_dirty != current.2 || new_pinned != current.3 {
            let meta = format_sidecar(key, current.0, &current.1, new_dirty, new_pinned);
            write_atomic(&self.meta_path(key), meta.as_bytes()).await?;
            if let Some(entry) = self.write_index().map.get_mut(key) {
                entry.dirty = new_dirty;
                entry.pinned = new_pinned;
            }
        }
        Ok(true)
    }

    /// Remove unconditionally (the caller already decided this key goes).
    /// Explicit invalidation outranks a lease: the block is gone as far as
    /// callers are concerned, so the files are unlinked either way.
    pub(crate) async fn remove(&self, key: &BlockKey) -> Result<bool, CacheError> {
        let entry = self.take_entry(key);
        if let Some(resource) = entry.as_ref().and_then(|e| e.resource.as_ref()) {
            // Best effort: a deferred release only leaves a stale record
            // behind, and nothing in this crate runs a cleanup pass that
            // could act on it.
            let _ = self.namespace.release(resource.id()).await;
        }
        remove_quietly(&self.data_path(key)).await;
        remove_quietly(&self.meta_path(key)).await;
        Ok(entry.is_some())
    }
}
