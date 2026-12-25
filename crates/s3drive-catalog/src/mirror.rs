//! The catalog mirror: keep `<service>/catalog/` in step with the index.
//!
//! Every namespace mutation of a managed mount calls [`CatalogMirror::record`]
//! or [`CatalogMirror::forget`], and a clean unmount calls
//! [`CatalogMirror::write_snapshot`]. That is the whole design: no queue, no
//! background task, no timer. A record is one small `PutObject`; the price of
//! a recoverable managed tree is one extra object write per namespace change,
//! and it is paid where the change happens instead of at the end of a session
//! that may never come.
//!
//! A failed catalog write is *counted*, never fatal: a create that already
//! succeeded locally must not turn into a Windows error because the catalog
//! object did not land, and the mount would rather finish than fail closed.
//! [`CatalogMirror::failures`] is what the unmount line and `s3drive status`
//! report, so a stale catalog is visible instead of silent.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use bytes::Bytes;
use s3drive_core::{ObjectKey, WriteCondition};
use s3drive_namespace::{EntryId, EntryRecord, LogicalPath, ManagedConfig};
use s3drive_storage::{DeleteRequest, ObjectStore, PutRequest};
use tokio_util::sync::CancellationToken;

use crate::entry::{CatalogEntry, CatalogSnapshot};
use crate::error::{CatalogError, Result};

/// Writes catalog records for one managed mount.
pub struct CatalogMirror {
    store: Arc<dyn ObjectStore>,
    config: ManagedConfig,
    cancel: CancellationToken,
    failures: AtomicU64,
    last_error: Mutex<Option<String>>,
}

impl CatalogMirror {
    /// A mirror over `store`, writing under `config`'s service prefix and
    /// stopping when `cancel` trips.
    #[must_use]
    pub fn new(
        store: Arc<dyn ObjectStore>,
        config: ManagedConfig,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            store,
            config,
            cancel,
            failures: AtomicU64::new(0),
            last_error: Mutex::new(None),
        }
    }

    /// The managed configuration (service prefix, case policy) in effect.
    #[must_use]
    pub fn config(&self) -> &ManagedConfig {
        &self.config
    }

    /// How many catalog writes failed since this mirror was built.
    #[must_use]
    pub fn failures(&self) -> u64 {
        self.failures.load(Ordering::SeqCst)
    }

    /// The last failure, in plain words, if any.
    #[must_use]
    pub fn last_error(&self) -> Option<String> {
        self.last_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// One line for a mount or a report, or `None` when every write landed.
    #[must_use]
    pub fn summary(&self) -> Option<String> {
        let failures = self.failures();
        if failures == 0 {
            return None;
        }
        let last = self.last_error().unwrap_or_else(|| "unknown".to_owned());
        Some(format!(
            "the namespace catalog is {failures} write(s) behind the index (last failure: {last}); \
             `s3drive namespace restore` will see the gap"
        ))
    }

    /// Mirror one entry: its record at `path` becomes
    /// `<service>/catalog/entries/<id>.json`.
    ///
    /// # Errors
    ///
    /// storage failures, or serializing the record. A failure is remembered
    /// (see [`CatalogMirror::summary`]) before it is returned.
    pub async fn record(&self, record: &EntryRecord, path: &LogicalPath) -> Result<()> {
        if record.id.is_root() {
            return Ok(());
        }
        let entry = CatalogEntry::of(record, path);
        let body = serde_json::to_vec(&entry)?;
        let key = self.config.catalog_entry_key(record.id);
        self.put(key, body).await.inspect_err(|error| {
            self.note_failure(error);
        })?;
        Ok(())
    }

    /// Drop one entry's record. A record that is not there is already gone:
    /// deletion is idempotent, like the purge it follows.
    ///
    /// # Errors
    ///
    /// storage failures other than "not found".
    pub async fn forget(&self, id: EntryId) -> Result<()> {
        let request = DeleteRequest::new(ObjectKey::new(self.config.catalog_entry_key(id))?);
        match self.store.delete(request, self.cancel.child_token()).await {
            Ok(()) | Err(s3drive_storage::StorageError::NotFound { .. }) => Ok(()),
            Err(error) => {
                let error = CatalogError::from(error);
                self.note_failure(&error);
                Err(error)
            }
        }
    }

    /// Write the whole tree to `<service>/catalog/snapshot.json`.
    ///
    /// Called when a mount lets go cleanly: it is the one object a restore
    /// reads to rebuild a tree in one request.
    ///
    /// # Errors
    ///
    /// storage failures, or serializing the snapshot.
    pub async fn write_snapshot(&self, entries: Vec<CatalogEntry>, now: SystemTime) -> Result<()> {
        let snapshot = CatalogSnapshot::new(self.config.service_prefix(), entries, now);
        let body = serde_json::to_vec(&snapshot)?;
        let key = self.config.catalog_snapshot_key();
        self.put(key, body).await.inspect_err(|error| {
            self.note_failure(error);
        })?;
        Ok(())
    }

    async fn put(&self, key: String, body: Vec<u8>) -> Result<()> {
        let request = PutRequest {
            key: ObjectKey::new(key)?,
            data: Bytes::from(body),
            // the catalog is a mirror of local truth, not a competing writer:
            // the last session's record wins, and a condition would only make
            // a crash-recovered write fail for no benefit
            condition: WriteCondition::Unconditional,
            checksum: None,
            content_type: Some("application/json".to_owned()),
        };
        self.store
            .put(request, self.cancel.child_token())
            .await
            .map(|_outcome| ())
            .map_err(CatalogError::from)
    }

    fn note_failure(&self, error: &CatalogError) {
        self.failures.fetch_add(1, Ordering::SeqCst);
        let mut slot = self
            .last_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *slot = Some(error.to_string());
    }
}
