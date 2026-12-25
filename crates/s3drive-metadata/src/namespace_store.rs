//! [`NamespaceStore`]: the namespace index contract, persisted.
//!
//! semantics are the in-memory index's semantics, operation for operation
//! — same validation, same collision errors, same delete-pending rules —
//! because this is the same contract with a disk under it. where sqlite
//! lets us be stricter we take it (a rename that fails partway rolls its
//! whole subtree key refresh back instead of leaving a half-renamed tree),
//! and the parity tests pin the observable behaviour to the in-memory
//! implementation.
//!
//! layout: the trait is in `contract`, reads in `queries`, writes in
//! `mutate`, the subtree walks a rename or move needs in `refresh`.
//! this module is the facade — it re-exports the trait and holds the
//! [`MetadataDb`] impl as thin delegates, so every sqlite body lives in
//! exactly one place.

mod contract;
mod mutate;
mod queries;
mod refresh;

pub use contract::NamespaceStore;

use std::time::SystemTime;

use s3drive_namespace::{EntryId, EntryRecord, IndexError, LogicalPath, NamespaceMode, Revision};

use crate::db::MetadataDb;
use crate::error::{MetadataError, Result};

/// [`IndexError`] in a [`Result`], for the early-return checks.
fn idx<T>(err: IndexError) -> Result<T> {
    Err(MetadataError::Index(err))
}

impl MetadataDb {
    /// Case-fold key for a name under this store's case policy.
    pub(crate) fn fold(&self, name: &str) -> String {
        self.mapper().case_policy().comparison_key(name)
    }

    /// [`NamespaceStore::get_entry`], but a missing id is an error.
    pub(crate) fn get_required(&self, id: EntryId) -> Result<EntryRecord> {
        self.get_entry(id)?
            .ok_or_else(|| MetadataError::Index(IndexError::EntryNotFound { id }))
    }
}

impl NamespaceStore for MetadataDb {
    fn root_id(&self) -> EntryId {
        MetadataDb::root_id(self)
    }

    fn mode(&self) -> &NamespaceMode {
        MetadataDb::mode(self)
    }

    fn entry_count(&self) -> Result<usize> {
        queries::entry_count(self)
    }

    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>> {
        queries::get_entry(self, id)
    }

    fn get(&self, id: EntryId) -> Result<EntryRecord> {
        queries::get(self, id)
    }

    fn lookup_child(&self, parent_id: EntryId, name: &str) -> Result<Option<EntryRecord>> {
        queries::lookup_child(self, parent_id, name)
    }

    fn list_children(&self, parent_id: EntryId) -> Result<Vec<EntryRecord>> {
        queries::list_children(self, parent_id)
    }

    fn resolve_path(&self, path: &LogicalPath) -> Result<EntryRecord> {
        queries::resolve_path(self, path)
    }

    fn path_of(&self, id: EntryId) -> Result<LogicalPath> {
        queries::path_of(self, id)
    }

    fn create_file(
        &mut self,
        parent_id: EntryId,
        name: &str,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<EntryRecord> {
        mutate::create_file(self, parent_id, name, size, revision, now)
    }

    fn create_dir(
        &mut self,
        parent_id: EntryId,
        name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord> {
        mutate::create_dir(self, parent_id, name, now)
    }

    fn rename(&mut self, id: EntryId, new_name: &str, now: SystemTime) -> Result<EntryRecord> {
        mutate::rename(self, id, new_name, now)
    }

    fn move_to(
        &mut self,
        id: EntryId,
        new_parent_id: EntryId,
        new_name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord> {
        mutate::move_to(self, id, new_parent_id, new_name, now)
    }

    fn delete(&mut self, id: EntryId, now: SystemTime) -> Result<EntryRecord> {
        mutate::delete(self, id, now)
    }

    fn cancel_delete(&mut self, id: EntryId, now: SystemTime) -> Result<EntryRecord> {
        mutate::cancel_delete(self, id, now)
    }

    fn purge(&mut self, id: EntryId) -> Result<()> {
        mutate::purge(self, id)
    }

    fn update_file(
        &mut self,
        id: EntryId,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<EntryRecord> {
        mutate::update_file(self, id, size, revision, now)
    }

    fn set_times(
        &mut self,
        id: EntryId,
        created_at: Option<SystemTime>,
        accessed_at: Option<SystemTime>,
        modified_at: Option<SystemTime>,
    ) -> Result<EntryRecord> {
        mutate::set_times(self, id, created_at, accessed_at, modified_at)
    }

    fn restore_entry(&mut self, record: EntryRecord) -> Result<EntryRecord> {
        mutate::restore_entry(self, record)
    }

    fn adopt_file(
        &mut self,
        parent_id: EntryId,
        name: &str,
        size: u64,
        revision: Revision,
        object_key: &str,
        now: SystemTime,
    ) -> Result<EntryRecord> {
        mutate::adopt_file(self, parent_id, name, size, revision, object_key, now)
    }
}
