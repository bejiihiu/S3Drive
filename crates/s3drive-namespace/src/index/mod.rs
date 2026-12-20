//! The metadata model and the namespace index.
//!
//! entries are tree nodes: a stable [`EntryId`] (never the path — paths
//! change on rename, ids do not), a parent id, a single-segment name, a
//! kind, size/timestamps, and a [`Revision`] (etag + version-id) for
//! optimistic concurrency against the bucket.
//!
//! [`NamespaceIndex`] is the contract; [`InMemoryIndex`] is the full
//! in-memory implementation (BTreeMap-backed, deterministic ordering) that
//! the persistent SQLite implementation must match operation-for-operation.
//! the in-memory one is also what tests and the filesystem model run on
//! before any storage engine exists.
//!
//! The model types live in `types`, the contract in `contract`, and the
//! implementation is split into `lookup` (read side) and `mutate` (write
//! side); this module is the facade.

mod contract;
mod lookup;
mod mutate;
mod types;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::time::SystemTime;

use crate::error::IndexError;
use crate::mapping::{NamespaceMapper, NamespaceMode};
use crate::path::LogicalPath;

pub use contract::NamespaceIndex;
pub use types::{EntryId, EntryKind, EntryRecord, EntryState, Revision};

/// Full in-memory [`NamespaceIndex`]: `BTreeMap` by id, plus a `BTreeMap`
/// of children keyed by comparison name. deterministic iteration order,
/// no interior mutability — wrap in a `Mutex` if the fs layer needs
/// concurrent reads (the SQLite implementation is the production one;
/// this is the reference semantics + test double that is not a mock,
/// it *is* the semantics).
#[derive(Debug)]
pub struct InMemoryIndex {
    mode: NamespaceMode,
    mapper: NamespaceMapper,
    root_id: EntryId,
    entries: BTreeMap<EntryId, EntryRecord>,
    // parent id -> (comparison-key(name) -> child id), sorted by key
    children: BTreeMap<EntryId, BTreeMap<String, EntryId>>,
}

impl InMemoryIndex {
    /// Build an index for `mode` with a fresh root entry stamped `now`.
    ///
    /// # Errors
    ///
    /// [`IndexError::Mapping`] if even the root key cannot be formed
    /// (e.g. an absurdly long native prefix).
    pub fn new(mode: NamespaceMode, now: SystemTime) -> Result<Self, IndexError> {
        let mapper = NamespaceMapper::from_mode(&mode);
        let root_id = EntryId::root();
        let object_key = mapper.entry_key(&LogicalPath::root(), EntryKind::Directory, root_id)?;
        let root = EntryRecord {
            id: root_id,
            parent_id: None,
            name: String::new(),
            kind: EntryKind::Directory,
            size: 0,
            created_at: now,
            accessed_at: now,
            modified_at: now,
            revision: Revision::none(),
            object_key,
            state: EntryState::Active,
        };
        let mut entries = BTreeMap::new();
        entries.insert(root_id, root);
        let mut children = BTreeMap::new();
        children.insert(root_id, BTreeMap::new());
        Ok(Self {
            mode,
            mapper,
            root_id,
            entries,
            children,
        })
    }
}

impl NamespaceIndex for InMemoryIndex {
    fn root_id(&self) -> EntryId {
        self.root_id
    }

    fn mode(&self) -> &NamespaceMode {
        &self.mode
    }

    fn entry_count(&self) -> usize {
        self.entries.len()
    }

    fn create_file(
        &mut self,
        parent_id: EntryId,
        name: &str,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError> {
        self.create_entry(parent_id, name, EntryKind::File, size, revision, now)
    }

    fn create_dir(
        &mut self,
        parent_id: EntryId,
        name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError> {
        self.create_entry(
            parent_id,
            name,
            EntryKind::Directory,
            0,
            Revision::none(),
            now,
        )
    }

    fn get(&self, id: EntryId) -> Result<EntryRecord, IndexError> {
        self.lookup_get(id)
    }

    fn lookup_child(
        &self,
        parent_id: EntryId,
        name: &str,
    ) -> Result<Option<EntryRecord>, IndexError> {
        self.child_by_name(parent_id, name)
    }

    fn list_children(&self, parent_id: EntryId) -> Result<Vec<EntryRecord>, IndexError> {
        self.child_records(parent_id)
    }

    fn resolve_path(&self, path: &LogicalPath) -> Result<EntryRecord, IndexError> {
        self.resolve_logical_path(path)
    }

    fn path_of(&self, id: EntryId) -> Result<LogicalPath, IndexError> {
        self.path_of_entry(id)
    }

    fn rename(
        &mut self,
        id: EntryId,
        new_name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError> {
        self.rename_entry(id, new_name, now)
    }

    fn move_to(
        &mut self,
        id: EntryId,
        new_parent_id: EntryId,
        new_name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError> {
        self.move_entry(id, new_parent_id, new_name, now)
    }

    fn delete(&mut self, id: EntryId, now: SystemTime) -> Result<EntryRecord, IndexError> {
        self.mark_delete(id, now)
    }

    fn cancel_delete(&mut self, id: EntryId, now: SystemTime) -> Result<EntryRecord, IndexError> {
        self.cancel_marked_delete(id, now)
    }

    fn purge(&mut self, id: EntryId) -> Result<(), IndexError> {
        self.purge_entry(id)
    }

    fn update_file(
        &mut self,
        id: EntryId,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError> {
        self.update_entry_file(id, size, revision, now)
    }
}
