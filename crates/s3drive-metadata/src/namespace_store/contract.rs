//! The [`NamespaceStore`] trait: what the persistent index promises, with
//! no sqlite in sight. re-exported by the parent module, so the public path
//! stays `s3drive_metadata::namespace_store::NamespaceStore`.

use std::time::SystemTime;

use s3drive_namespace::{EntryId, EntryRecord, IndexError, LogicalPath, NamespaceMode, Revision};

use crate::error::Result;

/// The persistent namespace index: CRUD over [`EntryRecord`]s with exactly
/// the in-memory index's collision and lifecycle semantics.
///
/// mutation methods take `now` explicitly, like the in-memory trait, so
/// behaviour stays deterministic and the fs layer owns clock policy.
pub trait NamespaceStore {
    /// Id of the volume root entry.
    fn root_id(&self) -> EntryId;
    /// The mode this store was opened for.
    fn mode(&self) -> &NamespaceMode;
    /// Total number of entries, root included.
    ///
    /// # Errors
    ///
    /// sqlite failures.
    fn entry_count(&self) -> Result<usize>;
    /// Fetch an entry by id, `None` if there is no such id.
    ///
    /// # Errors
    ///
    /// sqlite failures / corrupt rows.
    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>>;
    /// Fetch an entry by id.
    ///
    /// # Errors
    ///
    /// [`IndexError::EntryNotFound`] if missing, otherwise as `get_entry`.
    fn get(&self, id: EntryId) -> Result<EntryRecord>;
    /// Find a direct child by (single-segment) name, per case policy.
    /// delete-pending children are still found: their names are occupied.
    ///
    /// # Errors
    ///
    /// [`IndexError::Validation`], [`IndexError::EntryNotFound`] for an
    /// unknown parent, [`IndexError::NotDirectory`] for files.
    fn lookup_child(&self, parent_id: EntryId, name: &str) -> Result<Option<EntryRecord>>;
    /// All direct children of a directory, sorted by comparison key then
    /// exact name. delete-pending children included.
    ///
    /// # Errors
    ///
    /// [`IndexError::EntryNotFound`] / [`IndexError::NotDirectory`].
    fn list_children(&self, parent_id: EntryId) -> Result<Vec<EntryRecord>>;
    /// Resolve a full logical path from the root.
    ///
    /// # Errors
    ///
    /// [`IndexError::NotFound`] naming the first bad segment,
    /// [`IndexError::NotDirectory`] if a file sits mid-path.
    fn resolve_path(&self, path: &LogicalPath) -> Result<EntryRecord>;
    /// [`resolve_path`](NamespaceStore::resolve_path) for a raw string.
    ///
    /// # Errors
    ///
    /// [`IndexError::Validation`] for a bad path string, else as above.
    fn resolve_path_str(&self, path: &str) -> Result<EntryRecord> {
        let parsed = LogicalPath::parse(path).map_err(IndexError::from)?;
        self.resolve_path(&parsed)
    }
    /// The full logical path of an entry, rebuilt from parent links.
    ///
    /// # Errors
    ///
    /// [`IndexError::EntryNotFound`] if the id (or an ancestor) is gone.
    fn path_of(&self, id: EntryId) -> Result<LogicalPath>;
    /// Create a file under `parent_id`.
    ///
    /// # Errors
    ///
    /// as the in-memory index: validation, parent state, name collisions.
    fn create_file(
        &mut self,
        parent_id: EntryId,
        name: &str,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<EntryRecord>;
    /// Create a directory under `parent_id`.
    ///
    /// # Errors
    ///
    /// as `create_file`.
    fn create_dir(
        &mut self,
        parent_id: EntryId,
        name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord>;
    /// Rename within the same parent. case-only renames are allowed in
    /// both policies (the entry itself is excluded from collision checks).
    ///
    /// # Errors
    ///
    /// as `create_file`, plus [`IndexError::CannotModifyRoot`] and
    /// [`IndexError::InvalidState`] for delete-pending entries.
    fn rename(&mut self, id: EntryId, new_name: &str, now: SystemTime) -> Result<EntryRecord>;
    /// Move to a different parent, optionally renaming in the same call.
    ///
    /// # Errors
    ///
    /// as `rename`, plus [`IndexError::CyclicMove`].
    fn move_to(
        &mut self,
        id: EntryId,
        new_parent_id: EntryId,
        new_name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord>;
    /// Mark an entry delete-pending (two-phase windows delete, phase one).
    ///
    /// # Errors
    ///
    /// [`IndexError::CannotModifyRoot`], [`IndexError::DirectoryNotEmpty`],
    /// [`IndexError::InvalidState`] if already delete-pending.
    fn delete(&mut self, id: EntryId, now: SystemTime) -> Result<EntryRecord>;
    /// Undo a delete marking.
    ///
    /// # Errors
    ///
    /// [`IndexError::InvalidState`] if not delete-pending.
    fn cancel_delete(&mut self, id: EntryId, now: SystemTime) -> Result<EntryRecord>;
    /// Actually remove a delete-pending entry (phase two).
    ///
    /// # Errors
    ///
    /// [`IndexError::CannotModifyRoot`], [`IndexError::InvalidState`] if
    /// never marked, [`IndexError::DirectoryNotEmpty`].
    fn purge(&mut self, id: EntryId) -> Result<()>;
    /// Record a committed write: new size, new remote revision.
    ///
    /// # Errors
    ///
    /// [`IndexError::InvalidState`] for directories / delete-pending files.
    fn update_file(
        &mut self,
        id: EntryId,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<EntryRecord>;
    /// Overwrite the entry's timestamps. `None` leaves one alone; nothing
    /// else about the entry changes (no revision, no size, no state), and
    /// the caller owns the clock: a value passed here is stored as given.
    ///
    /// # Errors
    ///
    /// [`IndexError::EntryNotFound`] for an unknown id, sqlite failures.
    fn set_times(
        &mut self,
        id: EntryId,
        created_at: Option<SystemTime>,
        accessed_at: Option<SystemTime>,
        modified_at: Option<SystemTime>,
    ) -> Result<EntryRecord>;

    /// Insert an entry exactly as recorded — id, size, revision and times
    /// included.
    ///
    /// This is the one write that does not mint an id, and it exists for the
    /// catalog restoration in `s3drive-catalog`: a recovered namespace has to
    /// keep its entry ids, because managed data objects are keyed by them. The
    /// bindings are checked like any create (parent is an active directory, the
    /// name is a legal segment and free, the id is unused), the record is
    /// stored `Active`, and `object_key` is recomputed from this store's
    /// mapper — a catalog written under another service prefix cannot smuggle
    /// a foreign key into the index.
    ///
    /// # Errors
    ///
    /// [`IndexError::Validation`] for a bad name,
    /// [`IndexError::ParentNotFound`] for an unknown parent,
    /// [`IndexError::InvalidState`] when the id is already taken,
    /// [`IndexError::AlreadyExists`] / [`IndexError::CaseCollision`] when the
    /// name is taken, [`IndexError::CannotModifyRoot`] for the root (it
    /// already exists), [`IndexError::Mapping`] for an illegal key.
    fn restore_entry(&mut self, record: EntryRecord) -> Result<EntryRecord>;

    /// Create a file entry bound to an object that already exists under
    /// `object_key` — the pool rebuild path.
    ///
    /// A pool catalog knows its objects by key (`photos/a.jpg`), and an
    /// imported or attached key is not an id-derived managed key. The entry is
    /// created like any file (a legal segment, an active directory parent, a
    /// free name, a fresh id) except that `object_key` is stored verbatim
    /// instead of derived from the id. The key is checked against the same
    /// rules: non-empty, within the S3 key limit, and **not** under the managed
    /// service prefix, so an adoption cannot claim an id-namespace object.
    ///
    /// Managed mode only: native keys are the path and are never stored.
    ///
    /// # Errors
    ///
    /// [`crate::MetadataError::AdoptRequiresManaged`] in native mode,
    /// [`IndexError::Validation`] for a bad name,
    /// [`IndexError::ParentNotFound`] / [`IndexError::NotDirectory`] /
    /// [`IndexError::InvalidState`] for the parent,
    /// [`IndexError::AlreadyExists`] / [`IndexError::CaseCollision`] when the
    /// name is taken, [`IndexError::Mapping`] for an illegal key.
    fn adopt_file(
        &mut self,
        parent_id: EntryId,
        name: &str,
        size: u64,
        revision: Revision,
        object_key: &str,
        now: SystemTime,
    ) -> Result<EntryRecord>;
}
