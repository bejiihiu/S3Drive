//! The namespace index contract: tree operations over entry records.

use std::time::SystemTime;

use crate::case::CasePolicy;
use crate::error::IndexError;
use crate::mapping::NamespaceMode;
use crate::path::LogicalPath;

use super::types::{EntryId, EntryRecord, Revision};

/// The namespace index contract: tree operations over entry records.
///
/// mutation methods take `now` explicitly so behaviour is deterministic in
/// tests and the fs layer controls clock policy (atime updates etc.).
/// all timestamps on a record come from those `now` values.
///
/// delete is two-phase, mirroring windows/WinFsp:
/// [`delete`](NamespaceIndex::delete) marks [`EntryState::DeletePending`]
/// (the `set_delete` moment); [`purge`](NamespaceIndex::purge) is the
/// `cleanup` moment that actually removes the entry. between the two the
/// entry is frozen but still resolvable, and
/// [`cancel_delete`](NamespaceIndex::cancel_delete) unfreezes it.
///
/// [`EntryState::DeletePending`]: super::types::EntryState::DeletePending
pub trait NamespaceIndex {
    /// Id of the volume root entry.
    fn root_id(&self) -> EntryId;
    /// The mode this index was built for.
    fn mode(&self) -> &NamespaceMode;
    /// Case policy in effect.
    fn case_policy(&self) -> CasePolicy {
        self.mode().case_policy()
    }
    /// Total number of entries, root included.
    fn entry_count(&self) -> usize;

    /// Create a file under `parent_id`. parent must be an active directory.
    ///
    /// # Errors
    ///
    /// [`IndexError::Validation`] for a bad name, [`IndexError::ParentNotFound`],
    /// [`IndexError::NotDirectory`], [`IndexError::InvalidState`] if the
    /// parent is delete-pending, [`IndexError::AlreadyExists`] /
    /// [`IndexError::CaseCollision`] if the name is taken, or
    /// [`IndexError::Mapping`] if the resulting key is illegal/too long
    /// (including the managed service-prefix reservation).
    fn create_file(
        &mut self,
        parent_id: EntryId,
        name: &str,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError>;

    /// Create a directory under `parent_id` (possibly empty forever — that
    /// is legal here and is the managed-mode empty-dir story).
    ///
    /// # Errors
    ///
    /// as [`create_file`](NamespaceIndex::create_file).
    fn create_dir(
        &mut self,
        parent_id: EntryId,
        name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError>;

    /// Fetch an entry by id.
    ///
    /// # Errors
    ///
    /// [`IndexError::EntryNotFound`] if there is no such id.
    fn get(&self, id: EntryId) -> Result<EntryRecord, IndexError>;

    /// Find a direct child by (single-segment) name, per case policy.
    /// delete-pending children are still found: their names are occupied.
    ///
    /// # Errors
    ///
    /// [`IndexError::Validation`] for a bad name, [`IndexError::EntryNotFound`]
    /// if the parent id is unknown, [`IndexError::NotDirectory`] for files.
    fn lookup_child(
        &self,
        parent_id: EntryId,
        name: &str,
    ) -> Result<Option<EntryRecord>, IndexError>;

    /// All direct children of a directory, sorted by comparison key then
    /// exact name. delete-pending children are included (still listed
    /// until purged — the fs layer decides what a readdir shows).
    ///
    /// # Errors
    ///
    /// [`IndexError::EntryNotFound`] / [`IndexError::NotDirectory`].
    fn list_children(&self, parent_id: EntryId) -> Result<Vec<EntryRecord>, IndexError>;

    /// Resolve a full logical path from the root.
    ///
    /// # Errors
    ///
    /// [`IndexError::NotFound`] naming the first unresolvable segment,
    /// [`IndexError::NotDirectory`] if a file sits mid-path.
    fn resolve_path(&self, path: &LogicalPath) -> Result<EntryRecord, IndexError>;

    /// [`resolve_path`](NamespaceIndex::resolve_path) for a raw string,
    /// parsing with [`LogicalPath::parse`] first.
    ///
    /// # Errors
    ///
    /// [`IndexError::Validation`] if the string is not a legal path,
    /// otherwise as `resolve_path`.
    fn resolve_path_str(&self, path: &str) -> Result<EntryRecord, IndexError> {
        let parsed = LogicalPath::parse(path)?;
        self.resolve_path(&parsed)
    }

    /// The full logical path of an entry, rebuilt from parent links.
    ///
    /// # Errors
    ///
    /// [`IndexError::EntryNotFound`] if the id (or an ancestor) is gone.
    fn path_of(&self, id: EntryId) -> Result<LogicalPath, IndexError>;

    /// Rename within the same parent. case-only renames (`File` -> `file`)
    /// are allowed in both policies: the entry itself is excluded from the
    /// collision check. in managed mode this touches the index only —
    /// object keys are id-shaped and do not change. in native mode keys
    /// follow the new path (caller copies objects).
    ///
    /// # Errors
    ///
    /// as `create_file`, plus [`IndexError::CannotModifyRoot`] for the root
    /// and [`IndexError::InvalidState`] for delete-pending entries.
    fn rename(
        &mut self,
        id: EntryId,
        new_name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError>;

    /// Move to a different parent (and optionally rename in the same call).
    /// managed mode: index-only, like rename. native mode: keys follow.
    ///
    /// # Errors
    ///
    /// as `rename`, plus [`IndexError::CyclicMove`] when a directory would
    /// move into itself or a descendant, and
    /// [`IndexError::ParentNotFound`] for an unknown destination.
    fn move_to(
        &mut self,
        id: EntryId,
        new_parent_id: EntryId,
        new_name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError>;

    /// Mark an entry delete-pending (windows `set_delete` semantics).
    ///
    /// files always qualify; directories only when they have no children
    /// at all (windows cannot delete a non-empty dir either). root: never.
    ///
    /// # Errors
    ///
    /// [`IndexError::EntryNotFound`], [`IndexError::CannotModifyRoot`],
    /// [`IndexError::DirectoryNotEmpty`], [`IndexError::InvalidState`] if
    /// already delete-pending.
    fn delete(&mut self, id: EntryId, now: SystemTime) -> Result<EntryRecord, IndexError>;

    /// Undo a delete marking: delete-pending -> active.
    ///
    /// # Errors
    ///
    /// [`IndexError::EntryNotFound`], [`IndexError::InvalidState`] if the
    /// entry is not delete-pending.
    fn cancel_delete(&mut self, id: EntryId, now: SystemTime) -> Result<EntryRecord, IndexError>;

    /// Actually remove a delete-pending entry (windows `cleanup` semantics).
    /// directories must be childless at this point, so purge runs bottom-up.
    ///
    /// # Errors
    ///
    /// [`IndexError::EntryNotFound`], [`IndexError::CannotModifyRoot`],
    /// [`IndexError::DirectoryNotEmpty`],
    /// [`IndexError::InvalidState`] if the entry was never marked.
    fn purge(&mut self, id: EntryId) -> Result<(), IndexError>;

    /// Record a committed write: new size, new remote revision.
    ///
    /// # Errors
    ///
    /// [`IndexError::EntryNotFound`], [`IndexError::InvalidState`] for
    /// directories or delete-pending files.
    fn update_file(
        &mut self,
        id: EntryId,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError>;
}
