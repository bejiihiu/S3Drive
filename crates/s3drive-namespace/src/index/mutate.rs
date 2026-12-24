//! Mutations of the in-memory index: create, rename, move, delete marking,
//! cancel, purge and the committed-write update.

use std::time::SystemTime;

use crate::case::CasePolicy;
use crate::error::IndexError;
use crate::path::validate_segment;

use super::InMemoryIndex;
use super::types::{EntryId, EntryKind, EntryRecord, EntryState, Revision};

impl InMemoryIndex {
    pub(super) fn check_name_free(
        &self,
        parent_id: EntryId,
        name: &str,
        exclude_id: Option<EntryId>,
    ) -> Result<(), IndexError> {
        let Some(siblings) = self.children.get(&parent_id) else {
            return Err(IndexError::ParentNotFound { id: parent_id });
        };
        let key = self.comparison_key(name);
        if let Some(&existing_id) = siblings.get(&key) {
            if Some(existing_id) == exclude_id {
                return Ok(());
            }
            let existing_name = self
                .entries
                .get(&existing_id)
                .map(|r| r.name.clone())
                .unwrap_or_default();
            return Err(match self.policy() {
                CasePolicy::Sensitive => IndexError::AlreadyExists {
                    name: name.to_owned(),
                    existing_id,
                },
                CasePolicy::Insensitive => IndexError::CaseCollision {
                    name: name.to_owned(),
                    existing_name,
                    existing_id,
                },
            });
        }
        Ok(())
    }

    pub(super) fn fresh_id(&self) -> EntryId {
        let mut id = EntryId::new();
        while id.is_root() || self.entries.contains_key(&id) {
            id = EntryId::new();
        }
        id
    }

    pub(super) fn create_entry(
        &mut self,
        parent_id: EntryId,
        name: &str,
        kind: EntryKind,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError> {
        validate_segment(name)?;
        self.require_active_dir(parent_id)?;
        self.check_name_free(parent_id, name, None)?;

        let parent_path = self.path_of_entry(parent_id)?;
        let full_path = parent_path.join(name)?;
        let id = self.fresh_id();
        let object_key = self.mapper.entry_key(&full_path, kind, id)?;

        let record = EntryRecord {
            id,
            parent_id: Some(parent_id),
            name: name.to_owned(),
            kind,
            size: if kind == EntryKind::Directory {
                0
            } else {
                size
            },
            created_at: now,
            accessed_at: now,
            modified_at: now,
            revision: if kind == EntryKind::Directory {
                Revision::none()
            } else {
                revision
            },
            object_key,
            state: EntryState::Active,
        };
        self.entries.insert(id, record.clone());
        let child_key = self.comparison_key(name);
        self.children
            .entry(parent_id)
            .or_default()
            .insert(child_key, id);
        self.children.entry(id).or_default();
        Ok(record)
    }

    /// descendant ids of `id`, itself first (order is irrelevant; callers
    /// recompute paths from the tree after mutating it).
    fn subtree_ids(&self, id: EntryId) -> Vec<EntryId> {
        let mut out = Vec::new();
        let mut stack = vec![id];
        while let Some(cur) = stack.pop() {
            out.push(cur);
            if let Some(kids) = self.children.get(&cur) {
                stack.extend(kids.values().copied());
            }
        }
        out
    }

    /// Recompute object keys for a whole subtree after a rename/move.
    ///
    /// managed keys are id-shaped (`.s3drive/data/<id>`), so a path change
    /// does not touch them: the subtree walk would recompute every key to the
    /// same string. skip it — a managed rename is O(1) in object keys by
    /// design, not O(subtree). the renamed entry's own new path is already
    /// validated for the service-prefix reservation in `rename_entry` /
    /// `move_entry`; descendants share that path prefix, so they cannot newly
    /// collide.
    ///
    /// native keys are the path, so every descendant's key must follow it —
    /// that walk stays, and it is the honest signal the caller owes S3 copies.
    fn refresh_subtree_keys(&mut self, id: EntryId) -> Result<(), IndexError> {
        if self.mode.is_managed() {
            return Ok(());
        }
        for node in self.subtree_ids(id) {
            let path = self.path_of_entry(node)?;
            let kind = self.get_ref(node)?.kind;
            let key = self.mapper.entry_key(&path, kind, node)?;
            if let Some(rec) = self.entries.get_mut(&node) {
                rec.object_key = key;
            }
        }
        Ok(())
    }

    fn require_editable(&self, id: EntryId) -> Result<EntryRecord, IndexError> {
        let rec = self.get_ref(id)?.clone();
        if rec.parent_id.is_none() {
            return Err(IndexError::CannotModifyRoot { id });
        }
        if rec.state != EntryState::Active {
            return Err(IndexError::InvalidState {
                id,
                state: rec.state,
                expected: "an active entry".to_owned(),
            });
        }
        Ok(rec)
    }

    pub(super) fn rename_entry(
        &mut self,
        id: EntryId,
        new_name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError> {
        validate_segment(new_name)?;
        let rec = self.require_editable(id)?;
        let Some(parent_id) = rec.parent_id else {
            return Err(IndexError::CannotModifyRoot { id });
        };
        self.check_name_free(parent_id, new_name, Some(id))?;

        // also enforce the new full-path length before touching anything
        let new_path = self.path_of_entry(parent_id)?.join(new_name)?;
        // and that the new keys would be legal (native key length, managed
        // service-prefix reservation at root level)
        let _ = self.mapper.entry_key(&new_path, rec.kind, id)?;

        let old_key = self.comparison_key(&rec.name);
        let new_key = self.comparison_key(new_name);
        if let Some(siblings) = self.children.get_mut(&parent_id) {
            siblings.remove(&old_key);
            siblings.insert(new_key, id);
        }
        if let Some(stored) = self.entries.get_mut(&id) {
            stored.name = new_name.to_owned();
            stored.modified_at = now;
        }
        self.refresh_subtree_keys(id)?;
        self.lookup_get(id)
    }

    pub(super) fn move_entry(
        &mut self,
        id: EntryId,
        new_parent_id: EntryId,
        new_name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError> {
        validate_segment(new_name)?;
        let rec = self.require_editable(id)?;
        let Some(old_parent_id) = rec.parent_id else {
            return Err(IndexError::CannotModifyRoot { id });
        };
        self.require_active_dir(new_parent_id)?;

        if rec.kind == EntryKind::Directory
            && (new_parent_id == id || self.is_ancestor_of(id, new_parent_id))
        {
            return Err(IndexError::CyclicMove { id, new_parent_id });
        }
        self.check_name_free(new_parent_id, new_name, Some(id))?;
        let new_path = self.path_of_entry(new_parent_id)?.join(new_name)?;
        let _ = self.mapper.entry_key(&new_path, rec.kind, id)?;
        // destination inside the moved subtree with a *file* in between is
        // already impossible: require_active_dir rejects file parents, and
        // the ancestor walk above catches every directory descendant.

        let old_key = self.comparison_key(&rec.name);
        if let Some(siblings) = self.children.get_mut(&old_parent_id) {
            siblings.remove(&old_key);
        }
        let new_key = self.comparison_key(new_name);
        self.children
            .entry(new_parent_id)
            .or_default()
            .insert(new_key, id);
        if let Some(stored) = self.entries.get_mut(&id) {
            stored.parent_id = Some(new_parent_id);
            stored.name = new_name.to_owned();
            stored.modified_at = now;
        }
        self.refresh_subtree_keys(id)?;
        self.lookup_get(id)
    }

    pub(super) fn mark_delete(
        &mut self,
        id: EntryId,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError> {
        let rec = self.get_ref(id)?.clone();
        if rec.parent_id.is_none() {
            return Err(IndexError::CannotModifyRoot { id });
        }
        if rec.state != EntryState::Active {
            return Err(IndexError::InvalidState {
                id,
                state: rec.state,
                expected: "an active entry (already delete-pending)".to_owned(),
            });
        }
        if rec.kind == EntryKind::Directory
            && self.children.get(&id).is_some_and(|kids| !kids.is_empty())
        {
            return Err(IndexError::DirectoryNotEmpty { id });
        }
        if let Some(stored) = self.entries.get_mut(&id) {
            stored.state = EntryState::DeletePending;
            stored.modified_at = now;
        }
        self.lookup_get(id)
    }

    pub(super) fn cancel_marked_delete(
        &mut self,
        id: EntryId,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError> {
        let rec = self.get_ref(id)?.clone();
        if rec.state != EntryState::DeletePending {
            return Err(IndexError::InvalidState {
                id,
                state: rec.state,
                expected: "a delete-pending entry".to_owned(),
            });
        }
        if let Some(stored) = self.entries.get_mut(&id) {
            stored.state = EntryState::Active;
            stored.modified_at = now;
        }
        self.lookup_get(id)
    }

    pub(super) fn purge_entry(&mut self, id: EntryId) -> Result<(), IndexError> {
        let rec = self.get_ref(id)?.clone();
        let Some(parent_id) = rec.parent_id else {
            return Err(IndexError::CannotModifyRoot { id });
        };
        if rec.state != EntryState::DeletePending {
            return Err(IndexError::InvalidState {
                id,
                state: rec.state,
                expected: "a delete-pending entry (call delete first)".to_owned(),
            });
        }
        if rec.kind == EntryKind::Directory
            && self.children.get(&id).is_some_and(|kids| !kids.is_empty())
        {
            return Err(IndexError::DirectoryNotEmpty { id });
        }
        let own_key = self.comparison_key(&rec.name);
        if let Some(siblings) = self.children.get_mut(&parent_id) {
            siblings.remove(&own_key);
        }
        self.children.remove(&id);
        self.entries.remove(&id);
        Ok(())
    }

    pub(super) fn update_entry_file(
        &mut self,
        id: EntryId,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<EntryRecord, IndexError> {
        let rec = self.get_ref(id)?.clone();
        if rec.kind != EntryKind::File {
            return Err(IndexError::InvalidState {
                id,
                state: rec.state,
                expected: "a regular file".to_owned(),
            });
        }
        if rec.state != EntryState::Active {
            return Err(IndexError::InvalidState {
                id,
                state: rec.state,
                expected: "an active file".to_owned(),
            });
        }
        if let Some(stored) = self.entries.get_mut(&id) {
            stored.size = size;
            stored.revision = revision;
            stored.modified_at = now;
        }
        self.lookup_get(id)
    }
}
