//! Read side of the in-memory index: helpers, lookups, listings and path
//! resolution. Nothing here mutates the tree.

use crate::case::CasePolicy;
use crate::error::IndexError;
use crate::path::{LogicalPath, validate_segment};

use super::InMemoryIndex;
use super::types::{EntryId, EntryKind, EntryRecord, EntryState};

impl InMemoryIndex {
    pub(super) fn policy(&self) -> CasePolicy {
        self.mapper.case_policy()
    }

    pub(super) fn comparison_key(&self, name: &str) -> String {
        self.policy().comparison_key(name)
    }

    pub(super) fn get_ref(&self, id: EntryId) -> Result<&EntryRecord, IndexError> {
        self.entries
            .get(&id)
            .ok_or(IndexError::EntryNotFound { id })
    }

    pub(super) fn require_active_dir(
        &self,
        parent_id: EntryId,
    ) -> Result<&EntryRecord, IndexError> {
        let parent = self
            .entries
            .get(&parent_id)
            .ok_or(IndexError::ParentNotFound { id: parent_id })?;
        if parent.kind != EntryKind::Directory {
            return Err(IndexError::NotDirectory { id: parent_id });
        }
        if parent.state != EntryState::Active {
            return Err(IndexError::InvalidState {
                id: parent_id,
                state: parent.state,
                expected: "an active directory".to_owned(),
            });
        }
        Ok(parent)
    }

    pub(super) fn is_ancestor_of(&self, ancestor: EntryId, mut node: EntryId) -> bool {
        loop {
            match self.entries.get(&node) {
                Some(rec) => match rec.parent_id {
                    None => return false,
                    Some(parent) => {
                        if parent == ancestor {
                            return true;
                        }
                        node = parent;
                    }
                },
                None => return false,
            }
        }
    }

    pub(super) fn lookup_get(&self, id: EntryId) -> Result<EntryRecord, IndexError> {
        Ok(self.get_ref(id)?.clone())
    }

    pub(super) fn child_by_name(
        &self,
        parent_id: EntryId,
        name: &str,
    ) -> Result<Option<EntryRecord>, IndexError> {
        validate_segment(name)?;
        let parent = self.get_ref(parent_id)?;
        if parent.kind != EntryKind::Directory {
            return Err(IndexError::NotDirectory { id: parent_id });
        }
        let Some(siblings) = self.children.get(&parent_id) else {
            return Ok(None);
        };
        match siblings.get(&self.comparison_key(name)) {
            Some(&child_id) => Ok(Some(self.get_ref(child_id)?.clone())),
            None => Ok(None),
        }
    }

    pub(super) fn child_records(&self, parent_id: EntryId) -> Result<Vec<EntryRecord>, IndexError> {
        let parent = self.get_ref(parent_id)?;
        if parent.kind != EntryKind::Directory {
            return Err(IndexError::NotDirectory { id: parent_id });
        }
        let mut out = Vec::new();
        if let Some(siblings) = self.children.get(&parent_id) {
            // BTreeMap iteration is already sorted by comparison key
            for &child_id in siblings.values() {
                out.push(self.get_ref(child_id)?.clone());
            }
        }
        Ok(out)
    }

    pub(super) fn resolve_logical_path(
        &self,
        path: &LogicalPath,
    ) -> Result<EntryRecord, IndexError> {
        let mut current = self.root_id;
        let segments = path.segments();
        for (idx, seg) in segments.iter().enumerate() {
            let key = self.comparison_key(seg);
            let next = self
                .children
                .get(&current)
                .and_then(|siblings| siblings.get(&key))
                .copied();
            let Some(next_id) = next else {
                return Err(IndexError::NotFound {
                    path: path.to_posix(),
                    segment: seg.clone(),
                });
            };
            let rec = self.get_ref(next_id)?;
            if idx + 1 < segments.len() && rec.kind != EntryKind::Directory {
                return Err(IndexError::NotDirectory { id: next_id });
            }
            current = next_id;
        }
        Ok(self.get_ref(current)?.clone())
    }

    pub(super) fn path_of_entry(&self, id: EntryId) -> Result<LogicalPath, IndexError> {
        let mut segments: Vec<String> = Vec::new();
        let mut current = id;
        // bound the walk by entry count — a cycle here means corrupted
        // state, and an unbounded loop is worse than an error.
        for _ in 0..=self.entries.len() {
            let rec = self.get_ref(current)?;
            match rec.parent_id {
                None => {
                    if current != self.root_id {
                        return Err(IndexError::EntryNotFound { id: current });
                    }
                    segments.reverse();
                    return LogicalPath::from_segments(segments).map_err(IndexError::Validation);
                }
                Some(parent) => {
                    segments.push(rec.name.clone());
                    current = parent;
                }
            }
        }
        Err(IndexError::InvalidState {
            id,
            state: EntryState::Active,
            expected: "an acyclic parent chain".to_owned(),
        })
    }
}
