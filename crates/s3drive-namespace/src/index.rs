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

use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize, de};

use crate::case::CasePolicy;
use crate::error::{EntryIdParseError, IndexError};
use crate::mapping::{NamespaceMapper, NamespaceMode};
use crate::path::{LogicalPath, validate_segment};

// ---------------------------------------------------------------------------
// EntryId
// ---------------------------------------------------------------------------

/// Stable identity of one index entry. Independent of the path on purpose:
/// rename changes names, never ids (and in managed mode, never object keys).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EntryId(uuid::Uuid);

impl EntryId {
    /// A fresh time-ordered UUIDv7.
    #[must_use]
    pub fn new() -> Self {
        Self(uuid::Uuid::now_v7())
    }

    /// The well-known id of the volume root entry (the nil UUID).
    #[must_use]
    pub fn root() -> Self {
        Self(uuid::Uuid::nil())
    }

    /// Wrap a raw UUID.
    #[must_use]
    pub fn from_uuid(id: uuid::Uuid) -> Self {
        Self(id)
    }

    /// The raw UUID.
    #[must_use]
    pub fn as_uuid(&self) -> uuid::Uuid {
        self.0
    }

    /// True for the volume root id.
    #[must_use]
    pub fn is_root(&self) -> bool {
        self.0 == uuid::Uuid::nil()
    }
}

impl Default for EntryId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for EntryId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<uuid::Uuid> for EntryId {
    fn from(id: uuid::Uuid) -> Self {
        Self(id)
    }
}

impl FromStr for EntryId {
    type Err = EntryIdParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        uuid::Uuid::parse_str(s)
            .map(Self)
            .map_err(|e| EntryIdParseError {
                input: s.to_owned(),
                reason: e.to_string(),
            })
    }
}

// ---------------------------------------------------------------------------
// Entry shape
// ---------------------------------------------------------------------------

/// File or directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EntryKind {
    /// A regular file (has data, size, revision).
    File,
    /// A directory (children by parent id; may be empty).
    Directory,
}

impl EntryKind {
    /// True for directories.
    #[must_use]
    pub fn is_directory(&self) -> bool {
        matches!(self, Self::Directory)
    }

    /// True for files.
    #[must_use]
    pub fn is_file(&self) -> bool {
        matches!(self, Self::File)
    }
}

/// Lifecycle state of an entry, mirroring windows delete semantics.
///
/// `Active` is normal. `DeletePending` is what windows calls it after
/// `SetDispositionInfo`-style delete marking: the entry still exists (open
/// handles keep working against it), but it is frozen — no rename, no move,
/// no new children, and its name stays occupied — until the last handle
/// closes and the filesystem purges it. see [`NamespaceIndex::delete`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EntryState {
    /// Normal, fully usable entry.
    #[default]
    Active,
    /// Marked for deletion; awaiting purge. still resolvable by id and path.
    DeletePending,
}

impl std::fmt::Display for EntryState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Active => f.write_str("active"),
            Self::DeletePending => f.write_str("delete-pending"),
        }
    }
}

/// The remote revision a file entry was last known to match: the S3 etag
/// and, where the bucket has versioning, the version id. this is the token
/// conditional writes compare against (`If-Match`), so it is stored with
/// the entry and only moves when the io engine commits new content.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Revision {
    /// S3 etag, stored *without* the surrounding quotes S3 adds around it.
    pub etag: Option<String>,
    /// S3 version id, when the bucket versions objects.
    pub version_id: Option<String>,
}

impl Revision {
    /// Build a revision from raw provider values.
    ///
    /// etags arrive quoted (`"abc123"`); the quotes are stripped here so the
    /// whole codebase compares one canonical form. empty strings become
    /// `None` — a provider that hands back `""` did not hand back a revision.
    #[must_use]
    pub fn new(etag: Option<&str>, version_id: Option<&str>) -> Self {
        let clean = |v: Option<&str>| -> Option<String> {
            let v = v?.trim().trim_matches('"');
            if v.is_empty() {
                None
            } else {
                Some(v.to_owned())
            }
        };
        Self {
            etag: clean(etag),
            version_id: clean(version_id).filter(|s| !s.trim().is_empty()),
        }
    }

    /// No known revision (freshly created local file, unversioned bucket...).
    #[must_use]
    pub fn none() -> Self {
        Self::default()
    }
}

/// One node of the namespace tree.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryRecord {
    /// Stable id. survives renames and moves.
    pub id: EntryId,
    /// Parent directory id; `None` only for the root.
    pub parent_id: Option<EntryId>,
    /// Single-segment name, case preserved as created. empty only for root.
    pub name: String,
    /// File or directory.
    pub kind: EntryKind,
    /// Size in bytes. always 0 for directories.
    pub size: u64,
    /// Creation time (first create; rewritten only by an explicit
    /// `set_times`).
    #[serde(with = "time_serde")]
    pub created_at: SystemTime,
    /// Last access time as tracked by the caller (index ops that read
    /// metadata do not touch this; the filesystem layer owns atime policy).
    #[serde(with = "time_serde")]
    pub accessed_at: SystemTime,
    /// Last content/name change (create, rename, move, revision update,
    /// delete marking).
    #[serde(with = "time_serde")]
    pub modified_at: SystemTime,
    /// Last committed remote revision (files). directories carry `none()`.
    pub revision: Revision,
    /// Bucket key for this entry per the active mapper.
    ///
    /// native: the path-shaped key (directories end in `/`), so it *changes*
    /// on rename — the signal that objects must be copied in S3. managed:
    /// the id-shaped service key, invariant under rename/move. the root's
    /// native key is the bare prefix (`""` when prefix-less): no object.
    pub object_key: String,
    /// Lifecycle state (see [`EntryState`]).
    pub state: EntryState,
}

impl EntryRecord {
    /// True for directories.
    #[must_use]
    pub fn is_directory(&self) -> bool {
        self.kind.is_directory()
    }

    /// True once delete has been requested but purge has not happened yet.
    #[must_use]
    pub fn is_delete_pending(&self) -> bool {
        self.state == EntryState::DeletePending
    }
}

// ---------------------------------------------------------------------------
// The trait
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// In-memory implementation
// ---------------------------------------------------------------------------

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

    fn policy(&self) -> CasePolicy {
        self.mapper.case_policy()
    }

    fn comparison_key(&self, name: &str) -> String {
        self.policy().comparison_key(name)
    }

    fn get_ref(&self, id: EntryId) -> Result<&EntryRecord, IndexError> {
        self.entries
            .get(&id)
            .ok_or(IndexError::EntryNotFound { id })
    }

    fn require_active_dir(&self, parent_id: EntryId) -> Result<&EntryRecord, IndexError> {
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

    fn check_name_free(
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

    fn fresh_id(&self) -> EntryId {
        let mut id = EntryId::new();
        while id.is_root() || self.entries.contains_key(&id) {
            id = EntryId::new();
        }
        id
    }

    fn create_entry(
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

        let parent_path = self.path_of(parent_id)?;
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
    /// managed keys come out identical (id-shaped); native keys follow path.
    fn refresh_subtree_keys(&mut self, id: EntryId) -> Result<(), IndexError> {
        for node in self.subtree_ids(id) {
            let path = self.path_of(node)?;
            let kind = self.get_ref(node)?.kind;
            let key = self.mapper.entry_key(&path, kind, node)?;
            if let Some(rec) = self.entries.get_mut(&node) {
                rec.object_key = key;
            }
        }
        Ok(())
    }

    fn is_ancestor_of(&self, ancestor: EntryId, mut node: EntryId) -> bool {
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
        Ok(self.get_ref(id)?.clone())
    }

    fn lookup_child(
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

    fn list_children(&self, parent_id: EntryId) -> Result<Vec<EntryRecord>, IndexError> {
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

    fn resolve_path(&self, path: &LogicalPath) -> Result<EntryRecord, IndexError> {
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

    fn path_of(&self, id: EntryId) -> Result<LogicalPath, IndexError> {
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

    fn rename(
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
        let new_path = self.path_of(parent_id)?.join(new_name)?;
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
        self.get(id)
    }

    fn move_to(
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
        let new_path = self.path_of(new_parent_id)?.join(new_name)?;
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
        self.get(id)
    }

    fn delete(&mut self, id: EntryId, now: SystemTime) -> Result<EntryRecord, IndexError> {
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
        self.get(id)
    }

    fn cancel_delete(&mut self, id: EntryId, now: SystemTime) -> Result<EntryRecord, IndexError> {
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
        self.get(id)
    }

    fn purge(&mut self, id: EntryId) -> Result<(), IndexError> {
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

    fn update_file(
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
        self.get(id)
    }
}

// ---------------------------------------------------------------------------
// SystemTime serde (i128 nanos since epoch; serde's own impl is fine too,
// but pinning the shape keeps stored JSON stable and obvious)
// ---------------------------------------------------------------------------

mod time_serde {
    use super::{Duration, SystemTime, de};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S>(value: &SystemTime, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let nanos: i128 = match value.duration_since(SystemTime::UNIX_EPOCH) {
            Ok(d) => d.as_nanos() as i128,
            Err(e) => -(e.duration().as_nanos() as i128),
        };
        nanos.serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<SystemTime, D::Error>
    where
        D: Deserializer<'de>,
    {
        let nanos = i128::deserialize(deserializer)?;
        if nanos >= 0 {
            let secs = (nanos / 1_000_000_000) as u64;
            let sub = (nanos % 1_000_000_000) as u32;
            Ok(SystemTime::UNIX_EPOCH + Duration::new(secs, sub))
        } else {
            let positive = (-nanos) as u128;
            let secs = (positive / 1_000_000_000) as u64;
            let sub = (positive % 1_000_000_000) as u32;
            SystemTime::UNIX_EPOCH
                .checked_sub(Duration::new(secs, sub))
                .ok_or_else(|| de::Error::custom("timestamp out of range"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mapping::{ManagedConfig, NativeConfig};

    fn t(secs: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
    }

    #[test]
    fn revision_strips_etag_quotes() {
        let r = Revision::new(Some("\"abc123\""), Some("v42"));
        assert_eq!(r.etag.as_deref(), Some("abc123"));
        assert_eq!(r.version_id.as_deref(), Some("v42"));
        let empty = Revision::new(Some("\"\""), Some(""));
        assert_eq!(empty, Revision::none());
    }

    #[test]
    fn entry_id_round_trips_through_text() {
        let id = EntryId::new();
        assert_eq!(id.to_string().parse::<EntryId>().unwrap(), id);
        assert!(EntryId::root().is_root());
        assert!("nope".parse::<EntryId>().is_err());
    }

    #[test]
    fn managed_root_key_is_the_index_key() {
        let idx =
            InMemoryIndex::new(NamespaceMode::Managed(ManagedConfig::default()), t(1)).unwrap();
        let root = idx.get(idx.root_id()).unwrap();
        assert_eq!(
            root.object_key,
            ".s3drive/directory-index/00000000-0000-0000-0000-000000000000"
        );
        assert_eq!(root.name, "");
    }

    #[test]
    fn native_root_key_is_the_bare_prefix() {
        let idx = InMemoryIndex::new(
            NamespaceMode::Native(NativeConfig::new("ws").unwrap()),
            t(1),
        )
        .unwrap();
        assert_eq!(idx.get(idx.root_id()).unwrap().object_key, "ws/");
    }
}
