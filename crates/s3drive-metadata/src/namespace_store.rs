//! [`NamespaceStore`]: the namespace index contract, persisted.
//!
//! semantics are the in-memory index's semantics, operation for operation
//! — same validation, same collision errors, same delete-pending rules —
//! because this is the same contract with a disk under it. where sqlite
//! lets us be stricter we take it (a rename that fails partway rolls its
//! whole subtree key refresh back instead of leaving a half-renamed tree),
//! and the parity tests pin the observable behaviour to the in-memory
//! implementation.

use std::time::SystemTime;

use rusqlite::{Connection, OptionalExtension, params};
use s3drive_namespace::{
    EntryId, EntryKind, EntryRecord, EntryState, IndexError, LogicalPath, NamespaceMapper,
    NamespaceMode, Revision, validate_segment,
};

use crate::db::{
    ENTRY_COLUMNS, MetadataDb, entry_from_raw, fetch_entry_on, insert_entry_on, raw_entry,
    ts_to_i64, update_entry_on,
};
use crate::error::{MetadataError, Result};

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
}

fn idx<T>(err: IndexError) -> Result<T> {
    Err(MetadataError::Index(err))
}

fn fetch_child_on(
    conn: &Connection,
    parent_id: EntryId,
    name_fold: &str,
) -> Result<Option<EntryRecord>> {
    let sql =
        format!("SELECT {ENTRY_COLUMNS} FROM entries WHERE parent_id = ?1 AND name_fold = ?2");
    let raw = conn
        .query_row(&sql, params![parent_id.to_string(), name_fold], raw_entry)
        .optional()?;
    raw.map(entry_from_raw).transpose()
}

fn count_children_on(conn: &Connection, parent_id: EntryId) -> Result<i64> {
    Ok(conn.query_row(
        "SELECT COUNT(*) FROM entries WHERE parent_id = ?1",
        params![parent_id.to_string()],
        |row| row.get(0),
    )?)
}

fn path_of_on(
    conn: &Connection,
    root_id: EntryId,
    id: EntryId,
    bound: usize,
) -> Result<LogicalPath> {
    let mut segments: Vec<String> = Vec::new();
    let mut current = id;
    for _ in 0..=bound {
        let rec = fetch_entry_on(conn, current)?
            .ok_or_else(|| MetadataError::Index(IndexError::EntryNotFound { id: current }))?;
        match rec.parent_id {
            None => {
                if current != root_id {
                    return idx(IndexError::EntryNotFound { id: current });
                }
                segments.reverse();
                return LogicalPath::from_segments(segments)
                    .map_err(|e| MetadataError::Index(e.into()));
            }
            Some(parent) => {
                segments.push(rec.name);
                current = parent;
            }
        }
    }
    idx(IndexError::InvalidState {
        id,
        state: EntryState::Active,
        expected: "an acyclic parent chain".to_owned(),
    })
}

fn subtree_ids_on(conn: &Connection, id: EntryId) -> Result<Vec<EntryId>> {
    // recursive CTE: sqlite walks the subtree for us, indexes do the rest
    let mut stmt = conn.prepare(
        "WITH RECURSIVE subtree(id) AS (
             SELECT ?1
             UNION ALL
             SELECT e.id FROM entries e JOIN subtree s ON e.parent_id = s.id
         ) SELECT id FROM subtree",
    )?;
    let rows = stmt.query_map(params![id.to_string()], |row| row.get::<_, String>(0))?;
    let mut out = Vec::new();
    for row in rows {
        let text = row?;
        let parsed = text
            .parse::<EntryId>()
            .map_err(|e| MetadataError::CorruptRow {
                table: "entries",
                id: text.clone(),
                reason: e.to_string(),
            })?;
        out.push(parsed);
    }
    Ok(out)
}

fn is_ancestor_on(conn: &Connection, ancestor: EntryId, mut node: EntryId) -> Result<bool> {
    // bound the walk by the entry count, same trick as path_of_on: a
    // hand-corrupted parent cycle must error out, not spin forever.
    let bound: i64 = conn.query_row("SELECT COUNT(*) FROM entries", [], |row| row.get(0))?;
    for _ in 0..=bound {
        match fetch_entry_on(conn, node)? {
            Some(rec) => match rec.parent_id {
                None => return Ok(false),
                Some(parent) => {
                    if parent == ancestor {
                        return Ok(true);
                    }
                    node = parent;
                }
            },
            None => return Ok(false),
        }
    }
    idx(IndexError::InvalidState {
        id: node,
        state: EntryState::Active,
        expected: "an acyclic parent chain".to_owned(),
    })
}

/// Recompute object keys for a whole subtree on `conn` (which may be a
/// transaction). free function, not a method: callers hold the connection
/// borrowed by their transaction while this runs.
///
/// managed keys are id-shaped (`.s3drive/data/<id>`), so a path change does
/// not move them: walking the subtree would rewrite every descendant row to
/// the string it already holds. skip it — a managed rename is O(1) in rows by
/// design. the renamed entry's own new path is validated for the
/// service-prefix reservation in `rename`/`move_to`, and `check_user_path`
/// only looks at leading segments, which descendants share.
///
/// native keys *are* the path, so every descendant's key follows the rename —
/// that walk stays, and it is the honest signal the caller owes s3 copies.
fn refresh_subtree_keys_on(
    conn: &Connection,
    mapper: &NamespaceMapper,
    root_id: EntryId,
    id: EntryId,
) -> Result<()> {
    if matches!(mapper, NamespaceMapper::Managed(_)) {
        return Ok(());
    }
    // cycle guard for the parent walk below; only the native path needs it,
    // and counting the whole table is not free — do it after the early exit.
    let bound: i64 = conn.query_row("SELECT COUNT(*) FROM entries", [], |row| row.get(0))?;
    let bound = usize::try_from(bound).unwrap_or(usize::MAX);
    let policy = mapper.case_policy();
    for node in subtree_ids_on(conn, id)? {
        let path = path_of_on(conn, root_id, node, bound)?;
        let rec = fetch_entry_on(conn, node)?
            .ok_or_else(|| MetadataError::Index(IndexError::EntryNotFound { id: node }))?;
        let key = mapper
            .entry_key(&path, rec.kind, node)
            .map_err(|e| MetadataError::Index(IndexError::from(e)))?;
        let mut updated = rec.clone();
        updated.object_key = key;
        update_entry_on(conn, &updated, &policy.comparison_key(&updated.name))?;
    }
    Ok(())
}

impl MetadataDb {
    pub(crate) fn fold(&self, name: &str) -> String {
        self.mapper().case_policy().comparison_key(name)
    }

    fn get_required(&self, id: EntryId) -> Result<EntryRecord> {
        self.get_entry(id)?
            .ok_or_else(|| MetadataError::Index(IndexError::EntryNotFound { id }))
    }

    fn require_active_dir(&self, parent_id: EntryId) -> Result<EntryRecord> {
        let parent = self
            .get_entry(parent_id)?
            .ok_or_else(|| MetadataError::Index(IndexError::ParentNotFound { id: parent_id }))?;
        if parent.kind != EntryKind::Directory {
            return idx(IndexError::NotDirectory { id: parent_id });
        }
        if parent.state != EntryState::Active {
            return idx(IndexError::InvalidState {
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
    ) -> Result<()> {
        let Some(existing) = fetch_child_on(self.conn(), parent_id, &self.fold(name))? else {
            return Ok(());
        };
        if Some(existing.id) == exclude_id {
            return Ok(());
        }
        match self.mapper().case_policy() {
            s3drive_namespace::CasePolicy::Sensitive => idx(IndexError::AlreadyExists {
                name: name.to_owned(),
                existing_id: existing.id,
            }),
            s3drive_namespace::CasePolicy::Insensitive => idx(IndexError::CaseCollision {
                name: name.to_owned(),
                existing_name: existing.name,
                existing_id: existing.id,
            }),
        }
    }

    fn fresh_id(&self) -> Result<EntryId> {
        loop {
            let id = EntryId::new();
            if !id.is_root() && self.get_entry(id)?.is_none() {
                return Ok(id);
            }
        }
    }

    fn require_editable(&self, id: EntryId) -> Result<EntryRecord> {
        let rec = self.get_required(id)?;
        if rec.parent_id.is_none() {
            return idx(IndexError::CannotModifyRoot { id });
        }
        if rec.state != EntryState::Active {
            return idx(IndexError::InvalidState {
                id,
                state: rec.state,
                expected: "an active entry".to_owned(),
            });
        }
        Ok(rec)
    }

    fn create_entry(
        &mut self,
        parent_id: EntryId,
        name: &str,
        kind: EntryKind,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<EntryRecord> {
        validate_segment(name).map_err(|e| MetadataError::Index(e.into()))?;
        self.require_active_dir(parent_id)?;
        self.check_name_free(parent_id, name, None)?;

        let parent_path = self.path_of(parent_id)?;
        let full_path = parent_path
            .join(name)
            .map_err(|e| MetadataError::Index(e.into()))?;
        let id = self.fresh_id()?;
        let object_key = self
            .mapper()
            .entry_key(&full_path, kind, id)
            .map_err(|e| MetadataError::Index(IndexError::from(e)))?;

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
        let fold = self.fold(name);
        let tx = self
            .conn_mut()
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        match insert_entry_on(&tx, &record, &fold) {
            Ok(()) => {}
            Err(MetadataError::Sqlite(e)) => {
                // the unique index is the backstop for a second writer
                // racing us; translate it back into the typed collision
                // error the in-memory index would have produced.
                drop(tx);
                match self.check_name_free(parent_id, name, None) {
                    Err(collision) => return Err(collision),
                    Ok(()) => return Err(MetadataError::Sqlite(e)),
                }
            }
            Err(other) => return Err(other),
        }
        tx.commit()?;
        Ok(record)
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
        let count: i64 = self
            .conn()
            .query_row("SELECT COUNT(*) FROM entries", [], |row| row.get(0))?;
        Ok(usize::try_from(count).unwrap_or(0))
    }

    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>> {
        fetch_entry_on(self.conn(), id)
    }

    fn get(&self, id: EntryId) -> Result<EntryRecord> {
        self.get_required(id)
    }

    fn lookup_child(&self, parent_id: EntryId, name: &str) -> Result<Option<EntryRecord>> {
        validate_segment(name).map_err(|e| MetadataError::Index(e.into()))?;
        let parent = self.get_required(parent_id)?;
        if parent.kind != EntryKind::Directory {
            return idx(IndexError::NotDirectory { id: parent_id });
        }
        fetch_child_on(self.conn(), parent_id, &self.fold(name))
    }

    fn list_children(&self, parent_id: EntryId) -> Result<Vec<EntryRecord>> {
        let parent = self.get_required(parent_id)?;
        if parent.kind != EntryKind::Directory {
            return idx(IndexError::NotDirectory { id: parent_id });
        }
        let sql = format!(
            "SELECT {ENTRY_COLUMNS} FROM entries WHERE parent_id = ?1 \
             ORDER BY name_fold ASC, name ASC"
        );
        let mut stmt = self.conn().prepare(&sql)?;
        let rows = stmt.query_map(params![parent_id.to_string()], raw_entry)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(entry_from_raw(row?)?);
        }
        Ok(out)
    }

    fn resolve_path(&self, path: &LogicalPath) -> Result<EntryRecord> {
        let mut current = self.root_id();
        let segments = path.segments();
        for (index, segment) in segments.iter().enumerate() {
            let next = fetch_child_on(self.conn(), current, &self.fold(segment))?;
            let Some(rec) = next else {
                return idx(IndexError::NotFound {
                    path: path.to_posix(),
                    segment: segment.clone(),
                });
            };
            if index + 1 < segments.len() && rec.kind != EntryKind::Directory {
                return idx(IndexError::NotDirectory { id: rec.id });
            }
            current = rec.id;
        }
        self.get_required(current)
    }

    fn path_of(&self, id: EntryId) -> Result<LogicalPath> {
        path_of_on(self.conn(), self.root_id(), id, self.entry_count()?)
    }

    fn create_file(
        &mut self,
        parent_id: EntryId,
        name: &str,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<EntryRecord> {
        self.create_entry(parent_id, name, EntryKind::File, size, revision, now)
    }

    fn create_dir(
        &mut self,
        parent_id: EntryId,
        name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord> {
        self.create_entry(
            parent_id,
            name,
            EntryKind::Directory,
            0,
            Revision::none(),
            now,
        )
    }

    fn rename(&mut self, id: EntryId, new_name: &str, now: SystemTime) -> Result<EntryRecord> {
        validate_segment(new_name).map_err(|e| MetadataError::Index(e.into()))?;
        let rec = self.require_editable(id)?;
        let Some(parent_id) = rec.parent_id else {
            return idx(IndexError::CannotModifyRoot { id });
        };
        self.check_name_free(parent_id, new_name, Some(id))?;
        let new_path = self
            .path_of(parent_id)?
            .join(new_name)
            .map_err(|e| MetadataError::Index(e.into()))?;
        let _ = self
            .mapper()
            .entry_key(&new_path, rec.kind, id)
            .map_err(|e| MetadataError::Index(IndexError::from(e)))?;

        let fold = self.fold(new_name);
        let mapper = self.mapper().clone();
        let root_id = self.root_id();
        let tx = self
            .conn_mut()
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE entries SET name = ?2, name_fold = ?3, modified_at = ?4 WHERE id = ?1",
            params![id.to_string(), new_name, fold, ts_to_i64(now)?],
        )?;
        refresh_subtree_keys_on(&tx, &mapper, root_id, id)?;
        tx.commit()?;
        self.get_required(id)
    }

    fn move_to(
        &mut self,
        id: EntryId,
        new_parent_id: EntryId,
        new_name: &str,
        now: SystemTime,
    ) -> Result<EntryRecord> {
        validate_segment(new_name).map_err(|e| MetadataError::Index(e.into()))?;
        let rec = self.require_editable(id)?;
        if rec.parent_id.is_none() {
            return idx(IndexError::CannotModifyRoot { id });
        }
        self.require_active_dir(new_parent_id)?;
        if rec.kind == EntryKind::Directory
            && (new_parent_id == id || is_ancestor_on(self.conn(), id, new_parent_id)?)
        {
            return idx(IndexError::CyclicMove { id, new_parent_id });
        }
        self.check_name_free(new_parent_id, new_name, Some(id))?;
        let new_path = self
            .path_of(new_parent_id)?
            .join(new_name)
            .map_err(|e| MetadataError::Index(e.into()))?;
        let _ = self
            .mapper()
            .entry_key(&new_path, rec.kind, id)
            .map_err(|e| MetadataError::Index(IndexError::from(e)))?;

        let fold = self.fold(new_name);
        let mapper = self.mapper().clone();
        let root_id = self.root_id();
        let tx = self
            .conn_mut()
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE entries SET parent_id = ?2, name = ?3, name_fold = ?4, \
             modified_at = ?5 WHERE id = ?1",
            params![
                id.to_string(),
                new_parent_id.to_string(),
                new_name,
                fold,
                ts_to_i64(now)?
            ],
        )?;
        refresh_subtree_keys_on(&tx, &mapper, root_id, id)?;
        tx.commit()?;
        self.get_required(id)
    }

    fn delete(&mut self, id: EntryId, now: SystemTime) -> Result<EntryRecord> {
        let rec = self.get_required(id)?;
        if rec.parent_id.is_none() {
            return idx(IndexError::CannotModifyRoot { id });
        }
        if rec.state != EntryState::Active {
            return idx(IndexError::InvalidState {
                id,
                state: rec.state,
                expected: "an active entry (already delete-pending)".to_owned(),
            });
        }
        if rec.kind == EntryKind::Directory && count_children_on(self.conn(), id)? > 0 {
            return idx(IndexError::DirectoryNotEmpty { id });
        }
        self.conn_mut().execute(
            "UPDATE entries SET state = 'delete-pending', modified_at = ?2 WHERE id = ?1",
            params![id.to_string(), ts_to_i64(now)?],
        )?;
        self.get_required(id)
    }

    fn cancel_delete(&mut self, id: EntryId, now: SystemTime) -> Result<EntryRecord> {
        let rec = self.get_required(id)?;
        if rec.state != EntryState::DeletePending {
            return idx(IndexError::InvalidState {
                id,
                state: rec.state,
                expected: "a delete-pending entry".to_owned(),
            });
        }
        self.conn_mut().execute(
            "UPDATE entries SET state = 'active', modified_at = ?2 WHERE id = ?1",
            params![id.to_string(), ts_to_i64(now)?],
        )?;
        self.get_required(id)
    }

    fn purge(&mut self, id: EntryId) -> Result<()> {
        let rec = self.get_required(id)?;
        if rec.parent_id.is_none() {
            return idx(IndexError::CannotModifyRoot { id });
        }
        if rec.state != EntryState::DeletePending {
            return idx(IndexError::InvalidState {
                id,
                state: rec.state,
                expected: "a delete-pending entry (call delete first)".to_owned(),
            });
        }
        if rec.kind == EntryKind::Directory && count_children_on(self.conn(), id)? > 0 {
            return idx(IndexError::DirectoryNotEmpty { id });
        }
        // journal rows for this entry cascade away with it, staging rows
        // just lose their entry link (pin/dirty protection is about the
        // bytes, which survive until the caller cleans them up).
        self.conn_mut()
            .execute("DELETE FROM entries WHERE id = ?1", params![id.to_string()])?;
        Ok(())
    }

    fn update_file(
        &mut self,
        id: EntryId,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<EntryRecord> {
        let rec = self.get_required(id)?;
        if rec.kind != EntryKind::File {
            return idx(IndexError::InvalidState {
                id,
                state: rec.state,
                expected: "a regular file".to_owned(),
            });
        }
        if rec.state != EntryState::Active {
            return idx(IndexError::InvalidState {
                id,
                state: rec.state,
                expected: "an active file".to_owned(),
            });
        }
        self.conn_mut().execute(
            "UPDATE entries SET size = ?2, etag = ?3, version_id = ?4, \
             modified_at = ?5 WHERE id = ?1",
            params![
                id.to_string(),
                i64::try_from(size).map_err(|_| MetadataError::CorruptRow {
                    table: "entries",
                    id: id.to_string(),
                    reason: "size does not fit i64".to_owned(),
                })?,
                revision.etag,
                revision.version_id,
                ts_to_i64(now)?,
            ],
        )?;
        self.get_required(id)
    }

    fn set_times(
        &mut self,
        id: EntryId,
        created_at: Option<SystemTime>,
        accessed_at: Option<SystemTime>,
        modified_at: Option<SystemTime>,
    ) -> Result<EntryRecord> {
        // failure checks before the write: an unknown id must not look like
        // an update that quietly changed nothing.
        let _ = self.get_required(id)?;
        let created = created_at.map(ts_to_i64).transpose()?;
        let accessed = accessed_at.map(ts_to_i64).transpose()?;
        let modified = modified_at.map(ts_to_i64).transpose()?;
        self.conn_mut().execute(
            "UPDATE entries SET created_at = COALESCE(?2, created_at), \
             accessed_at = COALESCE(?3, accessed_at), \
             modified_at = COALESCE(?4, modified_at) WHERE id = ?1",
            params![id.to_string(), created, accessed, modified],
        )?;
        self.get_required(id)
    }
}
