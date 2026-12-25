//! Write side: validation, the create/rename/move/delete-pending flow, and
//! the timestamp/size updates.
//!
//! the small preconditions (`require_active_dir`, `check_name_free`,
//! `fresh_id`, `require_editable`) stay inherent methods on [`MetadataDb`]
//! because they read the store they guard; the public operations are free
//! functions the facade delegates to.

use std::time::SystemTime;

use rusqlite::params;
use s3drive_namespace::{
    EntryId, EntryKind, EntryRecord, EntryState, IndexError, MAX_KEY_BYTES, MappingError, Revision,
    validate_segment,
};

use super::NamespaceStore;
use super::idx;
use super::queries;
use super::refresh::{is_ancestor_on, refresh_subtree_keys_on};
use crate::db::{MetadataDb, insert_entry_on, ts_to_i64};
use crate::error::{MetadataError, Result};

impl MetadataDb {
    /// The parent entry, proven to be an active directory.
    pub(crate) fn require_active_dir(&self, parent_id: EntryId) -> Result<EntryRecord> {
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

    /// Is the name free under `parent_id`, leaving `exclude_id` out?
    pub(crate) fn check_name_free(
        &self,
        parent_id: EntryId,
        name: &str,
        exclude_id: Option<EntryId>,
    ) -> Result<()> {
        let Some(existing) = queries::fetch_child_on(self.conn(), parent_id, &self.fold(name))?
        else {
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

    /// A fresh id that is not the root and not already taken.
    pub(crate) fn fresh_id(&self) -> Result<EntryId> {
        loop {
            let id = EntryId::new();
            if !id.is_root() && self.get_entry(id)?.is_none() {
                return Ok(id);
            }
        }
    }

    /// The entry, proven to be a non-root active one.
    pub(crate) fn require_editable(&self, id: EntryId) -> Result<EntryRecord> {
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

    /// Shared create path for files and directories.
    pub(crate) fn create_entry(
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

        let parent_path = queries::path_of(self, parent_id)?;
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
        self.insert_entry(record)
    }

    /// Insert a freshly built record as a new entry. the unique index is the
    /// backstop for a second writer racing us; translate a refusal back into
    /// the typed collision error the in-memory index would have produced.
    pub(crate) fn insert_entry(&mut self, record: EntryRecord) -> Result<EntryRecord> {
        let fold = self.fold(&record.name);
        let parent_id = record.parent_id;
        let name = record.name.clone();
        let tx = self
            .conn_mut()
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        match insert_entry_on(&tx, &record, &fold) {
            Ok(()) => {}
            Err(MetadataError::Sqlite(e)) => {
                drop(tx);
                if let Some(parent_id) = parent_id
                    && let Err(collision) = self.check_name_free(parent_id, &name, None)
                {
                    return Err(collision);
                }
                return Err(MetadataError::Sqlite(e));
            }
            Err(other) => return Err(other),
        }
        tx.commit()?;
        Ok(record)
    }
}

/// Create a file entry whose object key is supplied by the caller instead of
/// derived from the entry id. See [`NamespaceStore::adopt_file`].
pub(super) fn adopt_file(
    db: &mut MetadataDb,
    parent_id: EntryId,
    name: &str,
    size: u64,
    revision: Revision,
    object_key: &str,
    now: SystemTime,
) -> Result<EntryRecord> {
    validate_segment(name).map_err(|e| MetadataError::Index(e.into()))?;
    if !db.mode().is_managed() {
        return Err(MetadataError::AdoptRequiresManaged);
    }
    if object_key.is_empty() {
        return Err(MetadataError::Index(IndexError::Mapping(
            MappingError::EmptyKey,
        )));
    }
    if object_key.len() > MAX_KEY_BYTES {
        return Err(MetadataError::Index(IndexError::Mapping(
            MappingError::KeyTooLong {
                len: object_key.len(),
                max: MAX_KEY_BYTES,
            },
        )));
    }
    if db.mapper().is_service_key(object_key) {
        return Err(MetadataError::Index(IndexError::Mapping(
            MappingError::ServiceKey {
                key: object_key.to_owned(),
            },
        )));
    }
    db.require_active_dir(parent_id)?;
    db.check_name_free(parent_id, name, None)?;

    let full_path = queries::path_of(db, parent_id)?
        .join(name)
        .map_err(|e| MetadataError::Index(e.into()))?;
    let id = db.fresh_id()?;
    // the mapper still owns the path rules (the service-prefix reservation);
    // the key it would derive is thrown away, the stored one is the catalog's
    let _ = db
        .mapper()
        .entry_key(&full_path, EntryKind::File, id)
        .map_err(|e| MetadataError::Index(IndexError::from(e)))?;

    let record = EntryRecord {
        id,
        parent_id: Some(parent_id),
        name: name.to_owned(),
        kind: EntryKind::File,
        size,
        created_at: now,
        accessed_at: now,
        modified_at: now,
        revision,
        object_key: object_key.to_owned(),
        state: EntryState::Active,
    };
    db.insert_entry(record)
}

pub(super) fn create_file(
    db: &mut MetadataDb,
    parent_id: EntryId,
    name: &str,
    size: u64,
    revision: Revision,
    now: SystemTime,
) -> Result<EntryRecord> {
    db.create_entry(parent_id, name, EntryKind::File, size, revision, now)
}

pub(super) fn create_dir(
    db: &mut MetadataDb,
    parent_id: EntryId,
    name: &str,
    now: SystemTime,
) -> Result<EntryRecord> {
    db.create_entry(
        parent_id,
        name,
        EntryKind::Directory,
        0,
        Revision::none(),
        now,
    )
}

pub(super) fn rename(
    db: &mut MetadataDb,
    id: EntryId,
    new_name: &str,
    now: SystemTime,
) -> Result<EntryRecord> {
    validate_segment(new_name).map_err(|e| MetadataError::Index(e.into()))?;
    let rec = db.require_editable(id)?;
    let Some(parent_id) = rec.parent_id else {
        return idx(IndexError::CannotModifyRoot { id });
    };
    db.check_name_free(parent_id, new_name, Some(id))?;
    let new_path = queries::path_of(db, parent_id)?
        .join(new_name)
        .map_err(|e| MetadataError::Index(e.into()))?;
    let _ = db
        .mapper()
        .entry_key(&new_path, rec.kind, id)
        .map_err(|e| MetadataError::Index(IndexError::from(e)))?;

    let fold = db.fold(new_name);
    let mapper = db.mapper().clone();
    let root_id = db.root_id();
    let tx = db
        .conn_mut()
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    tx.execute(
        "UPDATE entries SET name = ?2, name_fold = ?3, modified_at = ?4 WHERE id = ?1",
        params![id.to_string(), new_name, fold, ts_to_i64(now)?],
    )?;
    refresh_subtree_keys_on(&tx, &mapper, root_id, id)?;
    tx.commit()?;
    db.get_required(id)
}

pub(super) fn move_to(
    db: &mut MetadataDb,
    id: EntryId,
    new_parent_id: EntryId,
    new_name: &str,
    now: SystemTime,
) -> Result<EntryRecord> {
    validate_segment(new_name).map_err(|e| MetadataError::Index(e.into()))?;
    let rec = db.require_editable(id)?;
    if rec.parent_id.is_none() {
        return idx(IndexError::CannotModifyRoot { id });
    }
    db.require_active_dir(new_parent_id)?;
    if rec.kind == EntryKind::Directory
        && (new_parent_id == id || is_ancestor_on(db.conn(), id, new_parent_id)?)
    {
        return idx(IndexError::CyclicMove { id, new_parent_id });
    }
    db.check_name_free(new_parent_id, new_name, Some(id))?;
    let new_path = queries::path_of(db, new_parent_id)?
        .join(new_name)
        .map_err(|e| MetadataError::Index(e.into()))?;
    let _ = db
        .mapper()
        .entry_key(&new_path, rec.kind, id)
        .map_err(|e| MetadataError::Index(IndexError::from(e)))?;

    let fold = db.fold(new_name);
    let mapper = db.mapper().clone();
    let root_id = db.root_id();
    let tx = db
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
    db.get_required(id)
}

pub(super) fn delete(db: &mut MetadataDb, id: EntryId, now: SystemTime) -> Result<EntryRecord> {
    let rec = db.get_required(id)?;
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
    if rec.kind == EntryKind::Directory && queries::count_children_on(db.conn(), id)? > 0 {
        return idx(IndexError::DirectoryNotEmpty { id });
    }
    db.conn_mut().execute(
        "UPDATE entries SET state = 'delete-pending', modified_at = ?2 WHERE id = ?1",
        params![id.to_string(), ts_to_i64(now)?],
    )?;
    db.get_required(id)
}

pub(super) fn cancel_delete(
    db: &mut MetadataDb,
    id: EntryId,
    now: SystemTime,
) -> Result<EntryRecord> {
    let rec = db.get_required(id)?;
    if rec.state != EntryState::DeletePending {
        return idx(IndexError::InvalidState {
            id,
            state: rec.state,
            expected: "a delete-pending entry".to_owned(),
        });
    }
    db.conn_mut().execute(
        "UPDATE entries SET state = 'active', modified_at = ?2 WHERE id = ?1",
        params![id.to_string(), ts_to_i64(now)?],
    )?;
    db.get_required(id)
}

pub(super) fn purge(db: &mut MetadataDb, id: EntryId) -> Result<()> {
    let rec = db.get_required(id)?;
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
    if rec.kind == EntryKind::Directory && queries::count_children_on(db.conn(), id)? > 0 {
        return idx(IndexError::DirectoryNotEmpty { id });
    }
    // journal rows for this entry cascade away with it, staging rows
    // just lose their entry link (pin/dirty protection is about the
    // bytes, which survive until the caller cleans them up).
    db.conn_mut()
        .execute("DELETE FROM entries WHERE id = ?1", params![id.to_string()])?;
    Ok(())
}

pub(super) fn update_file(
    db: &mut MetadataDb,
    id: EntryId,
    size: u64,
    revision: Revision,
    now: SystemTime,
) -> Result<EntryRecord> {
    let rec = db.get_required(id)?;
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
    db.conn_mut().execute(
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
    db.get_required(id)
}

pub(super) fn set_times(
    db: &mut MetadataDb,
    id: EntryId,
    created_at: Option<SystemTime>,
    accessed_at: Option<SystemTime>,
    modified_at: Option<SystemTime>,
) -> Result<EntryRecord> {
    // failure checks before the write: an unknown id must not look like
    // an update that quietly changed nothing.
    let _ = db.get_required(id)?;
    let created = created_at.map(ts_to_i64).transpose()?;
    let accessed = accessed_at.map(ts_to_i64).transpose()?;
    let modified = modified_at.map(ts_to_i64).transpose()?;
    db.conn_mut().execute(
        "UPDATE entries SET created_at = COALESCE(?2, created_at), \
         accessed_at = COALESCE(?3, accessed_at), \
         modified_at = COALESCE(?4, modified_at) WHERE id = ?1",
        params![id.to_string(), created, accessed, modified],
    )?;
    db.get_required(id)
}

/// Insert a record exactly as recorded (see
/// [`NamespaceStore::restore_entry`]). The id is the caller's, which is the
/// whole point; everything else is validated like a create.
pub(super) fn restore_entry(db: &mut MetadataDb, record: EntryRecord) -> Result<EntryRecord> {
    validate_segment(&record.name).map_err(|e| MetadataError::Index(e.into()))?;
    if record.id.is_root() {
        return idx(IndexError::CannotModifyRoot { id: record.id });
    }
    let Some(parent_id) = record.parent_id else {
        // a non-root entry with no parent is a broken record, not a root
        return idx(IndexError::CannotModifyRoot { id: record.id });
    };
    db.require_active_dir(parent_id)?;
    if db.get_entry(record.id)?.is_some() {
        return idx(IndexError::InvalidState {
            id: record.id,
            state: EntryState::Active,
            expected: "an entry id the index does not know yet".to_owned(),
        });
    }
    db.check_name_free(parent_id, &record.name, None)?;

    let path = queries::path_of(db, parent_id)?
        .join(&record.name)
        .map_err(|e| MetadataError::Index(e.into()))?;
    let object_key = db
        .mapper()
        .entry_key(&path, record.kind, record.id)
        .map_err(|e| MetadataError::Index(IndexError::from(e)))?;

    let stored = EntryRecord {
        object_key,
        // a restore brings entries back *usable*: a delete-pending state has
        // no journal row behind it after a recovery, so keeping it would be a
        // frozen entry nothing can finish
        state: EntryState::Active,
        size: if record.kind == EntryKind::Directory {
            0
        } else {
            record.size
        },
        ..record
    };
    let fold = db.fold(&stored.name);
    insert_entry_on(db.conn(), &stored, &fold)?;
    db.get_required(stored.id)
}
