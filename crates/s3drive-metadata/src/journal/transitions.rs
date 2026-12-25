//! Plain state moves: begin, advance one step, attach the staging path,
//! discard a pending row, abandon work that will never run.

use std::path::PathBuf;
use std::time::SystemTime;

use rusqlite::params;
use s3drive_namespace::{EntryId, IndexError, Revision};
use uuid::Uuid;

use crate::db::{MetadataDb, fetch_entry_on, ts_to_i64};
use crate::error::{MetadataError, Result};

use super::model::{JournalOperation, fetch_required_on, staging_text};
use super::state::{JournalOpType, JournalState};

pub(super) fn begin_journal(
    db: &mut MetadataDb,
    entry_id: EntryId,
    op_type: JournalOpType,
    base_revision: Revision,
    staging_path: Option<PathBuf>,
    now: SystemTime,
) -> Result<JournalOperation> {
    let entry = fetch_entry_on(db.conn(), entry_id)?
        .ok_or_else(|| MetadataError::Index(IndexError::EntryNotFound { id: entry_id }))?;
    let staging_text = staging_text(staging_path.as_deref())?;
    let op = JournalOperation {
        id: Uuid::now_v7(),
        entry_id,
        object_key: entry.object_key,
        op_type,
        base_revision,
        local_revision: Revision::none(),
        staging_path,
        state: JournalState::Pending,
        multipart: super::multipart::MultipartProgress::default(),
        retry_count: 0,
        created_at: now,
        updated_at: now,
    };
    db.conn_mut().execute(
        "INSERT INTO journal_operations(id, entry_id, object_key, op_type, \
         base_etag, base_version_id, local_etag, local_version_id, \
         staging_path, state, retry_count, created_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, NULL, ?7, 'pending', 0, ?8, ?8)",
        params![
            op.id.to_string(),
            entry_id.to_string(),
            op.object_key,
            op_type.as_str(),
            op.base_revision.etag,
            op.base_revision.version_id,
            staging_text,
            ts_to_i64(now)?,
        ],
    )?;
    Ok(op)
}

pub(super) fn transition_journal(
    db: &mut MetadataDb,
    id: Uuid,
    to: JournalState,
    now: SystemTime,
) -> Result<JournalOperation> {
    let current = fetch_required_on(db.conn(), id)?;
    if current.state.next() != Some(to) {
        return Err(MetadataError::InvalidTransition {
            id,
            from: current.state,
            to,
        });
    }
    db.conn_mut().execute(
        "UPDATE journal_operations SET state = ?2, updated_at = ?3 \
         WHERE id = ?1 AND state = ?4",
        params![
            id.to_string(),
            to.as_str(),
            ts_to_i64(now)?,
            current.state.as_str()
        ],
    )?;
    fetch_required_on(db.conn(), id)
}

pub(super) fn set_journal_staging_path(
    db: &mut MetadataDb,
    id: Uuid,
    staging_path: Option<PathBuf>,
    now: SystemTime,
) -> Result<JournalOperation> {
    let _ = fetch_required_on(db.conn(), id)?;
    let staging_text = staging_text(staging_path.as_deref())?;
    db.conn_mut().execute(
        "UPDATE journal_operations SET staging_path = ?2, updated_at = ?3 WHERE id = ?1",
        params![id.to_string(), staging_text, ts_to_i64(now)?],
    )?;
    fetch_required_on(db.conn(), id)
}

pub(super) fn discard_journal(db: &mut MetadataDb, id: Uuid) -> Result<()> {
    let current = fetch_required_on(db.conn(), id)?;
    if current.state != JournalState::Pending {
        return Err(MetadataError::InvalidTransition {
            id,
            from: current.state,
            to: JournalState::Pending,
        });
    }
    db.conn_mut().execute(
        "DELETE FROM journal_operations WHERE id = ?1 AND state = 'pending'",
        params![id.to_string()],
    )?;
    Ok(())
}

pub(super) fn abandon_journal(
    db: &mut MetadataDb,
    id: Uuid,
    now: SystemTime,
) -> Result<JournalOperation> {
    let current = fetch_required_on(db.conn(), id)?;
    if current.state == JournalState::Cleaned {
        return Err(MetadataError::InvalidTransition {
            id,
            from: current.state,
            to: JournalState::Cleaned,
        });
    }
    db.conn_mut().execute(
        "UPDATE journal_operations SET state = 'cleaned', updated_at = ?2 \
         WHERE id = ?1 AND state <> 'cleaned'",
        params![id.to_string(), ts_to_i64(now)?],
    )?;
    fetch_required_on(db.conn(), id)
}
