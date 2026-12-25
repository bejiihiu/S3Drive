//! One journal row and its sqlite mapping.

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use rusqlite::{Connection, OptionalExtension, params};
use s3drive_namespace::{EntryId, Revision};
use uuid::Uuid;

use crate::db::ts_from_i64;
use crate::error::{MetadataError, Result};
use crate::staging::staging_path_text;

use super::multipart::{MultipartProgress, PartRecord};
use super::state::{JournalOpType, JournalState};

/// One journal row, start to finish.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalOperation {
    /// Operation id (uuidv7, time-ordered like the journal itself).
    pub id: Uuid,
    /// Entry this operation works on.
    pub entry_id: EntryId,
    /// Object key snapshot taken at `begin` time.
    pub object_key: String,
    /// put vs delete.
    pub op_type: JournalOpType,
    /// Remote revision the entry matched when the operation began
    /// (the optimistic-concurrency base).
    pub base_revision: Revision,
    /// Remote revision after a successful put commit; `none()` before.
    pub local_revision: Revision,
    /// Local staging file path, once known.
    pub staging_path: Option<PathBuf>,
    /// Current lifecycle state.
    pub state: JournalState,
    /// Multipart upload this operation is writing into, and how far it got.
    /// Empty until a commit actually starts a multipart upload.
    pub multipart: MultipartProgress,
    /// How many times recovery has resurrected this operation.
    pub retry_count: u32,
    /// When the operation began.
    pub created_at: SystemTime,
    /// Last state change (or recovery bump).
    pub updated_at: SystemTime,
}

pub(crate) const JOURNAL_COLUMNS: &str = "id, entry_id, object_key, op_type, base_etag, \
    base_version_id, local_etag, local_version_id, staging_path, state, \
    upload_id, object_size, part_size, retry_count, created_at, updated_at";

#[derive(Debug)]
pub(crate) struct RawJournal {
    pub id: String,
    pub entry_id: String,
    pub object_key: String,
    pub op_type: String,
    pub base_etag: Option<String>,
    pub base_version_id: Option<String>,
    pub local_etag: Option<String>,
    pub local_version_id: Option<String>,
    pub staging_path: Option<String>,
    pub state: String,
    pub upload_id: Option<String>,
    pub object_size: Option<i64>,
    pub part_size: Option<i64>,
    pub retry_count: i64,
    pub created_at: i64,
    pub updated_at: i64,
}

pub(crate) fn raw_journal(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawJournal> {
    Ok(RawJournal {
        id: row.get("id")?,
        entry_id: row.get("entry_id")?,
        object_key: row.get("object_key")?,
        op_type: row.get("op_type")?,
        base_etag: row.get("base_etag")?,
        base_version_id: row.get("base_version_id")?,
        local_etag: row.get("local_etag")?,
        local_version_id: row.get("local_version_id")?,
        staging_path: row.get("staging_path")?,
        state: row.get("state")?,
        upload_id: row.get("upload_id")?,
        object_size: row.get("object_size")?,
        part_size: row.get("part_size")?,
        retry_count: row.get("retry_count")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

/// One row, plus the parts that row's upload has landed (read from
/// `journal_parts` by the caller — one query for a single row, one for a whole
/// scan).
pub(crate) fn journal_from_raw(
    raw: RawJournal,
    parts: Vec<PartRecord>,
) -> Result<JournalOperation> {
    let corrupt = |reason: String| MetadataError::CorruptRow {
        table: "journal_operations",
        id: raw.id.clone(),
        reason,
    };
    let id = Uuid::parse_str(&raw.id).map_err(|e| corrupt(e.to_string()))?;
    let entry_id = raw
        .entry_id
        .parse::<EntryId>()
        .map_err(|e| corrupt(e.to_string()))?;
    let op_type = JournalOpType::from_db(&raw.op_type)
        .ok_or_else(|| corrupt(format!("unknown op_type {:?}", raw.op_type)))?;
    let state = JournalState::from_db(&raw.state)
        .ok_or_else(|| corrupt(format!("unknown state {:?}", raw.state)))?;
    let retry_count =
        u32::try_from(raw.retry_count).map_err(|_| corrupt("negative retry_count".to_owned()))?;
    let size_or = |value: Option<i64>, column: &str| -> Result<Option<u64>> {
        match value {
            None => Ok(None),
            Some(v) => u64::try_from(v)
                .map(Some)
                .map_err(|_| corrupt(format!("negative {column} {v}"))),
        }
    };
    Ok(JournalOperation {
        id,
        entry_id,
        object_key: raw.object_key,
        op_type,
        base_revision: Revision {
            etag: raw.base_etag,
            version_id: raw.base_version_id,
        },
        local_revision: Revision {
            etag: raw.local_etag,
            version_id: raw.local_version_id,
        },
        staging_path: raw.staging_path.map(PathBuf::from),
        state,
        multipart: MultipartProgress {
            upload_id: raw.upload_id,
            object_size: size_or(raw.object_size, "object_size")?,
            part_size: size_or(raw.part_size, "part_size")?,
            parts,
        },
        retry_count,
        created_at: ts_from_i64(raw.created_at),
        updated_at: ts_from_i64(raw.updated_at),
    })
}

pub(crate) fn fetch_journal_on(conn: &Connection, id: Uuid) -> Result<Option<JournalOperation>> {
    let sql = format!("SELECT {JOURNAL_COLUMNS} FROM journal_operations WHERE id = ?1");
    let raw = conn
        .query_row(&sql, params![id.to_string()], raw_journal)
        .optional()?;
    match raw {
        None => Ok(None),
        Some(raw) => {
            let parts = super::parts::fetch_on(conn, id)?;
            Ok(Some(journal_from_raw(raw, parts)?))
        }
    }
}

pub(crate) fn fetch_required_on(conn: &Connection, id: Uuid) -> Result<JournalOperation> {
    fetch_journal_on(conn, id)?.ok_or(MetadataError::JournalNotFound { id })
}

/// Stored text form of an optional staging path. non-UTF-8 paths are an
/// error here, same as in the staging registry — silently lossy-converting
/// a recovery path would point recovery at the wrong file.
pub(crate) fn staging_text(path: Option<&Path>) -> Result<Option<String>> {
    path.map(staging_path_text).transpose()
}
