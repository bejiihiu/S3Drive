//! Timestamps and entry rows: the encoding sqlite stores, the raw shape a
//! row comes back as, and the statements that read and write one entry.
//!
//! times are i64 nanoseconds since the unix epoch (1677..2262 fits), which
//! keeps ordering and arithmetic inside sqlite and costs nothing on the way
//! in or out.

use std::str::FromStr;
use std::time::{Duration, SystemTime};

use rusqlite::{Connection, OptionalExtension, params};
use s3drive_namespace::{EntryId, EntryKind, EntryRecord, EntryState, Revision};

use crate::error::{MetadataError, Result};

// ---------------------------------------------------------------------------
// timestamps: i64 nanoseconds since the unix epoch (1677..2262 fits)
// ---------------------------------------------------------------------------

pub(crate) fn ts_to_i64(value: SystemTime) -> Result<i64> {
    let nanos: i128 = match value.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => d.as_nanos() as i128,
        Err(e) => -(e.duration().as_nanos() as i128),
    };
    i64::try_from(nanos).map_err(|_| MetadataError::TimestampOutOfRange { value })
}

pub(crate) fn ts_from_i64(value: i64) -> SystemTime {
    if value >= 0 {
        SystemTime::UNIX_EPOCH + Duration::from_nanos(value as u64)
    } else {
        SystemTime::UNIX_EPOCH - Duration::from_nanos(value.unsigned_abs())
    }
}

// ---------------------------------------------------------------------------
// entries row mapping
// ---------------------------------------------------------------------------

pub(crate) const ENTRY_COLUMNS: &str = "id, parent_id, name, name_fold, kind, size, \
    created_at, accessed_at, modified_at, etag, version_id, object_key, state";

#[derive(Debug)]
pub(crate) struct RawEntry {
    pub id: String,
    pub parent_id: Option<String>,
    pub name: String,
    pub kind: String,
    pub size: i64,
    pub created_at: i64,
    pub accessed_at: i64,
    pub modified_at: i64,
    pub etag: Option<String>,
    pub version_id: Option<String>,
    pub object_key: String,
    pub state: String,
}

pub(crate) fn raw_entry(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawEntry> {
    Ok(RawEntry {
        id: row.get("id")?,
        parent_id: row.get("parent_id")?,
        name: row.get("name")?,
        kind: row.get("kind")?,
        size: row.get("size")?,
        created_at: row.get("created_at")?,
        accessed_at: row.get("accessed_at")?,
        modified_at: row.get("modified_at")?,
        etag: row.get("etag")?,
        version_id: row.get("version_id")?,
        object_key: row.get("object_key")?,
        state: row.get("state")?,
    })
}

pub(crate) fn entry_from_raw(raw: RawEntry) -> Result<EntryRecord> {
    let corrupt = |reason: String| MetadataError::CorruptRow {
        table: "entries",
        id: raw.id.clone(),
        reason,
    };
    let id = EntryId::from_str(&raw.id).map_err(|e| corrupt(e.to_string()))?;
    let parent_id = raw
        .parent_id
        .as_deref()
        .map(|s| EntryId::from_str(s).map_err(|e| corrupt(e.to_string())))
        .transpose()?;
    let kind = match raw.kind.as_str() {
        "file" => EntryKind::File,
        "directory" => EntryKind::Directory,
        other => return Err(corrupt(format!("unknown kind {other:?}"))),
    };
    let state = match raw.state.as_str() {
        "active" => EntryState::Active,
        "delete-pending" => EntryState::DeletePending,
        other => return Err(corrupt(format!("unknown state {other:?}"))),
    };
    let size = u64::try_from(raw.size).map_err(|_| corrupt("negative size".to_owned()))?;
    Ok(EntryRecord {
        id,
        parent_id,
        name: raw.name,
        kind,
        size,
        created_at: ts_from_i64(raw.created_at),
        accessed_at: ts_from_i64(raw.accessed_at),
        modified_at: ts_from_i64(raw.modified_at),
        revision: Revision {
            etag: raw.etag,
            version_id: raw.version_id,
        },
        object_key: raw.object_key,
        state,
    })
}

pub(crate) fn fetch_entry_on(conn: &Connection, id: EntryId) -> Result<Option<EntryRecord>> {
    let sql = format!("SELECT {ENTRY_COLUMNS} FROM entries WHERE id = ?1");
    let raw = conn
        .query_row(&sql, params![id.to_string()], raw_entry)
        .optional()?;
    raw.map(entry_from_raw).transpose()
}

pub(crate) fn insert_entry_on(
    conn: &Connection,
    record: &EntryRecord,
    name_fold: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO entries(id, parent_id, name, name_fold, kind, size, created_at, \
         accessed_at, modified_at, etag, version_id, object_key, state) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![
            record.id.to_string(),
            record.parent_id.map(|p| p.to_string()),
            record.name,
            name_fold,
            match record.kind {
                EntryKind::File => "file",
                EntryKind::Directory => "directory",
            },
            i64::try_from(record.size).map_err(|_| MetadataError::CorruptRow {
                table: "entries",
                id: record.id.to_string(),
                reason: "size does not fit i64".to_owned(),
            })?,
            ts_to_i64(record.created_at)?,
            ts_to_i64(record.accessed_at)?,
            ts_to_i64(record.modified_at)?,
            record.revision.etag,
            record.revision.version_id,
            record.object_key,
            record.state.to_string(),
        ],
    )?;
    Ok(())
}

pub(crate) fn update_entry_on(
    conn: &Connection,
    record: &EntryRecord,
    name_fold: &str,
) -> Result<()> {
    let affected = conn.execute(
        "UPDATE entries SET parent_id = ?2, name = ?3, name_fold = ?4, kind = ?5, \
         size = ?6, created_at = ?7, accessed_at = ?8, modified_at = ?9, \
         etag = ?10, version_id = ?11, object_key = ?12, state = ?13 WHERE id = ?1",
        params![
            record.id.to_string(),
            record.parent_id.map(|p| p.to_string()),
            record.name,
            name_fold,
            match record.kind {
                EntryKind::File => "file",
                EntryKind::Directory => "directory",
            },
            i64::try_from(record.size).map_err(|_| MetadataError::CorruptRow {
                table: "entries",
                id: record.id.to_string(),
                reason: "size does not fit i64".to_owned(),
            })?,
            ts_to_i64(record.created_at)?,
            ts_to_i64(record.accessed_at)?,
            ts_to_i64(record.modified_at)?,
            record.revision.etag,
            record.revision.version_id,
            record.object_key,
            record.state.to_string(),
        ],
    )?;
    debug_assert_eq!(affected, 1, "entry vanished mid-update");
    Ok(())
}

// ---------------------------------------------------------------------------
// meta row: the namespace mode the file was created with
// ---------------------------------------------------------------------------

pub(crate) fn stored_mode(conn: &Connection) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'namespace_mode'",
            [],
            |row| row.get(0),
        )
        .optional()?)
}
