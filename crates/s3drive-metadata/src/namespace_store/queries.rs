//! Read side: entry fetches, child lookups, path resolution.
//!
//! everything here runs a `SELECT` and nothing else — the writes live in
//! [`super::mutate`], the subtree walks they need in [`super::refresh`].

use rusqlite::{Connection, OptionalExtension, params};
use s3drive_namespace::{
    EntryId, EntryKind, EntryRecord, EntryState, IndexError, LogicalPath, validate_segment,
};

use super::idx;
use crate::db::{ENTRY_COLUMNS, MetadataDb, entry_from_raw, fetch_entry_on, raw_entry};
use crate::error::{MetadataError, Result};

/// One direct child by its case-fold key, or `None`.
pub(super) fn fetch_child_on(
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

/// How many rows sit directly under `parent_id`, delete-pending included.
pub(super) fn count_children_on(conn: &Connection, parent_id: EntryId) -> Result<i64> {
    Ok(conn.query_row(
        "SELECT COUNT(*) FROM entries WHERE parent_id = ?1",
        params![parent_id.to_string()],
        |row| row.get(0),
    )?)
}

/// Walk parent links up from `id` and rebuild the path.
///
/// `bound` caps the walk at the entry count, so a hand-corrupted parent
/// cycle errors out instead of spinning forever.
pub(super) fn path_of_on(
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

pub(super) fn entry_count(db: &MetadataDb) -> Result<usize> {
    let count: i64 = db
        .conn()
        .query_row("SELECT COUNT(*) FROM entries", [], |row| row.get(0))?;
    Ok(usize::try_from(count).unwrap_or(0))
}

pub(super) fn get_entry(db: &MetadataDb, id: EntryId) -> Result<Option<EntryRecord>> {
    fetch_entry_on(db.conn(), id)
}

pub(super) fn get(db: &MetadataDb, id: EntryId) -> Result<EntryRecord> {
    db.get_required(id)
}

pub(super) fn lookup_child(
    db: &MetadataDb,
    parent_id: EntryId,
    name: &str,
) -> Result<Option<EntryRecord>> {
    validate_segment(name).map_err(|e| MetadataError::Index(e.into()))?;
    let parent = db.get_required(parent_id)?;
    if parent.kind != EntryKind::Directory {
        return idx(IndexError::NotDirectory { id: parent_id });
    }
    fetch_child_on(db.conn(), parent_id, &db.fold(name))
}

pub(super) fn list_children(db: &MetadataDb, parent_id: EntryId) -> Result<Vec<EntryRecord>> {
    let parent = db.get_required(parent_id)?;
    if parent.kind != EntryKind::Directory {
        return idx(IndexError::NotDirectory { id: parent_id });
    }
    let sql = format!(
        "SELECT {ENTRY_COLUMNS} FROM entries WHERE parent_id = ?1 \
         ORDER BY name_fold ASC, name ASC"
    );
    let mut stmt = db.conn().prepare(&sql)?;
    let rows = stmt.query_map(params![parent_id.to_string()], raw_entry)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(entry_from_raw(row?)?);
    }
    Ok(out)
}

pub(super) fn resolve_path(db: &MetadataDb, path: &LogicalPath) -> Result<EntryRecord> {
    let mut current = db.root_id();
    let segments = path.segments();
    for (index, segment) in segments.iter().enumerate() {
        let next = fetch_child_on(db.conn(), current, &db.fold(segment))?;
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
    db.get_required(current)
}

pub(super) fn path_of(db: &MetadataDb, id: EntryId) -> Result<LogicalPath> {
    path_of_on(db.conn(), db.root_id(), id, entry_count(db)?)
}
