//! Opening, reading, touching, state and listing of uploads.

use rusqlite::{Connection, Transaction, params};

use super::super::model::{ChunkUploadRow, FileRef, UploadState, validate_file_key, validate_key};
use super::plumbing::{
    check_page_size, ms_to_i64, read_uploads, require_open, stored_u64, validate_prefix,
};
use super::types::{NewUpload, UploadError, UploadListPage, UploadListRequest, UploadSummary};
use super::{initiated_rfc3339, new_upload_id};
use crate::federation::FederationError;
use crate::federation::Result as CatalogResult;
use crate::federation::model::shown;

// ---------------------------------------------------------------------------
// opening and reading an upload
// ---------------------------------------------------------------------------

/// Open a new upload: mint its id, record the target and the base generation.
///
/// Returns the row as stored, including the generated `upload_id`.
///
/// # Errors
///
/// [`UploadError::ZeroBytes`] for `chunk_size == 0`, [`UploadError::OutOfRange`]
/// for a base generation that cannot take `+ 1`, the catalog's key refusals for
/// `file_key`/`base_etag`/`spool_dir`, and sqlite failures.
pub fn create_upload(
    tx: &Transaction<'_>,
    new: NewUpload,
    now_ms: u64,
) -> Result<ChunkUploadRow, UploadError> {
    validate_file_key(&new.file_key)?;
    let expected_ref = FileRef::of_key(&new.file_key);
    if new.file_ref != expected_ref {
        return Err(UploadError::FileRefNotDerived {
            file_key: shown(&new.file_key),
            given: new.file_ref.to_string(),
            expected: expected_ref.to_string(),
        });
    }
    if let Some(etag) = &new.base_etag {
        validate_key("base etag", etag)?;
    }
    if let Some(spool) = &new.spool_dir {
        validate_key("spool dir", spool)?;
    }
    if new.chunk_size == 0 {
        return Err(UploadError::ZeroBytes { what: "chunk size" });
    }
    let new_generation = new
        .base_generation
        .checked_add(1)
        .ok_or(UploadError::OutOfRange {
            field: "base_generation",
            value: new.base_generation,
        })?;
    let now = ms_to_i64(now_ms)?;
    let upload_id = new_upload_id();
    if upload_get(tx, &upload_id)?.is_some() {
        return Err(UploadError::DuplicateUpload { upload_id });
    }
    tx.execute(
        "INSERT INTO chunk_uploads(upload_id, file_key, file_ref, base_generation,
             new_generation, base_etag, chunk_size, protection, state, bytes_received,
             chunks_finalized, spool_dir, created_at_ms, touched_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'open', 0, 0, ?9, ?10, ?10)",
        params![
            upload_id,
            new.file_key,
            new.file_ref.as_str(),
            stored_u64("base_generation", new.base_generation)?,
            stored_u64("new_generation", new_generation)?,
            new.base_etag,
            stored_u64("chunk_size", new.chunk_size)?,
            new.protection.as_str(),
            new.spool_dir,
            now,
        ],
    )?;
    upload_get(tx, &upload_id)?.ok_or_else(|| UploadError::UnknownUpload {
        upload_id: upload_id.clone(),
    })
}

/// One upload row, when the catalog holds it.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] for a row this build
/// cannot interpret.
pub fn upload_get(conn: &Connection, upload_id: &str) -> CatalogResult<Option<ChunkUploadRow>> {
    let mut statement = conn.prepare("SELECT * FROM chunk_uploads WHERE upload_id = ?1")?;
    let mut rows = statement.query(params![upload_id])?;
    match rows.next()? {
        Some(row) => Ok(Some(ChunkUploadRow::from_row(row)?)),
        None => Ok(None),
    }
}

/// Every open upload, oldest touch first.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`].
pub fn open_uploads(conn: &Connection) -> CatalogResult<Vec<ChunkUploadRow>> {
    read_uploads(
        conn,
        "SELECT * FROM chunk_uploads WHERE state = 'open'
         ORDER BY touched_at_ms ASC, upload_id ASC",
        params![],
    )
}

/// The open uploads for one logical key, oldest touch first.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`].
pub fn open_uploads_for_key(
    conn: &Connection,
    file_key: &str,
) -> CatalogResult<Vec<ChunkUploadRow>> {
    read_uploads(
        conn,
        "SELECT * FROM chunk_uploads WHERE state = 'open' AND file_key = ?1
         ORDER BY touched_at_ms ASC, upload_id ASC",
        params![file_key],
    )
}

/// The open uploads nobody has touched since `stale_before_ms`, plus the ones
/// stamped in the future.
///
/// A stamp ahead of the clock counts as stale: this repo has already paid for a
/// recovery pass that could not see a future-stamped row. What to *do* with a
/// stale upload (abort it, resume it) is the store's decision.
///
/// # Errors
///
/// sqlite failures, [`FederationError::TimestampOutOfRange`] for a bound that
/// does not fit the column, or [`FederationError::CorruptRow`].
pub fn stale_uploads(
    conn: &Connection,
    stale_before_ms: u64,
    now_ms: u64,
) -> CatalogResult<Vec<ChunkUploadRow>> {
    let stale_before =
        i64::try_from(stale_before_ms).map_err(|_| FederationError::TimestampOutOfRange {
            value: stale_before_ms,
        })?;
    let now = i64::try_from(now_ms)
        .map_err(|_| FederationError::TimestampOutOfRange { value: now_ms })?;
    read_uploads(
        conn,
        "SELECT * FROM chunk_uploads
         WHERE state = 'open' AND (touched_at_ms < ?1 OR touched_at_ms > ?2)
         ORDER BY touched_at_ms ASC, upload_id ASC",
        params![stale_before, now],
    )
}

/// Refresh an open upload's lease. Never moves the stamp backwards.
///
/// # Errors
///
/// [`UploadError::UnknownUpload`], [`UploadError::UploadNotOpen`], sqlite
/// failures.
pub fn upload_touch(
    conn: &Connection,
    upload_id: &str,
    now_ms: u64,
) -> Result<ChunkUploadRow, UploadError> {
    let row = upload_get(conn, upload_id)?.ok_or_else(|| UploadError::UnknownUpload {
        upload_id: upload_id.to_owned(),
    })?;
    require_open(&row)?;
    let touched = row.touched_at_ms.max(now_ms);
    conn.execute(
        "UPDATE chunk_uploads SET touched_at_ms = ?2 WHERE upload_id = ?1",
        params![upload_id, ms_to_i64(touched)?],
    )?;
    Ok(ChunkUploadRow {
        touched_at_ms: touched,
        ..row
    })
}

// ---------------------------------------------------------------------------
// state
// ---------------------------------------------------------------------------

/// Move an upload along its state machine: only `open -> completed` and
/// `open -> aborted` exist, and `completed`/`aborted` are terminal.
///
/// # Errors
///
/// [`UploadError::UnknownUpload`],
/// [`UploadError::InvalidTransition`] for any other edge, sqlite failures.
pub fn set_upload_state(
    tx: &Transaction<'_>,
    upload_id: &str,
    to: UploadState,
    now_ms: u64,
) -> Result<ChunkUploadRow, UploadError> {
    let row = upload_get(tx, upload_id)?.ok_or_else(|| UploadError::UnknownUpload {
        upload_id: upload_id.to_owned(),
    })?;
    let allowed = matches!(
        (row.state, to),
        (UploadState::Open, UploadState::Completed) | (UploadState::Open, UploadState::Aborted)
    );
    if !allowed {
        return Err(UploadError::InvalidTransition {
            upload_id: upload_id.to_owned(),
            from: row.state,
            to,
        });
    }
    let touched = row.touched_at_ms.max(now_ms);
    tx.execute(
        "UPDATE chunk_uploads SET state = ?2, touched_at_ms = ?3 WHERE upload_id = ?1",
        params![upload_id, to.as_str(), ms_to_i64(touched)?],
    )?;
    Ok(ChunkUploadRow {
        state: to,
        touched_at_ms: touched,
        ..row
    })
}

/// Delete an upload row; its parts and finalized chunks cascade with it.
/// Idempotent — `false` when the id was already gone.
///
/// # Errors
///
/// sqlite failures.
pub fn delete_upload(conn: &Connection, upload_id: &str) -> CatalogResult<bool> {
    let deleted = conn.execute(
        "DELETE FROM chunk_uploads WHERE upload_id = ?1",
        params![upload_id],
    )?;
    Ok(deleted > 0)
}

// ---------------------------------------------------------------------------
// listing open uploads
// ---------------------------------------------------------------------------

/// One page of open uploads filtered by `file_key` prefix, ordered by
/// `upload_id` (the marker walks that order).
///
/// # Errors
///
/// [`UploadError::InvalidPageSize`], the catalog's key refusal for a marker or
/// prefix that is not one, sqlite failures, or [`FederationError::CorruptRow`].
pub fn upload_page(
    conn: &Connection,
    request: UploadListRequest<'_>,
) -> Result<UploadListPage, UploadError> {
    check_page_size(request.max_uploads)?;
    validate_prefix(request.prefix)?;
    if let Some(marker) = request.after_upload_id {
        validate_key("upload marker", marker)?;
    }
    let marker = request.after_upload_id.unwrap_or("");
    let limit = i64::from(request.max_uploads) + 1;
    let mut statement = conn.prepare(
        "SELECT * FROM chunk_uploads
         WHERE state = 'open'
           AND (?1 = '' OR substr(file_key, 1, length(?1)) = ?1)
           AND upload_id > ?2
         ORDER BY upload_id ASC
         LIMIT ?3",
    )?;
    let mut rows = statement.query(params![request.prefix, marker, limit])?;
    let mut uploads = Vec::new();
    while let Some(row) = rows.next()? {
        uploads.push(ChunkUploadRow::from_row(row)?);
    }
    let is_truncated = uploads.len() > request.max_uploads as usize;
    if is_truncated {
        uploads.truncate(request.max_uploads as usize);
    }
    let next_marker = if is_truncated {
        uploads.last().map(|upload| upload.upload_id.clone())
    } else {
        None
    };
    let summaries = uploads
        .into_iter()
        .map(|upload| UploadSummary {
            initiated: initiated_rfc3339(&upload),
            upload,
        })
        .collect();
    Ok(UploadListPage {
        uploads: summaries,
        is_truncated,
        next_marker,
    })
}
