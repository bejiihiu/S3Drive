//! Small helpers shared by the upload statements.

use rusqlite::Connection;

use super::super::model::{ChunkUploadRow, MAX_KEY_BYTES, UploadState};
use super::MAX_UPLOAD_PAGE;
use super::types::UploadError;
use crate::federation::FederationError;
use crate::federation::Result as CatalogResult;
use crate::federation::model::shown;

// ---------------------------------------------------------------------------
// plumbing
// ---------------------------------------------------------------------------

pub(super) fn read_uploads(
    conn: &Connection,
    sql: &str,
    params: &[&dyn rusqlite::ToSql],
) -> CatalogResult<Vec<ChunkUploadRow>> {
    let mut statement = conn.prepare(sql)?;
    let mut rows = statement.query(params)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(ChunkUploadRow::from_row(row)?);
    }
    Ok(out)
}

pub(super) fn require_open(row: &ChunkUploadRow) -> Result<(), UploadError> {
    if row.state == UploadState::Open {
        Ok(())
    } else {
        Err(UploadError::UploadNotOpen {
            upload_id: row.upload_id.clone(),
            state: row.state,
        })
    }
}

pub(super) fn check_page_size(max: u32) -> Result<(), UploadError> {
    if max == 0 || max > MAX_UPLOAD_PAGE {
        Err(UploadError::InvalidPageSize {
            requested: max,
            max: MAX_UPLOAD_PAGE,
        })
    } else {
        Ok(())
    }
}

pub(super) fn validate_prefix(prefix: &str) -> Result<(), UploadError> {
    if prefix.len() > MAX_KEY_BYTES || prefix.chars().any(char::is_control) {
        return Err(FederationError::InvalidKey {
            field: "upload prefix",
            value: shown(prefix),
            reason: "it is too long or carries a control character",
        }
        .into());
    }
    Ok(())
}

pub(super) fn ms_to_i64(ms: u64) -> Result<i64, UploadError> {
    i64::try_from(ms).map_err(|_| FederationError::TimestampOutOfRange { value: ms }.into())
}

pub(super) fn stored_u64(field: &'static str, value: u64) -> Result<i64, UploadError> {
    i64::try_from(value).map_err(|_| UploadError::OutOfRange { field, value })
}
