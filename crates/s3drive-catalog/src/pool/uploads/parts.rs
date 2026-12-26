//! Upload parts and finalized chunks.

use rusqlite::{Connection, Transaction, params};

use super::super::model::{
    ChunkEncoding, ChunkUploadRow, MAX_UPLOAD_PARTS, UploadChunkRow, UploadPartRow, validate_key,
};
use super::ops::upload_get;
use super::plumbing::{check_page_size, ms_to_i64, require_open, stored_u64};
use super::types::{NewFinalizedChunk, NewUploadPart, PartPage, PartRecorded, UploadError};
use crate::federation::FederationError;
use crate::federation::Result as CatalogResult;

// ---------------------------------------------------------------------------
// parts
// ---------------------------------------------------------------------------

/// Insert or replace one part row and adjust the upload's counters in the same
/// transaction.
///
/// Replaying a part number replaces the row and moves `bytes_received` by
/// `new_size - old_size`, so a retry neither inflates the counter nor loses the
/// previous claim. The upload must be open.
///
/// # Errors
///
/// [`UploadError::InvalidPartNumber`] outside `1..=10000`,
/// [`UploadError::ZeroBytes`] for a zero part, [`UploadError::UnknownUpload`],
/// [`UploadError::UploadNotOpen`], [`UploadError::BytesOverflow`], the catalog's
/// key refusals for the etag, and sqlite failures.
pub fn part_upsert(
    tx: &Transaction<'_>,
    part: NewUploadPart<'_>,
    now_ms: u64,
) -> Result<PartRecorded, UploadError> {
    if part.part_number == 0 || part.part_number > MAX_UPLOAD_PARTS {
        return Err(UploadError::InvalidPartNumber {
            part_number: part.part_number,
        });
    }
    if part.size == 0 {
        return Err(UploadError::ZeroBytes { what: "part" });
    }
    validate_key("part etag", &part.etag)?;
    let upload = upload_get(tx, part.upload_id)?.ok_or_else(|| UploadError::UnknownUpload {
        upload_id: part.upload_id.to_owned(),
    })?;
    require_open(&upload)?;
    let old_size = part_get(tx, part.upload_id, part.part_number)?
        .map(|existing| existing.size)
        .unwrap_or(0);
    let base =
        upload
            .bytes_received
            .checked_sub(old_size)
            .ok_or_else(|| UploadError::BytesOverflow {
                upload_id: part.upload_id.to_owned(),
                current: upload.bytes_received,
                added: part.size,
            })?;
    let received = base
        .checked_add(part.size)
        .ok_or_else(|| UploadError::BytesOverflow {
            upload_id: part.upload_id.to_owned(),
            current: upload.bytes_received,
            added: part.size,
        })?;
    let touched = upload.touched_at_ms.max(now_ms);
    let now = ms_to_i64(now_ms)?;
    tx.execute(
        "INSERT INTO chunk_upload_parts(upload_id, part_number, etag, size, checksum,
             received_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(upload_id, part_number) DO UPDATE SET
             etag = excluded.etag,
             size = excluded.size,
             checksum = excluded.checksum,
             received_at_ms = excluded.received_at_ms",
        params![
            part.upload_id,
            i64::from(part.part_number),
            part.etag,
            stored_u64("part size", part.size)?,
            part.checksum.to_string(),
            now,
        ],
    )?;
    tx.execute(
        "UPDATE chunk_uploads SET bytes_received = ?2, touched_at_ms = ?3 WHERE upload_id = ?1",
        params![
            part.upload_id,
            stored_u64("bytes_received", received)?,
            ms_to_i64(touched)?,
        ],
    )?;
    Ok(PartRecorded {
        part: UploadPartRow {
            upload_id: part.upload_id.to_owned(),
            part_number: part.part_number,
            etag: part.etag,
            size: part.size,
            checksum: part.checksum,
            received_at_ms: now_ms,
        },
        upload: ChunkUploadRow {
            bytes_received: received,
            touched_at_ms: touched,
            ..upload
        },
    })
}

/// One part row, when the catalog holds it.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`].
pub fn part_get(
    conn: &Connection,
    upload_id: &str,
    part_number: u32,
) -> CatalogResult<Option<UploadPartRow>> {
    let mut statement =
        conn.prepare("SELECT * FROM chunk_upload_parts WHERE upload_id = ?1 AND part_number = ?2")?;
    let mut rows = statement.query(params![upload_id, i64::from(part_number)])?;
    match rows.next()? {
        Some(row) => Ok(Some(UploadPartRow::from_row(row)?)),
        None => Ok(None),
    }
}

/// Every recorded part of one upload, in ascending part-number order.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`].
pub fn parts_of_upload(conn: &Connection, upload_id: &str) -> CatalogResult<Vec<UploadPartRow>> {
    let mut statement = conn.prepare(
        "SELECT * FROM chunk_upload_parts WHERE upload_id = ?1 ORDER BY part_number ASC",
    )?;
    let mut rows = statement.query(params![upload_id])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(UploadPartRow::from_row(row)?);
    }
    Ok(out)
}

/// One page of parts, ordered by part number, with an honest truncation flag.
///
/// `after_part_number` is the last part number of the previous page; the next
/// page starts strictly after it. `max_parts` must be `1..=MAX_UPLOAD_PAGE`.
///
/// # Errors
///
/// [`UploadError::UnknownUpload`] for an upload the catalog does not hold,
/// [`UploadError::InvalidPageSize`], sqlite failures, or
/// [`FederationError::CorruptRow`].
pub fn part_page(
    conn: &Connection,
    upload_id: &str,
    after_part_number: Option<u32>,
    max_parts: u32,
) -> Result<PartPage, UploadError> {
    check_page_size(max_parts)?;
    if upload_get(conn, upload_id)?.is_none() {
        return Err(UploadError::UnknownUpload {
            upload_id: upload_id.to_owned(),
        });
    }
    let after = after_part_number.unwrap_or(0);
    let limit = i64::from(max_parts) + 1;
    let mut statement = conn.prepare(
        "SELECT * FROM chunk_upload_parts
         WHERE upload_id = ?1 AND part_number > ?2
         ORDER BY part_number ASC
         LIMIT ?3",
    )?;
    let mut rows = statement.query(params![upload_id, i64::from(after), limit])?;
    let mut parts = Vec::new();
    while let Some(row) = rows.next()? {
        parts.push(UploadPartRow::from_row(row)?);
    }
    let is_truncated = parts.len() > max_parts as usize;
    if is_truncated {
        parts.truncate(max_parts as usize);
    }
    let next_marker = if is_truncated {
        parts.last().map(|part| part.part_number)
    } else {
        None
    };
    Ok(PartPage {
        parts,
        is_truncated,
        next_marker,
    })
}

// ---------------------------------------------------------------------------
// finalized chunks
// ---------------------------------------------------------------------------

/// Record one chunk finalized out of the contiguous part prefix.
///
/// The chunk index must be the next expected one (`chunks_finalized`): the
/// insert and the counter bump are one transaction. Repeating an already
/// finalized index with identical bytes is idempotent; a different chunk under
/// the same index is a conflict.
///
/// # Errors
///
/// [`UploadError::UnknownUpload`], [`UploadError::UploadNotOpen`],
/// [`UploadError::ZeroBytes`] for a zero chunk size,
/// [`UploadError::InvalidCopies`], [`UploadError::ChunkGap`],
/// [`UploadError::ChunkConflict`], [`UploadError::OutOfRange`], sqlite failures.
pub fn record_finalized_chunk(
    tx: &Transaction<'_>,
    chunk: NewFinalizedChunk,
    now_ms: u64,
) -> Result<ChunkUploadRow, UploadError> {
    if chunk.size == 0 {
        return Err(UploadError::ZeroBytes { what: "chunk" });
    }
    if !matches!(chunk.copies, 1 | 2)
        || (chunk.encoding == ChunkEncoding::Ec42 && chunk.copies != 1)
    {
        return Err(UploadError::InvalidCopies {
            copies: Some(chunk.copies),
            encoding: chunk.encoding,
        });
    }
    let upload = upload_get(tx, &chunk.upload_id)?.ok_or_else(|| UploadError::UnknownUpload {
        upload_id: chunk.upload_id.clone(),
    })?;
    require_open(&upload)?;
    let expected = upload.chunks_finalized;
    if chunk.chunk_index > expected {
        return Err(UploadError::ChunkGap {
            upload_id: chunk.upload_id,
            expected,
            got: chunk.chunk_index,
        });
    }
    if chunk.chunk_index < expected {
        let existing =
            finalized_chunk_get(tx, &chunk.upload_id, chunk.chunk_index)?.ok_or_else(|| {
                UploadError::ChunkConflict {
                    upload_id: chunk.upload_id.clone(),
                    chunk_index: chunk.chunk_index,
                }
            })?;
        let same = existing.chunk_id == chunk.chunk_id
            && existing.size == chunk.size
            && existing.checksum == chunk.checksum
            && existing.encoding == chunk.encoding
            && existing.copies == chunk.copies;
        if same {
            return Ok(upload);
        }
        return Err(UploadError::ChunkConflict {
            upload_id: chunk.upload_id,
            chunk_index: chunk.chunk_index,
        });
    }
    let next = expected.checked_add(1).ok_or(UploadError::OutOfRange {
        field: "chunks_finalized",
        value: expected,
    })?;
    let touched = upload.touched_at_ms.max(now_ms);
    tx.execute(
        "INSERT INTO chunk_upload_chunks(upload_id, chunk_index, chunk_id, size, checksum,
             encoding, copies)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            chunk.upload_id,
            stored_u64("chunk_index", chunk.chunk_index)?,
            chunk.chunk_id.as_str(),
            stored_u64("chunk size", chunk.size)?,
            chunk.checksum.to_string(),
            chunk.encoding.as_str(),
            i64::from(chunk.copies),
        ],
    )?;
    tx.execute(
        "UPDATE chunk_uploads SET chunks_finalized = ?2, touched_at_ms = ?3 WHERE upload_id = ?1",
        params![
            chunk.upload_id,
            stored_u64("chunks_finalized", next)?,
            ms_to_i64(touched)?,
        ],
    )?;
    Ok(ChunkUploadRow {
        chunks_finalized: next,
        touched_at_ms: touched,
        ..upload
    })
}

/// One finalized chunk row, when the catalog holds it.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`].
pub fn finalized_chunk_get(
    conn: &Connection,
    upload_id: &str,
    chunk_index: u64,
) -> CatalogResult<Option<UploadChunkRow>> {
    let index = i64::try_from(chunk_index).map_err(|_| FederationError::CounterOutOfRange {
        column: "chunk_upload_chunks.chunk_index",
        value: chunk_index,
    })?;
    let mut statement = conn
        .prepare("SELECT * FROM chunk_upload_chunks WHERE upload_id = ?1 AND chunk_index = ?2")?;
    let mut rows = statement.query(params![upload_id, index])?;
    match rows.next()? {
        Some(row) => Ok(Some(UploadChunkRow::from_row(row)?)),
        None => Ok(None),
    }
}

/// Every finalized chunk of one upload, in ascending chunk-index order.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`].
pub fn upload_chunks(conn: &Connection, upload_id: &str) -> CatalogResult<Vec<UploadChunkRow>> {
    let mut statement = conn.prepare(
        "SELECT * FROM chunk_upload_chunks WHERE upload_id = ?1 ORDER BY chunk_index ASC",
    )?;
    let mut rows = statement.query(params![upload_id])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(UploadChunkRow::from_row(row)?);
    }
    Ok(out)
}
