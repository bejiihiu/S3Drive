//! Read path: `get_range` (design §5.2) and `head`.
//!
//! `head` answers from the catalog only - no member is asked. `get_range`
//! resolves the file row and its revision, checks the read condition, finds
//! the chunks overlapping the range, reads each through the piece reader
//! (verified blocks, block cache, raw fallback / EC reconstruct) bounded by
//! `read_concurrency`, and reassembles them in chunk order. A short answer is
//! legal only at EOF; the whole-file checksum rule is the design's: only a
//! range that covers the whole file may carry `expected_checksum`.

use bytes::Bytes;
use futures_util::StreamExt as _;
use s3drive_catalog::pool::{ChunkId as CatalogChunkId, ChunkRefRow, ChunkRow, PieceRow};
use s3drive_core::ObjectMetadata;
use s3drive_storage::{
    GetRangeOutcome, GetRangeRequest, HeadRequest, StorageError, ensure_not_cancelled,
};
use tokio_util::sync::CancellationToken;

use crate::errors::ChunkError;
use crate::piece_read::{chunk_range, fleet_health_map};

use super::ChunkStore;
use super::conditions;
use super::convert;

/// One chunk that overlaps the requested file range.
struct Overlap {
    chunk_index: u64,
    chunk_id: CatalogChunkId,
    offset: u64,
    len: u64,
}

/// Read one range of one object, verified block by block.
pub(super) async fn get_range(
    store: &ChunkStore,
    request: GetRangeRequest,
    cancel: CancellationToken,
) -> Result<GetRangeOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    let key = request.key.clone();
    let file_key = key.as_str().to_owned();

    let row = store
        .read_file(&file_key)
        .map_err(convert::storage_error)?
        .filter(|row| !row.is_deleted())
        .ok_or_else(|| StorageError::NotFound { key: key.clone() })?;
    let revision = conditions::revision_of(&row)
        .map_err(convert::storage_error)?
        .ok_or_else(|| StorageError::NotFound { key: key.clone() })?;
    conditions::check_read_condition(&request.condition, Some(&revision))?;

    let size = row.size;
    let range = request.range;
    let start = range.start();
    let expected = request.expected_checksum;
    if let Some(expected) = &expected {
        if !conditions::covers_whole_object(size, range) {
            return Err(StorageError::InvalidRequest(
                "expected_checksum is only verifiable on a range that covers the whole file"
                    .to_owned(),
            ));
        }
        conditions::validate_expected_checksum(expected)?;
    }
    let end = match range.end_inclusive() {
        None => size,
        Some(end_inclusive) => end_inclusive.saturating_add(1).min(size),
    };
    let take = if start >= size {
        0
    } else {
        end.saturating_sub(start)
    };
    if take == 0 {
        if let Some(expected) = &expected {
            conditions::verify_expected_checksum(expected, &[])?;
        }
        return Ok(GetRangeOutcome {
            data: Bytes::new(),
            revision,
            total_size: Some(size),
            checksum: None,
        });
    }
    let end = start.saturating_add(take);

    let generation = row.generation;
    let refs: Vec<ChunkRefRow> = store
        .catalog_read(|conn| s3drive_catalog::pool::refs_of_generation(conn, &file_key, generation))
        .map_err(|error| convert::storage_error(ChunkError::Catalog(error)))?;

    let chunk_size = row.chunk_size;
    let mut overlaps: Vec<Overlap> = Vec::new();
    for reference in &refs {
        let chunk_start = reference
            .chunk_index
            .checked_mul(chunk_size)
            .ok_or_else(|| {
                integrity(
                    "chunk offset",
                    "no overflow",
                    format!("chunk {} * {chunk_size}", reference.chunk_index),
                )
            })?;
        let chunk_len = u32::try_from(reference.size)
            .map_err(|_| integrity("chunk size", "at most u32::MAX", reference.size.to_string()))?;
        if let Some((offset, len)) = chunk_range(chunk_start, chunk_len, start, end) {
            overlaps.push(Overlap {
                chunk_index: reference.chunk_index,
                chunk_id: reference.chunk_id.clone(),
                offset,
                len,
            });
        }
    }
    overlaps.sort_by_key(|overlap| overlap.chunk_index);
    if overlaps.is_empty() {
        return Err(integrity(
            "chunk refs",
            format!("chunks covering {start}..{end}"),
            "no refs".to_owned(),
        ));
    }
    let covered: u64 = overlaps.iter().map(|overlap| overlap.len).sum();
    if covered != take {
        return Err(integrity(
            "chunk refs",
            format!("{take} bytes covered by refs"),
            format!("{covered} bytes"),
        ));
    }

    let health = std::sync::Arc::new(fleet_health_map(&store.fleet));
    let child = cancel.child_token();
    let concurrency = store.policy.read_concurrency.max(1);
    let overlap_count = overlaps.len().max(1);
    // Spread the one `read_concurrency` budget across the overlapping chunks:
    // a single-chunk range gets the full block concurrency, several chunks get
    // a fair share each so the total in-flight fetches stay within the budget.
    let per_chunk = (concurrency / overlap_count).max(1);
    let reader = store.reader.with_concurrency(per_chunk);
    let mut stream = futures_util::stream::iter(overlaps.into_iter().map(|overlap| {
        let child = child.clone();
        let health = std::sync::Arc::clone(&health);
        let reader = &reader;
        async move {
            if child.is_cancelled() {
                return Err(convert::storage_error(ChunkError::Cancelled));
            }
            let (chunk_row, pieces) = store
                .catalog_read(|conn| -> Result<(ChunkRow, Vec<PieceRow>), ChunkError> {
                    let chunk = s3drive_catalog::pool::chunk_get(conn, &overlap.chunk_id)?
                        .ok_or_else(|| ChunkError::Integrity {
                            what: format!("chunk {} row", overlap.chunk_id),
                            expected: "a chunks row".to_owned(),
                            actual: "missing".to_owned(),
                        })?;
                    let pieces = s3drive_catalog::pool::pieces_of_chunk(conn, &overlap.chunk_id)?;
                    Ok((chunk, pieces))
                })
                .map_err(convert::storage_error)?;
            let data = reader
                .read_range(
                    &chunk_row,
                    &pieces,
                    &health,
                    None,
                    overlap.offset,
                    overlap.len,
                    child,
                )
                .await
                .map_err(convert::storage_error)?;
            if data.len() as u64 != overlap.len {
                return Err(integrity(
                    format!("chunk {} slice", overlap.chunk_index),
                    format!("{} bytes", overlap.len),
                    format!("{} bytes", data.len()),
                ));
            }
            Ok::<(u64, Bytes), StorageError>((overlap.chunk_index, data))
        }
    }))
    .buffer_unordered(concurrency);

    let mut fetched: Vec<(u64, Bytes)> = Vec::new();
    while let Some(result) = stream.next().await {
        match result {
            Ok(pair) => fetched.push(pair),
            Err(error) => {
                child.cancel();
                return Err(error);
            }
        }
    }
    fetched.sort_by_key(|(index, _)| *index);

    let mut out = Vec::with_capacity(usize::try_from(take).unwrap_or(0));
    for (_, data) in &fetched {
        out.extend_from_slice(data);
    }
    if out.len() as u64 != take {
        return Err(integrity(
            "range assembly",
            format!("{take} bytes"),
            format!("{} bytes", out.len()),
        ));
    }
    if let Some(expected) = &expected {
        conditions::verify_expected_checksum(expected, &out)?;
    }
    Ok(GetRangeOutcome {
        data: Bytes::from(out),
        revision,
        total_size: Some(size),
        checksum: None,
    })
}

/// Metadata of one object, from the catalog only (design §5.2 step 7).
pub(super) async fn head(
    store: &ChunkStore,
    request: HeadRequest,
    cancel: CancellationToken,
) -> Result<ObjectMetadata, StorageError> {
    ensure_not_cancelled(&cancel)?;
    let key = request.key;
    let row = store
        .read_file(key.as_str())
        .map_err(convert::storage_error)?
        .filter(|row| !row.is_deleted())
        .ok_or_else(|| StorageError::NotFound { key: key.clone() })?;
    let revision = conditions::revision_of(&row)
        .map_err(convert::storage_error)?
        .ok_or_else(|| StorageError::NotFound { key: key.clone() })?;
    conditions::check_read_condition(&request.condition, Some(&revision))?;
    let mut metadata = ObjectMetadata::new(key, row.size, revision);
    metadata.checksum = None;
    metadata.last_modified = convert::system_time(row.modified_at_ms);
    Ok(metadata)
}

fn integrity(
    what: impl Into<String>,
    expected: impl Into<String>,
    actual: impl Into<String>,
) -> StorageError {
    convert::storage_error(ChunkError::Integrity {
        what: what.into(),
        expected: expected.into(),
        actual: actual.into(),
    })
}
