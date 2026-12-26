//! Part-list validation, the optional composite checksum, the PREPARE head
//! check and the manifest builder used by `complete_multipart`.

use s3drive_catalog::pool::{
    ChunkEncoding as CatalogEncoding, ChunkUploadRow, UploadChunkRow, UploadPartRow, chunk_get,
};
use s3drive_core::{Checksum, ChecksumAlgorithm, CompletedPart, Etag};
use s3drive_manifest::{
    BLOCK_SIZE, ChunkEncoding, ChunkId, FileRef, HeadRecord, MANIFEST_FORMAT_VERSION, Manifest,
    ManifestChunk, blocks_digest_anchor,
};
use s3drive_storage::StorageError;
use sha2::{Digest as _, Sha256};

use crate::digests::digest_of_wire;
use crate::store::convert;

use super::super::super::ChunkStore;
use super::super::catalog_error;

/// Validate the completed part list against the upload's part rows: the list
/// must be parts 1..=N in order, each etag naming the recorded part.
pub(super) fn validate_parts(
    completed: &[CompletedPart],
    stored: &[UploadPartRow],
) -> Result<u64, StorageError> {
    if completed.len() != stored.len() {
        return Err(StorageError::InvalidRequest(format!(
            "complete named {} parts, the upload holds {}",
            completed.len(),
            stored.len()
        )));
    }
    let mut total = 0_u64;
    for (position, (asked, row)) in completed.iter().zip(stored.iter()).enumerate() {
        let expected_number = u32::try_from(position + 1)
            .map_err(|_| StorageError::InvalidRequest("too many parts".to_owned()))?;
        if asked.part_number.get() != expected_number {
            return Err(StorageError::InvalidRequest(format!(
                "part {expected_number} is missing from the completed list"
            )));
        }
        if row.part_number != expected_number {
            return Err(StorageError::InvalidRequest(format!(
                "part {expected_number} was not uploaded (the upload holds parts 1..={})",
                stored.len()
            )));
        }
        if !same_etag(asked.etag.as_str(), &row.etag) {
            return Err(StorageError::InvalidRequest(format!(
                "part {expected_number} etag does not match the uploaded part"
            )));
        }
        total = total
            .checked_add(row.size)
            .ok_or_else(|| StorageError::InvalidRequest("the upload size overflowed".to_owned()))?;
    }
    Ok(total)
}

fn same_etag(left: &str, right: &str) -> bool {
    left.trim().trim_matches('"') == right.trim().trim_matches('"')
}

/// Verify the optional composite checksum: SHA-256 over the raw digests of
/// parts 1..=N, base64 (the same composition the fs commit computes).
pub(super) fn verify_composite(
    expected: &Checksum,
    parts: &[UploadPartRow],
) -> Result<(), StorageError> {
    if expected.clone().algorithm() != ChecksumAlgorithm::Sha256 {
        return Err(StorageError::InvalidRequest(format!(
            "the chunk store only supports SHA-256 composite checksums, not {}",
            expected.clone().algorithm()
        )));
    }
    let mut hasher = Sha256::new();
    for part in parts {
        let core = part
            .checksum
            .to_core()
            .map_err(|error| StorageError::InvalidRequest(error.to_string()))?;
        let raw = s3drive_utils::base64_decode(core.value()).map_err(|error| {
            StorageError::InvalidRequest(format!("part checksum is not base64: {error}"))
        })?;
        if raw.len() != 32 {
            return Err(StorageError::InvalidRequest(
                "part checksum is not a 32-byte SHA-256 digest".to_owned(),
            ));
        }
        hasher.update(&raw);
    }
    let digest = hasher.finalize();
    let actual = Checksum::new(
        ChecksumAlgorithm::Sha256,
        s3drive_utils::base64_encode(&digest),
    )
    .map_err(|error| StorageError::InvalidRequest(error.to_string()))?;
    if &actual != expected {
        return Err(StorageError::ChecksumMismatch {
            expected: expected.to_string(),
            actual: actual.to_string(),
        });
    }
    Ok(())
}

/// The PREPARE head rule of `put`, applied to the base row at the upload's
/// open: the head must sit at the base generation with the row's manifest sha.
pub(super) fn prev_head_etag(
    head: &Option<(HeadRecord, Etag)>,
    row: Option<&s3drive_catalog::pool::FileRow>,
    base_generation: u64,
) -> Result<Option<Etag>, StorageError> {
    let row_live = row.is_some_and(|file| !file.is_deleted());
    let row_deleted = row.is_some_and(|file| file.is_deleted());
    match head {
        None => {
            if base_generation == 0 {
                Ok(None)
            } else {
                Err(StorageError::PreconditionFailed)
            }
        }
        Some((head, etag)) => {
            let row_sha = row.and_then(|file| file.manifest_sha256.as_deref());
            let matches_live = row_live
                && base_generation > 0
                && head.generation == base_generation
                && !head.deleted
                && Some(head.manifest_sha256.as_str()) == row_sha;
            let matches_tombstone = row_deleted
                && head.generation == base_generation
                && head.deleted
                && row_sha.is_none_or(|sha| sha == head.manifest_sha256);
            if matches_live || matches_tombstone {
                Ok(Some(etag.clone()))
            } else {
                Err(StorageError::PreconditionFailed)
            }
        }
    }
}

/// Build the manifest from the upload's finalized chunk rows and the `chunks`
/// rows they wrote: the block digest anchor and content digest come from the
/// chunk row (the pieces were verified against it).
pub(super) fn build_manifest(
    store: &ChunkStore,
    row: &ChunkUploadRow,
    chunks: &[UploadChunkRow],
    total_size: u64,
    now_ms: u64,
) -> Result<Manifest, StorageError> {
    let mut manifest_chunks = Vec::with_capacity(chunks.len());
    let mut size_sum = 0_u64;
    for (position, upload_chunk) in chunks.iter().enumerate() {
        let expected_index = position as u64;
        if upload_chunk.chunk_index != expected_index {
            return Err(StorageError::provider(
                Some("chunk".to_owned()),
                format!(
                    "finalized chunk rows are not contiguous at {expected_index} (found {})",
                    upload_chunk.chunk_index
                ),
            ));
        }
        let chunk_row = store
            .catalog_read(|conn| chunk_get(conn, &upload_chunk.chunk_id))
            .map_err(catalog_error)?
            .ok_or_else(|| {
                StorageError::provider(
                    Some("chunk".to_owned()),
                    format!(
                        "finalized chunk {} has no chunks row",
                        upload_chunk.chunk_id
                    ),
                )
            })?;
        let same = chunk_row.ready
            && chunk_row.size == upload_chunk.size
            && chunk_row.encoding == upload_chunk.encoding
            && chunk_row.copies == upload_chunk.copies
            && chunk_row.checksum == upload_chunk.checksum;
        if !same {
            return Err(StorageError::provider(
                Some("chunk".to_owned()),
                format!(
                    "chunk {} row disagrees with the upload's finalized chunk record",
                    upload_chunk.chunk_id
                ),
            ));
        }
        let id = ChunkId::parse(upload_chunk.chunk_id.as_str())
            .map_err(|error| StorageError::InvalidRequest(error.to_string()))?;
        let core_checksum = upload_chunk
            .checksum
            .to_core()
            .map_err(|error| StorageError::InvalidRequest(error.to_string()))?;
        let digest = digest_of_wire(&core_checksum).map_err(convert::storage_error)?;
        let (blocks, remainder) = chunk_row.block_digests.as_chunks::<32>();
        if !remainder.is_empty() {
            return Err(StorageError::provider(
                Some("chunk".to_owned()),
                format!(
                    "chunk {} block digest list is not a whole number of digests",
                    id
                ),
            ));
        }
        let block_digests: Vec<[u8; 32]> = blocks.to_vec();
        let anchor = blocks_digest_anchor(&block_digests);
        let size = u32::try_from(upload_chunk.size).map_err(|_| {
            StorageError::InvalidRequest(format!("chunk {expected_index} is too large"))
        })?;
        size_sum = size_sum
            .checked_add(upload_chunk.size)
            .ok_or_else(|| StorageError::InvalidRequest("the upload size overflowed".to_owned()))?;
        manifest_chunks.push(ManifestChunk {
            index: expected_index,
            id,
            size,
            checksum: digest,
            encoding: match upload_chunk.encoding {
                CatalogEncoding::Raw => ChunkEncoding::Raw,
                CatalogEncoding::Ec42 => ChunkEncoding::Ec42,
            },
            blocks_digest: anchor,
        });
    }
    if size_sum != total_size {
        return Err(StorageError::provider(
            Some("chunk".to_owned()),
            format!("finalized chunks cover {size_sum} bytes, the parts carry {total_size}"),
        ));
    }
    let manifest = Manifest {
        format: MANIFEST_FORMAT_VERSION,
        file_ref: FileRef::of_key(&row.file_key),
        generation: row.new_generation,
        parent_generation: (row.base_generation > 0).then_some(row.base_generation),
        size: total_size,
        chunk_size: row.chunk_size,
        block_size: BLOCK_SIZE,
        chunks: manifest_chunks,
        created_at_ms: convert::now_i64(now_ms),
        enc: None,
    };
    manifest.validate().map_err(convert::manifest)?;
    Ok(manifest)
}
