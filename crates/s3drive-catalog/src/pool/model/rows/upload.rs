//! Upload rows: the seam multipart upload (`chunk_uploads`), its received parts
//! (`chunk_upload_parts`) and the chunks it finalized (`chunk_upload_chunks`).

use rusqlite::Row;

use super::super::vocabulary::{
    Checksum, ChunkEncoding, ChunkId, FileRef, MAX_UPLOAD_PARTS, Protection, UploadState,
    validate_file_key, validate_key,
};
use super::common::{checksum_of, corrupt, opt_key, u8_of, u32_of, u64_of};
use crate::pool::Result;
/// One row of `chunk_uploads`: a multipart upload of a file into chunks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkUploadRow {
    /// Upload id as the seam sees it (`chk1:<uuid>`).
    pub upload_id: String,
    /// The logical key being uploaded.
    pub file_key: String,
    /// `blake3(file_key)`.
    pub file_ref: FileRef,
    /// Generation the upload replaces.
    pub base_generation: u64,
    /// Generation the upload will create; always `base_generation + 1`.
    pub new_generation: u64,
    /// Revision etag the upload was opened against, when known.
    pub base_etag: Option<String>,
    /// Chunk size the upload cuts at.
    pub chunk_size: u64,
    /// Durability policy for the chunks.
    pub protection: Protection,
    /// Open, completed or aborted.
    pub state: UploadState,
    /// Bytes received so far.
    pub bytes_received: u64,
    /// How many leading chunks are finalized.
    pub chunks_finalized: u64,
    /// Local spool directory for out-of-order parts.
    pub spool_dir: Option<String>,
    /// When the upload started, ms since the epoch.
    pub created_at_ms: u64,
    /// When the upload last made progress, ms since the epoch.
    pub touched_at_ms: u64,
}

impl ChunkUploadRow {
    /// Read one row of `chunk_uploads`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unparseable upload_id/file_ref, an
    /// unknown protection or state, a `new_generation` that is not `base + 1`,
    /// a zero chunk size, an unusable path/key, or a sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let upload_id: String = row.get("upload_id")?;
        let bad = |reason: String| corrupt("chunk_uploads", &upload_id, reason);
        validate_key("upload id", &upload_id).map_err(|error| bad(error.to_string()))?;
        let file_key: String = row.get("file_key")?;
        validate_file_key(&file_key).map_err(|error| bad(error.to_string()))?;
        let file_ref_text: String = row.get("file_ref")?;
        let file_ref = FileRef::parse(&file_ref_text).map_err(|error| bad(error.to_string()))?;
        let derived = FileRef::of_key(&file_key);
        if file_ref != derived {
            return Err(bad(format!(
                "file_ref {file_ref} is not blake3 of the file key ({derived})"
            )));
        }
        let base_generation = u64_of(
            row.get("base_generation")?,
            "chunk_uploads",
            &upload_id,
            "base_generation",
        )?;
        let new_generation = u64_of(
            row.get("new_generation")?,
            "chunk_uploads",
            &upload_id,
            "new_generation",
        )?;
        if base_generation.checked_add(1) != Some(new_generation) {
            return Err(bad(format!(
                "new_generation {new_generation} is not base_generation {base_generation} + 1"
            )));
        }
        let base_etag: Option<String> = row.get("base_etag")?;
        opt_key("base etag", &base_etag).map_err(|error| bad(error.to_string()))?;
        let chunk_size = u64_of(
            row.get("chunk_size")?,
            "chunk_uploads",
            &upload_id,
            "chunk_size",
        )?;
        if chunk_size == 0 {
            return Err(bad("chunk_size is zero".to_owned()));
        }
        let protection_text: String = row.get("protection")?;
        let protection = Protection::from_db(&protection_text)
            .ok_or_else(|| bad(format!("unknown protection {protection_text:?}")))?;
        let state_text: String = row.get("state")?;
        let state = UploadState::from_db(&state_text)
            .ok_or_else(|| bad(format!("unknown upload state {state_text:?}")))?;
        let spool_dir: Option<String> = row.get("spool_dir")?;
        opt_key("spool dir", &spool_dir).map_err(|error| bad(error.to_string()))?;
        Ok(Self {
            file_key,
            file_ref,
            base_generation,
            new_generation,
            base_etag,
            chunk_size,
            protection,
            state,
            bytes_received: u64_of(
                row.get("bytes_received")?,
                "chunk_uploads",
                &upload_id,
                "bytes_received",
            )?,
            chunks_finalized: u64_of(
                row.get("chunks_finalized")?,
                "chunk_uploads",
                &upload_id,
                "chunks_finalized",
            )?,
            spool_dir,
            created_at_ms: u64_of(
                row.get("created_at_ms")?,
                "chunk_uploads",
                &upload_id,
                "created_at_ms",
            )?,
            touched_at_ms: u64_of(
                row.get("touched_at_ms")?,
                "chunk_uploads",
                &upload_id,
                "touched_at_ms",
            )?,
            upload_id,
        })
    }
}

/// One row of `chunk_upload_parts`: a received multipart part, with the
/// synthetic etag resume compares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadPartRow {
    /// The upload this part belongs to.
    pub upload_id: String,
    /// Part number, `1..=10000`.
    pub part_number: u32,
    /// Synthetic part etag (`p-<hex16>`).
    pub etag: String,
    /// Size of the part bytes.
    pub size: u64,
    /// Checksum of the part bytes.
    pub checksum: Checksum,
    /// When the part was received, ms since the epoch.
    pub received_at_ms: u64,
}

impl UploadPartRow {
    /// Read one row of `chunk_upload_parts`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unparseable upload_id/checksum/
    /// etag, a part number outside `1..=10000`, a zero size, or a sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let upload_id: String = row.get("upload_id")?;
        let part_number = u32_of(
            row.get("part_number")?,
            "chunk_upload_parts",
            &upload_id,
            "part_number",
        )?;
        let id_text = format!("{upload_id}#{part_number}");
        let bad = |reason: String| corrupt("chunk_upload_parts", &id_text, reason);
        validate_key("upload id", &upload_id).map_err(|error| bad(error.to_string()))?;
        if part_number == 0 || part_number > MAX_UPLOAD_PARTS {
            return Err(bad(format!(
                "part_number {part_number} is outside 1..={MAX_UPLOAD_PARTS}"
            )));
        }
        let etag: String = row.get("etag")?;
        validate_key("part etag", &etag).map_err(|error| bad(error.to_string()))?;
        let size = u64_of(row.get("size")?, "chunk_upload_parts", &id_text, "size")?;
        if size == 0 {
            return Err(bad("part size is zero".to_owned()));
        }
        Ok(Self {
            upload_id,
            part_number,
            etag,
            size,
            checksum: checksum_of(row.get("checksum")?, "chunk_upload_parts", &id_text)?,
            received_at_ms: u64_of(
                row.get("received_at_ms")?,
                "chunk_upload_parts",
                &id_text,
                "received_at_ms",
            )?,
        })
    }
}

/// One row of `chunk_upload_chunks`: a chunk finalized inside a multipart
/// upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadChunkRow {
    /// The upload this chunk belongs to.
    pub upload_id: String,
    /// Position of the chunk in the upload (0-based).
    pub chunk_index: u64,
    /// The chunk id.
    pub chunk_id: ChunkId,
    /// Logical size of the chunk.
    pub size: u64,
    /// Content checksum.
    pub checksum: Checksum,
    /// Raw or EC 4+2.
    pub encoding: ChunkEncoding,
    /// Expected raw copies (1 or 2).
    pub copies: u8,
}

impl UploadChunkRow {
    /// Read one row of `chunk_upload_chunks`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unparseable id/checksum/enum, a
    /// zero size, copies outside 1..=2, or a sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let upload_id: String = row.get("upload_id")?;
        let chunk_index = u64_of(
            row.get("chunk_index")?,
            "chunk_upload_chunks",
            &upload_id,
            "chunk_index",
        )?;
        let id_text = format!("{upload_id}#{chunk_index}");
        let bad = |reason: String| corrupt("chunk_upload_chunks", &id_text, reason);
        validate_key("upload id", &upload_id).map_err(|error| bad(error.to_string()))?;
        let raw_chunk: String = row.get("chunk_id")?;
        let chunk_id = ChunkId::parse(&raw_chunk).map_err(|error| bad(error.to_string()))?;
        let size = u64_of(row.get("size")?, "chunk_upload_chunks", &id_text, "size")?;
        if size == 0 {
            return Err(bad("chunk size is zero".to_owned()));
        }
        let checksum = checksum_of(row.get("checksum")?, "chunk_upload_chunks", &id_text)?;
        let encoding_text: String = row.get("encoding")?;
        let encoding = ChunkEncoding::from_db(&encoding_text)
            .ok_or_else(|| bad(format!("unknown encoding {encoding_text:?}")))?;
        let copies = u8_of(
            row.get("copies")?,
            "chunk_upload_chunks",
            &id_text,
            "copies",
        )?;
        if !(1..=2).contains(&copies) {
            return Err(bad(format!("copies {copies} is not 1 or 2")));
        }
        Ok(Self {
            upload_id,
            chunk_index,
            chunk_id,
            size,
            checksum,
            encoding,
            copies,
        })
    }
}
