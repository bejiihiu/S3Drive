//! Upload types: what a caller hands in and what a page comes back as.

use super::super::model::{
    Checksum, ChunkEncoding, ChunkId, ChunkUploadRow, FileRef, Protection, UploadPartRow,
    UploadState,
};
use crate::federation::FederationError;

/// Everything the upload statements refuse, on top of the catalog's refusals.
#[derive(Debug, thiserror::Error)]
pub enum UploadError {
    /// The catalog itself refused: sqlite, a bad key, a broken row.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// An upload id the catalog already holds.
    #[error("upload {upload_id} already exists")]
    DuplicateUpload {
        /// The id that collided.
        upload_id: String,
    },
    /// No upload with this id.
    #[error("upload {upload_id} does not exist")]
    UnknownUpload {
        /// The id that found nothing.
        upload_id: String,
    },
    /// The upload is finished and takes no more parts or chunks.
    #[error("upload {upload_id} is {state:?} and is not open")]
    UploadNotOpen {
        /// The upload that is closed.
        upload_id: String,
        /// The state it holds.
        state: UploadState,
    },
    /// The state machine does not have this edge.
    #[error("upload {upload_id} cannot move from {from:?} to {to:?}")]
    InvalidTransition {
        /// The upload the caller asked to move.
        upload_id: String,
        /// What the upload is now.
        from: UploadState,
        /// What the caller asked for.
        to: UploadState,
    },
    /// The upload's `file_ref` is not `blake3(file_key)`.
    #[error(
        "upload for {file_key} names file_ref {given}, which is not blake3 of the key (expected {expected})"
    )]
    FileRefNotDerived {
        /// The logical key, escaped for a log line.
        file_key: String,
        /// Reference the caller handed in.
        given: String,
        /// The one reference `blake3(file_key)` derives.
        expected: String,
    },
    /// A part number outside `1..=10000`.
    #[error("part number {part_number} is outside 1..=10000")]
    InvalidPartNumber {
        /// The offending part number.
        part_number: u32,
    },
    /// A zero part size or zero finalized chunk size: the schema refuses both.
    #[error("a {what} cannot be zero bytes")]
    ZeroBytes {
        /// Which quantity was zero.
        what: &'static str,
    },
    /// A finalized chunk's `copies` is not 1 or 2, or an EC chunk claims more
    /// than one copy.
    #[error("copies {copies:?} is not valid for encoding {encoding:?}")]
    InvalidCopies {
        /// What the caller asked for, when it was a number.
        copies: Option<u8>,
        /// The encoding the copies belong to.
        encoding: ChunkEncoding,
    },
    /// `bytes_received` would not fit the column or would have to go below zero.
    #[error("upload {upload_id} cannot hold {current} bytes plus {added} more")]
    BytesOverflow {
        /// The upload whose counter refused to move.
        upload_id: String,
        /// What the row holds now.
        current: u64,
        /// What the caller tried to add.
        added: u64,
    },
    /// A finalized chunk past the contiguous prefix.
    #[error("upload {upload_id} expected chunk {expected}, got {got}")]
    ChunkGap {
        /// The upload whose prefix is being extended.
        upload_id: String,
        /// The next chunk index the upload expects.
        expected: u64,
        /// What the caller handed in.
        got: u64,
    },
    /// A chunk index already finalized with different bytes.
    #[error("upload {upload_id} already finalized chunk {chunk_index} differently")]
    ChunkConflict {
        /// The upload holding the other row.
        upload_id: String,
        /// The chunk index in conflict.
        chunk_index: u64,
    },
    /// A page size of zero or past the listing ceiling.
    #[error("page size {requested} is outside 1..={max}")]
    InvalidPageSize {
        /// What the caller asked for.
        requested: u32,
        /// The highest page this catalog serves.
        max: u32,
    },
    /// A `u64` that does not fit sqlite's signed 64-bit integer.
    #[error("{field} {value} does not fit the catalog's integer")]
    OutOfRange {
        /// Which argument it was.
        field: &'static str,
        /// The offending value.
        value: u64,
    },
}

impl From<rusqlite::Error> for UploadError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::Sqlite(error))
    }
}

impl UploadError {
    /// Does this failure mean "come back later" (a lock, not a verdict)?
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Catalog(error) => error.is_transient(),
            _ => false,
        }
    }
}

// ---------------------------------------------------------------------------
// what a caller hands in
// ---------------------------------------------------------------------------

/// An upload about to be opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewUpload {
    /// The logical file key the upload commits under.
    pub file_key: String,
    /// `blake3(file_key)`.
    pub file_ref: FileRef,
    /// Generation the upload replaces.
    pub base_generation: u64,
    /// Revision etag the upload was opened against, when one was known.
    pub base_etag: Option<String>,
    /// Chunk size the upload cuts at (must be > 0).
    pub chunk_size: u64,
    /// Durability policy for the chunks the upload will write.
    pub protection: Protection,
    /// Local spool directory for out-of-order parts.
    pub spool_dir: Option<String>,
}

/// A part about to be recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewUploadPart<'a> {
    /// The upload the part belongs to.
    pub upload_id: &'a str,
    /// Part number, `1..=10000`.
    pub part_number: u32,
    /// Synthetic part etag (`p-<hex16>`).
    pub etag: String,
    /// Size of the part bytes (must be > 0).
    pub size: u64,
    /// Checksum of the part bytes.
    pub checksum: Checksum,
}

/// What [`super::part_upsert`] left behind: the part row and the upload row it
/// moved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartRecorded {
    /// The stored part row.
    pub part: UploadPartRow,
    /// The upload with its adjusted counters, as stored.
    pub upload: ChunkUploadRow,
}

/// One page of `chunk_upload_parts`, ordered by part number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartPage {
    /// The parts on this page, in ascending part-number order.
    pub parts: Vec<UploadPartRow>,
    /// Is there at least one more part after this page?
    pub is_truncated: bool,
    /// The last part number on this page; hand it back as the marker for the
    /// next page when `is_truncated`.
    pub next_marker: Option<u32>,
}

/// A chunk finalized out of the contiguous part prefix of an upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewFinalizedChunk {
    /// The upload the chunk belongs to.
    pub upload_id: String,
    /// Position of the chunk in the file (0-based; must equal the next expected
    /// index, or repeat an already recorded one identically).
    pub chunk_index: u64,
    /// The chunk id.
    pub chunk_id: ChunkId,
    /// Logical size of the chunk (must be > 0).
    pub size: u64,
    /// Content checksum.
    pub checksum: Checksum,
    /// Raw or EC 4+2.
    pub encoding: ChunkEncoding,
    /// Expected raw copies (1 or 2; EC requires 1).
    pub copies: u8,
}

// ---------------------------------------------------------------------------
// listing uploads
// ---------------------------------------------------------------------------

/// One page request over open uploads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UploadListRequest<'a> {
    /// Only uploads whose `file_key` starts with this prefix (empty = all).
    pub prefix: &'a str,
    /// Marker: the last upload id of the previous page (its ids are keyset
    /// ordered by `upload_id`).
    pub after_upload_id: Option<&'a str>,
    /// Page size, `1..=MAX_UPLOAD_PAGE`.
    pub max_uploads: u32,
}

/// One open upload as `list_uploads` reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadSummary {
    /// The upload row.
    pub upload: ChunkUploadRow,
    /// When it was initiated, `YYYY-MM-DDTHH:MM:SSZ`.
    pub initiated: String,
}

/// One page of open uploads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadListPage {
    /// The uploads on this page, in `upload_id` order.
    pub uploads: Vec<UploadSummary>,
    /// Is there at least one more upload after this page?
    pub is_truncated: bool,
    /// The last upload id on this page; hand it back as `after_upload_id` when
    /// `is_truncated`.
    pub next_marker: Option<String>,
}
