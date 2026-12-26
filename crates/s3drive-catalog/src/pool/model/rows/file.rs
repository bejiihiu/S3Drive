//! File rows: the logical file (`chunk_files`), its committed generations
//! (`chunk_generations`) and the manifest refs (`chunk_refs`).

use rusqlite::Row;

use super::super::vocabulary::{
    Checksum, ChunkEncoding, ChunkId, FileRef, FileState, validate_file_key, validate_hex64,
    validate_key,
};
use super::common::{checksum_of, corrupt, opt_u64_of, u64_of};
use crate::pool::Result;
/// One row of `chunk_files`: a logical file of the pool and its current
/// generation pointer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileRow {
    /// The key the fs layer uses (`s3drive/data/<entry>` or `foreign/<member>/<key>`).
    pub file_key: String,
    /// `blake3(file_key)` as 64 lowercase hex.
    pub file_ref: FileRef,
    /// Current generation; 0 before the first commit.
    pub generation: u64,
    /// Logical size of the current generation in bytes.
    pub size: u64,
    /// Chunk size the current generation was written with.
    pub chunk_size: u64,
    /// SHA-256 of the current manifest (lowercase hex), absent at generation 0.
    pub manifest_sha256: Option<String>,
    /// Control-plane head etag at the last publish.
    pub head_etag: Option<String>,
    /// Live or tombstone.
    pub state: FileState,
    /// When the file row was created, ms since the epoch.
    pub created_at_ms: u64,
    /// When the current generation committed, ms since the epoch.
    pub modified_at_ms: u64,
    /// When the tombstone was written, ms since the epoch.
    pub deleted_at_ms: Option<u64>,
}

impl FileRow {
    /// Is this row a tombstone?
    #[must_use]
    pub const fn is_deleted(&self) -> bool {
        matches!(self.state, FileState::Deleted)
    }

    /// Read one row of `chunk_files`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unusable key/file_ref/etag, a
    /// manifest digest that is not 64 lowercase hex, a zero `chunk_size`, a
    /// generation/manifest/state combination the schema check forbids, or a sign
    /// error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let file_key: String = row.get("file_key")?;
        let bad = |reason: String| corrupt("chunk_files", &file_key, reason);
        validate_file_key(&file_key).map_err(|error| bad(error.to_string()))?;
        let file_ref_text: String = row.get("file_ref")?;
        let file_ref = FileRef::parse(&file_ref_text).map_err(|error| bad(error.to_string()))?;
        let derived = FileRef::of_key(&file_key);
        if file_ref != derived {
            return Err(bad(format!(
                "file_ref {file_ref} is not blake3 of the file key ({derived})"
            )));
        }
        let generation = u64_of(
            row.get("generation")?,
            "chunk_files",
            &file_key,
            "generation",
        )?;
        let size = u64_of(row.get("size")?, "chunk_files", &file_key, "size")?;
        let chunk_size = u64_of(
            row.get("chunk_size")?,
            "chunk_files",
            &file_key,
            "chunk_size",
        )?;
        if chunk_size == 0 {
            return Err(bad("chunk_size is zero".to_owned()));
        }
        let manifest_sha256: Option<String> = row.get("manifest_sha256")?;
        if let Some(sha) = &manifest_sha256 {
            validate_hex64("manifest_sha256", sha).map_err(|error| bad(error.to_string()))?;
        }
        let head_etag: Option<String> = row.get("head_etag")?;
        if let Some(etag) = &head_etag {
            validate_key("head etag", etag).map_err(|error| bad(error.to_string()))?;
        }
        let state_text: String = row.get("state")?;
        let state = FileState::from_db(&state_text)
            .ok_or_else(|| bad(format!("unknown file state {state_text:?}")))?;
        // the three-way schema check, re-asserted on read so a hand-edited file
        // is a loud row refusal instead of nonsense for the next commit
        let consistent = (generation == 0 && manifest_sha256.is_none())
            || (generation > 0 && state == FileState::Deleted)
            || (generation > 0 && manifest_sha256.is_some());
        if !consistent {
            return Err(bad(format!(
                "generation {generation} with state {state_text:?} and manifest_sha256 {}",
                if manifest_sha256.is_some() {
                    "set"
                } else {
                    "absent"
                }
            )));
        }
        Ok(Self {
            file_ref,
            generation,
            size,
            chunk_size,
            manifest_sha256,
            head_etag,
            state,
            created_at_ms: u64_of(
                row.get("created_at_ms")?,
                "chunk_files",
                &file_key,
                "created_at_ms",
            )?,
            modified_at_ms: u64_of(
                row.get("modified_at_ms")?,
                "chunk_files",
                &file_key,
                "modified_at_ms",
            )?,
            deleted_at_ms: opt_u64_of(
                row.get("deleted_at_ms")?,
                "chunk_files",
                &file_key,
                "deleted_at_ms",
            )?,
            file_key,
        })
    }
}

/// One row of `chunk_generations`: the immutable record of one committed
/// generation of a file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationRow {
    /// The file this generation belongs to.
    pub file_key: String,
    /// Generation number, starting at 1.
    pub generation: u64,
    /// Control-plane key of the immutable manifest object.
    pub manifest_key: String,
    /// SHA-256 of the manifest (lowercase hex).
    pub manifest_sha256: String,
    /// Logical size of this generation.
    pub size: u64,
    /// Chunk size this generation was written with.
    pub chunk_size: u64,
    /// Number of chunks the manifest lists.
    pub chunk_count: u64,
    /// Parent generation, `None` for generation 1.
    pub parent_generation: Option<u64>,
    /// When the generation committed, ms since the epoch.
    pub created_at_ms: u64,
}

impl GenerationRow {
    /// Read one row of `chunk_generations`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unusable key/manifest digest, a
    /// generation below 1, a zero chunk size, or a sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let file_key: String = row.get("file_key")?;
        let generation = u64_of(
            row.get("generation")?,
            "chunk_generations",
            &file_key,
            "generation",
        )?;
        let id_text = format!("{file_key}@{generation}");
        let bad = |reason: String| corrupt("chunk_generations", &id_text, reason);
        validate_file_key(&file_key).map_err(|error| bad(error.to_string()))?;
        if generation == 0 {
            return Err(bad("generation must be at least 1".to_owned()));
        }
        let manifest_key: String = row.get("manifest_key")?;
        validate_key("manifest key", &manifest_key).map_err(|error| bad(error.to_string()))?;
        let manifest_sha256: String = row.get("manifest_sha256")?;
        validate_hex64("manifest_sha256", &manifest_sha256)
            .map_err(|error| bad(error.to_string()))?;
        let chunk_size = u64_of(
            row.get("chunk_size")?,
            "chunk_generations",
            &id_text,
            "chunk_size",
        )?;
        if chunk_size == 0 {
            return Err(bad("chunk_size is zero".to_owned()));
        }
        Ok(Self {
            file_key,
            generation,
            manifest_key,
            manifest_sha256,
            size: u64_of(row.get("size")?, "chunk_generations", &id_text, "size")?,
            chunk_size,
            chunk_count: u64_of(
                row.get("chunk_count")?,
                "chunk_generations",
                &id_text,
                "chunk_count",
            )?,
            parent_generation: opt_u64_of(
                row.get("parent_generation")?,
                "chunk_generations",
                &id_text,
                "parent_generation",
            )?,
            created_at_ms: u64_of(
                row.get("created_at_ms")?,
                "chunk_generations",
                &id_text,
                "created_at_ms",
            )?,
        })
    }
}

/// One row of `chunk_refs`: a manifest's reference to a chunk, indexed for
/// reads and GC reachability.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkRefRow {
    /// The file the generation belongs to.
    pub file_key: String,
    /// The generation inside that file.
    pub generation: u64,
    /// Position of the chunk in the file (0-based).
    pub chunk_index: u64,
    /// The referenced chunk.
    pub chunk_id: ChunkId,
    /// Logical size of the chunk.
    pub size: u64,
    /// Content checksum recorded in the manifest.
    pub checksum: Checksum,
    /// Raw or EC 4+2, as the manifest records it.
    pub encoding: ChunkEncoding,
    /// SHA-256 hex anchor of the chunk's block digest list.
    pub blocks_digest: String,
}

impl ChunkRefRow {
    /// Read one row of `chunk_refs`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unparseable id/checksum/encoding,
    /// a zero size, a digest anchor that is not 64 lowercase hex, or a sign
    /// error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let file_key: String = row.get("file_key")?;
        let generation = u64_of(
            row.get("generation")?,
            "chunk_refs",
            &file_key,
            "generation",
        )?;
        let chunk_index = u64_of(
            row.get("chunk_index")?,
            "chunk_refs",
            &file_key,
            "chunk_index",
        )?;
        let id_text = format!("{file_key}@{generation}#{chunk_index}");
        let bad = |reason: String| corrupt("chunk_refs", &id_text, reason);
        validate_file_key(&file_key).map_err(|error| bad(error.to_string()))?;
        let raw_chunk: String = row.get("chunk_id")?;
        let chunk_id = ChunkId::parse(&raw_chunk).map_err(|error| bad(error.to_string()))?;
        let size = u64_of(row.get("size")?, "chunk_refs", &id_text, "size")?;
        if size == 0 {
            return Err(bad("chunk size is zero".to_owned()));
        }
        let checksum = checksum_of(row.get("checksum")?, "chunk_refs", &id_text)?;
        let encoding_text: String = row.get("encoding")?;
        let encoding = ChunkEncoding::from_db(&encoding_text)
            .ok_or_else(|| bad(format!("unknown encoding {encoding_text:?}")))?;
        let blocks_digest: String = row.get("blocks_digest")?;
        validate_hex64("blocks_digest", &blocks_digest).map_err(|error| bad(error.to_string()))?;
        Ok(Self {
            file_key,
            generation,
            chunk_index,
            chunk_id,
            size,
            checksum,
            encoding,
            blocks_digest,
        })
    }
}
