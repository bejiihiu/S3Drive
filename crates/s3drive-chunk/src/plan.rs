//! Copy-on-write planning: which chunks of a new generation are new and which
//! reuse the base generation's ids.
//!
//! The planner is pure: it hashes the new chunk bytes, compares them with the
//! base manifest and assigns ids. No catalog, no bucket, no clock. The
//! transaction layer (T24) turns the plan into `chunks` rows, uploads the
//! `New` chunks and records `reused` ones without writing bytes.
//!
//! Rules (design §5.3.2, §5.3.3, §5.7):
//!
//! - a chunk equal to the base chunk at the same index in `(size, checksum,
//!   encoding)` is **reused** (its id is the base chunk's id, nothing to
//!   upload); a changed `chunk_size` profile disables reuse entirely because
//!   the boundaries moved;
//! - everything else is **new**: with dedup off it gets a random id
//!   ([`ChunkId::random`]); with pool dedup it gets
//!   `ChunkId::content_keyed(key, content)` where the key comes from the pool
//!   chain key;
//! - when pool dedup is on, the optional [`DedupProbe`] models the catalog
//!   lookahead from design §5.7: a ready chunk with the same `(size,
//!   checksum)` is a reuse hit, a ready chunk with different bytes is
//!   [`ChunkError::DedupCollision`], a pending (`ready = 0`) row is a dedup
//!   miss and the chunk falls back to a random id;
//! - a manifest may reference each chunk id once, so a plan that would repeat
//!   an id (the same content twice under pool dedup) is refused with
//!   [`ChunkError::DuplicateChunk`].

use std::collections::HashSet;

use s3drive_manifest::{
    ALLOWED_CHUNK_SIZES, BLOCK_SIZE, ChunkEncoding, ChunkId, Digest32, FileRef,
    MANIFEST_FORMAT_VERSION, MAX_CHUNK_SIZE, MAX_CHUNKS_PER_FILE, Manifest, ManifestChunk,
    Protection,
};

use crate::digests::{ChunkDigests, compute_chunk_digests};
use crate::errors::ChunkError;
use crate::policy::ChunkPolicy;

/// One chunk of the new content, split and ready to be planned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewChunk<'a> {
    /// Raw chunk bytes: 1..=chunk_size, equal to `chunk_size` for every chunk
    /// except the last, which may be shorter.
    pub content: &'a [u8],
}

impl<'a> NewChunk<'a> {
    /// Wrap one chunk's bytes.
    pub fn new(content: &'a [u8]) -> Self {
        Self { content }
    }
}

impl<'a> From<&'a [u8]> for NewChunk<'a> {
    fn from(content: &'a [u8]) -> Self {
        Self { content }
    }
}

/// What the catalog currently knows about a chunk id the planner derived for
/// pool dedup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExistingChunk {
    /// No row with this id.
    Absent,
    /// A ready chunk (`ready = 1`) with this size and checksum: reuse it.
    Ready {
        /// Size recorded for the existing chunk.
        size: u32,
        /// SHA-256 checksum recorded for the existing chunk.
        checksum: Digest32,
    },
    /// A ready chunk with different size or checksum: the id is taken by
    /// other bytes, refuse with [`ChunkError::DedupCollision`].
    Different {
        /// Size recorded for the existing chunk.
        size: u32,
        /// SHA-256 checksum recorded for the existing chunk.
        checksum: Digest32,
    },
    /// A row exists but is not ready yet (a write in flight): dedup miss,
    /// pick a random id instead of waiting.
    Pending,
}

/// Read-only catalog lookahead the planner may ask about a derived dedup id.
///
/// Implementations must be pure lookups (a catalog read outside, mapped to
/// [`ExistingChunk`]); the planner itself does no I/O.
pub trait DedupProbe {
    /// What does the catalog hold for `id` right now?
    fn lookup(&self, id: &ChunkId) -> ExistingChunk;
}

impl<F> DedupProbe for F
where
    F: Fn(&ChunkId) -> ExistingChunk,
{
    fn lookup(&self, id: &ChunkId) -> ExistingChunk {
        self(id)
    }
}

/// What the writer has to do with one planned chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkDisposition {
    /// Nothing in the catalog has these bytes yet: upload the chunk under the
    /// planned id.
    New,
    /// Same `(size, checksum, encoding)` at the same index in the base
    /// generation: reuse that chunk id, write nothing.
    ReusedBase {
        /// Base generation whose chunk id is reused.
        generation: u64,
    },
    /// Pool dedup hit: the planned id is already a ready chunk in the catalog
    /// with the same bytes; reuse it, write nothing.
    ReusedExisting,
}

impl ChunkDisposition {
    /// True when the writer uploads nothing for this chunk.
    pub fn is_reused(self) -> bool {
        !matches!(self, Self::New)
    }
}

/// One planned chunk: its content facts, its id and whether it must be
/// uploaded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedChunk {
    /// Zero-based position in the new generation.
    pub index: u64,
    /// Chunk id: the base chunk's id when reused, a random or keyed id when
    /// new.
    pub id: ChunkId,
    /// Chunk length in bytes, 1..=`chunk_size`.
    pub size: u32,
    /// SHA-256 of the chunk content (manifest form).
    pub checksum: Digest32,
    /// Anchor over `block_digests` (`ManifestChunk::blocks_digest`).
    pub blocks_digest: Digest32,
    /// Per-1 MiB block digests (stored in `chunks.block_digests`).
    pub block_digests: Vec<[u8; 32]>,
    /// Raw for `single`/`mirror-2`, EC 4+2 for `ec-4-2`.
    pub encoding: ChunkEncoding,
    /// Upload now, reuse the base chunk, or reuse a ready dedup chunk.
    pub disposition: ChunkDisposition,
}

impl PlannedChunk {
    /// True when the writer uploads nothing for this chunk.
    pub fn is_reused(&self) -> bool {
        self.disposition.is_reused()
    }

    /// The manifest record for this chunk (content only, no locations).
    pub fn manifest_chunk(&self) -> ManifestChunk {
        ManifestChunk {
            index: self.index,
            id: self.id,
            size: self.size,
            checksum: self.checksum,
            encoding: self.encoding,
            blocks_digest: self.blocks_digest,
        }
    }

    /// Rebuild the full digest set for this chunk from the plan.
    pub fn digests(&self) -> Result<ChunkDigests, ChunkError> {
        Ok(ChunkDigests {
            size: self.size,
            checksum: self.checksum,
            checksum_wire: crate::digests::checksum_wire(&self.checksum)?,
            block_digests: self.block_digests.clone(),
            blocks_digest: self.blocks_digest,
        })
    }
}

/// The full decision for one new generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedGeneration {
    /// Generation number: `1` for a first write, `base.generation + 1` when a
    /// base manifest was supplied.
    pub generation: u64,
    /// Base generation this plan was derived from, `None` for a first write.
    pub parent_generation: Option<u64>,
    /// Logical file size: sum of the chunk sizes.
    pub size: u64,
    /// Chunk size profile of this generation.
    pub chunk_size: u64,
    /// Protection resolved for the file (encoding follows it).
    pub protection: Protection,
    /// Planned chunks in file order.
    pub chunks: Vec<PlannedChunk>,
    /// How many chunks reuse an existing chunk (base or dedup hit).
    pub reused: usize,
    /// How many chunks must be uploaded.
    pub new_chunks: usize,
}

impl PlannedGeneration {
    /// Number of chunks (zero for a zero-byte file).
    pub fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    /// Manifest records for every planned chunk, in file order.
    pub fn manifest_chunks(&self) -> Vec<ManifestChunk> {
        self.chunks
            .iter()
            .map(PlannedChunk::manifest_chunk)
            .collect()
    }

    /// Build the manifest for this generation. The caller supplies the file
    /// identity and timestamp; the rest comes from the plan.
    pub fn manifest(&self, file_ref: FileRef, created_at_ms: i64) -> Manifest {
        Manifest {
            format: MANIFEST_FORMAT_VERSION,
            file_ref,
            generation: self.generation,
            parent_generation: self.parent_generation,
            size: self.size,
            chunk_size: self.chunk_size,
            block_size: BLOCK_SIZE,
            chunks: self.manifest_chunks(),
            created_at_ms,
            enc: None,
        }
    }
}

/// Plan one new generation against an optional base manifest.
///
/// `chunks` are the new file's chunks in order; an empty slice plans a
/// zero-byte file (no chunks, valid manifest). `policy` supplies the chunk
/// size profile and the dedup switch; `protection` is the protection resolved
/// for this file's logical path (raw for `single`/`mirror-2`, EC 4+2 for
/// `ec-4-2`). `dedup_key` is the pool's derived dedup key: required when
/// `policy.dedup` is on, ignored when it is off. `probe` is the optional
/// catalog lookahead used only for new dedup candidates.
///
/// # Errors
///
/// - [`ChunkError::InvalidPolicy`] for a chunk size outside the five profiles
///   or dedup on without a key;
/// - [`ChunkError::Limit`] when the file would need more than
///   [`MAX_CHUNKS_PER_FILE`] chunks (checked before hashing any chunk);
/// - [`ChunkError::Chunking`] for an empty chunk, a chunk larger than
///   `chunk_size`, or a non-last chunk shorter than `chunk_size`;
/// - [`ChunkError::Manifest`] when the base manifest fails validation;
/// - [`ChunkError::Integrity`] when a reused base chunk's anchor disagrees
///   with the freshly hashed content (a corrupt base manifest);
/// - [`ChunkError::DedupCollision`] when a derived dedup id already names
///   different content;
/// - [`ChunkError::DuplicateChunk`] when the plan would repeat one id (the
///   same content twice under pool dedup).
pub fn plan_generation(
    base: Option<&Manifest>,
    chunks: &[NewChunk<'_>],
    policy: &ChunkPolicy,
    protection: Protection,
    dedup_key: Option<&[u8; 32]>,
    probe: Option<&dyn DedupProbe>,
) -> Result<PlannedGeneration, ChunkError> {
    if !ALLOWED_CHUNK_SIZES.contains(&policy.chunk_size) {
        return Err(ChunkError::InvalidPolicy(format!(
            "chunk_size {} is not one of the allowed profiles: 4MiB, 8MiB, 16MiB, 32MiB or 64MiB",
            policy.chunk_size
        )));
    }
    if policy.dedup && dedup_key.is_none() {
        return Err(ChunkError::InvalidPolicy(
            "dedup is enabled but no dedup key was supplied".to_owned(),
        ));
    }
    if chunks.len() > MAX_CHUNKS_PER_FILE as usize {
        return Err(ChunkError::Limit {
            what: "chunks per file",
            limit: MAX_CHUNKS_PER_FILE as usize,
            found: chunks.len(),
        });
    }
    if let Some(manifest) = base {
        manifest.validate()?;
    }

    let (generation, parent_generation) = match base {
        Some(manifest) => (
            manifest
                .generation
                .checked_add(1)
                .ok_or_else(|| ChunkError::Chunking("generation number overflowed".to_owned()))?,
            Some(manifest.generation),
        ),
        None => (1, None),
    };
    let chunk_size = policy.chunk_size;
    let encoding = match protection {
        Protection::Ec42 => ChunkEncoding::Ec42,
        Protection::Single | Protection::Mirror2 => ChunkEncoding::Raw,
    };
    let reuse_allowed = base.is_some_and(|manifest| manifest.chunk_size == chunk_size);
    let last_position = chunks.len().saturating_sub(1);

    let mut planned = Vec::with_capacity(chunks.len());
    let mut seen_ids = HashSet::with_capacity(chunks.len().min(1024));
    let mut total_size = 0_u64;
    let mut reused = 0_usize;
    let mut new_chunks = 0_usize;

    for (position, new_chunk) in chunks.iter().enumerate() {
        let index = position as u64;
        let content = new_chunk.content;
        if content.is_empty() {
            return Err(ChunkError::Chunking(format!(
                "chunk {index} is empty; a zero-byte file has no chunks"
            )));
        }
        let length = content.len() as u64;
        if length > MAX_CHUNK_SIZE {
            return Err(ChunkError::TooLarge {
                what: "chunk",
                bytes: length,
                limit: MAX_CHUNK_SIZE,
            });
        }
        if length > chunk_size {
            return Err(ChunkError::Chunking(format!(
                "chunk {index} is {length} bytes, larger than chunk_size {chunk_size}"
            )));
        }
        if position != last_position && length != chunk_size {
            return Err(ChunkError::Chunking(format!(
                "chunk {index} is {length} bytes; only the last chunk may be shorter than chunk_size {chunk_size}"
            )));
        }
        let digests = compute_chunk_digests(content)?;
        let size = digests.size;

        let base_chunk = if reuse_allowed {
            base.and_then(|manifest| {
                usize::try_from(index)
                    .ok()
                    .and_then(|position| manifest.chunks.get(position))
            })
        } else {
            None
        };
        let matching_base = base_chunk.filter(|candidate| {
            candidate.index == index
                && candidate.size == size
                && candidate.checksum == digests.checksum
                && candidate.encoding == encoding
        });

        let (id, disposition) = if let Some(reused_chunk) = matching_base {
            if reused_chunk.blocks_digest != digests.blocks_digest {
                return Err(ChunkError::Integrity {
                    what: format!("base chunk {index} blocks_digest anchor"),
                    expected: reused_chunk.blocks_digest.to_hex(),
                    actual: digests.blocks_digest.to_hex(),
                });
            }
            (
                reused_chunk.id,
                ChunkDisposition::ReusedBase {
                    generation: parent_generation.unwrap_or(0),
                },
            )
        } else if policy.dedup {
            // checked above: dedup on means the key is present.
            let Some(key) = dedup_key else {
                return Err(ChunkError::InvalidPolicy(
                    "dedup is enabled but no dedup key was supplied".to_owned(),
                ));
            };
            let candidate = ChunkId::content_keyed(key, content);
            match probe.map_or(ExistingChunk::Absent, |probe| probe.lookup(&candidate)) {
                ExistingChunk::Absent => (candidate, ChunkDisposition::New),
                ExistingChunk::Ready {
                    size: existing_size,
                    checksum: existing_checksum,
                } if existing_size == size && existing_checksum == digests.checksum => {
                    (candidate, ChunkDisposition::ReusedExisting)
                }
                ExistingChunk::Ready { .. } | ExistingChunk::Different { .. } => {
                    return Err(ChunkError::DedupCollision(candidate));
                }
                ExistingChunk::Pending => (ChunkId::random()?, ChunkDisposition::New),
            }
        } else {
            (ChunkId::random()?, ChunkDisposition::New)
        };

        if !seen_ids.insert(id) {
            return Err(ChunkError::DuplicateChunk(id));
        }
        total_size = total_size
            .checked_add(u64::from(size))
            .ok_or_else(|| ChunkError::Chunking("file size overflowed".to_owned()))?;
        if disposition.is_reused() {
            reused += 1;
        } else {
            new_chunks += 1;
        }
        planned.push(PlannedChunk {
            index,
            id,
            size,
            checksum: digests.checksum,
            blocks_digest: digests.blocks_digest,
            block_digests: digests.block_digests,
            encoding,
            disposition,
        });
    }

    Ok(PlannedGeneration {
        generation,
        parent_generation,
        size: total_size,
        chunk_size,
        protection,
        chunks: planned,
        reused,
        new_chunks,
    })
}
