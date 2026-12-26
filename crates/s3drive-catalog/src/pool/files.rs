//! Chunk file rows: logical files (`chunk_files`), their committed generations
//! (`chunk_generations`), the manifest refs (`chunk_refs`) and the keyset
//! listing the store's `list_page` reads.
//!
//! ## One commit is one transaction
//!
//! [`commit_generation`] writes the file head, the generation row, every ref and
//! the `pool_state.seq` bump in whatever transaction the caller opened through
//! [`super::PoolCatalog::write_immediate`]. The base generation is checked
//! against the row inside that same `BEGIN IMMEDIATE` window, so two writers
//! racing one file cannot both believe they extended generation N: the first
//! commits N+1, and the second's check sees the moved row and answers
//! [`FilesError::VersionConflict`]. Nothing is written before the check, and an
//! `Err` from anything later rolls the whole unit back.
//!
//! ## Repeating the same commit is not a second generation
//!
//! A caller that lost the answer to its own commit may hand the exact same
//! [`GenerationCommit`] over again: same base, same manifest digest, same refs.
//! When the row already holds `base + 1` with that manifest digest and the same
//! refs, the call answers `Ok` with `replayed = true` and writes nothing — no
//! generation, no refs, no seq bump. A different manifest digest, a different
//! ref set or a generation that moved past `base + 1` is a real conflict.
//!
//! ## The revision is the generation plus the manifest digest
//!
//! [`file_revision`] is the one spelling of `"c<generation>-<sha16>"`. A delete
//! ([`tombstone_file`]) bumps the generation and keeps `manifest_sha256` so the
//! tombstone still names a revision; a delete of a file that never had a
//! manifest answers no revision at all.
//!
//! ## Reachability is the GC's mark set
//!
//! [`reachable_chunks`] answers the four sources design §5.8 marks: the current
//! generation of every live file, active snapshot refs, non-terminal chunk
//! transactions and open uploads. Old generations of a live file are not
//! reachable on their own — a snapshot is what pins them.
//!
//! The statements are split by role: `read` (lookups and reachability), `write`
//! (commit and tombstone) and `list` (the keyset page over live files).

mod list;
mod read;
mod write;

pub use list::{FileListPage, FileListQuery, LIST_PAGE_MAX_KEYS, list_live_files};
pub use read::{file_get, generation_get, reachable_chunks, refs_of_generation};
pub use write::{commit_generation, tombstone_file};

use super::model::{Checksum, ChunkEncoding, ChunkId, FileRef};
use crate::federation::model::shown;
use crate::federation::{FederationError, Result as CatalogResult};

/// Everything a file statement can refuse on top of the catalog's own errors.
#[derive(Debug, thiserror::Error)]
pub enum FilesError {
    /// The catalog itself refused: sqlite trouble, a bad key, a broken row.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// The tombstone named a file this catalog does not hold.
    #[error("file {file_key} does not exist")]
    FileNotFound {
        /// The logical key, escaped for a log line.
        file_key: String,
    },
    /// The file is in a state the statement cannot act on (for example an
    /// already deleted tombstone).
    #[error("the condition does not hold for {file_key}: {reason}")]
    ConditionNotMet {
        /// The logical key, escaped for a log line.
        file_key: String,
        /// Why the condition failed, in one clause.
        reason: &'static str,
    },
    /// The row is at a different generation than the commit expected.
    #[error("file {file_key} is at generation {found}, but the commit expected {expected}")]
    VersionConflict {
        /// The logical key, escaped for a log line.
        file_key: String,
        /// Generation the commit expected as its base.
        expected: u64,
        /// Generation the row actually carries.
        found: u64,
    },
    /// The row's `file_ref` is not the one the commit names: two spellings of one
    /// key would point one control-plane prefix at two files.
    #[error("file {file_key} is stored under file_ref {stored}, not {given}")]
    FileRefMismatch {
        /// The logical key, escaped for a log line.
        file_key: String,
        /// Reference already stored on the row.
        stored: String,
        /// Reference the commit carried.
        given: String,
    },
    /// The `file_ref` a commit carried is not `blake3(file_key)`: the
    /// control-plane name a file is stored under is derived, never chosen.
    #[error("file {file_key} file_ref {given} is not blake3 of the key (expected {expected})")]
    FileRefNotDerived {
        /// The logical key, escaped for a log line.
        file_key: String,
        /// Reference the commit carried.
        given: String,
        /// The one reference `blake3(file_key)` derives.
        expected: String,
    },
    /// A ref names a chunk that has no `chunks` row: the manifest cannot become
    /// the head of a generation whose bytes nobody can locate.
    #[error("chunk {0} referenced by the manifest is not in the catalog")]
    ChunkNotFound(ChunkId),
    /// The refs are malformed (index gap/duplicate, zero size, bad digest) or
    /// disagree with the `chunks` row they name.
    #[error("invalid chunk reference for {file_key}: {reason}")]
    InvalidRef {
        /// The logical key, escaped for a log line.
        file_key: String,
        /// What was wrong, in one clause.
        reason: String,
    },
    /// A file-row argument the schema cannot hold (zero chunk size, exhausted
    /// generation counter).
    #[error("invalid file row for {file_key}: {reason}")]
    InvalidFile {
        /// The logical key, escaped for a log line.
        file_key: String,
        /// What was wrong, in one clause.
        reason: &'static str,
    },
    /// A `u64` argument that does not fit sqlite's signed 64-bit integer.
    #[error("{field} {value} does not fit the catalog's integer")]
    OutOfRange {
        /// Which argument it was.
        field: &'static str,
        /// The value that did not fit.
        value: u64,
    },
}

// sqlite answers a statement directly in these paths, and wrapping it by hand is
// cheaper than a second `#[from]` variant that would say the same thing
impl From<rusqlite::Error> for FilesError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::from(error))
    }
}

impl FilesError {
    /// Does this failure mean "come back later" (a lock, not a verdict)?
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Catalog(error) => error.is_transient(),
            _ => false,
        }
    }
}

/// One ref to record for a new generation.
///
/// The file key and the generation are filled in from the commit itself, so a
/// caller cannot land a ref under another file's generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewChunkRef {
    /// Position of the chunk in the file (0-based, contiguous).
    pub chunk_index: u64,
    /// The chunk the manifest points at.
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

/// One generation commit, ready to be recorded: the file's new content identity,
/// its refs, and what the caller expects to replace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationCommit {
    /// Logical key the fs layer uses.
    pub file_key: String,
    /// `blake3(file_key)`; has to match the row when one exists.
    pub file_ref: FileRef,
    /// Generation the commit replaces; `0` for a file that has none yet.
    pub base_generation: u64,
    /// Control-plane key of the immutable manifest object.
    pub manifest_key: String,
    /// SHA-256 of the manifest (64 lowercase hex).
    pub manifest_sha256: String,
    /// Logical size of this generation.
    pub size: u64,
    /// Chunk size this generation was written with (`> 0`).
    pub chunk_size: u64,
    /// Control-plane head etag returned by the head publish, when there was one.
    pub head_etag: Option<String>,
    /// The manifest's chunk references, one per chunk in file order.
    pub refs: Vec<NewChunkRef>,
    /// When the commit happened, ms since the unix epoch (the caller's clock).
    pub now_ms: u64,
}

/// What [`commit_generation`] left behind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitOutcome {
    /// The logical key that was committed.
    pub file_key: String,
    /// Generation the file now carries.
    pub generation: u64,
    /// Generation the commit replaced (`0` for the first one).
    pub previous_generation: u64,
    /// The revision the head spells: `"c<generation>-<sha16>"`.
    pub revision: String,
    /// Was there no generation before this commit (a fresh file, or a row that
    /// only held generation 0)?
    pub created: bool,
    /// Did this commit bring a tombstoned file back to live?
    pub resurrected: bool,
    /// Was this the exact same commit as the one already stored? `true` means
    /// nothing was written and `seq` is the stored watermark.
    pub replayed: bool,
    /// `pool_state.seq` after the commit.
    pub seq: u64,
    /// How many ref rows the generation holds.
    pub refs: usize,
}

/// A tombstone: the file leaves the namespace, its generation moves and the
/// stored generations/refs stay for GC and snapshots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileTombstone {
    /// Logical key being deleted.
    pub file_key: String,
    /// Generation the delete expects to tombstone.
    pub base_generation: u64,
    /// Control-plane head etag returned by the delete head publish.
    pub head_etag: Option<String>,
    /// When the delete happened, ms since the unix epoch (the caller's clock).
    pub now_ms: u64,
}

/// What [`tombstone_file`] left behind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TombstoneOutcome {
    /// The logical key that was tombstoned.
    pub file_key: String,
    /// Generation the tombstone carries (the live generation plus one).
    pub generation: u64,
    /// Generation the tombstone replaced.
    pub previous_generation: u64,
    /// Revision for the delete head when the file had a manifest digest; a file
    /// tombstoned before its first manifest has no revision to name.
    pub revision: Option<String>,
    /// Was this the same tombstone as the one already stored? Nothing written.
    pub replayed: bool,
    /// `pool_state.seq` after the tombstone.
    pub seq: u64,
}

/// The revision a committed generation spells: `"c<generation>-<sha16>"`.
///
/// `manifest_sha256` has to be 64 lowercase hex; the first 16 characters become
/// the revision suffix.
///
/// # Errors
///
/// [`FederationError::InvalidKey`] for a malformed digest or generation 0.
pub fn file_revision(generation: u64, manifest_sha256: &str) -> CatalogResult<String> {
    super::model::validate_hex64("manifest_sha256", manifest_sha256)?;
    if generation == 0 {
        return Err(FederationError::InvalidKey {
            field: "generation",
            value: "0".to_owned(),
            reason: "a revision names a committed generation (at least 1)",
        });
    }
    let sha16 = manifest_sha256
        .get(..16)
        .ok_or_else(|| FederationError::InvalidKey {
            field: "manifest_sha256",
            value: shown(manifest_sha256),
            reason: "it must be 64 lowercase hex characters",
        })?;
    Ok(format!("c{generation}-{sha16}"))
}
