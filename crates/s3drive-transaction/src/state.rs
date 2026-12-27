//! The chunk-transaction FSM, the planned-chunk states, and the condition and
//! base-generation checks a writer runs before committing a generation.
//!
//! One transaction walks one path:
//!
//! ```text
//! prepare -> generate -> upload -> verify -> commit -> complete
//!    |          |          |         |         |          |
//!    +----------+----------+---------+---------+----------> aborted
//! ```
//!
//! `complete` and `aborted` are terminal. Re-applying a state to itself is a
//! legal no-op (a retried writer or a second recovery pass should not have to
//! guess whether it already moved), every other edge is
//! [`TxnError::IllegalTransition`].
//!
//! The file's wire condition is mapped to the revision spelling here too:
//! pools force unconditional writes off, `CreateNew` needs no live file, and
//! `MatchEtag`/`MatchRevision` compare the current revision
//! (`c<generation>-<sha16>`) against the caller's etag. A mismatch is always
//! the storage layer's `PreconditionFailed`, never a silent retry.

use s3drive_core::WriteCondition;
use s3drive_manifest::{
    ALLOWED_CHUNK_SIZES, ChunkEncoding, ChunkId, DIGEST_ALG_SHA256, Digest32, FileRef,
    MAX_CHUNK_SIZE, ManifestChunk,
};
use s3drive_storage::StorageError;

use crate::errors::TxnError;
use crate::records::{TxnKind, TxnRecord, TxnState};

impl TxnState {
    /// The wire spelling, matching `chunk_transactions.state`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Prepare => "prepare",
            Self::Generate => "generate",
            Self::Upload => "upload",
            Self::Verify => "verify",
            Self::Commit => "commit",
            Self::Complete => "complete",
            Self::Aborted => "aborted",
        }
    }

    /// The normal next state on the happy path, `None` for a terminal state.
    #[must_use]
    pub const fn successor(self) -> Option<Self> {
        match self {
            Self::Prepare => Some(Self::Generate),
            Self::Generate => Some(Self::Upload),
            Self::Upload => Some(Self::Verify),
            Self::Verify => Some(Self::Commit),
            Self::Commit => Some(Self::Complete),
            Self::Complete | Self::Aborted => None,
        }
    }

    /// Is `next` a legal move from here?
    ///
    /// Legal: the next happy-path step, any non-terminal -> `Aborted`, and a
    /// state onto itself (idempotent re-apply). Nothing leaves `Complete` or
    /// `Aborted`, and nothing jumps over a step.
    #[must_use]
    pub const fn can_transition(self, next: Self) -> bool {
        match (self, next) {
            (Self::Complete, _) | (Self::Aborted, _) => {
                matches!(
                    (self, next),
                    (Self::Complete, Self::Complete) | (Self::Aborted, Self::Aborted)
                )
            }
            (_, Self::Aborted) => true,
            (Self::Prepare, Self::Prepare)
            | (Self::Generate, Self::Generate)
            | (Self::Upload, Self::Upload)
            | (Self::Verify, Self::Verify)
            | (Self::Commit, Self::Commit) => true,
            (Self::Prepare, Self::Generate)
            | (Self::Generate, Self::Upload)
            | (Self::Upload, Self::Verify)
            | (Self::Verify, Self::Commit)
            | (Self::Commit, Self::Complete) => true,
            _ => false,
        }
    }

    /// Move to `next`, refusing every edge [`Self::can_transition`] refuses.
    ///
    /// Returns the state reached (`next`).
    ///
    /// # Errors
    ///
    /// [`TxnError::IllegalTransition`] naming both ends.
    pub fn advance(self, next: Self) -> Result<Self, TxnError> {
        if self.can_transition(next) {
            Ok(next)
        } else {
            Err(TxnError::IllegalTransition {
                from: self,
                to: next,
            })
        }
    }
}

impl TxnKind {
    /// The wire spelling, matching `chunk_transactions.kind`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Put => "put",
            Self::Multipart => "multipart",
            Self::Delete => "delete",
            Self::Copy => "copy",
        }
    }
}

impl TxnRecord {
    /// Advance the record's FSM state and stamp `updated_at_ms`.
    ///
    /// A no-op advance (same state) leaves the timestamp alone so a retried
    /// writer produces the byte-identical record and the lost-answer check of
    /// [`crate::ChunkControlPlane::write_txn`] still resolves it as ours.
    ///
    /// # Errors
    ///
    /// [`TxnError::IllegalTransition`] for an edge the FSM refuses.
    pub fn advance_state(&mut self, next: TxnState, now_ms: i64) -> Result<(), TxnError> {
        let reached = self.state.advance(next)?;
        if reached != self.state {
            self.state = reached;
            self.updated_at_ms = now_ms;
        }
        Ok(())
    }
}

/// Where one planned chunk of a transaction stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TxnChunkState {
    /// Row inserted, bytes not uploaded yet.
    Planned,
    /// Every piece of the chunk is written on a member.
    Uploaded,
    /// Every piece was head-checked and the chunk is ready.
    Verified,
    /// The chunk reuses the base generation's chunk (CoW, no upload).
    Reused,
}

impl TxnChunkState {
    /// The wire spelling, matching `chunk_txn_chunks.state`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Planned => "planned",
            Self::Uploaded => "uploaded",
            Self::Verified => "verified",
            Self::Reused => "reused",
        }
    }

    /// Is there nothing left to do for this chunk?
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Verified | Self::Reused)
    }

    /// Is `next` a legal move from here? `planned -> uploaded -> verified`,
    /// `planned -> reused`, and a state onto itself.
    #[must_use]
    pub const fn can_transition(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Planned, Self::Planned)
                | (Self::Uploaded, Self::Uploaded)
                | (Self::Verified, Self::Verified)
                | (Self::Reused, Self::Reused)
                | (Self::Planned, Self::Uploaded)
                | (Self::Planned, Self::Reused)
                | (Self::Uploaded, Self::Verified)
        )
    }

    /// Move to `next`, refusing every edge [`Self::can_transition`] refuses.
    ///
    /// # Errors
    ///
    /// [`TxnError::IllegalChunkTransition`] naming the chunk and both ends.
    pub fn advance(self, next: Self, chunk_index: u64) -> Result<Self, TxnError> {
        if self.can_transition(next) {
            Ok(next)
        } else {
            Err(TxnError::IllegalChunkTransition {
                chunk_index,
                from: self,
                to: next,
            })
        }
    }
}

/// One chunk planned for a transaction, with its state in the plan.
///
/// Mirrors a `chunk_txn_chunks` row in the manifest's vocabulary (closed
/// [`ChunkId`], SHA-256 digests) so the writer does not need the catalog's
/// duplicate id types until it writes the row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnChunk {
    /// Position of the chunk in the new generation (0-based, contiguous).
    pub chunk_index: u64,
    /// The chunk id (new or reused).
    pub chunk_id: ChunkId,
    /// Logical size of the chunk.
    pub size: u64,
    /// SHA-256 of the chunk's stored bytes.
    pub checksum: Digest32,
    /// Raw or EC 4+2.
    pub encoding: ChunkEncoding,
    /// Raw copies: 1 (single), 2 (mirror); EC is always 1.
    pub copies: u8,
    /// Where the chunk stands in the transaction.
    pub state: TxnChunkState,
}

impl TxnChunk {
    /// A chunk planned for upload, copied from its manifest entry.
    #[must_use]
    pub fn planned(chunk: &ManifestChunk, copies: u8) -> Self {
        Self::from_manifest_chunk(chunk, copies, TxnChunkState::Planned)
    }

    /// A chunk that reuses the base generation's chunk: no upload, no new row.
    #[must_use]
    pub fn reused(chunk: &ManifestChunk, copies: u8) -> Self {
        Self::from_manifest_chunk(chunk, copies, TxnChunkState::Reused)
    }

    fn from_manifest_chunk(chunk: &ManifestChunk, copies: u8, state: TxnChunkState) -> Self {
        Self {
            chunk_index: chunk.index,
            chunk_id: chunk.id.clone(),
            size: u64::from(chunk.size),
            checksum: chunk.checksum,
            encoding: chunk.encoding,
            copies,
            state,
        }
    }

    /// Check the planned chunk against the catalog constraints.
    ///
    /// # Errors
    ///
    /// [`TxnError::InvalidChunk`] for a zero or over-limit size, a non-SHA-256
    /// digest, or copies outside `1..=2` (EC chunks take one copy).
    pub fn validate(&self) -> Result<(), TxnError> {
        if self.size == 0 || self.size > MAX_CHUNK_SIZE {
            return Err(TxnError::InvalidChunk {
                chunk_index: self.chunk_index,
                reason: format!("size {} is outside 1..={MAX_CHUNK_SIZE}", self.size),
            });
        }
        if self.checksum.alg != DIGEST_ALG_SHA256 {
            return Err(TxnError::InvalidChunk {
                chunk_index: self.chunk_index,
                reason: format!(
                    "checksum algorithm tag {} is not SHA-256 ({DIGEST_ALG_SHA256})",
                    self.checksum.alg
                ),
            });
        }
        if !(1..=2).contains(&self.copies) {
            return Err(TxnError::InvalidChunk {
                chunk_index: self.chunk_index,
                reason: format!("copies {} is not 1 or 2", self.copies),
            });
        }
        if self.encoding == ChunkEncoding::Ec42 && self.copies != 1 {
            return Err(TxnError::InvalidChunk {
                chunk_index: self.chunk_index,
                reason: "an EC 4+2 chunk takes one copy; its six shards are pieces, not copies"
                    .to_owned(),
            });
        }
        Ok(())
    }

    /// Move this chunk's state, refusing illegal edges.
    ///
    /// # Errors
    ///
    /// [`TxnError::IllegalChunkTransition`] when the edge is not in the table.
    pub fn advance_state(&mut self, next: TxnChunkState) -> Result<(), TxnError> {
        let reached = self.state.advance(next, self.chunk_index)?;
        self.state = reached;
        Ok(())
    }
}

/// Everything needed to open a `chunk_transactions` row at PREPARE.
///
/// Build it with [`TxnStart::new`] (id = UUID v7, `new_generation =
/// base_generation + 1`, `file_ref = blake3(file_key)`) and hand it to
/// [`crate::commit::begin_txn`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnStart {
    /// Transaction id (UUID v7); also names the control-plane record key.
    pub id: String,
    /// What kind of commit this is.
    pub kind: TxnKind,
    /// Logical file key the fs layer uses.
    pub file_key: String,
    /// `blake3(file_key)`; also the control-plane manifest/head prefix.
    pub file_ref: FileRef,
    /// Multipart upload this transaction owns; `Some` only for
    /// [`TxnKind::Multipart`].
    pub upload_id: Option<String>,
    /// Generation the commit expects to replace (0 for a fresh file).
    pub base_generation: u64,
    /// Generation this commit creates; always `base_generation + 1`.
    pub new_generation: u64,
    /// Chunk size profile the generation is written with.
    pub chunk_size: u64,
    /// Logical file size being committed.
    pub size: u64,
    /// When the transaction opened, ms since the Unix epoch.
    pub created_at_ms: u64,
}

impl TxnStart {
    /// A fresh transaction for `file_key` at `base_generation`: UUID v7 id,
    /// `new_generation = base + 1`, `file_ref = blake3(file_key)`.
    #[must_use]
    pub fn new(
        kind: TxnKind,
        file_key: impl Into<String>,
        base_generation: u64,
        chunk_size: u64,
        size: u64,
        now_ms: u64,
    ) -> Self {
        let file_key = file_key.into();
        let file_ref = FileRef::of_key(&file_key);
        Self {
            id: new_txn_id(),
            kind,
            file_key,
            file_ref,
            upload_id: None,
            base_generation,
            new_generation: base_generation.saturating_add(1),
            chunk_size,
            size,
            created_at_ms: now_ms,
        }
    }

    /// Replace the generated id (a caller that has an id of its own or a test
    /// that pins one).
    #[must_use]
    pub fn with_id(mut self, id: impl Into<String>) -> Self {
        self.id = id.into();
        self
    }

    /// Attach the multipart upload this transaction owns.
    #[must_use]
    pub fn multipart(mut self, upload_id: impl Into<String>) -> Self {
        self.upload_id = Some(upload_id.into());
        self
    }

    /// Check that the start row can be written.
    ///
    /// # Errors
    ///
    /// [`TxnError::InvalidRequest`] for a bad id, key/file-ref pair,
    /// generation pair, chunk-size profile, or an upload id on the wrong kind;
    /// the catalog's key refusals (wrapped) for a key it cannot hold.
    pub fn validate(&self) -> Result<(), TxnError> {
        crate::validate::validate_id("transaction id", &self.id)?;
        s3drive_catalog::pool::validate_file_key(&self.file_key)?;
        if self.file_ref != FileRef::of_key(&self.file_key) {
            return Err(TxnError::InvalidRequest {
                reason: "file_ref is not blake3(file_key)".to_owned(),
            });
        }
        if self.base_generation.checked_add(1) != Some(self.new_generation) {
            return Err(TxnError::InvalidRequest {
                reason: format!(
                    "new_generation {} is not base_generation {} + 1",
                    self.new_generation, self.base_generation
                ),
            });
        }
        if !ALLOWED_CHUNK_SIZES.contains(&self.chunk_size) {
            return Err(TxnError::InvalidRequest {
                reason: format!(
                    "chunk_size {} is not one of the allowed profiles {ALLOWED_CHUNK_SIZES:?}",
                    self.chunk_size
                ),
            });
        }
        match (self.kind, &self.upload_id) {
            (TxnKind::Multipart, None) => Err(TxnError::InvalidRequest {
                reason: "a multipart transaction needs its upload_id".to_owned(),
            }),
            (kind, Some(_)) if kind != TxnKind::Multipart => Err(TxnError::InvalidRequest {
                reason: format!("a {kind:?} transaction does not own an upload_id"),
            }),
            (TxnKind::Multipart, Some(upload_id)) => {
                s3drive_catalog::pool::validate_key("upload id", upload_id)?;
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

/// A fresh transaction id: UUID v7 (time-ordered, safe as an object key).
#[must_use]
pub fn new_txn_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

/// The current committed version of one file, as the condition check sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CurrentRevision<'a> {
    /// Committed generation (`0` when the file never had one).
    pub generation: u64,
    /// The revision spelling `c<generation>-<sha16>` the fs layer knows.
    pub revision: &'a str,
    /// Whether a live generation exists (false for a tombstone or no row).
    pub live: bool,
}

/// Map the caller's write condition onto the current revision.
///
/// Pools force unconditional commits off, so [`WriteCondition::Unconditional`]
/// is refused even when the file is absent. `CreateNew` needs no live file (a
/// tombstone does not count as live), `MatchEtag` and `MatchRevision` need a
/// live file whose revision equals the caller's etag.
///
/// # Errors
///
/// [`StorageError::PreconditionFailed`] for every condition that does not hold;
/// never a silent overwrite.
pub fn check_condition(
    condition: &WriteCondition,
    current: Option<&CurrentRevision<'_>>,
) -> Result<(), StorageError> {
    let holds = match condition {
        WriteCondition::Unconditional => false,
        WriteCondition::CreateNew => current.is_none_or(|cur| !cur.live),
        WriteCondition::MatchEtag(etag) => {
            current.is_some_and(|cur| cur.live && cur.revision == etag.as_str())
        }
        WriteCondition::MatchRevision(revision) => match (&revision.etag, current) {
            (Some(etag), Some(cur)) => cur.live && cur.revision == etag.as_str(),
            _ => false,
        },
    };
    if holds {
        Ok(())
    } else {
        Err(StorageError::PreconditionFailed)
    }
}

/// Check that the catalog row is still at the generation the transaction
/// expected.
///
/// # Errors
///
/// [`TxnError::Conflict`] naming the file, the expected base and the generation
/// the row actually holds.
pub fn check_base_generation(file_key: &str, expected: u64, current: u64) -> Result<(), TxnError> {
    if expected == current {
        Ok(())
    } else {
        Err(TxnError::Conflict {
            file_key: file_key.to_owned(),
            base: expected,
            current,
        })
    }
}
