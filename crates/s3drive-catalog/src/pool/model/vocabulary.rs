//! The spellings the chunk catalog owns: the 64-hex rule, the chunk key/enum
//! spellings and the validation every schema v3 `CHECK` column is written in.
//!
//! The vocabulary itself — [`ChunkEncoding`], [`Protection`], [`ChunkId`] and
//! [`FileRef`] — is defined once in `s3drive-manifest` and re-exported here, so
//! chunk code has a single import path and one spelling across catalog rows and
//! manifests. Key, member-id and checksum validation lives in `primitives` and
//! is re-exported here too.

use serde::{Deserialize, Serialize};

use super::super::error::{CatalogError, Result};

/// Refuse a key that is not one path-like spelling: non-empty, at most 1024
/// bytes, no control characters, no backslash, and no empty, `.` or `..`
/// segment (so no `..`, `\`, `//`, leading or trailing slash).
///
/// # Errors
///
/// [`CatalogError::InvalidKey`] naming the field and the escaped value.
pub fn validate_key(field: &'static str, value: &str) -> Result<()> {
    let refuse = |reason: &'static str| {
        Err(CatalogError::InvalidKey {
            field,
            value: shown(value),
            reason,
        })
    };
    if value.is_empty() {
        return refuse("it is empty");
    }
    if value.len() > MAX_KEY_BYTES {
        return refuse("it is longer than 1024 bytes");
    }
    if value.chars().any(char::is_control) {
        return refuse("it carries a control character");
    }
    if value.contains('\\') {
        return refuse("it carries a backslash");
    }
    for segment in value.split('/') {
        if segment.is_empty() {
            return refuse("it has an empty segment");
        }
        if segment == "." || segment == ".." {
            return refuse("it has a dot segment");
        }
    }
    Ok(())
}

/// The largest chunk the schema stores (64 MiB).
pub const MAX_CHUNK_BYTES: u64 = 67_108_864;

/// The one block size chunk digests are kept at (1 MiB).
pub const CHUNK_BLOCK_SIZE: u32 = 1_048_576;

/// Highest `piece_index` a chunk piece may carry (EC 4+2 has six shards, 0..=5).
pub const MAX_PIECE_INDEX: u8 = 5;

/// Highest part number a multipart upload may use.
pub const MAX_UPLOAD_PARTS: u32 = 10_000;

mod ids;
mod primitives;
mod provenance;

pub use ids::*;
pub use primitives::*;
pub use provenance::*;

pub use s3drive_manifest::{ChunkEncoding, Protection};

/// What one piece of a chunk is: the first raw copy, a mirror replica, or an EC
/// shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PieceRole {
    /// The first raw piece of a single or mirrored chunk.
    Primary,
    /// The second raw piece of a mirror-2 chunk, on another failure domain.
    Replica,
    /// One shard of an ec-4-2 chunk; `piece_index` is the shard number 0..=5.
    Shard,
}

impl PieceRole {
    /// The spelling stored in `chunk_pieces.role`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Replica => "replica",
            Self::Shard => "shard",
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "primary" => Some(Self::Primary),
            "replica" => Some(Self::Replica),
            "shard" => Some(Self::Shard),
            _ => None,
        }
    }
}

/// What the catalog believes about one stored piece.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PieceState {
    /// Verified against the member: the bytes are there.
    Present,
    /// Written and recorded, not verified yet.
    Unverified,
    /// The member said the bytes are gone.
    Missing,
    /// Verified earlier, and the member has moved on since.
    Stale,
}

impl PieceState {
    /// The spelling stored in `chunk_pieces.state`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Present => "present",
            Self::Unverified => "unverified",
            Self::Missing => "missing",
            Self::Stale => "stale",
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "present" => Some(Self::Present),
            "unverified" => Some(Self::Unverified),
            "missing" => Some(Self::Missing),
            "stale" => Some(Self::Stale),
            _ => None,
        }
    }
}

/// Whether a `chunk_files` row is live or a tombstone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileState {
    /// The file exists and its current generation is readable.
    Live,
    /// The file was deleted; the row stays for the tombstone and GC trail.
    Deleted,
}

impl FileState {
    /// The spelling stored in `chunk_files.state`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Deleted => "deleted",
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "live" => Some(Self::Live),
            "deleted" => Some(Self::Deleted),
            _ => None,
        }
    }
}

/// What a `piece_journal` intent does: one piece written, moved, deleted or
/// repaired on a member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PieceOp {
    /// Put a new piece on a member (`dst_*` set before the call).
    WritePiece,
    /// Copy a piece to another member and swap the row.
    MovePiece,
    /// Delete a piece from a member under its recorded etag.
    DeletePiece,
    /// Rebuild a missing mirror copy or EC shard on a member.
    RepairPiece,
}

impl PieceOp {
    /// The spelling stored in `piece_journal.op`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WritePiece => "write_piece",
            Self::MovePiece => "move_piece",
            Self::DeletePiece => "delete_piece",
            Self::RepairPiece => "repair_piece",
        }
    }

    /// Does this op have to name a destination physical key before any bytes are
    /// sent? `delete_piece` does not (there is nothing to place).
    #[must_use]
    pub const fn needs_dst_physical(self) -> bool {
        matches!(self, Self::WritePiece | Self::MovePiece | Self::RepairPiece)
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "write_piece" => Some(Self::WritePiece),
            "move_piece" => Some(Self::MovePiece),
            "delete_piece" => Some(Self::DeletePiece),
            "repair_piece" => Some(Self::RepairPiece),
            _ => None,
        }
    }
}

/// Where a piece-intent row is in its life.
///
/// `committed` and `abandoned` are terminal; recovery reads everything else.
/// `failed` is **deliberately not terminal**: an error from the member is not a
/// verdict about the bytes (the write may have landed and lost its answer), so
/// recovery may promote `failed -> applied -> committed` when the bytes prove to
/// be ours, or `failed -> abandoned` to give up and release the reservation.
/// `open_piece_intents` scans the same non-terminal set, so a failed row is
/// picked up like any other open intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PieceIntentState {
    /// Written, bytes not sent yet (or in flight).
    Pending,
    /// The member accepted the bytes; the catalog rows are not updated yet.
    Applied,
    /// The catalog rows for this piece are in place.
    Committed,
    /// The attempt failed but the piece may be retried.
    Failed,
    /// Given up on: the destination piece, if any, is to be discarded.
    Abandoned,
}

impl PieceIntentState {
    /// The spelling stored in `piece_journal.state`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Applied => "applied",
            Self::Committed => "committed",
            Self::Failed => "failed",
            Self::Abandoned => "abandoned",
        }
    }

    /// Is this intent finished, one way or the other?
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Committed | Self::Abandoned)
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "pending" => Some(Self::Pending),
            "applied" => Some(Self::Applied),
            "committed" => Some(Self::Committed),
            "failed" => Some(Self::Failed),
            "abandoned" => Some(Self::Abandoned),
            _ => None,
        }
    }
}

/// What a chunk transaction is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TxnKind {
    /// A whole-file put.
    Put,
    /// A streaming multipart upload.
    Multipart,
    /// A delete tombstone.
    Delete,
    /// A reference clone of another file's current generation.
    Copy,
}

impl TxnKind {
    /// The spelling stored in `chunk_transactions.kind`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Put => "put",
            Self::Multipart => "multipart",
            Self::Delete => "delete",
            Self::Copy => "copy",
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "put" => Some(Self::Put),
            "multipart" => Some(Self::Multipart),
            "delete" => Some(Self::Delete),
            "copy" => Some(Self::Copy),
            _ => None,
        }
    }
}

/// The chunk-transaction FSM state: `prepare -> generate -> upload -> verify ->
/// commit -> complete`, with any non-terminal state allowed to abort.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TxnState {
    /// PREPARE: row written, condition checked.
    Prepare,
    /// GENERATE: chunking, hashing, planning pieces.
    Generate,
    /// UPLOAD: pieces going to members.
    Upload,
    /// VERIFY: heads checked, chunks marked ready.
    Verify,
    /// COMMIT: manifest put, head published.
    Commit,
    /// COMPLETE: local rows committed, control record settled.
    Complete,
    /// ABORTED: rolled back or lost a conflict.
    Aborted,
}

impl TxnState {
    /// The spelling stored in `chunk_transactions.state`.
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

    /// Is this transaction finished, one way or the other?
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Complete | Self::Aborted)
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
            (Self::Complete, Self::Complete) | (Self::Aborted, Self::Aborted) => true,
            (Self::Complete | Self::Aborted, _) => false,
            (_, Self::Aborted) => true,
            (Self::Prepare, Self::Prepare)
            | (Self::Generate, Self::Generate)
            | (Self::Upload, Self::Upload)
            | (Self::Verify, Self::Verify)
            | (Self::Commit, Self::Commit)
            | (Self::Prepare, Self::Generate)
            | (Self::Generate, Self::Upload)
            | (Self::Upload, Self::Verify)
            | (Self::Verify, Self::Commit)
            | (Self::Commit, Self::Complete) => true,
            _ => false,
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "prepare" => Some(Self::Prepare),
            "generate" => Some(Self::Generate),
            "upload" => Some(Self::Upload),
            "verify" => Some(Self::Verify),
            "commit" => Some(Self::Commit),
            "complete" => Some(Self::Complete),
            "aborted" => Some(Self::Aborted),
            _ => None,
        }
    }
}

/// Where one planned chunk of a transaction stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TxnChunkState {
    /// Planned (row inserted, bytes not uploaded yet).
    Planned,
    /// All pieces of the chunk are written.
    Uploaded,
    /// Every piece was head-checked and the chunk marked ready.
    Verified,
    /// This chunk reuses the base generation's chunk (CoW, no upload).
    Reused,
}

impl TxnChunkState {
    /// The spelling stored in `chunk_txn_chunks.state`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Planned => "planned",
            Self::Uploaded => "uploaded",
            Self::Verified => "verified",
            Self::Reused => "reused",
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "planned" => Some(Self::Planned),
            "uploaded" => Some(Self::Uploaded),
            "verified" => Some(Self::Verified),
            "reused" => Some(Self::Reused),
            _ => None,
        }
    }
}

/// Where a multipart upload stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UploadState {
    /// Accepting parts.
    Open,
    /// Committed as a generation.
    Completed,
    /// Aborted; parts and spool are gone.
    Aborted,
}

impl UploadState {
    /// The spelling stored in `chunk_uploads.state`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Completed => "completed",
            Self::Aborted => "aborted",
        }
    }

    /// Is this upload finished, one way or the other?
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Aborted)
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "open" => Some(Self::Open),
            "completed" => Some(Self::Completed),
            "aborted" => Some(Self::Aborted),
            _ => None,
        }
    }
}

/// Where a snapshot stands while its refs are being removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SnapshotState {
    /// Pins its generations from GC.
    Active,
    /// Being removed; its refs are dropping.
    Deleting,
}

impl SnapshotState {
    /// The spelling stored in `chunk_snapshots.state`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Deleting => "deleting",
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "active" => Some(Self::Active),
            "deleting" => Some(Self::Deleting),
            _ => None,
        }
    }
}
