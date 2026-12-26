//! The spellings the chunk catalog owns: closed ids, the 64-hex rule and the
//! enums every schema v3 `CHECK` column is written in.
//!
//! Key, member-id and checksum validation stays the crate's one spelling
//! (`federation::model`) and is re-exported here, so chunk code has a single
//! import path while the cutover moves the definition under `pool`.
//!
//! `ChunkId` and `FileRef` are closed on purpose: a chunk id is 64 lowercase hex
//! characters and nothing else. An id that arrives from a manifest, a bucket or
//! the CLI has to pass this parser before it becomes a database key or a derived
//! object key, and the refusal escapes the offending value instead of echoing a
//! control character into a log line.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::federation::model::shown;
use crate::federation::{FederationError, Result};

pub use crate::federation::model::{
    Checksum, MAX_KEY_BYTES, MAX_POOL_NAME_CHARS, validate_key, validate_member_id,
};

/// The largest chunk the schema stores (64 MiB).
pub const MAX_CHUNK_BYTES: u64 = 67_108_864;

/// The one block size chunk digests are kept at (1 MiB).
pub const CHUNK_BLOCK_SIZE: u32 = 1_048_576;

/// Highest `piece_index` a chunk piece may carry (EC 4+2 has six shards, 0..=5).
pub const MAX_PIECE_INDEX: u8 = 5;

/// Highest part number a multipart upload may use.
pub const MAX_UPLOAD_PARTS: u32 = 10_000;

/// Refuse a value that is not 64 lowercase hex characters.
///
/// This is the shape of every `ChunkId` (32 raw bytes), of `FileRef` (blake3 of
/// the file key) and of the manifest/digest anchors. Upper case is refused on
/// purpose: one digest has one spelling.
///
/// # Errors
///
/// [`FederationError::InvalidKey`] naming the field and the escaped value.
pub fn validate_hex64(field: &'static str, value: &str) -> Result<()> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(FederationError::InvalidKey {
            field,
            value: shown(value),
            reason: "it must be 64 lowercase hex characters",
        });
    }
    Ok(())
}

/// A chunk identity: 64 lowercase hex characters.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ChunkId(String);

impl ChunkId {
    /// Parse a chunk id, refusing anything that is not 64 lowercase hex.
    ///
    /// # Errors
    ///
    /// [`FederationError::InvalidKey`] naming `chunk id`.
    pub fn parse(value: &str) -> Result<Self> {
        validate_hex64("chunk id", value)?;
        Ok(Self(value.to_owned()))
    }

    /// The id as stored.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ChunkId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for ChunkId {
    type Err = FederationError;

    fn from_str(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}

/// A file reference: `blake3(file_key)` as 64 lowercase hex characters.
///
/// It is the path-safe name the control plane uses for a file's manifests and
/// head (`<chunks>/manifests/<file_ref>/<gen>.cbor`), derived from the logical
/// key rather than taken from user input.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FileRef(String);

impl FileRef {
    /// Parse a file reference, refusing anything that is not 64 lowercase hex.
    ///
    /// # Errors
    ///
    /// [`FederationError::InvalidKey`] naming `file ref`.
    pub fn parse(value: &str) -> Result<Self> {
        validate_hex64("file ref", value)?;
        Ok(Self(value.to_owned()))
    }

    /// The reference as stored.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for FileRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for FileRef {
    type Err = FederationError;

    fn from_str(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}

/// How a chunk's bytes are stored: one raw object per piece, or the six shards
/// of a systematic Reed-Solomon 4+2 encode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ChunkEncoding {
    /// Raw chunk bytes, one piece (`single`) or two (`mirror-2`).
    #[serde(rename = "raw")]
    Raw,
    /// Six EC shards over four data and two parity shards.
    #[serde(rename = "ec-4-2")]
    Ec42,
}

impl ChunkEncoding {
    /// The spelling stored in `chunks.encoding` and `chunk_refs.encoding`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Ec42 => "ec-4-2",
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "raw" => Some(Self::Raw),
            "ec-4-2" => Some(Self::Ec42),
            _ => None,
        }
    }
}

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

/// Where a piece-intent row is in its life. `committed` and `abandoned` are
/// terminal; recovery reads everything else.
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

/// Durability of a file's chunks: how many pieces each chunk is stored as and
/// where they may land.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Protection {
    /// One raw piece per chunk.
    #[serde(rename = "single")]
    Single,
    /// Two raw pieces (`primary` + `replica`) in distinct failure domains.
    #[serde(rename = "mirror-2")]
    Mirror2,
    /// Six systematic Reed-Solomon shards in six distinct failure domains.
    #[serde(rename = "ec-4-2")]
    Ec42,
}

impl Protection {
    /// The spelling stored in `chunk_uploads.protection`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Single => "single",
            Self::Mirror2 => "mirror-2",
            Self::Ec42 => "ec-4-2",
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "single" => Some(Self::Single),
            "mirror-2" => Some(Self::Mirror2),
            "ec-4-2" => Some(Self::Ec42),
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
