//! The piece-intent protocol: what a piece operation is allowed to claim
//! before the member call, and which conditions the call carries.
//!
//! The vocabulary is the catalog's (`PieceOp`, `IntentOutcome`,
//! `NewPieceIntent`) so there is exactly one spelling of "write_piece" and one
//! outcome table for both the writer and recovery. This module adds the
//! protocol-level checks the writer runs before it writes the row:
//!
//! | op | source | destination | write condition | delete condition |
//! |---|---|---|---|---|
//! | `write_piece` | none | member + key | `CreateNew` | none |
//! | `repair_piece` | optional | member + key | `CreateNew` | none |
//! | `move_piece` | member + key + etag | member + key | none | `If-Match(src etag)` |
//! | `delete_piece` | member + key + etag | none | none | `If-Match(src etag)` |
//!
//! A delete or a move without a recorded source etag is refused here: an
//! unconditional delete is how a mover or GC removes somebody else's rewritten
//! object (security C4/C5). Piece keys are checked to sit under the chunk data
//! prefix (`s3drive/chunks/`), never under the control prefix, so a bad intent
//! cannot send bytes outside the piece namespace.

use s3drive_catalog::pool::journal::NewPieceIntent;
use s3drive_core::{Etag, ReadCondition, WriteCondition};
use s3drive_manifest::{ChunkId, DIGEST_ALG_SHA256, Digest32, MAX_CHUNK_SIZE};

use crate::errors::TxnError;

pub use s3drive_catalog::pool::journal::IntentOutcome;
pub use s3drive_catalog::pool::model::{MAX_PIECE_INDEX, PieceIntentState, PieceOp};

/// One end of a piece operation on a member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceEndpoint {
    /// Member id (closed pool vocabulary).
    pub member: String,
    /// Pool-relative physical key on that member (`s3drive/chunks/...`).
    pub physical: String,
    /// Etag the source copy was recorded with; required for the ops that
    /// delete or move the source.
    pub etag: Option<String>,
}

impl PieceEndpoint {
    /// A source copy under its recorded etag.
    #[must_use]
    pub fn source(
        member: impl Into<String>,
        physical: impl Into<String>,
        etag: impl Into<String>,
    ) -> Self {
        Self {
            member: member.into(),
            physical: physical.into(),
            etag: Some(etag.into()),
        }
    }

    /// A destination: a member and a physical key, no etag (the member will
    /// hand one back).
    #[must_use]
    pub fn destination(member: impl Into<String>, physical: impl Into<String>) -> Self {
        Self {
            member: member.into(),
            physical: physical.into(),
            etag: None,
        }
    }
}

/// One piece intent as the protocol sees it: the chunk is addressed by its
/// manifest [`ChunkId`], the expected bytes by a SHA-256 [`Digest32`], and the
/// endpoints by member + physical key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceIntent {
    /// What the operation does.
    pub op: PieceOp,
    /// The chunk the piece belongs to.
    pub chunk_id: ChunkId,
    /// Piece index (0 for raw, 0..=5 for EC shards).
    pub piece_index: u8,
    /// Expected size of the piece bytes.
    pub bytes: u64,
    /// Expected SHA-256 of the piece bytes.
    pub checksum: Digest32,
    /// Source endpoint (move, delete; optional for repair).
    pub src: Option<PieceEndpoint>,
    /// Destination endpoint (write, move, repair).
    pub dst: Option<PieceEndpoint>,
}

impl PieceIntent {
    /// A `write_piece`: a new piece landing on `dst_member` at `dst_physical`.
    #[must_use]
    pub fn write(
        chunk_id: ChunkId,
        piece_index: u8,
        bytes: u64,
        checksum: Digest32,
        dst_member: impl Into<String>,
        dst_physical: impl Into<String>,
    ) -> Self {
        Self {
            op: PieceOp::WritePiece,
            chunk_id,
            piece_index,
            bytes,
            checksum,
            src: None,
            dst: Some(PieceEndpoint::destination(dst_member, dst_physical)),
        }
    }

    /// A `repair_piece`: rebuild a missing mirror replica or EC shard on a
    /// destination. A source endpoint may be attached for a mirror rebuild.
    #[must_use]
    pub fn repair(
        chunk_id: ChunkId,
        piece_index: u8,
        bytes: u64,
        checksum: Digest32,
        dst_member: impl Into<String>,
        dst_physical: impl Into<String>,
    ) -> Self {
        Self {
            op: PieceOp::RepairPiece,
            chunk_id,
            piece_index,
            bytes,
            checksum,
            src: None,
            dst: Some(PieceEndpoint::destination(dst_member, dst_physical)),
        }
    }

    /// A `move_piece`: copy from `src` to `dst` (another member), swap the
    /// catalog row, then delete the source under its etag.
    #[must_use]
    pub fn move_piece(
        chunk_id: ChunkId,
        piece_index: u8,
        bytes: u64,
        checksum: Digest32,
        src: PieceEndpoint,
        dst_member: impl Into<String>,
        dst_physical: impl Into<String>,
    ) -> Self {
        Self {
            op: PieceOp::MovePiece,
            chunk_id,
            piece_index,
            bytes,
            checksum,
            src: Some(src),
            dst: Some(PieceEndpoint::destination(dst_member, dst_physical)),
        }
    }

    /// A `delete_piece`: remove the source copy under its recorded etag.
    #[must_use]
    pub fn delete(
        chunk_id: ChunkId,
        piece_index: u8,
        bytes: u64,
        checksum: Digest32,
        src: PieceEndpoint,
    ) -> Self {
        Self {
            op: PieceOp::DeletePiece,
            chunk_id,
            piece_index,
            bytes,
            checksum,
            src: Some(src),
            dst: None,
        }
    }

    /// Attach (or replace) the source endpoint of a repair intent.
    #[must_use]
    pub fn with_source(mut self, src: PieceEndpoint) -> Self {
        self.src = Some(src);
        self
    }

    /// Check that the intent is one the protocol (and recovery) can act on.
    ///
    /// # Errors
    ///
    /// [`TxnError::InvalidIntent`] for a missing or forbidden endpoint, an
    /// etag-less source on a delete/move, a move onto the same member, a bad
    /// member id or piece key, a bad piece index, zero bytes or a non-SHA-256
    /// digest.
    pub fn validate(&self) -> Result<(), TxnError> {
        let bad = |reason: String| TxnError::InvalidIntent {
            op: self.op,
            reason,
        };
        if self.piece_index > MAX_PIECE_INDEX {
            return Err(bad(format!(
                "piece index {} is above {MAX_PIECE_INDEX}",
                self.piece_index
            )));
        }
        if self.bytes == 0 || self.bytes > MAX_CHUNK_SIZE {
            return Err(bad(format!(
                "bytes {} is outside 1..={MAX_CHUNK_SIZE}",
                self.bytes
            )));
        }
        if self.checksum.alg != DIGEST_ALG_SHA256 {
            return Err(bad(format!(
                "checksum algorithm tag {} is not SHA-256 ({DIGEST_ALG_SHA256})",
                self.checksum.alg
            )));
        }
        if let Some(src) = &self.src {
            check_endpoint(src, "source", &bad)?;
        }
        if let Some(dst) = &self.dst {
            check_endpoint(dst, "destination", &bad)?;
        }
        match self.op {
            PieceOp::WritePiece => {
                if self.dst.is_none() {
                    return Err(bad("a write_piece needs a destination".to_owned()));
                }
                if self.src.is_some() {
                    return Err(bad(
                        "a write_piece has no source: it creates a new piece".to_owned()
                    ));
                }
                if let Some(dst) = &self.dst
                    && dst.etag.is_some()
                {
                    return Err(bad(
                        "a destination endpoint carries no etag; the member hands one back"
                            .to_owned(),
                    ));
                }
            }
            PieceOp::RepairPiece => {
                if self.dst.is_none() {
                    return Err(bad("a repair_piece needs a destination".to_owned()));
                }
                if let Some(dst) = &self.dst
                    && dst.etag.is_some()
                {
                    return Err(bad(
                        "a destination endpoint carries no etag; the member hands one back"
                            .to_owned(),
                    ));
                }
            }
            PieceOp::MovePiece => {
                let src = self
                    .src
                    .as_ref()
                    .ok_or_else(|| bad("a move_piece needs a source".to_owned()))?;
                let dst = self
                    .dst
                    .as_ref()
                    .ok_or_else(|| bad("a move_piece needs a destination".to_owned()))?;
                if src.etag.is_none() {
                    return Err(bad(
                        "a move_piece needs the source etag; the source delete is conditional"
                            .to_owned(),
                    ));
                }
                if dst.etag.is_some() {
                    return Err(bad(
                        "a destination endpoint carries no etag; the member hands one back"
                            .to_owned(),
                    ));
                }
                if src.member == dst.member {
                    return Err(bad(
                        "a move_piece needs a different destination member".to_owned()
                    ));
                }
            }
            PieceOp::DeletePiece => {
                let src = self
                    .src
                    .as_ref()
                    .ok_or_else(|| bad("a delete_piece needs a source".to_owned()))?;
                if src.etag.is_none() {
                    return Err(bad(
                        "a delete_piece needs the source etag; an unconditional delete is refused"
                            .to_owned(),
                    ));
                }
                if self.dst.is_some() {
                    return Err(bad("a delete_piece has no destination".to_owned()));
                }
            }
        }
        Ok(())
    }

    /// The condition the destination write carries: `CreateNew` for writes and
    /// repairs (a piece is immutable, never overwritten), none for move/delete.
    #[must_use]
    pub fn write_condition(&self) -> Option<WriteCondition> {
        match self.op {
            PieceOp::WritePiece | PieceOp::RepairPiece => Some(WriteCondition::CreateNew),
            PieceOp::MovePiece | PieceOp::DeletePiece => None,
        }
    }

    /// The condition the source delete carries: `If-Match` on the recorded
    /// etag for moves and deletes, none for writes and repairs.
    ///
    /// # Errors
    ///
    /// [`TxnError::InvalidIntent`] when a move/delete source names no usable
    /// etag.
    pub fn delete_condition(&self) -> Result<Option<ReadCondition>, TxnError> {
        match self.op {
            PieceOp::WritePiece | PieceOp::RepairPiece => Ok(None),
            PieceOp::MovePiece | PieceOp::DeletePiece => {
                let etag_text = self
                    .src
                    .as_ref()
                    .and_then(|src| src.etag.as_deref())
                    .ok_or_else(|| TxnError::InvalidIntent {
                        op: self.op,
                        reason: "the source delete needs a recorded etag".to_owned(),
                    })?;
                let etag = Etag::new(etag_text).map_err(|error| TxnError::InvalidIntent {
                    op: self.op,
                    reason: format!("the source etag is unusable: {error}"),
                })?;
                Ok(Some(ReadCondition::new(Some(etag), None)))
            }
        }
    }

    /// Does this op touch a source copy (read, move or delete it)?
    #[must_use]
    pub const fn touches_source(&self) -> bool {
        matches!(self.op, PieceOp::MovePiece | PieceOp::DeletePiece)
    }

    /// Does this op write a destination copy?
    #[must_use]
    pub const fn writes_destination(&self) -> bool {
        matches!(
            self.op,
            PieceOp::WritePiece | PieceOp::MovePiece | PieceOp::RepairPiece
        )
    }

    /// Render this intent as the catalog's `NewPieceIntent`, ready for
    /// [`s3drive_catalog::pool::journal::begin_piece_intent`].
    ///
    /// # Errors
    ///
    /// Whatever [`PieceIntent::validate`] refuses, plus the catalog's value
    /// refusals (wrapped).
    pub fn to_new_piece_intent(&self) -> Result<NewPieceIntent, TxnError> {
        self.validate()?;
        let chunk_id = s3drive_catalog::pool::model::ChunkId::parse(&self.chunk_id.to_hex())?;
        let core_checksum = s3drive_core::Checksum::from_digest(
            s3drive_core::ChecksumAlgorithm::Sha256,
            &self.checksum.bytes,
        )
        .map_err(|error| TxnError::InvalidIntent {
            op: self.op,
            reason: format!("the checksum is unusable: {error}"),
        })?;
        let checksum = s3drive_catalog::pool::model::Checksum::from_core(&core_checksum);
        let mut intent = NewPieceIntent::new(
            self.op,
            chunk_id,
            self.piece_index,
            self.bytes,
            checksum.clone(),
        );
        if let Some(src) = &self.src {
            intent = intent
                .source(src.member.clone())
                .source_physical(src.physical.clone());
            if let Some(etag) = &src.etag {
                intent = intent.source_etag(etag.clone());
            }
        }
        if let Some(dst) = &self.dst {
            intent = intent
                .destination(dst.member.clone())
                .destination_physical(dst.physical.clone());
        }
        intent.validate().map_err(|error| TxnError::InvalidIntent {
            op: self.op,
            reason: error.to_string(),
        })?;
        Ok(intent)
    }
}

fn check_endpoint(
    endpoint: &PieceEndpoint,
    which: &str,
    bad: &impl Fn(String) -> TxnError,
) -> Result<(), TxnError> {
    s3drive_catalog::pool::validate_member_id(&endpoint.member)
        .map_err(|error| bad(format!("{which} member id is unusable: {error}")))?;
    s3drive_catalog::pool::validate_key("physical key", &endpoint.physical)
        .map_err(|error| bad(format!("{which} physical key is unusable: {error}")))?;
    if !endpoint
        .physical
        .starts_with(s3drive_pool::CHUNK_KEY_PREFIX)
    {
        return Err(bad(format!(
            "{which} physical key must sit under {} (it is a piece key, not a control or file key)",
            s3drive_pool::CHUNK_KEY_PREFIX
        )));
    }
    if let Some(etag) = &endpoint.etag {
        s3drive_catalog::pool::validate_key("etag", etag)
            .map_err(|error| bad(format!("{which} etag is unusable: {error}")))?;
    }
    Ok(())
}
