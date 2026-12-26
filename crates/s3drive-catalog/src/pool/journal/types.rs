use serde::{Deserialize, Serialize};

use super::super::model::{
    Checksum, ChunkId, MAX_PIECE_INDEX, PieceIntentRow, PieceIntentState, PieceOp, validate_key,
    validate_member_id,
};
use crate::federation::FederationError;

/// Convenience alias for the fallible piece-journal operations.
pub type Result<T> = std::result::Result<T, JournalError>;

/// Everything the piece journal can refuse.
#[derive(Debug, thiserror::Error)]
pub enum JournalError {
    /// The catalog refused: sqlite trouble or a value it cannot store.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// The state machine does not have this edge. Both ends are named.
    #[error("piece intent {seq} cannot move from {from:?} to {to:?}")]
    InvalidTransition {
        /// The row the caller asked to finish.
        seq: u64,
        /// What the row is now.
        from: PieceIntentState,
        /// What the caller asked for.
        to: PieceIntentState,
    },
    /// A terminal row was handed to the recovery scan or a detail write.
    #[error("piece intent {seq} is already {state:?} and is not touched again")]
    Settled {
        /// The settled row.
        seq: u64,
        /// The terminal state it holds.
        state: PieceIntentState,
    },
    /// No row with this seq exists.
    #[error("piece intent {seq} does not exist")]
    UnknownIntent {
        /// The seq that found nothing.
        seq: u64,
    },
    /// An intent recovery could not act on: a field it must query the member with
    /// is absent.
    #[error("a {op} intent for chunk {chunk} names no {field}, which recovery needs")]
    MissingField {
        /// The op, spelled as `piece_journal.op` stores it.
        op: &'static str,
        /// Which argument is missing, in prose.
        field: &'static str,
        /// The chunk id the intent names.
        chunk: String,
    },
    /// A `piece_index` past [`MAX_PIECE_INDEX`].
    #[error("piece index {piece_index} is above {max}")]
    InvalidPieceIndex {
        /// The offending index.
        piece_index: u8,
        /// The highest index a chunk can have (EC 4+2 has six shards, 0..=5).
        max: u8,
    },
    /// An intent that moves zero bytes: the schema's `bytes > 0` refuses it.
    #[error("a {op} intent for chunk {chunk} moves zero bytes")]
    ZeroBytes {
        /// The op, spelled as `piece_journal.op` stores it.
        op: &'static str,
        /// The chunk id the intent names.
        chunk: String,
    },
    /// A `u64` the sqlite column cannot hold.
    #[error("{field} {value} does not fit the catalog's integer")]
    OutOfRange {
        /// Which argument it was.
        field: &'static str,
        /// The offending value.
        value: u64,
    },
    /// sqlite handed back a row id that is not a `u64`.
    #[error("the catalog handed back piece intent row id {got}, which is not a row id")]
    UnusableSeq {
        /// What `last_insert_rowid` answered.
        got: i64,
    },
    /// The `detail` column is not the JSON this build writes.
    #[error("piece intent {seq}'s detail is not the JSON this build writes: {reason}")]
    MalformedDetail {
        /// The row whose detail could not be read.
        seq: u64,
        /// What the json parser said.
        reason: String,
    },
    /// Encoding the detail failed.
    #[error("could not encode piece intent detail: {0}")]
    Json(#[from] serde_json::Error),
}

impl From<rusqlite::Error> for JournalError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::from(error))
    }
}

impl JournalError {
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

/// The intent about to be written down: everything recovery will need if the
/// process dies between this call and the catalog commit that settles it.
///
/// Build it with [`NewPieceIntent::new`] and the setters. Which fields are
/// required follows the op (see [`NewPieceIntent::validate`]); anything the
/// caller does not name is stored as `NULL` and reads back as `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewPieceIntent {
    /// What kind of piece work this is.
    pub op: PieceOp,
    /// The chunk the piece belongs to.
    pub chunk_id: ChunkId,
    /// Piece index (0 for raw, 0..=5 for EC shards).
    pub piece_index: u8,
    /// Source member: the piece being read, moved or deleted.
    pub src_member: Option<String>,
    /// Physical key on the source member.
    pub src_physical: Option<String>,
    /// Source etag the delete/move condition uses.
    pub src_etag: Option<String>,
    /// Destination member: the piece being written.
    pub dst_member: Option<String>,
    /// Physical key on the destination member, written at intent time.
    pub dst_physical: Option<String>,
    /// Size of the piece bytes.
    pub bytes: u64,
    /// Expected checksum of the piece bytes.
    pub checksum: Checksum,
    /// Why the decision was taken: rule, strategy, candidates, error.
    pub detail: Option<PieceIntentDetail>,
}

impl NewPieceIntent {
    /// An intent for `op` about one piece of `chunk_id`, with nothing else filled
    /// in.
    #[must_use]
    pub fn new(
        op: PieceOp,
        chunk_id: ChunkId,
        piece_index: u8,
        bytes: u64,
        checksum: Checksum,
    ) -> Self {
        Self {
            op,
            chunk_id,
            piece_index,
            src_member: None,
            src_physical: None,
            src_etag: None,
            dst_member: None,
            dst_physical: None,
            bytes,
            checksum,
            detail: None,
        }
    }

    /// The member holding the piece this operation reads or removes.
    #[must_use]
    pub fn source(mut self, member: impl Into<String>) -> Self {
        self.src_member = Some(member.into());
        self
    }

    /// The physical key on the source member.
    #[must_use]
    pub fn source_physical(mut self, physical: impl Into<String>) -> Self {
        self.src_physical = Some(physical.into());
        self
    }

    /// The etag the source copy was recorded with; the delete condition uses it.
    #[must_use]
    pub fn source_etag(mut self, etag: impl Into<String>) -> Self {
        self.src_etag = Some(etag.into());
        self
    }

    /// The member receiving the piece.
    #[must_use]
    pub fn destination(mut self, member: impl Into<String>) -> Self {
        self.dst_member = Some(member.into());
        self
    }

    /// The physical key on the destination member.
    #[must_use]
    pub fn destination_physical(mut self, physical: impl Into<String>) -> Self {
        self.dst_physical = Some(physical.into());
        self
    }

    /// The decision behind the intent, stored as the row's `detail`.
    #[must_use]
    pub fn with_detail(mut self, detail: PieceIntentDetail) -> Self {
        self.detail = Some(detail);
        self
    }

    /// Check that this intent is one recovery could act on.
    ///
    /// | op | needs |
    /// |---|---|
    /// | `write_piece` | destination member, destination physical key |
    /// | `repair_piece` | destination member, destination physical key |
    /// | `move_piece` | source member, source physical, source etag, destination member, destination physical |
    /// | `delete_piece` | source member, source physical, source etag |
    ///
    /// Whatever *is* named is validated too: physical keys and etags through the
    /// catalog's own rules, member ids through the pool's spelling. A source etag
    /// is required on every op that deletes a copy: an unconditional delete is
    /// exactly how a rebalance or GC removes somebody else's rewritten object.
    ///
    /// # Errors
    ///
    /// [`JournalError::MissingField`] for a required argument,
    /// [`JournalError::InvalidPieceIndex`] past six shards,
    /// [`JournalError::ZeroBytes`] for zero bytes, and the catalog's value
    /// refusals (wrapped) for a key or member id it cannot hold.
    pub fn validate(&self) -> Result<()> {
        if self.piece_index > MAX_PIECE_INDEX {
            return Err(JournalError::InvalidPieceIndex {
                piece_index: self.piece_index,
                max: MAX_PIECE_INDEX,
            });
        }
        if self.bytes == 0 {
            return Err(JournalError::ZeroBytes {
                op: self.op.as_str(),
                chunk: self.chunk_id.to_string(),
            });
        }
        if let Some(member) = &self.src_member {
            validate_member_id(member)?;
        }
        if let Some(member) = &self.dst_member {
            validate_member_id(member)?;
        }
        if let Some(physical) = &self.src_physical {
            validate_key("source physical key", physical)?;
        }
        if let Some(etag) = &self.src_etag {
            validate_key("source etag", etag)?;
        }
        if let Some(physical) = &self.dst_physical {
            validate_key("destination physical key", physical)?;
        }
        match self.op {
            PieceOp::WritePiece | PieceOp::RepairPiece => {
                self.require("destination member", self.dst_member.is_some())?;
                self.require("destination physical key", self.dst_physical.is_some())?;
            }
            PieceOp::MovePiece => {
                self.require("source member", self.src_member.is_some())?;
                self.require("source physical key", self.src_physical.is_some())?;
                self.require("source etag", self.src_etag.is_some())?;
                self.require("destination member", self.dst_member.is_some())?;
                self.require("destination physical key", self.dst_physical.is_some())?;
            }
            PieceOp::DeletePiece => {
                self.require("source member", self.src_member.is_some())?;
                self.require("source physical key", self.src_physical.is_some())?;
                self.require("source etag", self.src_etag.is_some())?;
            }
        }
        Ok(())
    }

    fn require(&self, field: &'static str, present: bool) -> Result<()> {
        if present {
            Ok(())
        } else {
            Err(JournalError::MissingField {
                op: self.op.as_str(),
                field,
                chunk: self.chunk_id.to_string(),
            })
        }
    }
}

// ---------------------------------------------------------------------------
// the detail column
// ---------------------------------------------------------------------------

/// The JSON a row may carry in `detail`: the *why* behind a piece decision.
///
/// Every field is optional and serde treats a missing one as `None`, so a detail
/// written by an older build still reads. Unknown keys are ignored for the same
/// reason, but a *wrong type* is refused ([`JournalError::MalformedDetail`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PieceIntentDetail {
    /// Which placement rule matched: `default`, `rule:3`, `reserved`.
    pub rule: Option<String>,
    /// The strategy that scored the candidates (`balanced`, `affinity`, ...).
    pub strategy: Option<String>,
    /// How many members survived the hard filters.
    pub candidates: Option<u16>,
    /// How many members were considered before the filters.
    pub considered: Option<u16>,
    /// The failure domain the piece was placed in.
    pub failure_domain: Option<String>,
    /// The checksum of the bytes as the operation computed it.
    pub checksum: Option<String>,
    /// What went wrong, on a `failed` intent.
    pub error: Option<String>,
    /// The membership epoch the decision was taken under.
    pub epoch: Option<u64>,
    /// A free-form note for the reader of the journal.
    pub note: Option<String>,
}

impl PieceIntentDetail {
    /// Render this detail for the `detail` column.
    ///
    /// # Errors
    ///
    /// [`JournalError::Json`] if serialization fails.
    pub fn to_json(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }

    /// Read a stored `detail` back, naming the row it came from.
    ///
    /// # Errors
    ///
    /// [`JournalError::MalformedDetail`] for anything that is not this shape.
    pub fn parse(seq: u64, text: &str) -> Result<Self> {
        serde_json::from_str(text).map_err(|error| JournalError::MalformedDetail {
            seq,
            reason: error.to_string(),
        })
    }

    /// Read a row's detail: `None` stays `None`, a malformed column is refused.
    ///
    /// # Errors
    ///
    /// as [`PieceIntentDetail::parse`].
    pub fn of_row(row: &PieceIntentRow) -> Result<Option<Self>> {
        row.detail
            .as_deref()
            .map(|text| Self::parse(row.seq, text))
            .transpose()
    }
}

// ---------------------------------------------------------------------------
// the outcome of one attempt
// ---------------------------------------------------------------------------

/// How an attempt ended: the only four states a caller may move a row *into*.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IntentOutcome {
    /// The member accepted the bytes; the catalog rows are not updated yet.
    Applied,
    /// The catalog rows for the piece are in place. Terminal.
    Committed,
    /// This attempt failed and the operation may be retried.
    Failed,
    /// Given up on; the destination copy, if any, is to be discarded. Terminal.
    Abandoned,
}

impl IntentOutcome {
    /// The state this outcome moves the row to.
    #[must_use]
    pub const fn state(self) -> PieceIntentState {
        match self {
            Self::Applied => PieceIntentState::Applied,
            Self::Committed => PieceIntentState::Committed,
            Self::Failed => PieceIntentState::Failed,
            Self::Abandoned => PieceIntentState::Abandoned,
        }
    }
}

/// Is this edge in the transition table?
pub(super) const fn allowed(from: PieceIntentState, to: PieceIntentState) -> bool {
    matches!(
        (from, to),
        (PieceIntentState::Pending, PieceIntentState::Applied)
            | (PieceIntentState::Applied, PieceIntentState::Committed)
            | (PieceIntentState::Failed, PieceIntentState::Applied)
            | (PieceIntentState::Pending, PieceIntentState::Failed)
            | (PieceIntentState::Applied, PieceIntentState::Failed)
            | (PieceIntentState::Pending, PieceIntentState::Abandoned)
            | (PieceIntentState::Applied, PieceIntentState::Abandoned)
            | (PieceIntentState::Failed, PieceIntentState::Abandoned)
    )
}
