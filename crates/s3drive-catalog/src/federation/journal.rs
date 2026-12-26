//! The intent journal: the row written *before* bytes go to a member.
//!
//! Written before the PUT and finished after it, so a crash in the window leaves a
//! question recovery can settle by asking the member ("is this physical key
//! there?") instead of a lost file or a lost location. This file owns
//! [`NewIntent`], [`begin_intent`], [`finish_intent`], [`open_intents`] and the
//! legal state transitions — a wrong transition is a typed refusal, `committed`
//! and `abandoned` are terminal, and the recovery scan reads only what is not.
//!
//! `dst_physical` is required at intent time for `place`, `move` and `replicate`:
//! recovery must never recompute a physical key from an object key that may have
//! been overwritten since. A streamed `move` fills `detail` *after* the intent is
//! written — its multipart upload id only exists once the destination answered —
//! so a rollback can abort the parts a crash left behind and a resume adopts that
//! upload instead of starting a second one ([`set_intent_detail`]).
//!
//! ## The states, and the only moves between them
//!
//! ```text
//! pending ──► applied ──► committed               (terminal)
//!    │           │
//!    ├──────────►├────────► failed ──► abandoned   (terminal)
//!    │           │            │
//!    │           │            └─────► applied      (the bytes were there after all)
//!    └──────────►└──────────────────► abandoned
//! ```
//!
//! `pending -> applied -> committed` is the happy path, `pending|applied ->
//! failed` is "the member said no", `pending|applied|failed -> abandoned` is
//! "give up, discard the destination copy if any", and `failed -> applied` is the
//! pass finding out that the attempt did land — an error is not a verdict about the
//! bytes, and a `failed` row whose destination holds our object must be able to
//! become `committed` instead of sitting open for ever. Everything else — including
//! any touch of a terminal row — is [`JournalError::InvalidTransition`], which
//! names both states so a caller never has to guess which half was wrong.
//! `pending -> committed` is deliberately absent: `applied` is what the member
//! write recorded, and a caller that settles both in one transaction makes two
//! calls, so the intermediate state is never skipped silently.
//!
//! ## What the scan is asked, and what it is not
//!
//! [`open_intents`] returns everything not terminal whose `touched_at_ms` is
//! *outside* the live window: older than the cutoff, or later than `now`. The
//! future case is not hypothetical — a clock that ran ahead and came back, or a
//! catalog restored from a machine with a fast clock, leaves rows that would
//! never be "old enough" while the skew lasts. The fs journal in
//! `s3drive-metadata` learned this the hard way and takes `now` beside the cutoff
//! for the same reason; so does this one.
//!
//! The journal records, it does not police. A second intent for a key that
//! already has one in flight inserts fine — [`open_intents_for_key`] is how the
//! *store* sees that and refuses the second placement. Policy belongs above this
//! file; a journal that refused would be deciding placement, which it does not
//! do.

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};

use super::error::FederationError;
use super::model::{
    Checksum, JournalOp, JournalRow, JournalState, validate_key, validate_member_id,
};

/// Convenience alias for the fallible journal operations.
pub type Result<T> = std::result::Result<T, JournalError>;

/// Everything the journal can refuse.
///
/// A refusal is either about the *call* (a transition the table does not allow, a
/// field recovery would need and the intent did not name) or about the *file*
/// (sqlite trouble, a row this build cannot read). Both are separate from
/// [`FederationError`] so a caller can tell "the pool state says no" from "the
/// database said no", and so the transition refusal can carry both states.
#[derive(Debug, thiserror::Error)]
pub enum JournalError {
    /// The catalog refused: sqlite trouble or a value it cannot store.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// The state machine does not have this edge. Both ends are named, because
    /// "wrong transition" without them is a bug report nobody can act on.
    #[error("journal row {seq} cannot move from {from:?} to {to:?}")]
    InvalidTransition {
        /// The row the caller asked to finish.
        seq: u64,
        /// What the row is now.
        from: JournalState,
        /// What the caller asked for.
        to: JournalState,
    },
    /// A terminal row was handed to the recovery scan. `committed` and
    /// `abandoned` are finished; bumping their attempt count would be work no
    /// reader is waiting for.
    #[error("journal row {seq} is already {state:?} and is not touched again")]
    Settled {
        /// The settled row.
        seq: u64,
        /// The terminal state it holds.
        state: JournalState,
    },
    /// No row with this seq exists — a caller bug, or a catalog from another
    /// pool entirely.
    #[error("journal row {seq} does not exist")]
    UnknownIntent {
        /// The seq that found nothing.
        seq: u64,
    },
    /// An intent that recovery could not act on: a field it must query the
    /// member with (a destination member, a destination physical key) is absent.
    #[error("a {op} intent for {key} names no {field}, which recovery needs")]
    MissingField {
        /// The op, spelled as `journal.op` stores it.
        op: &'static str,
        /// Which argument is missing, in prose.
        field: &'static str,
        /// The object key, escaped for a log line.
        key: String,
    },
    /// A `u64` the sqlite column cannot hold (a timestamp past year 292 000 000,
    /// a byte count past 8 EiB).
    #[error("{field} {value} does not fit the catalog's integer")]
    OutOfRange {
        /// Which argument it was.
        field: &'static str,
        /// The offending value.
        value: u64,
    },
    /// sqlite handed back a row id that is not a `u64`. Not a shape any code
    /// path here produces; a hand-edited file could.
    #[error("the catalog handed back journal row id {got}, which is not a row id")]
    UnusableSeq {
        /// What `last_insert_rowid` answered.
        got: i64,
    },
    /// The `detail` column is not the JSON this build writes. The row still
    /// reads — recovery can report the intent and refuse to trust its detail.
    #[error("journal row {seq}'s detail is not the JSON this build writes: {reason}")]
    MalformedDetail {
        /// The row whose detail could not be read.
        seq: u64,
        /// What the json parser said.
        reason: String,
    },
    /// Encoding the detail failed. Only reachable if a `ToString` implementation
    /// here starts failing; kept typed rather than panicked.
    #[error("could not encode journal detail: {0}")]
    Json(#[from] serde_json::Error),
}

impl From<rusqlite::Error> for JournalError {
    /// sqlite trouble is the catalog's own refusal, wrapped once: the journal has
    /// no separate opinion about a busy or broken database.
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::from(error))
    }
}

impl JournalError {
    /// Does this failure mean "come back later" (a lock, not a verdict)?
    ///
    /// Same question [`FederationError::is_transient`] answers; a caller that
    /// retries busy would otherwise have to unpack the `Catalog` arm itself.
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
/// Build it with [`NewIntent::new`] and the setters. Which fields are required
/// follows the op (see [`NewIntent::validate`]); anything the caller does not
/// name is stored as `NULL` and reads back as `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewIntent {
    /// What kind of work this is.
    pub op: JournalOp,
    /// The object the work is about.
    pub object_key: String,
    /// Source member: the copy being read, moved or deleted.
    pub src_member: Option<String>,
    /// Destination member: the copy being written.
    pub dst_member: Option<String>,
    /// Physical key on the source member.
    pub src_physical: Option<String>,
    /// Physical key on the destination member. Required for `place`, `move` and
    /// `replicate`.
    pub dst_physical: Option<String>,
    /// The object version the operation expects to find.
    pub expected_version: Option<u64>,
    /// How many bytes the operation moves, when known up front.
    pub bytes: Option<u64>,
    /// Checksum of the bytes, when known up front.
    pub checksum: Option<Checksum>,
    /// Why the decision was taken: rule, strategy, candidates, checksum, error.
    pub detail: Option<IntentDetail>,
}

impl NewIntent {
    /// An intent for `op` about `object_key`, with nothing else filled in.
    #[must_use]
    pub fn new(op: JournalOp, object_key: impl Into<String>) -> Self {
        Self {
            op,
            object_key: object_key.into(),
            src_member: None,
            dst_member: None,
            src_physical: None,
            dst_physical: None,
            expected_version: None,
            bytes: None,
            checksum: None,
            detail: None,
        }
    }

    /// The member holding the copy this operation reads or removes.
    #[must_use]
    pub fn source(mut self, member: impl Into<String>) -> Self {
        self.src_member = Some(member.into());
        self
    }

    /// The member receiving the copy.
    #[must_use]
    pub fn destination(mut self, member: impl Into<String>) -> Self {
        self.dst_member = Some(member.into());
        self
    }

    /// The physical key on the source member.
    #[must_use]
    pub fn source_physical(mut self, physical: impl Into<String>) -> Self {
        self.src_physical = Some(physical.into());
        self
    }

    /// The physical key on the destination member.
    #[must_use]
    pub fn destination_physical(mut self, physical: impl Into<String>) -> Self {
        self.dst_physical = Some(physical.into());
        self
    }

    /// The object version this operation expects to find.
    #[must_use]
    pub fn expecting(mut self, version: u64) -> Self {
        self.expected_version = Some(version);
        self
    }

    /// How many bytes the operation moves.
    #[must_use]
    pub fn sized(mut self, bytes: u64) -> Self {
        self.bytes = Some(bytes);
        self
    }

    /// The checksum of the bytes, when they are in hand before the write.
    #[must_use]
    pub fn with_checksum(mut self, checksum: Checksum) -> Self {
        self.checksum = Some(checksum);
        self
    }

    /// The decision behind the intent, stored as the row's `detail`.
    #[must_use]
    pub fn with_detail(mut self, detail: IntentDetail) -> Self {
        self.detail = Some(detail);
        self
    }

    /// Check that this intent is one recovery could act on.
    ///
    /// Required per op, exactly as the shape table below reads:
    ///
    /// | op | needs |
    /// |---|---|
    /// | `place` | destination member, destination physical key |
    /// | `move` | source member, source physical, destination member, destination physical |
    /// | `delete` | source member |
    /// | `replicate` | source member, destination member, destination physical |
    /// | `import` | destination member |
    /// | `detach` | source member |
    ///
    /// Whatever *is* named is validated too: object and physical keys through the
    /// catalog's own rules, member ids through the pool's spelling. A physical
    /// key is not required for `delete` or `detach` — there is nothing to place.
    ///
    /// # Errors
    ///
    /// [`JournalError::MissingField`] for a required argument, and the catalog's
    /// value refusals (wrapped) for a key or a member id it cannot hold.
    pub fn validate(&self) -> Result<()> {
        validate_key("object key", &self.object_key)?;
        if let Some(member) = &self.src_member {
            validate_member_id(member)?;
        }
        if let Some(member) = &self.dst_member {
            validate_member_id(member)?;
        }
        if let Some(physical) = &self.src_physical {
            validate_key("physical key", physical)?;
        }
        if let Some(physical) = &self.dst_physical {
            validate_key("physical key", physical)?;
        }
        // recovery asks the destination member for one exact key. recomputing it
        // from the object key is how a crash ends up adopting, or deleting,
        // somebody else's object.
        if self.op.needs_dst_physical() {
            self.require("destination physical key", self.dst_physical.is_some())?;
        }
        match self.op {
            JournalOp::Place | JournalOp::Import => {
                self.require("destination member", self.dst_member.is_some())?;
            }
            JournalOp::Replicate => {
                self.require("source member", self.src_member.is_some())?;
                self.require("destination member", self.dst_member.is_some())?;
            }
            JournalOp::Move => {
                self.require("source member", self.src_member.is_some())?;
                self.require("source physical key", self.src_physical.is_some())?;
                self.require("destination member", self.dst_member.is_some())?;
            }
            JournalOp::Delete | JournalOp::Detach => {
                self.require("source member", self.src_member.is_some())?;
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
                key: super::model::shown(&self.object_key),
            })
        }
    }
}

// ---------------------------------------------------------------------------
// the detail column
// ---------------------------------------------------------------------------

/// The JSON a row may carry in `detail`: the *why*, so "why does this file have
/// two copies" and "why did this move fail" are answerable from the journal
/// alone.
///
/// Every field is optional and serde treats a missing one as `None`, so a detail
/// written by an older build still reads. Unknown keys are ignored for the same
/// reason — but a *wrong type* is refused ([`JournalError::MalformedDetail`]),
/// because a row whose detail is not this shape is a row whose story nobody can
/// tell, and guessing at it is how recovery deletes the wrong copy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntentDetail {
    /// Which placement rule matched: `default`, `rule:3`, `reserved`.
    pub rule: Option<String>,
    /// The strategy that scored the candidates (`balanced`, `affinity`, ...).
    pub strategy: Option<String>,
    /// How many members survived the hard filters.
    pub candidates: Option<u16>,
    /// How many members were considered before the filters.
    pub considered: Option<u16>,
    /// How many copies the replication policy resolved to.
    pub copies: Option<u8>,
    /// The failure domain the replicas must spread over.
    pub failure_domain: Option<String>,
    /// The checksum of the bytes as the operation computed it. A `move` streams,
    /// so this is filled in as it goes and read back on resume.
    pub checksum: Option<String>,
    /// The member's multipart upload id, so a rollback can abort the upload the
    /// crash left behind instead of leaking it.
    pub upload_id: Option<String>,
    /// What went wrong, on a `failed` intent.
    pub error: Option<String>,
    /// The membership epoch the placement decision was taken under: a decision
    /// whose epoch is not the pool's current one is stale and is not used.
    pub epoch: Option<u64>,
}

impl IntentDetail {
    /// Render this detail for the `detail` column.
    ///
    /// # Errors
    ///
    /// [`JournalError::Json`] if serialization fails (a fact about this build's
    /// own types, not about the caller).
    pub fn to_json(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }

    /// Read a stored `detail` back, naming the row it came from.
    ///
    /// # Errors
    ///
    /// [`JournalError::MalformedDetail`] for anything that is not this shape —
    /// a hand-edited row, a partial write by another tool. Never a panic.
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
    /// as [`IntentDetail::parse`].
    pub fn of_row(row: &JournalRow) -> Result<Option<Self>> {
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
///
/// A caller cannot ask for `pending` — that is what a row is created as — so this
/// enum has no such variant and the type system rejects "finish it back to
/// pending" before the table has to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IntentOutcome {
    /// The member accepted the bytes; the catalog rows are not updated yet.
    Applied,
    /// The catalog rows for the operation are in place. Terminal.
    Committed,
    /// This attempt failed and the operation may be retried.
    Failed,
    /// Given up on; the destination copy, if any, is to be discarded. Terminal.
    Abandoned,
}

impl IntentOutcome {
    /// The state this outcome moves the row to.
    #[must_use]
    pub const fn state(self) -> JournalState {
        match self {
            Self::Applied => JournalState::Applied,
            Self::Committed => JournalState::Committed,
            Self::Failed => JournalState::Failed,
            Self::Abandoned => JournalState::Abandoned,
        }
    }
}

/// Is this edge in the transition table?
///
/// Kept as one match so the table is one readable block instead of a chain of
/// guards in `finish_intent`.
///
/// `failed -> applied` is the edge that keeps `failed` from being a trap. A row is
/// marked `failed` when a member answered with an error, and an error is not a verdict
/// about the bytes: the write may have landed and lost its answer. When a later pass
/// proves the bytes are there and are ours, the row has to be able to say "the member
/// write did land after all" — otherwise the only way out of `failed` is `abandoned`,
/// and a pool with an open row refuses a read-only mount for ever.
const fn allowed(from: JournalState, to: JournalState) -> bool {
    matches!(
        (from, to),
        (JournalState::Pending, JournalState::Applied)
            | (JournalState::Applied, JournalState::Committed)
            | (JournalState::Failed, JournalState::Applied)
            | (JournalState::Pending, JournalState::Failed)
            | (JournalState::Applied, JournalState::Failed)
            | (JournalState::Pending, JournalState::Abandoned)
            | (JournalState::Applied, JournalState::Abandoned)
            | (JournalState::Failed, JournalState::Abandoned)
    )
}

// ---------------------------------------------------------------------------
// writing an intent
// ---------------------------------------------------------------------------

/// Write one `pending` intent and return its `seq`.
///
/// Call it inside the same transaction that does the rest of the pre-work (the
/// `reservations` row, the placement counter) — a short transaction that never
/// spans a member call, per the ledger's rule. The seq is sqlite's row id: it is
/// monotone for the life of the file and survives a restart, which is what makes
/// "a record past this watermark" meaningful.
///
/// # Errors
///
/// [`JournalError::MissingField`] when the intent is one recovery cannot act on
/// (see [`NewIntent::validate`]), the catalog's value refusals, and sqlite
/// failures.
pub fn begin_intent(tx: &Transaction<'_>, intent: NewIntent, now_ms: u64) -> Result<u64> {
    intent.validate()?;
    let now = fits_i64("touched_at_ms", now_ms)?;
    let expected_version = intent
        .expected_version
        .map(|version| fits_i64("expected_version", version))
        .transpose()?;
    let bytes = intent
        .bytes
        .map(|bytes| fits_i64("bytes", bytes))
        .transpose()?;
    let checksum = intent.checksum.map(|checksum| checksum.to_string());
    let detail = intent.detail.map(|detail| detail.to_json()).transpose()?;
    tx.execute(
        "INSERT INTO journal (op, object_key, src_member, dst_member, src_physical, dst_physical,
             expected_version, bytes, checksum, state, attempts, created_at_ms, touched_at_ms,
             detail)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 0, ?11, ?11, ?12)",
        params![
            intent.op.as_str(),
            intent.object_key,
            intent.src_member,
            intent.dst_member,
            intent.src_physical,
            intent.dst_physical,
            expected_version,
            bytes,
            checksum,
            JournalState::Pending.as_str(),
            now,
            detail,
        ],
    )?;
    let seq = tx.last_insert_rowid();
    u64::try_from(seq).map_err(|_| JournalError::UnusableSeq { got: seq })
}

/// Move one intent to `outcome`, refusing every edge the table does not have.
///
/// `committed` and `abandoned` are terminal: touching them is an
/// [`JournalError::InvalidTransition`] like any other wrong move, and the error
/// names both states.
///
/// # Errors
///
/// [`JournalError::InvalidTransition`] for an edge the table refuses,
/// [`JournalError::UnknownIntent`] for a seq that is not there, and sqlite
/// failures.
pub fn finish_intent(
    tx: &Transaction<'_>,
    seq: u64,
    outcome: IntentOutcome,
    now_ms: u64,
) -> Result<()> {
    let row_seq = fits_i64("seq", seq)?;
    let now = fits_i64("touched_at_ms", now_ms)?;
    let from = read_state(tx, seq)?.ok_or(JournalError::UnknownIntent { seq })?;
    let to = outcome.state();
    if !allowed(from, to) {
        return Err(JournalError::InvalidTransition { seq, from, to });
    }
    tx.execute(
        "UPDATE journal SET state = ?2, touched_at_ms = ?3 WHERE seq = ?1",
        params![row_seq, to.as_str(), now],
    )?;
    Ok(())
}

/// Rewrite one open row's `detail`.
///
/// `detail` is where a streamed operation records what it learned *after* the
/// intent was written: a `move` creates its multipart upload first (the member's
/// id only exists once the member answered) and puts the id here, so a rollback
/// can abort the parts a crash left behind and a resume knows which upload to
/// adopt or abort instead of starting a second one. The rest of the detail is the
/// caller's to merge: this replaces the column, it does not append to it.
///
/// Only an open row takes detail. A terminal row's story is already told, and a
/// `detail` written behind a `committed` row would be a claim nobody can act on.
///
/// The write also touches the row: whoever is setting detail is alive and working
/// on this operation, so a recovery scan must not treat the row as stale.
///
/// # Errors
///
/// [`JournalError::Settled`] for a terminal row, [`JournalError::UnknownIntent`]
/// for a seq that is not there, [`JournalError::Json`] if the detail cannot be
/// encoded, and sqlite failures.
pub fn set_intent_detail(
    tx: &Transaction<'_>,
    seq: u64,
    detail: &IntentDetail,
    now_ms: u64,
) -> Result<()> {
    let row_seq = fits_i64("seq", seq)?;
    let now = fits_i64("touched_at_ms", now_ms)?;
    let state = read_state(tx, seq)?.ok_or(JournalError::UnknownIntent { seq })?;
    if state.is_terminal() {
        return Err(JournalError::Settled { seq, state });
    }
    tx.execute(
        "UPDATE journal SET detail = ?2, touched_at_ms = ?3 WHERE seq = ?1",
        params![row_seq, detail.to_json()?, now],
    )?;
    Ok(())
}

/// Count one recovery attempt against an intent, for the scan's own bookkeeping.///
/// `attempts` is the only signal of "recovery looked at this and it is still
/// open", so a row a pass keeps finding shows up as a row somebody should look at
/// rather than as an endless quiet retry. Bumping a terminal row is refused: it is
/// not work any reader is waiting for.
///
/// # Errors
///
/// [`JournalError::Settled`] when the row is already terminal,
/// [`JournalError::UnknownIntent`] for a seq that is not there, and sqlite
/// failures.
pub fn bump_attempts(tx: &Transaction<'_>, seq: u64, now_ms: u64) -> Result<()> {
    let row_seq = fits_i64("seq", seq)?;
    let now = fits_i64("touched_at_ms", now_ms)?;
    let state = read_state(tx, seq)?.ok_or(JournalError::UnknownIntent { seq })?;
    if state.is_terminal() {
        return Err(JournalError::Settled { seq, state });
    }
    // the clamp keeps a row readable: `attempts` is a u32 in the row model, so a
    // counter that wrapped would turn a busy row into a corrupt one
    tx.execute(
        "UPDATE journal SET attempts = min(attempts + 1, ?2), touched_at_ms = ?3 WHERE seq = ?1",
        params![row_seq, i64::from(u32::MAX), now],
    )?;
    Ok(())
}

// ---------------------------------------------------------------------------
// reading what is still open
// ---------------------------------------------------------------------------

/// The intents a recovery pass must settle, oldest first.
///
/// A row is returned when it is not terminal **and** its `touched_at_ms` is
/// outside the live window: before `stale_before_ms` (nobody has touched it for
/// longer than the grace), or after `now_ms` (it is stamped in the future, so no
/// live writer on this clock can be working on it). The two arguments are not
/// interchangeable — swapping them makes every live row look stale.
///
/// `stale_before_ms` is normally `now_ms - 60_000`: the same freshness the mount's
/// own recovery pass uses.
///
/// # Errors
///
/// sqlite failures and [`FederationError::CorruptRow`] (wrapped) for a row whose
/// op, state or counter is not readable.
pub fn open_intents(
    conn: &Connection,
    stale_before_ms: u64,
    now_ms: u64,
) -> Result<Vec<JournalRow>> {
    let stale_before = fits_i64("stale_before_ms", stale_before_ms)?;
    let now = fits_i64("now_ms", now_ms)?;
    read_rows(
        conn,
        "SELECT * FROM journal
         WHERE state NOT IN ('committed', 'abandoned')
           AND (touched_at_ms < ?1 OR touched_at_ms > ?2)
         ORDER BY seq ASC",
        params![stale_before, now],
    )
}

/// The rows named by `seqs`, oldest first.
///
/// One query per seq, because the list is one operation's rows (a put's copies, a
/// delete's members), not a range: a caller composing a control record holds the exact
/// seqs its commit produced. A seq this catalog does not hold is left out — a record
/// must not carry a row that is not there.
///
/// # Errors
///
/// sqlite failures and [`FederationError::CorruptRow`] (wrapped).
pub fn rows_by_seq(conn: &Connection, seqs: &[u64]) -> Result<Vec<JournalRow>> {
    let mut statement = conn.prepare("SELECT * FROM journal WHERE seq = ?1 ORDER BY seq ASC")?;
    let mut out = Vec::with_capacity(seqs.len());
    for seq in seqs {
        let mut rows = statement.query(params![fits_i64("seq", *seq)?])?;
        if let Some(row) = rows.next()? {
            out.push(JournalRow::from_row(row)?);
        }
    }
    Ok(out)
}

/// One journal row at `seq`, when the catalog holds it.
///
/// # Errors
///
/// sqlite failures and [`FederationError::CorruptRow`] (wrapped) for a row whose op,
/// state or counter is not readable.
pub fn row_at(conn: &Connection, seq: u64) -> Result<Option<JournalRow>> {
    let seq = fits_i64("seq", seq)?;
    let mut statement = conn.prepare("SELECT * FROM journal WHERE seq = ?1")?;
    let mut rows = statement.query(params![seq])?;
    match rows.next()? {
        Some(row) => Ok(Some(JournalRow::from_row(row)?)),
        None => Ok(None),
    }
}

/// Stage a control record's journal row in a restored catalog at the row's own seq,
/// as a fresh `pending` intent for the recovery pass's own settle decision to act on.
///
/// A snapshot a restore starts from stops at its watermark, so a row a control record
/// above it carries is not in the file yet. The record says the operation committed on
/// the machine that wrote it; the restored catalog has to prove the bytes are on their
/// member before it may say the same, which is exactly what an open intent plus a
/// settle is for. A seq that is already there (the snapshot tail caught the same
/// intent) is left alone and answers `false`.
///
/// # Errors
///
/// the catalog's value refusals for a key or member id it cannot hold, and sqlite
/// failures.
pub fn stage_replay_row(tx: &Transaction<'_>, row: &JournalRow, now_ms: u64) -> Result<bool> {
    let seq = fits_i64("seq", row.seq)?;
    let exists: Option<i64> = tx
        .query_row(
            "SELECT 1 FROM journal WHERE seq = ?1",
            params![seq],
            |row| row.get(0),
        )
        .optional()?;
    if exists.is_some() {
        return Ok(false);
    }
    validate_key("object key", &row.object_key)?;
    for member in [row.src_member.as_deref(), row.dst_member.as_deref()]
        .into_iter()
        .flatten()
    {
        validate_member_id(member)?;
    }
    for physical in [row.src_physical.as_deref(), row.dst_physical.as_deref()]
        .into_iter()
        .flatten()
    {
        validate_key("physical key", physical)?;
    }
    let expected = optional_fits("expected_version", row.expected_version)?;
    let bytes = optional_fits("bytes", row.bytes)?;
    let created = fits_i64("created_at_ms", row.created_at_ms)?;
    let touched = fits_i64("touched_at_ms", now_ms)?;
    tx.execute(
        "INSERT INTO journal(seq, op, object_key, src_member, dst_member, src_physical,
             dst_physical, expected_version, bytes, checksum, state, attempts,
             created_at_ms, touched_at_ms, detail)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0, ?12, ?13, ?14)",
        params![
            seq,
            row.op.as_str(),
            row.object_key,
            row.src_member,
            row.dst_member,
            row.src_physical,
            row.dst_physical,
            expected,
            bytes,
            row.checksum.as_ref().map(ToString::to_string),
            JournalState::Pending.as_str(),
            created,
            touched,
            row.detail,
        ],
    )?;
    Ok(true)
}

fn optional_fits(field: &'static str, value: Option<u64>) -> Result<Option<i64>> {
    value.map(|inner| fits_i64(field, inner)).transpose()
}

/// The intents still open for one object key, oldest first.
///
/// This is the query a store asks before placing a second copy: two rows in the
/// answer mean two operations are in flight for one key, and refusing that is the
/// store's policy, not the journal's. The journal's job is only to make the
/// collision visible.
///
/// # Errors
///
/// sqlite failures and [`FederationError::CorruptRow`] (wrapped).
pub fn open_intents_for_key(conn: &Connection, key: &str) -> Result<Vec<JournalRow>> {
    read_rows(
        conn,
        "SELECT * FROM journal
         WHERE object_key = ?1 AND state NOT IN ('committed', 'abandoned')
         ORDER BY seq ASC",
        params![key],
    )
}

// ---------------------------------------------------------------------------
// plumbing
// ---------------------------------------------------------------------------

fn read_rows(
    conn: &Connection,
    sql: &str,
    params: &[&dyn rusqlite::ToSql],
) -> Result<Vec<JournalRow>> {
    let mut statement = conn.prepare(sql)?;
    let mut rows = statement.query(params)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(JournalRow::from_row(row)?);
    }
    Ok(out)
}

/// The state one row holds, or `None` when there is no such row.
fn read_state(conn: &Connection, seq: u64) -> Result<Option<JournalState>> {
    let row_seq = fits_i64("seq", seq)?;
    let stored: Option<String> = conn
        .query_row(
            "SELECT state FROM journal WHERE seq = ?1",
            params![row_seq],
            |row| row.get(0),
        )
        .optional()?;
    let Some(stored) = stored else {
        return Ok(None);
    };
    let state = JournalState::from_db(&stored).ok_or_else(|| FederationError::CorruptRow {
        table: "journal",
        id: seq.to_string(),
        reason: format!("unknown state {stored:?}"),
    })?;
    Ok(Some(state))
}

fn fits_i64(field: &'static str, value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| JournalError::OutOfRange { field, value })
}
