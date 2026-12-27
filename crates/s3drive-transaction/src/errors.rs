//! Everything the control plane can refuse, and the short safe spelling a
//! hostile value gets in a message.

use s3drive_catalog::pool::model::PieceOp;
use s3drive_catalog::pool::{
    CatalogError, ChunksError, FilesError, journal::JournalError, ledger::LedgerError,
    snapshots::SnapshotError, uploads::UploadError,
};
use s3drive_manifest::ManifestError;
use s3drive_storage::StorageError;

use crate::records::TxnState;
use crate::state::TxnChunkState;

/// Shorthand for the fallible control-plane operations.
pub type Result<T> = std::result::Result<T, ControlError>;

/// Why a control-plane call stopped.
#[derive(Debug, thiserror::Error)]
pub enum ControlError {
    /// The control member's bucket refused, was unreachable, or cancelled a
    /// call in flight.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// A manifest or head record did not parse or validate as one.
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    /// The caller's token was cancelled before the call reached the member.
    #[error("operation cancelled")]
    Cancelled,
    /// A conditional write was refused and reading the object back did not
    /// resolve it as our own lost answer, or a precondition such as
    /// "generation must follow the current one" did not hold.
    #[error("precondition failed for {key}: {reason}")]
    PreconditionFailed {
        /// The object key the write targeted.
        key: String,
        /// What the object looked like instead.
        reason: String,
    },
    /// A `CreateNew` object already exists and holds something else.
    #[error("object already holds different contents: {key}")]
    AlreadyExists {
        /// The object key that is taken.
        key: String,
    },
    /// A journal record at this seq already exists with a different MAC: two
    /// writers are forking one chain.
    #[error("control record already exists with different contents (forked chain): {key}")]
    RecordExists {
        /// The record key that is taken.
        key: String,
    },
    /// An object that should be there is not.
    #[error("object not found: {key}")]
    NotFound {
        /// The object key that is missing.
        key: String,
    },
    /// A manifest key already holds a different manifest.
    #[error("manifest collision at {key}: the key already holds different bytes")]
    ManifestCollision {
        /// The manifest key that is taken.
        key: String,
    },
    /// A chained record does not verify under the chain key, names another
    /// seq than its key, or breaks the link to its predecessor.
    #[error(
        "control record {seq} does not verify: it or its predecessor was edited, removed or \
         reordered by something that does not hold the chain key"
    )]
    ChainBroken {
        /// The seq of the record that failed.
        seq: u64,
    },
    /// A record, head or snapshot that belongs to another pool epoch.
    #[error("control object belongs to epoch {found:?}, not {expected:?} (seq {seq})")]
    StaleEpoch {
        /// The record's seq; `0` when the object has no seq of its own (a file
        /// snapshot record).
        seq: u64,
        /// The epoch this control plane belongs to.
        expected: String,
        /// The epoch the object carries.
        found: String,
    },
    /// An object parsed but does not hold together: a sha256 that does not
    /// match, a body that names another key, a digest that is not hex.
    #[error("{what} is corrupt: {reason}")]
    Corrupt {
        /// What was being read or checked.
        what: String,
        /// What exactly does not add up.
        reason: String,
    },
    /// An object is bigger than the cap for its kind. Checked before parsing.
    #[error("{what} is {bytes} bytes, over the {limit}-byte limit")]
    TooLarge {
        /// What hit the cap.
        what: &'static str,
        /// Size that was found or offered.
        bytes: usize,
        /// The cap.
        limit: usize,
    },
    /// A key piece from the caller (prefix, epoch, id) is not one this plane
    /// can build a safe object key from.
    #[error("invalid {what} {value:?}: {reason}")]
    InvalidKey {
        /// Which piece of the key was refused.
        what: &'static str,
        /// A short preview of the bad value.
        value: String,
        /// Why it was refused.
        reason: &'static str,
    },
    /// A record names a format version newer than this build reads.
    #[error("format {found} is newer than the supported format {supported}")]
    FormatTooNew {
        /// Version found in the record.
        found: u32,
        /// Highest version this build knows.
        supported: u32,
    },
    /// The old whole-object snapshot is still in the bucket and this build
    /// cannot restore from it.
    #[error(
        "the bucket holds a legacy whole-object snapshot; this build cannot restore it — \
         migrate the pool first"
    )]
    LegacySnapshotUnsupported,
    /// A listing would walk more pages (or keys) than the plane allows, or a
    /// lister repeats its continuation token forever.
    #[error("the listing needs more than {limit} page(s) or key(s); refusing to keep asking")]
    ListingUnbounded {
        /// The bound that was hit.
        limit: usize,
    },
    /// A key under a control prefix that is not an object this plane writes.
    #[error("{key} under the control prefix is not a control object this build writes")]
    UnexpectedKey {
        /// The key, shortened for a log line.
        key: String,
    },
}

/// A short, safe-to-print preview of a hostile string: at most 72 characters,
/// control characters escaped, never the whole value.
pub(crate) fn preview(value: &str) -> String {
    let mut out = String::new();
    for character in value.chars() {
        let escaped = character.escape_default().to_string();
        if out.len() + escaped.len() > 72 {
            out.push('…');
            break;
        }
        out.push_str(&escaped);
    }
    out
}

/// Everything the chunk transaction protocol can refuse: FSM edges, piece
/// intents, generation conflicts and the planes underneath.
#[derive(Debug, thiserror::Error)]
pub enum TxnError {
    /// The control plane refused.
    #[error(transparent)]
    Control(#[from] ControlError),
    /// A manifest did not parse or validate.
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    /// A chunk file statement refused (`commit_generation`, `tombstone_file`).
    #[error(transparent)]
    Files(#[from] FilesError),
    /// The catalog refused a value or a row.
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    /// The storage layer refused.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// The transaction FSM has no edge from `from` to `to`.
    #[error("illegal transaction transition {from:?} -> {to:?}")]
    IllegalTransition {
        /// Where the transaction is.
        from: TxnState,
        /// Where it was asked to go.
        to: TxnState,
    },
    /// A planned chunk has no edge from `from` to `to`.
    #[error("illegal transition for chunk {chunk_index}: {from:?} -> {to:?}")]
    IllegalChunkTransition {
        /// Chunk position in the generation.
        chunk_index: u64,
        /// Where the chunk is.
        from: TxnChunkState,
        /// Where it was asked to go.
        to: TxnChunkState,
    },
    /// A planned chunk violates the catalog constraints.
    #[error("invalid planned chunk {chunk_index}: {reason}")]
    InvalidChunk {
        /// Chunk position in the generation.
        chunk_index: u64,
        /// What is wrong with it.
        reason: String,
    },
    /// A piece intent would not survive recovery or breaks the piece rules.
    #[error("invalid {op:?} intent: {reason}")]
    InvalidIntent {
        /// The op the intent claimed.
        op: PieceOp,
        /// Why the intent was refused.
        reason: String,
    },
    /// A request (publish, transaction start) does not hold together.
    #[error("invalid transaction request: {reason}")]
    InvalidRequest {
        /// What does not add up.
        reason: String,
    },
    /// No transaction with this id is recorded (in the catalog or on the
    /// control plane).
    #[error("transaction {id} is not recorded")]
    UnknownTxn {
        /// The id that was looked up.
        id: String,
    },
    /// A `chunk_transactions` row with this id already exists.
    #[error("transaction {id} already exists")]
    TxnExists {
        /// The id that is taken.
        id: String,
    },
    /// Another transaction already holds the one active slot for this file
    /// generation (`chunk_txn_one_active`). On the storage seam this is a
    /// concurrent write from the same base generation and maps to
    /// `PreconditionFailed`, like [`Self::Conflict`].
    #[error(
        "file {file_key} generation {new_generation} already has an active transaction {existing}"
    )]
    ActiveTxnExists {
        /// The logical file key.
        file_key: String,
        /// The generation the active transaction is creating.
        new_generation: u64,
        /// The transaction id that holds the slot.
        existing: String,
    },
    /// The transaction was aborted and cannot be driven further.
    #[error("transaction {id} is aborted")]
    Aborted {
        /// The aborted transaction.
        id: String,
    },
    /// The file moved to another generation under the writer.
    #[error("file {file_key} is at generation {current}, not base generation {base}")]
    Conflict {
        /// The logical file key.
        file_key: String,
        /// The base generation the transaction expected.
        base: u64,
        /// The generation the file actually holds.
        current: u64,
    },
    /// A precondition (head `If-Match`/`CreateNew`, stored record) did not
    /// hold and no better classification is known.
    #[error("precondition failed: {reason}")]
    PreconditionFailed {
        /// What the object looked like instead.
        reason: String,
    },
    /// A `u64` argument does not fit sqlite's signed 64-bit integer.
    #[error("{field} {value} does not fit the catalog's integer")]
    OutOfRange {
        /// Which argument it was.
        field: &'static str,
        /// The value that did not fit.
        value: u64,
    },
    /// A journal payload or record names a format newer than this build reads.
    #[error("format {found} is newer than the supported format {supported}")]
    FormatTooNew {
        /// Version found.
        found: u32,
        /// Highest version this build knows.
        supported: u32,
    },
    /// A chunk or piece statement refused (recovery re-applying a piece row).
    #[error(transparent)]
    Chunks(#[from] ChunksError),
    /// The ledger refused to move `indexed_used` or release a reservation.
    #[error(transparent)]
    Ledger(#[from] LedgerError),
    /// A piece intent transition or the piece journal refused.
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// A snapshot statement refused.
    #[error(transparent)]
    Snapshot(#[from] SnapshotError),
    /// An upload statement refused.
    #[error(transparent)]
    Upload(#[from] UploadError),
    /// A GC candidate statement refused (recovery removing an unready chunk).
    #[error(transparent)]
    Gc(#[from] s3drive_catalog::pool::gc::GcError),
    /// A filesystem operation of restore (backup rename, temp file) failed.
    #[error("catalog restore I/O failed: {0}")]
    Io(#[from] std::io::Error),
    /// Restore will not overwrite an existing catalog without `--force`.
    #[error("catalog already exists at {path}; pass force to back it up and replace it")]
    TargetExists {
        /// The path that is already taken.
        path: String,
    },
    /// The bucket holds no signed chunk catalog snapshot to restore from.
    #[error("the control plane holds no chunk catalog snapshot")]
    NoCatalogSnapshot,
    /// Restore has to HEAD the piece objects of every pinned chunk, and the
    /// caller supplied no adapter for one of their members.
    #[error("member adapters required for restore verification: member {member} has no adapter")]
    MemberAdaptersRequired {
        /// The member whose piece objects could not be checked.
        member: String,
    },
    /// The snapshot and the control plane disagree: a manifest, refs list,
    /// chunk digest or piece set does not match what the snapshot claims.
    #[error("the catalog snapshot disagrees with the control plane: {what}: {detail}")]
    SnapshotDisagrees {
        /// What was being compared.
        what: String,
        /// What did not add up.
        detail: String,
    },
    /// A journal record above the restore watermark names a record kind or
    /// payload this build cannot replay yet.
    #[error("journal record {seq} ({kind}) cannot be replayed by this build")]
    UnsupportedJournalRecord {
        /// Sequence number of the record.
        seq: u64,
        /// The record kind.
        kind: String,
    },
}

impl From<rusqlite::Error> for TxnError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(CatalogError::from(error))
    }
}

impl TxnError {
    /// Is this refusal a lost race or a broken condition, the two answers the
    /// store layer turns into a conflict?
    #[must_use]
    pub fn is_conflict(&self) -> bool {
        matches!(
            self,
            Self::Conflict { .. } | Self::PreconditionFailed { .. }
        )
    }
}
