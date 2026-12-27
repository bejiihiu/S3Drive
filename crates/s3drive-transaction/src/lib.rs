//! The chunk control plane on the pinned control member: what lives under
//! `<reserved_prefix>/chunks/` and how it refuses to be lied to.
//!
//! One shared shape: every object here is immutable or conditionally written,
//! and every read verifies what it got. The layout is
//!
//! | key | content | write |
//! |---|---|---|
//! | `<cp>/manifests/<file_ref>/<gen:020>.cbor` | canonical manifest CBOR | `CreateNew` |
//! | `<cp>/heads/<file_ref>.json` | [`s3drive_manifest::HeadRecord`] JSON | `CreateNew` / `If-Match` |
//! | `<cp>/transactions/<id>.json` | [`TxnRecord`] JSON | `CreateNew` / `If-Match` |
//! | `<cp>/snapshots/<id>.json` | [`SnapshotRecord`] JSON | `CreateNew` |
//! | `<cp>/catalog/snapshot.json` | signed [`CatalogSnapshot`] envelope | plain PUT |
//! | `<cp>/journal/<seq:020>.json` | keyed [`JournalRecord`] | `CreateNew` |
//!
//! where `<cp>` is `<reserved_prefix trimmed of trailing '/'>/chunks`.
//!
//! ## the chain
//!
//! Journal records are chained with the same recipe the federation control
//! area used ([`s3drive_catalog::pool::control::chain_mac`]): the MAC is
//! `blake3::keyed_hash(key, prev_mac || seq_be || signed)` over a signed
//! payload that carries the epoch, the kind and the raw payload bytes. A
//! record that does not verify is [`ControlError::ChainBroken`] naming its
//! seq — never quietly skipped, because a skipped record is a journal with a
//! hole in it.
//!
//! The catalog snapshot is signed with the same key
//! ([`s3drive_catalog::pool::control::MacKey`]) under its own
//! domain string (`b"s3drive chunk catalog snapshot v1" || epoch || seq_be ||
//! sha256_hex`); its body is embedded as raw bytes so the sha256 computed on
//! read is over exactly the bytes that were written.
//!
//! ## lost answers are not conflicts
//!
//! A conditional PUT whose answer never came back looks exactly like a lost
//! race: the next attempt gets `PreconditionFailed`/`ConditionalConflict`.
//! Every writer here reads the object back and adopts it when it is the one
//! we meant to write (same manifest sha for a head, the same record for a
//! transaction, the same MAC for a journal record). Anything else is a real
//! conflict and is said out loud.

#![warn(missing_docs)]

pub mod commit;
pub mod intent;
pub mod publish;
pub mod recovery;
pub mod restore;
pub mod state;

mod control;
mod errors;
mod head;
mod journal;
mod manifest;
mod observe;
mod records;
mod snapshot;
mod snapshot_types;
mod txn;
mod validate;

pub use commit::{
    TxnComplete, abort_txn, abort_txn_tx, advance_txn, begin_txn, check_active_uniqueness,
    commit_transaction, mark_txn_commit, mark_txn_commit_in, mark_txn_complete, txn_get, txn_state,
};
pub use control::{ChunkControlPlane, MAX_LIST_PAGES, MAX_LISTED_KEYS};
pub use errors::{ControlError, Result, TxnError};
pub use intent::{IntentOutcome, PieceEndpoint, PieceIntent, PieceIntentState, PieceOp};
pub use publish::{
    FILE_COMMIT_PAYLOAD_FORMAT, FILE_DELETE_PAYLOAD_FORMAT, FileCommitPayload, FileDeletePayload,
    JournalSync, PublishOutcome, PublishRequest, SNAPSHOT_CREATED_PAYLOAD_FORMAT,
    SNAPSHOT_DELETED_PAYLOAD_FORMAT, SnapshotCreatedPayload, SnapshotCreatedRef,
    SnapshotDeletedPayload, publish, refs_from_manifest,
};
pub use records::{
    JOURNAL_RECORD_FORMAT_VERSION, JournalKind, JournalRecord, TXN_FORMAT_VERSION, TxnKind,
    TxnRecord, TxnState,
};
pub use recovery::{
    DEFAULT_MAX_INTENTS, DEFAULT_MAX_TXNS, DEFAULT_STALE_MS, IntentRecovery, IntentRecoveryOutcome,
    RecoveryOptions, RecoveryReport, TxnRecovery, TxnRecoveryOutcome, recover,
};
pub use restore::{RestoreOptions, RestoreReport, catalog_snapshot_body, restore, restore_catalog};
pub use snapshot_types::{
    CATALOG_SNAPSHOT_FORMAT_VERSION, CatalogSnapshot, RestoreReading, SNAPSHOT_FORMAT_VERSION,
    SnapshotRecord, SnapshotRef,
};
pub use state::{
    CurrentRevision, TxnChunk, TxnChunkState, TxnStart, TxnStateTransition, check_base_generation,
    check_condition, new_txn_id,
};

/// Default largest manifest generation the control plane writes or reads
/// (64 MiB; the worst case 1.22 TiB file at 4 MiB chunks is about 56 MiB). A
/// pool's `[pool.chunks] max_manifest_bytes` may raise or lower the plane's
/// cap with [`ChunkControlPlane::with_max_manifest_bytes`].
pub const MAX_MANIFEST_BYTES: usize = 64 << 20;

/// Head records are small (a pointer plus a few numbers) and a bigger object
/// under the head key is not a head record worth parsing.
pub const MAX_HEAD_BYTES: usize = 64 * 1024;

/// Transaction records are the same size class as heads.
pub const MAX_TXN_BYTES: usize = 64 * 1024;

/// Largest journal payload a caller may hand to
/// [`ChunkControlPlane::append_journal`].
pub const MAX_JOURNAL_PAYLOAD_BYTES: usize = 8 << 20;

/// Largest journal record (wire JSON, base64 payload included) a read accepts.
pub const MAX_JOURNAL_RECORD_BYTES: usize = 16 << 20;

/// Largest file snapshot record (`snapshots/<id>.json`) this plane writes or
/// reads.
pub const MAX_SNAPSHOT_BYTES: usize = 16 << 20;

/// Largest catalog snapshot envelope (`catalog/snapshot.json`) a read accepts.
pub const MAX_CATALOG_SNAPSHOT_BYTES: usize = 256 << 20;
