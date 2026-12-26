//! Local catalog writes of a chunk transaction: the thin engine-facing layer
//! over `s3drive_catalog::pool::txns`.
//!
//! The SQL for `chunk_transactions` and `chunk_txn_chunks` lives in the catalog
//! crate now; this module keeps the transaction crate's own API (its `TxnError`,
//! `TxnState`, `TxnComplete` and `TxnStart`) and translates at the seam.

use rusqlite::{Connection, Transaction};

use s3drive_catalog::pool::txns::{
    self, NewTxnStart, TxnComplete as CatalogComplete, TxnTableError,
};
use s3drive_catalog::pool::{
    ChunkTxnRow, CommitOutcome, FileRef as CatalogFileRef, FilesError, GenerationCommit,
    PoolCatalog, TxnChunkRow, TxnKind as CatalogTxnKind, TxnState as CatalogTxnState,
};

use crate::errors::TxnError;
use crate::records::{TxnKind, TxnState};
use crate::state::TxnStart;

/// What the local generation commit writes over the transaction row
/// alongside `commit_generation`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnComplete<'a> {
    /// The transaction the generation belongs to.
    pub txn_id: &'a str,
    /// The etag the control head landed at, when the head publish reported
    /// one.
    pub control_etag: Option<&'a str>,
    /// When the commit happened, ms since the Unix epoch.
    pub now_ms: u64,
}

/// Open a `chunk_transactions` row at PREPARE.
///
/// # Errors
///
/// [`TxnError::ActiveTxnExists`] naming the transaction already holding the
/// slot, [`TxnError::TxnExists`] for a taken id, the start's own validation
/// refusals, and catalog/sqlite failures.
pub fn begin_txn(tx: &Transaction<'_>, start: &TxnStart) -> Result<(), TxnError> {
    start.validate()?;
    let file_ref = CatalogFileRef::parse(start.file_ref.as_str())?;
    let new = NewTxnStart {
        id: &start.id,
        kind: kind_to_catalog(start.kind),
        file_key: &start.file_key,
        file_ref: &file_ref,
        upload_id: start.upload_id.as_deref(),
        base_generation: start.base_generation,
        new_generation: start.new_generation,
        chunk_size: start.chunk_size,
        size: start.size,
        created_at_ms: start.created_at_ms,
    };
    txns::begin_txn(tx, &new).map_err(map_err)
}

/// One `chunk_transactions` row, read through the catalog's row mapper.
///
/// # Errors
///
/// [`TxnError::Catalog`] for a row this build cannot interpret or a sqlite
/// failure.
pub fn txn_get(conn: &Connection, txn_id: &str) -> Result<Option<ChunkTxnRow>, TxnError> {
    txns::txn_get(conn, txn_id).map_err(map_err)
}

/// Ids of every non-terminal transaction row, oldest first, capped at `limit`.
///
/// # Errors
///
/// sqlite failures.
pub fn open_txn_ids(conn: &Connection, limit: usize) -> Result<Vec<String>, TxnError> {
    txns::open_txn_ids(conn, limit).map_err(map_err)
}

/// The most recently touched complete transaction rows, newest first.
///
/// # Errors
///
/// sqlite failures or a corrupt row.
pub fn recent_complete_txns(conn: &Connection, limit: usize) -> Result<Vec<ChunkTxnRow>, TxnError> {
    txns::recent_complete_txns(conn, limit).map_err(map_err)
}

/// The planned chunks of one transaction, in chunk order.
///
/// # Errors
///
/// sqlite failures or a corrupt row.
pub fn txn_chunks(conn: &Connection, txn_id: &str) -> Result<Vec<TxnChunkRow>, TxnError> {
    txns::txn_chunks(conn, txn_id).map_err(map_err)
}

/// The stored FSM state of one transaction row.
///
/// # Errors
///
/// [`TxnError::Catalog`] for a row whose state is not one of the seven
/// spellings, or a sqlite failure.
pub fn txn_state(conn: &Connection, txn_id: &str) -> Result<Option<TxnState>, TxnError> {
    Ok(txns::txn_state(conn, txn_id)
        .map_err(map_err)?
        .map(state_from_catalog))
}

/// Refuse when another non-terminal transaction already holds the one active
/// slot for `(file_key, new_generation)`.
///
/// # Errors
///
/// [`TxnError::ActiveTxnExists`] naming the transaction that holds the slot;
/// the catalog's key refusal for a file key it cannot hold.
pub fn check_active_uniqueness(
    conn: &Connection,
    file_key: &str,
    new_generation: u64,
    excluding_id: Option<&str>,
) -> Result<(), TxnError> {
    txns::check_active_uniqueness(conn, file_key, new_generation, excluding_id).map_err(map_err)
}

/// Advance one transaction row to `next`, validated against the stored state.
///
/// A state onto itself is a legal no-op and writes nothing.
///
/// # Errors
///
/// [`TxnError::UnknownTxn`] for an id with no row, [`TxnError::IllegalTransition`]
/// for an edge the FSM does not have, catalog/sqlite failures.
pub fn advance_txn(
    tx: &Transaction<'_>,
    txn_id: &str,
    next: TxnState,
    now_ms: u64,
) -> Result<TxnState, TxnError> {
    txns::advance_txn(tx, txn_id, state_to_catalog(next), now_ms)
        .map(state_from_catalog)
        .map_err(map_err)
}

/// Record COMMIT on one transaction row: `verify -> commit`, persisting the
/// manifest key, digest and size.
///
/// # Errors
///
/// As listed above, plus [`TxnError::UnknownTxn`], validation refusals and
/// catalog/sqlite failures.
pub fn mark_txn_commit(
    tx: &Transaction<'_>,
    txn_id: &str,
    manifest_key: &str,
    manifest_sha256: &str,
    size: u64,
    now_ms: u64,
) -> Result<(), TxnError> {
    txns::mark_txn_commit(tx, txn_id, manifest_key, manifest_sha256, size, now_ms).map_err(map_err)
}

/// Record COMMIT on one transaction row through its own `BEGIN IMMEDIATE`
/// transaction (the short catalog write of publish step 5c).
///
/// # Errors
///
/// As [`mark_txn_commit`], plus a sqlite failure opening/committing.
pub fn mark_txn_commit_in(
    catalog: &mut PoolCatalog,
    txn_id: &str,
    manifest_key: &str,
    manifest_sha256: &str,
    size: u64,
    now_ms: u64,
) -> Result<(), TxnError> {
    txns::mark_txn_commit_in(catalog, txn_id, manifest_key, manifest_sha256, size, now_ms)
        .map_err(map_err)
}

/// Record COMPLETE on one transaction row inside the caller's transaction.
///
/// Returns `Ok(true)` when the row moved to `complete`, `Ok(false)` when it was
/// already `complete` with the same manifest digest (a replay).
///
/// # Errors
///
/// [`TxnError::UnknownTxn`], [`TxnError::Aborted`],
/// [`TxnError::IllegalTransition`] when the row is not at `commit`,
/// [`TxnError::PreconditionFailed`] for a different manifest digest, the
/// catalog's key refusals, and sqlite failures.
pub fn mark_txn_complete(
    tx: &Transaction<'_>,
    txn_id: &str,
    manifest_key: &str,
    manifest_sha256: &str,
    control_etag: Option<&str>,
    now_ms: u64,
) -> Result<bool, TxnError> {
    let outcome = txns::mark_txn_complete(
        tx,
        txn_id,
        manifest_key,
        manifest_sha256,
        control_etag,
        now_ms,
    )
    .map_err(map_err)?;
    if outcome {
        crate::observe::committed();
    }
    Ok(outcome)
}

/// Abort one transaction row inside the caller's transaction: any non-terminal
/// state goes to `aborted`, terminal rows are left alone.
///
/// Returns `true` when the row moved.
///
/// # Errors
///
/// Catalog/sqlite failures.
pub fn abort_txn_tx(tx: &Transaction<'_>, txn_id: &str, now_ms: u64) -> Result<bool, TxnError> {
    let moved = txns::abort_txn_tx(tx, txn_id, now_ms).map_err(map_err)?;
    if moved {
        crate::observe::aborted();
    }
    Ok(moved)
}

/// Abort one transaction row in its own `BEGIN IMMEDIATE` transaction.
///
/// # Errors
///
/// Catalog/sqlite failures.
pub fn abort_txn(catalog: &mut PoolCatalog, txn_id: &str, now_ms: u64) -> Result<bool, TxnError> {
    let moved = txns::abort_txn(catalog, txn_id, now_ms).map_err(map_err)?;
    if moved {
        crate::observe::aborted();
    }
    Ok(moved)
}

/// Commit one generation and mark its transaction `complete` in the same
/// catalog transaction.
///
/// The two writes are one unit: `commit_generation` writes the file row, the
/// generation row, every ref and the `pool_state.seq` bump;
/// [`mark_txn_complete`] moves the transaction row from `commit` to `complete`.
/// An error from either rolls both back.
///
/// # Errors
///
/// [`TxnError::Conflict`] when the file moved to another generation,
/// [`TxnError::UnknownTxn`]/[`TxnError::Aborted`]/[`TxnError::IllegalTransition`]
/// for the transaction row, [`TxnError::Files`] for the other generation
/// refusals, and catalog/sqlite failures.
pub fn commit_transaction(
    catalog: &mut PoolCatalog,
    commit: GenerationCommit,
    txn: &TxnComplete<'_>,
) -> Result<CommitOutcome, TxnError> {
    let file_key = commit.file_key.clone();
    let complete = CatalogComplete {
        txn_id: txn.txn_id,
        control_etag: txn.control_etag,
        now_ms: txn.now_ms,
    };
    match txns::commit_transaction(catalog, commit, &complete) {
        Ok(outcome) => {
            if !outcome.replayed {
                crate::observe::committed();
            }
            Ok(outcome)
        }
        Err(TxnTableError::Files(FilesError::VersionConflict {
            expected, found, ..
        })) => Err(TxnError::Conflict {
            file_key,
            base: expected,
            current: found,
        }),
        Err(other) => Err(map_err(other)),
    }
}

fn map_err(error: TxnTableError) -> TxnError {
    match error {
        TxnTableError::Catalog(error) => TxnError::Catalog(error),
        TxnTableError::TxnExists { id } => TxnError::TxnExists { id },
        TxnTableError::ActiveTxnExists {
            file_key,
            new_generation,
            existing,
        } => TxnError::ActiveTxnExists {
            file_key,
            new_generation,
            existing,
        },
        TxnTableError::UnknownTxn { id } => TxnError::UnknownTxn { id },
        TxnTableError::IllegalTransition { from, to } => TxnError::IllegalTransition {
            from: state_from_catalog(from),
            to: state_from_catalog(to),
        },
        TxnTableError::Aborted { id } => TxnError::Aborted { id },
        TxnTableError::PreconditionFailed { reason } => TxnError::PreconditionFailed { reason },
        TxnTableError::OutOfRange { field, value } => TxnError::OutOfRange { field, value },
        TxnTableError::Files(error) => TxnError::Files(error),
    }
}

fn state_from_catalog(state: CatalogTxnState) -> TxnState {
    match state {
        CatalogTxnState::Prepare => TxnState::Prepare,
        CatalogTxnState::Generate => TxnState::Generate,
        CatalogTxnState::Upload => TxnState::Upload,
        CatalogTxnState::Verify => TxnState::Verify,
        CatalogTxnState::Commit => TxnState::Commit,
        CatalogTxnState::Complete => TxnState::Complete,
        CatalogTxnState::Aborted => TxnState::Aborted,
    }
}

fn state_to_catalog(state: TxnState) -> CatalogTxnState {
    match state {
        TxnState::Prepare => CatalogTxnState::Prepare,
        TxnState::Generate => CatalogTxnState::Generate,
        TxnState::Upload => CatalogTxnState::Upload,
        TxnState::Verify => CatalogTxnState::Verify,
        TxnState::Commit => CatalogTxnState::Commit,
        TxnState::Complete => CatalogTxnState::Complete,
        TxnState::Aborted => CatalogTxnState::Aborted,
    }
}

fn kind_to_catalog(kind: TxnKind) -> CatalogTxnKind {
    match kind {
        TxnKind::Put => CatalogTxnKind::Put,
        TxnKind::Multipart => CatalogTxnKind::Multipart,
        TxnKind::Delete => CatalogTxnKind::Delete,
        TxnKind::Copy => CatalogTxnKind::Copy,
    }
}
