//! Local catalog writes of a chunk transaction: opening its row at PREPARE,
//! advancing and aborting it against the stored FSM state, and the one
//! transaction that commits a generation and marks the transaction complete
//! together.
//!
//! The catalog's `pool` module owns row readers for `chunk_transactions` but
//! has no statement module for them yet (T7/T9 covered files/chunks/journal/
//! uploads, not transaction rows). Until a `pool::txns` module lands these
//! statements live here and ride the same `PoolCatalog::write_immediate` door;
//! the schema is the one in `federation/schema.rs` (v3), so moving them later
//! is a cut-and-paste, not a format change.
//!
//! ## One commit, one transaction
//!
//! [`commit_transaction`] runs `commit_generation` and the transaction row's
//! move to `complete` inside one `BEGIN IMMEDIATE` transaction. If either
//! refuses, neither lands: an unknown chunk or a moved generation rolls the
//! transaction row back to `commit` and the file row stays where it was.

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use s3drive_catalog::pool::model::{ChunkTxnRow, TxnChunkRow};
use s3drive_catalog::pool::{
    CommitOutcome, FilesError, GenerationCommit, PoolCatalog, commit_generation, validate_file_key,
    validate_hex64, validate_key,
};

use crate::errors::TxnError;
use crate::records::TxnState;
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
/// Refuses a second active transaction for the same `(file_key,
/// new_generation)` slot before the insert (the schema's partial unique index
/// `chunk_txn_one_active` is the backstop), and refuses a duplicate id.
///
/// # Errors
///
/// [`TxnError::ActiveTxnExists`] naming the transaction already holding the
/// slot, [`TxnError::TxnExists`] for a taken id, the start's own validation
/// refusals, and catalog/sqlite failures.
pub fn begin_txn(tx: &Transaction<'_>, start: &TxnStart) -> Result<(), TxnError> {
    start.validate()?;
    if txn_state(tx, &start.id)?.is_some() {
        return Err(TxnError::TxnExists {
            id: start.id.clone(),
        });
    }
    check_active_uniqueness(tx, &start.file_key, start.new_generation, Some(&start.id))?;
    let base = to_i64("base_generation", start.base_generation)?;
    let new = to_i64("new_generation", start.new_generation)?;
    let chunk_size = to_i64("chunk_size", start.chunk_size)?;
    let size = to_i64("size", start.size)?;
    let now = to_i64("created_at_ms", start.created_at_ms)?;
    tx.execute(
        "INSERT INTO chunk_transactions
            (id, kind, file_key, file_ref, upload_id, base_generation, new_generation,
             state, chunk_size, size, manifest_key, manifest_sha256, control_etag,
             detail, created_at_ms, touched_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'prepare', ?8, ?9, NULL, NULL, NULL, NULL, ?10, ?10)",
        params![
            start.id,
            start.kind.as_str(),
            start.file_key,
            start.file_ref.as_str(),
            start.upload_id,
            base,
            new,
            chunk_size,
            size,
            now,
        ],
    )?;
    Ok(())
}

/// One `chunk_transactions` row, read through the catalog's row mapper.
///
/// # Errors
///
/// [`TxnError::Catalog`] for a row this build cannot interpret or a sqlite
/// failure.
pub fn txn_get(conn: &Connection, txn_id: &str) -> Result<Option<ChunkTxnRow>, TxnError> {
    let mut statement = conn.prepare("SELECT * FROM chunk_transactions WHERE id = ?1")?;
    let mut rows = statement.query(params![txn_id])?;
    match rows.next()? {
        Some(row) => Ok(Some(ChunkTxnRow::from_row(row)?)),
        None => Ok(None),
    }
}

/// Ids of every non-terminal transaction row, oldest first, capped at `limit`.
///
/// Recovery walks these; a row whose state text is not one of the seven
/// spellings still shows up here (sqlite's `NOT IN` keeps it) and is then
/// reported by [`txn_get`] as a corrupt row instead of vanishing from recovery.
///
/// # Errors
///
/// sqlite failures.
pub fn open_txn_ids(conn: &Connection, limit: usize) -> Result<Vec<String>, TxnError> {
    let limit = i64::try_from(limit.max(1)).unwrap_or(i64::MAX);
    let mut statement = conn.prepare(
        "SELECT id FROM chunk_transactions
          WHERE state NOT IN ('complete', 'aborted')
          ORDER BY created_at_ms ASC, id ASC
          LIMIT ?1",
    )?;
    let mut rows = statement.query(params![limit])?;
    let mut ids = Vec::new();
    while let Some(row) = rows.next()? {
        ids.push(row.get(0)?);
    }
    Ok(ids)
}

/// The most recently touched complete transaction rows, newest first.
///
/// The journal debt pass uses this to find the commits whose `file-commit`
/// record never reached the control chain when no open control record remains.
///
/// # Errors
///
/// sqlite failures or a corrupt row.
pub fn recent_complete_txns(conn: &Connection, limit: usize) -> Result<Vec<ChunkTxnRow>, TxnError> {
    let limit = i64::try_from(limit.max(1)).unwrap_or(i64::MAX);
    let mut statement = conn.prepare(
        "SELECT * FROM chunk_transactions
          WHERE state = 'complete'
          ORDER BY touched_at_ms DESC, id DESC
          LIMIT ?1",
    )?;
    let mut rows = statement.query(params![limit])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(ChunkTxnRow::from_row(row)?);
    }
    Ok(out)
}

/// The planned chunks of one transaction, in chunk order.
///
/// # Errors
///
/// sqlite failures or a corrupt row.
pub fn txn_chunks(conn: &Connection, txn_id: &str) -> Result<Vec<TxnChunkRow>, TxnError> {
    let mut statement =
        conn.prepare("SELECT * FROM chunk_txn_chunks WHERE txn_id = ?1 ORDER BY chunk_index ASC")?;
    let mut rows = statement.query(params![txn_id])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(TxnChunkRow::from_row(row)?);
    }
    Ok(out)
}

/// The stored FSM state of one transaction row.
///
/// # Errors
///
/// [`TxnError::Catalog`] for a row whose state is not one of the seven
/// spellings, or a sqlite failure.
pub fn txn_state(conn: &Connection, txn_id: &str) -> Result<Option<TxnState>, TxnError> {
    let stored: Option<String> = conn
        .query_row(
            "SELECT state FROM chunk_transactions WHERE id = ?1",
            params![txn_id],
            |row| row.get(0),
        )
        .optional()?;
    stored.map(|text| parse_state(txn_id, &text)).transpose()
}

/// Refuse when another non-terminal transaction already holds the one active
/// slot for `(file_key, new_generation)`.
///
/// Terminal rows (`complete`, `aborted`) do not hold the slot, so the next
/// attempt at the same generation can open after an abort.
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
    validate_file_key(file_key)?;
    let new = to_i64("new_generation", new_generation)?;
    let exclude = excluding_id.unwrap_or("");
    let existing: Option<String> = conn
        .query_row(
            "SELECT id FROM chunk_transactions
              WHERE file_key = ?1 AND new_generation = ?2
                AND state NOT IN ('complete', 'aborted') AND id != ?3
              LIMIT 1",
            params![file_key, new, exclude],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(existing) = existing {
        return Err(TxnError::ActiveTxnExists {
            file_key: file_key.to_owned(),
            new_generation,
            existing,
        });
    }
    Ok(())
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
    let current = txn_state(tx, txn_id)?.ok_or_else(|| TxnError::UnknownTxn {
        id: txn_id.to_owned(),
    })?;
    let reached = current.advance(next)?;
    if reached != current {
        let now = to_i64("now_ms", now_ms)?;
        tx.execute(
            "UPDATE chunk_transactions SET state = ?2, touched_at_ms = ?3 WHERE id = ?1",
            params![txn_id, reached.as_str(), now],
        )?;
    }
    Ok(reached)
}

/// Record COMMIT on one transaction row: `verify -> commit`, persisting the
/// manifest key, digest and size.
///
/// A row already at `commit` is fine (idempotent retry) as long as it names
/// the same manifest digest; a row already `complete` with the same digest is
/// a replay and writes nothing. Any other state is refused: an aborted row is
/// [`TxnError::Aborted`], a row still in PREPARE/GENERATE/UPLOAD is an
/// [`TxnError::IllegalTransition`].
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
    validate_key("manifest key", manifest_key)?;
    validate_hex64("manifest_sha256", manifest_sha256)?;
    let (state, stored_sha) = read_state_and_sha(tx, txn_id)?;
    match state {
        TxnState::Aborted => Err(TxnError::Aborted {
            id: txn_id.to_owned(),
        }),
        TxnState::Complete => check_sha(txn_id, stored_sha.as_deref(), manifest_sha256),
        TxnState::Verify | TxnState::Commit => {
            if let Some(stored) = stored_sha.as_deref()
                && stored != manifest_sha256
            {
                return Err(TxnError::PreconditionFailed {
                    reason: format!(
                        "transaction {txn_id} already names manifest {stored}, not {manifest_sha256}"
                    ),
                });
            }
            let reached = state.advance(TxnState::Commit)?;
            let now = to_i64("now_ms", now_ms)?;
            let size = to_i64("size", size)?;
            tx.execute(
                "UPDATE chunk_transactions
                    SET state = ?2, manifest_key = ?3, manifest_sha256 = ?4, size = ?5,
                        touched_at_ms = ?6
                  WHERE id = ?1",
                params![
                    txn_id,
                    reached.as_str(),
                    manifest_key,
                    manifest_sha256,
                    size,
                    now
                ],
            )?;
            Ok(())
        }
        other => {
            // Prepare / Generate / Upload: commit does not follow those
            let _ = other.advance(TxnState::Commit)?;
            Ok(())
        }
    }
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
    catalog.write_immediate(|tx| {
        mark_txn_commit(tx, txn_id, manifest_key, manifest_sha256, size, now_ms)
    })
}

/// Record COMPLETE on one transaction row inside the caller's transaction.
///
/// Returns `Ok(true)` when the row moved to `complete`, `Ok(false)` when it
/// was already `complete` with the same manifest digest (a replay).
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
    validate_key("manifest key", manifest_key)?;
    validate_hex64("manifest_sha256", manifest_sha256)?;
    if let Some(etag) = control_etag {
        validate_key("control etag", etag)?;
    }
    let (state, stored_sha) = read_state_and_sha(tx, txn_id)?;
    match state {
        TxnState::Aborted => Err(TxnError::Aborted {
            id: txn_id.to_owned(),
        }),
        TxnState::Complete => {
            check_sha(txn_id, stored_sha.as_deref(), manifest_sha256)?;
            Ok(false)
        }
        TxnState::Commit => {
            if let Some(stored) = stored_sha.as_deref()
                && stored != manifest_sha256
            {
                return Err(TxnError::PreconditionFailed {
                    reason: format!(
                        "transaction {txn_id} already names manifest {stored}, not {manifest_sha256}"
                    ),
                });
            }
            let reached = state.advance(TxnState::Complete)?;
            let now = to_i64("now_ms", now_ms)?;
            tx.execute(
                "UPDATE chunk_transactions
                    SET state = ?2, manifest_key = ?3, manifest_sha256 = ?4,
                        control_etag = COALESCE(?5, control_etag), touched_at_ms = ?6
                  WHERE id = ?1",
                params![
                    txn_id,
                    reached.as_str(),
                    manifest_key,
                    manifest_sha256,
                    control_etag,
                    now
                ],
            )?;
            Ok(true)
        }
        other => {
            let _ = other.advance(TxnState::Complete)?;
            Ok(false)
        }
    }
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
    let Some(state) = txn_state(tx, txn_id)? else {
        return Ok(false);
    };
    if state.is_terminal() {
        return Ok(false);
    }
    let reached = state.advance(TxnState::Aborted)?;
    let now = to_i64("now_ms", now_ms)?;
    let changed = tx.execute(
        "UPDATE chunk_transactions
            SET state = ?2, touched_at_ms = ?3
          WHERE id = ?1 AND state NOT IN ('complete', 'aborted')",
        params![txn_id, reached.as_str(), now],
    )?;
    Ok(changed == 1)
}

/// Abort one transaction row in its own `BEGIN IMMEDIATE` transaction.
///
/// # Errors
///
/// Catalog/sqlite failures.
pub fn abort_txn(catalog: &mut PoolCatalog, txn_id: &str, now_ms: u64) -> Result<bool, TxnError> {
    catalog.write_immediate(|tx| abort_txn_tx(tx, txn_id, now_ms))
}

/// Commit one generation and mark its transaction `complete` in the same
/// catalog transaction.
///
/// The two writes are one unit: `commit_generation` writes the file row, the
/// generation row, every ref and the `pool_state.seq` bump;
/// [`mark_txn_complete`] moves the transaction row from `commit` to `complete`.
/// An error from either rolls both back. A replay (the row already at
/// `base + 1` with the same manifest and refs, the transaction already
/// `complete`) answers `CommitOutcome { replayed: true, .. }` and writes
/// nothing.
///
/// # Errors
///
/// [`TxnError::Conflict`] when the file moved to another generation,
/// [`TxnError::UnknownTxn`]/[`TxnError::Aborted`]/[`TxnError::IllegalTransition`]
/// for the transaction row, [`TxnError::Files`] for the other generation
/// refusals (missing chunk row, mismatched ref, tombstone condition), and
/// catalog/sqlite failures.
pub fn commit_transaction(
    catalog: &mut PoolCatalog,
    commit: GenerationCommit,
    txn: &TxnComplete<'_>,
) -> Result<CommitOutcome, TxnError> {
    let manifest_key = commit.manifest_key.clone();
    let manifest_sha256 = commit.manifest_sha256.clone();
    let file_key = commit.file_key.clone();
    catalog.write_immediate(move |tx| -> Result<CommitOutcome, TxnError> {
        mark_txn_complete(
            tx,
            txn.txn_id,
            &manifest_key,
            &manifest_sha256,
            txn.control_etag,
            txn.now_ms,
        )?;
        match commit_generation(tx, commit) {
            Ok(outcome) => Ok(outcome),
            Err(FilesError::VersionConflict {
                expected, found, ..
            }) => Err(TxnError::Conflict {
                file_key,
                base: expected,
                current: found,
            }),
            Err(other) => Err(TxnError::Files(other)),
        }
    })
}

fn read_state_and_sha(
    conn: &Connection,
    txn_id: &str,
) -> Result<(TxnState, Option<String>), TxnError> {
    let row: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT state, manifest_sha256 FROM chunk_transactions WHERE id = ?1",
            params![txn_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let (state, sha) = row.ok_or_else(|| TxnError::UnknownTxn {
        id: txn_id.to_owned(),
    })?;
    Ok((parse_state(txn_id, &state)?, sha))
}

fn check_sha(txn_id: &str, stored: Option<&str>, given: &str) -> Result<(), TxnError> {
    match stored {
        Some(sha) if sha == given => Ok(()),
        Some(sha) => Err(TxnError::PreconditionFailed {
            reason: format!("transaction {txn_id} already names manifest {sha}, not {given}"),
        }),
        None => Err(TxnError::PreconditionFailed {
            reason: format!("transaction {txn_id} is complete but names no manifest"),
        }),
    }
}

fn parse_state(txn_id: &str, text: &str) -> Result<TxnState, TxnError> {
    let states = [
        TxnState::Prepare,
        TxnState::Generate,
        TxnState::Upload,
        TxnState::Verify,
        TxnState::Commit,
        TxnState::Complete,
        TxnState::Aborted,
    ];
    states
        .into_iter()
        .find(|state| state.as_str() == text)
        .ok_or_else(|| {
            TxnError::Catalog(s3drive_catalog::pool::FederationError::CorruptRow {
                table: "chunk_transactions",
                id: txn_id.to_owned(),
                reason: format!("unknown transaction state {text:?}"),
            })
        })
}

fn to_i64(field: &'static str, value: u64) -> Result<i64, TxnError> {
    i64::try_from(value).map_err(|_| TxnError::OutOfRange { field, value })
}
