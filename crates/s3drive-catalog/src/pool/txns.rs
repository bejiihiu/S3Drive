//! The `chunk_transactions` and `chunk_txn_chunks` statements: opening a
//! transaction row at PREPARE, advancing and aborting it against the stored
//! FSM state, and the one transaction that commits a generation and marks the
//! transaction complete together.
//!
//! The transaction engine in `s3drive-transaction` calls these doors; the SQL
//! lives here so the catalog owns every statement about its own tables.

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::db::PoolCatalog;
use super::error::CatalogError;
use super::files::{CommitOutcome, FilesError, GenerationCommit, commit_generation};
use super::model::{ChunkTxnRow, FileRef, TxnChunkRow, TxnKind, TxnState, validate_file_key};
use super::model::{validate_hex64, validate_key};

/// Everything the transaction statements can refuse on top of the catalog's own
/// errors.
#[derive(Debug, thiserror::Error)]
pub enum TxnTableError {
    /// The catalog itself refused: sqlite trouble, a bad key, a broken row.
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    /// A `chunk_transactions` row with this id already exists.
    #[error("transaction {id} already exists")]
    TxnExists {
        /// The id that is taken.
        id: String,
    },
    /// Another transaction already holds the one active slot for this file
    /// generation (`chunk_txn_one_active`).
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
    /// No transaction with this id is recorded.
    #[error("transaction {id} is not recorded")]
    UnknownTxn {
        /// The id that was looked up.
        id: String,
    },
    /// The FSM has no edge from `from` to `to`.
    #[error("illegal transaction transition {from:?} -> {to:?}")]
    IllegalTransition {
        /// Where the transaction is.
        from: TxnState,
        /// Where it was asked to go.
        to: TxnState,
    },
    /// The transaction was aborted and cannot be driven further.
    #[error("transaction {id} is aborted")]
    Aborted {
        /// The aborted transaction.
        id: String,
    },
    /// A stored row or an argument contradicts the request.
    #[error("precondition failed: {reason}")]
    PreconditionFailed {
        /// What did not add up.
        reason: String,
    },
    /// A `u64` argument that does not fit sqlite's signed 64-bit integer.
    #[error("{field} {value} does not fit the catalog's integer")]
    OutOfRange {
        /// Which argument it was.
        field: &'static str,
        /// The offending value.
        value: u64,
    },
    /// The generation commit refused.
    #[error(transparent)]
    Files(#[from] FilesError),
}

impl From<rusqlite::Error> for TxnTableError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(CatalogError::from(error))
    }
}

/// The row a [`begin_txn`] call inserts at PREPARE.
#[derive(Debug, Clone, Copy)]
pub struct NewTxnStart<'a> {
    /// Transaction id (uuid v7 from the engine).
    pub id: &'a str,
    /// What kind of commit this is.
    pub kind: TxnKind,
    /// Logical file key the transaction commits.
    pub file_key: &'a str,
    /// `blake3(file_key)` name of the file.
    pub file_ref: &'a FileRef,
    /// Multipart upload id, when the transaction belongs to one.
    pub upload_id: Option<&'a str>,
    /// Generation the commit expects to replace.
    pub base_generation: u64,
    /// Generation the commit creates; must be `base_generation + 1`.
    pub new_generation: u64,
    /// Chunk size of the planned layout.
    pub chunk_size: u64,
    /// Logical size being committed.
    pub size: u64,
    /// When the row was opened, ms since the Unix epoch.
    pub created_at_ms: u64,
}

/// What the local generation commit writes over the transaction row alongside
/// `commit_generation`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnComplete<'a> {
    /// The transaction the generation belongs to.
    pub txn_id: &'a str,
    /// The etag the control head landed at, when the head publish reported one.
    pub control_etag: Option<&'a str>,
    /// When the commit happened, ms since the Unix epoch.
    pub now_ms: u64,
}

/// Is `next` a legal move from `from`? The happy path step by step, any
/// non-terminal state to `aborted`, and a state onto itself (idempotent retry).
#[must_use]
pub const fn can_transition(from: TxnState, next: TxnState) -> bool {
    match (from, next) {
        (TxnState::Complete, TxnState::Complete) | (TxnState::Aborted, TxnState::Aborted) => true,
        (TxnState::Complete | TxnState::Aborted, _) => false,
        (_, TxnState::Aborted) => true,
        (TxnState::Prepare, TxnState::Prepare)
        | (TxnState::Generate, TxnState::Generate)
        | (TxnState::Upload, TxnState::Upload)
        | (TxnState::Verify, TxnState::Verify)
        | (TxnState::Commit, TxnState::Commit)
        | (TxnState::Prepare, TxnState::Generate)
        | (TxnState::Generate, TxnState::Upload)
        | (TxnState::Upload, TxnState::Verify)
        | (TxnState::Verify, TxnState::Commit)
        | (TxnState::Commit, TxnState::Complete) => true,
        _ => false,
    }
}

/// Move `from` to `next`, refusing every edge [`can_transition`] refuses.
///
/// # Errors
///
/// [`TxnTableError::IllegalTransition`] naming both ends.
pub fn advance_state(from: TxnState, next: TxnState) -> Result<TxnState, TxnTableError> {
    if can_transition(from, next) {
        Ok(next)
    } else {
        Err(TxnTableError::IllegalTransition { from, to: next })
    }
}

/// Open a `chunk_transactions` row at PREPARE.
///
/// Refuses a second active transaction for the same `(file_key,
/// new_generation)` slot before the insert, and refuses a duplicate id.
///
/// # Errors
///
/// [`TxnTableError::TxnExists`], [`TxnTableError::ActiveTxnExists`], catalog
/// key/value refusals and sqlite failures.
pub fn begin_txn(tx: &Transaction<'_>, start: &NewTxnStart<'_>) -> Result<(), TxnTableError> {
    validate_file_key(start.file_key)?;
    if start.new_generation != start.base_generation.saturating_add(1) {
        return Err(TxnTableError::PreconditionFailed {
            reason: format!(
                "new_generation {} is not base_generation {} + 1",
                start.new_generation, start.base_generation
            ),
        });
    }
    if txn_state(tx, start.id)?.is_some() {
        return Err(TxnTableError::TxnExists {
            id: start.id.to_owned(),
        });
    }
    check_active_uniqueness(tx, start.file_key, start.new_generation, Some(start.id))?;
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
/// [`TxnTableError::Catalog`] for a row this build cannot interpret or a sqlite
/// failure.
pub fn txn_get(conn: &Connection, txn_id: &str) -> Result<Option<ChunkTxnRow>, TxnTableError> {
    let mut statement = conn.prepare("SELECT * FROM chunk_transactions WHERE id = ?1")?;
    let mut rows = statement.query(params![txn_id])?;
    match rows.next()? {
        Some(row) => Ok(Some(ChunkTxnRow::from_row(row)?)),
        None => Ok(None),
    }
}

/// Ids of every non-terminal transaction row, oldest first, capped at `limit`.
///
/// # Errors
///
/// sqlite failures.
pub fn open_txn_ids(conn: &Connection, limit: usize) -> Result<Vec<String>, TxnTableError> {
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
/// # Errors
///
/// sqlite failures or a corrupt row.
pub fn recent_complete_txns(
    conn: &Connection,
    limit: usize,
) -> Result<Vec<ChunkTxnRow>, TxnTableError> {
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
pub fn txn_chunks(conn: &Connection, txn_id: &str) -> Result<Vec<TxnChunkRow>, TxnTableError> {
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
/// [`TxnTableError::Catalog`] for a row whose state is not one of the seven
/// spellings, or a sqlite failure.
pub fn txn_state(conn: &Connection, txn_id: &str) -> Result<Option<TxnState>, TxnTableError> {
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
/// # Errors
///
/// [`TxnTableError::ActiveTxnExists`] naming the transaction that holds the slot;
/// the catalog's key refusal for a file key it cannot hold.
pub fn check_active_uniqueness(
    conn: &Connection,
    file_key: &str,
    new_generation: u64,
    excluding_id: Option<&str>,
) -> Result<(), TxnTableError> {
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
        return Err(TxnTableError::ActiveTxnExists {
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
/// [`TxnTableError::UnknownTxn`], [`TxnTableError::IllegalTransition`],
/// catalog/sqlite failures.
pub fn advance_txn(
    tx: &Transaction<'_>,
    txn_id: &str,
    next: TxnState,
    now_ms: u64,
) -> Result<TxnState, TxnTableError> {
    let current = txn_state(tx, txn_id)?.ok_or_else(|| TxnTableError::UnknownTxn {
        id: txn_id.to_owned(),
    })?;
    let reached = advance_state(current, next)?;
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
/// # Errors
///
/// As listed above, plus [`TxnTableError::UnknownTxn`], validation refusals and
/// catalog/sqlite failures.
pub fn mark_txn_commit(
    tx: &Transaction<'_>,
    txn_id: &str,
    manifest_key: &str,
    manifest_sha256: &str,
    size: u64,
    now_ms: u64,
) -> Result<(), TxnTableError> {
    validate_key("manifest key", manifest_key)?;
    validate_hex64("manifest_sha256", manifest_sha256)?;
    let (state, stored_sha) = read_state_and_sha(tx, txn_id)?;
    match state {
        TxnState::Aborted => Err(TxnTableError::Aborted {
            id: txn_id.to_owned(),
        }),
        TxnState::Complete => check_sha(txn_id, stored_sha.as_deref(), manifest_sha256),
        TxnState::Verify | TxnState::Commit => {
            if let Some(stored) = stored_sha.as_deref()
                && stored != manifest_sha256
            {
                return Err(TxnTableError::PreconditionFailed {
                    reason: format!(
                        "transaction {txn_id} already names manifest {stored}, not {manifest_sha256}"
                    ),
                });
            }
            let reached = advance_state(state, TxnState::Commit)?;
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
            let _ = advance_state(other, TxnState::Commit)?;
            Ok(())
        }
    }
}

/// Record COMMIT on one transaction row through its own `BEGIN IMMEDIATE`
/// transaction.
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
) -> Result<(), TxnTableError> {
    catalog.write_immediate(|tx| {
        mark_txn_commit(tx, txn_id, manifest_key, manifest_sha256, size, now_ms)
    })
}

/// Record COMPLETE on one transaction row inside the caller's transaction.
///
/// Returns `Ok(true)` when the row moved to `complete`, `Ok(false)` when it was
/// already `complete` with the same manifest digest (a replay).
///
/// # Errors
///
/// [`TxnTableError::UnknownTxn`], [`TxnTableError::Aborted`],
/// [`TxnTableError::IllegalTransition`], [`TxnTableError::PreconditionFailed`],
/// the catalog's key refusals, and sqlite failures.
pub fn mark_txn_complete(
    tx: &Transaction<'_>,
    txn_id: &str,
    manifest_key: &str,
    manifest_sha256: &str,
    control_etag: Option<&str>,
    now_ms: u64,
) -> Result<bool, TxnTableError> {
    validate_key("manifest key", manifest_key)?;
    validate_hex64("manifest_sha256", manifest_sha256)?;
    if let Some(etag) = control_etag {
        validate_key("control etag", etag)?;
    }
    let (state, stored_sha) = read_state_and_sha(tx, txn_id)?;
    match state {
        TxnState::Aborted => Err(TxnTableError::Aborted {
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
                return Err(TxnTableError::PreconditionFailed {
                    reason: format!(
                        "transaction {txn_id} already names manifest {stored}, not {manifest_sha256}"
                    ),
                });
            }
            let reached = advance_state(state, TxnState::Complete)?;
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
            let _ = advance_state(other, TxnState::Complete)?;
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
pub fn abort_txn_tx(
    tx: &Transaction<'_>,
    txn_id: &str,
    now_ms: u64,
) -> Result<bool, TxnTableError> {
    let Some(state) = txn_state(tx, txn_id)? else {
        return Ok(false);
    };
    if state.is_terminal() {
        return Ok(false);
    }
    let reached = advance_state(state, TxnState::Aborted)?;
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
pub fn abort_txn(
    catalog: &mut PoolCatalog,
    txn_id: &str,
    now_ms: u64,
) -> Result<bool, TxnTableError> {
    catalog.write_immediate(|tx| abort_txn_tx(tx, txn_id, now_ms))
}

/// Commit one generation and mark its transaction `complete` in the same
/// catalog transaction.
///
/// The two writes are one unit; an error from either rolls both back. A replay
/// answers `CommitOutcome { replayed: true, .. }` and writes nothing.
///
/// # Errors
///
/// [`TxnTableError::UnknownTxn`]/[`TxnTableError::Aborted`]/
/// [`TxnTableError::IllegalTransition`] for the transaction row,
/// [`TxnTableError::Files`] for generation refusals, and catalog/sqlite failures.
pub fn commit_transaction(
    catalog: &mut PoolCatalog,
    commit: GenerationCommit,
    txn: &TxnComplete<'_>,
) -> Result<CommitOutcome, TxnTableError> {
    let manifest_key = commit.manifest_key.clone();
    let manifest_sha256 = commit.manifest_sha256.clone();
    catalog.write_immediate(move |tx| -> Result<CommitOutcome, TxnTableError> {
        mark_txn_complete(
            tx,
            txn.txn_id,
            &manifest_key,
            &manifest_sha256,
            txn.control_etag,
            txn.now_ms,
        )?;
        Ok(commit_generation(tx, commit)?)
    })
}

fn read_state_and_sha(
    conn: &Connection,
    txn_id: &str,
) -> Result<(TxnState, Option<String>), TxnTableError> {
    let row: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT state, manifest_sha256 FROM chunk_transactions WHERE id = ?1",
            params![txn_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let (state, sha) = row.ok_or_else(|| TxnTableError::UnknownTxn {
        id: txn_id.to_owned(),
    })?;
    Ok((parse_state(txn_id, &state)?, sha))
}

fn check_sha(txn_id: &str, stored: Option<&str>, given: &str) -> Result<(), TxnTableError> {
    match stored {
        Some(sha) if sha == given => Ok(()),
        Some(sha) => Err(TxnTableError::PreconditionFailed {
            reason: format!("transaction {txn_id} already names manifest {sha}, not {given}"),
        }),
        None => Err(TxnTableError::PreconditionFailed {
            reason: format!("transaction {txn_id} is complete but names no manifest"),
        }),
    }
}

fn parse_state(txn_id: &str, text: &str) -> Result<TxnState, TxnTableError> {
    TxnState::from_db(text).ok_or_else(|| {
        CatalogError::CorruptRow {
            table: "chunk_transactions",
            id: txn_id.to_owned(),
            reason: format!("unknown transaction state {text:?}"),
        }
        .into()
    })
}

fn to_i64(field: &'static str, value: u64) -> Result<i64, TxnTableError> {
    i64::try_from(value).map_err(|_| TxnTableError::OutOfRange { field, value })
}
