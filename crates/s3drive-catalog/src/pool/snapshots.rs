//! Snapshots: named pins over committed generations.
//!
//! A snapshot is a row in `chunk_snapshots` (active or being deleted) plus one
//! `chunk_snapshot_refs` row per pinned `(file_key, generation)`. GC keeps the
//! chunks those generations reference alive for as long as the ref exists, so
//! dropping a snapshot's refs is what eventually frees them (after the grace).
//!
//! ## The lifecycle
//!
//! ```text
//! create (active) ──► add refs ──► mark deleting ──► drop refs ──► delete row
//! ```
//!
//! `mark_deleting` is the crash-safe tombstone: the control-plane record is
//! removed before the row goes, so a half-deleted snapshot is visible as
//! `deleting` rather than as a live pin. `drop_refs` and `delete` are idempotent
//! enough to rerun; `delete` refuses an `active` snapshot (mark it first) and
//! answers `false` for one that is already gone.
//!
//! A ref only pins a generation that can still be restored: `check_generation_pin`
//! verifies that the generation row exists, that the manifest digest matches the
//! one recorded there, and that the refs, chunk rows and piece rows pinned
//! restore/verify insists on are complete and agree (GC prunes refs and deletes
//! chunks only from unpinned generations, so a swept generation is refused).
//! Repeats of the same ref are idempotent while a different generation under the
//! same file is a conflict.

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use uuid::Uuid;

use super::model::{
    FileRef, SnapshotRefRow, SnapshotRow, SnapshotState, validate_file_key, validate_hex64,
    validate_key,
};
use super::snapshot_pin::{PinCheckError, check_generation_complete};
use crate::pool::CatalogError;
use crate::pool::Result as CatalogResult;
use crate::pool::model::shown;

/// Everything the snapshot statements refuse, on top of the catalog's refusals.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    /// The catalog itself refused: sqlite, a bad key, a broken row.
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    /// A snapshot with this id already exists.
    #[error("snapshot {snapshot_id} already exists")]
    DuplicateSnapshot {
        /// The colliding id.
        snapshot_id: String,
    },
    /// A snapshot with this operator-visible name already exists.
    #[error("snapshot name {name} is already taken")]
    DuplicateName {
        /// The colliding name, escaped for a log line.
        name: String,
    },
    /// No snapshot with this id.
    #[error("snapshot {snapshot_id} does not exist")]
    UnknownSnapshot {
        /// The id that found nothing.
        snapshot_id: String,
    },
    /// The snapshot is being deleted and takes no new refs.
    #[error("snapshot {snapshot_id} is deleting and takes no new pins")]
    SnapshotDeleting {
        /// The snapshot being removed.
        snapshot_id: String,
    },
    /// A ref to generation 0: snapshots pin committed generations (>= 1).
    #[error("generation {generation} cannot be pinned; generations start at 1")]
    InvalidGeneration {
        /// What the caller asked for.
        generation: u64,
    },
    /// The generation is not in `chunk_generations` — an uncommitted generation
    /// cannot be pinned.
    #[error("{file_key} has no committed generation {generation}")]
    GenerationNotFound {
        /// The file whose generation was asked for.
        file_key: String,
        /// The generation number.
        generation: u64,
    },
    /// The generation exists but cannot be pinned: its refs were pruned, its
    /// chunks/pieces are gone or disagree with the generation row. Pinning it
    /// would make a strict restore/verify fail on a live snapshot.
    #[error("{file_key} generation {generation} cannot be pinned: {detail}")]
    GenerationIncomplete {
        /// The file whose generation was asked for.
        file_key: String,
        /// The generation number.
        generation: u64,
        /// What is missing or disagrees.
        detail: String,
    },
    /// The file row's `file_ref` is not `blake3(file_key)` (a tampered row).
    #[error(
        "file {file_key} is stored under file_ref {found}, which is not blake3 of the key (expected {expected})"
    )]
    FileRefNotDerived {
        /// The file in conflict, escaped for a log line.
        file_key: String,
        /// Reference stored on the file row.
        found: String,
        /// The one reference `blake3(file_key)` derives.
        expected: String,
    },
    /// The ref's manifest digest disagrees with the generation row.
    #[error(
        "{file_key} generation {generation} was committed with manifest {expected}, not {found}"
    )]
    ManifestMismatch {
        /// The file whose generation was asked for.
        file_key: String,
        /// The generation number.
        generation: u64,
        /// The digest the generation row records.
        expected: String,
        /// The digest the caller handed in.
        found: String,
    },
    /// The snapshot already pins this file at another generation or digest.
    #[error("snapshot {snapshot_id} already pins {file_key} differently")]
    RefConflict {
        /// The snapshot holding the other ref.
        snapshot_id: String,
        /// The file in conflict.
        file_key: String,
    },
    /// `snapshot_delete` was called on an active snapshot: mark it deleting first.
    #[error("snapshot {snapshot_id} is {state:?}; mark it deleting before deleting the row")]
    NotDeleting {
        /// The snapshot the caller asked to remove.
        snapshot_id: String,
        /// The state it holds.
        state: SnapshotState,
    },
    /// A `u64` that does not fit sqlite's signed 64-bit integer.
    #[error("{field} {value} does not fit the catalog's integer")]
    OutOfRange {
        /// Which argument it was.
        field: &'static str,
        /// The offending value.
        value: u64,
    },
}

impl From<rusqlite::Error> for SnapshotError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(CatalogError::Sqlite(error))
    }
}

impl SnapshotError {
    /// Does this failure mean "come back later" (a lock, not a verdict)?
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Catalog(error) => error.is_transient(),
            _ => false,
        }
    }
}

/// A fresh snapshot id (uuid4): the control-plane key and the `chunk_snapshots`
/// primary key both take it.
#[must_use]
pub fn new_snapshot_id() -> String {
    Uuid::new_v4().to_string()
}

/// A snapshot about to be recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSnapshot {
    /// Snapshot id (key-safe; [`new_snapshot_id`] mints one).
    pub id: String,
    /// Operator-visible name, unique when present.
    pub name: Option<String>,
    /// Control-plane key of the immutable snapshot record.
    pub record_key: String,
}

/// A generation about to be pinned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSnapshotRef {
    /// The pinned file.
    pub file_key: String,
    /// The pinned generation (must be committed and >= 1).
    pub generation: u64,
    /// SHA-256 of the pinned manifest (lowercase hex; must match the generation
    /// row).
    pub manifest_sha256: String,
}

// ---------------------------------------------------------------------------
// writing
// ---------------------------------------------------------------------------

/// Create one active snapshot.
///
/// # Errors
///
/// [`SnapshotError::DuplicateSnapshot`] for a taken id,
/// [`SnapshotError::DuplicateName`] for a taken name, the catalog's key refusals,
/// [`SnapshotError::OutOfRange`] for a timestamp that does not fit, sqlite
/// failures.
pub fn create_snapshot(
    tx: &Transaction<'_>,
    new: NewSnapshot,
    now_ms: u64,
) -> Result<SnapshotRow, SnapshotError> {
    validate_key("snapshot id", &new.id)?;
    if let Some(name) = &new.name {
        validate_key("snapshot name", name)?;
    }
    validate_key("record key", &new.record_key)?;
    if snapshot_get(tx, &new.id)?.is_some() {
        return Err(SnapshotError::DuplicateSnapshot {
            snapshot_id: new.id,
        });
    }
    if let Some(name) = &new.name
        && snapshot_find_by_name(tx, name)?.is_some()
    {
        return Err(SnapshotError::DuplicateName { name: shown(name) });
    }
    let now = stored("created_at_ms", now_ms)?;
    tx.execute(
        "INSERT INTO chunk_snapshots(id, name, state, record_key, created_at_ms)
         VALUES (?1, ?2, 'active', ?3, ?4)",
        params![new.id, new.name, new.record_key, now],
    )?;
    Ok(SnapshotRow {
        id: new.id,
        name: new.name,
        state: SnapshotState::Active,
        record_key: new.record_key,
        created_at_ms: now_ms,
    })
}

/// Check that generation `generation` of `file_key` may be pinned: it is a
/// committed generation whose manifest digest matches, and every ref, chunk
/// and piece row a pinned restore/verify insists on is still intact.
///
/// GC prunes refs of unreachable chunks from unpinned generations and deletes
/// the chunks themselves; such a generation must not enter a snapshot after
/// the fact. Zero-byte generations (no chunks, no refs) pass.
///
/// # Errors
///
/// [`SnapshotError::InvalidGeneration`], [`SnapshotError::GenerationNotFound`],
/// [`SnapshotError::FileRefNotDerived`], [`SnapshotError::ManifestMismatch`],
/// [`SnapshotError::GenerationIncomplete`], the catalog's key refusals, sqlite
/// failures.
pub fn check_generation_pin(
    conn: &Connection,
    file_key: &str,
    generation: u64,
    manifest_sha256: &str,
) -> Result<(), SnapshotError> {
    validate_file_key(file_key)?;
    validate_hex64("manifest_sha256", manifest_sha256)?;
    if generation == 0 {
        return Err(SnapshotError::InvalidGeneration { generation: 0 });
    }
    let generation_i64 = stored("generation", generation)?;
    let row: Option<(String, String, i64, i64)> = conn
        .query_row(
            "SELECT g.manifest_sha256, f.file_ref, g.chunk_count, g.size
               FROM chunk_generations g
               JOIN chunk_files f ON f.file_key = g.file_key
              WHERE g.file_key = ?1 AND g.generation = ?2",
            params![file_key, generation_i64],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    let Some((committed, stored_ref, chunk_count, size)) = row else {
        return Err(SnapshotError::GenerationNotFound {
            file_key: file_key.to_owned(),
            generation,
        });
    };
    let expected_ref = FileRef::of_key(file_key);
    if stored_ref != expected_ref.as_str() {
        return Err(SnapshotError::FileRefNotDerived {
            file_key: shown(file_key),
            found: stored_ref,
            expected: expected_ref.to_string(),
        });
    }
    if committed != manifest_sha256 {
        return Err(SnapshotError::ManifestMismatch {
            file_key: file_key.to_owned(),
            generation,
            expected: committed,
            found: manifest_sha256.to_owned(),
        });
    }
    let corrupt = |field: &str, value: i64| {
        SnapshotError::Catalog(CatalogError::CorruptRow {
            table: "chunk_generations",
            id: format!("{file_key}@{generation}"),
            reason: format!("negative {field}: {value}"),
        })
    };
    let chunk_count =
        u64::try_from(chunk_count).map_err(|_| corrupt("chunk_count", chunk_count))?;
    let size = u64::try_from(size).map_err(|_| corrupt("size", size))?;
    match check_generation_complete(conn, file_key, generation, chunk_count, size) {
        Ok(()) => Ok(()),
        Err(PinCheckError::Incomplete(detail)) => Err(SnapshotError::GenerationIncomplete {
            file_key: file_key.to_owned(),
            generation,
            detail,
        }),
        Err(PinCheckError::Catalog(error)) => Err(SnapshotError::Catalog(error)),
    }
}

/// Pin one committed generation into a snapshot.
///
/// Checks the snapshot exists and is active, and that the generation can be
/// pinned as-is (see [`check_generation_pin`]: committed, manifest digest
/// matches, refs/chunks/pieces complete). Repeating the identical ref is
/// idempotent; a different generation/digest for the same file is a conflict.
///
/// # Errors
///
/// [`SnapshotError::UnknownSnapshot`], [`SnapshotError::SnapshotDeleting`],
/// [`SnapshotError::InvalidGeneration`], [`SnapshotError::GenerationNotFound`],
/// [`SnapshotError::ManifestMismatch`], [`SnapshotError::GenerationIncomplete`],
/// [`SnapshotError::RefConflict`], the catalog's key refusals, sqlite failures.
pub fn snapshot_add_ref(
    tx: &Transaction<'_>,
    snapshot_id: &str,
    reference: NewSnapshotRef,
) -> Result<SnapshotRefRow, SnapshotError> {
    validate_key("snapshot id", snapshot_id)?;
    validate_file_key(&reference.file_key)?;
    validate_hex64("manifest_sha256", &reference.manifest_sha256)?;
    if reference.generation == 0 {
        return Err(SnapshotError::InvalidGeneration { generation: 0 });
    }
    let snapshot =
        snapshot_get(tx, snapshot_id)?.ok_or_else(|| SnapshotError::UnknownSnapshot {
            snapshot_id: snapshot_id.to_owned(),
        })?;
    if snapshot.state == SnapshotState::Deleting {
        return Err(SnapshotError::SnapshotDeleting {
            snapshot_id: snapshot_id.to_owned(),
        });
    }
    check_generation_pin(
        tx,
        &reference.file_key,
        reference.generation,
        &reference.manifest_sha256,
    )?;
    if let Some(existing) = snapshot_ref_get(tx, snapshot_id, &reference.file_key)? {
        let same = existing.generation == reference.generation
            && existing.manifest_sha256 == reference.manifest_sha256;
        if same {
            return Ok(existing);
        }
        return Err(SnapshotError::RefConflict {
            snapshot_id: snapshot_id.to_owned(),
            file_key: reference.file_key,
        });
    }
    tx.execute(
        "INSERT INTO chunk_snapshot_refs(snapshot_id, file_key, generation, manifest_sha256)
         VALUES (?1, ?2, ?3, ?4)",
        params![
            snapshot_id,
            reference.file_key,
            stored("generation", reference.generation)?,
            reference.manifest_sha256,
        ],
    )?;
    Ok(SnapshotRefRow {
        snapshot_id: snapshot_id.to_owned(),
        file_key: reference.file_key,
        generation: reference.generation,
        manifest_sha256: reference.manifest_sha256,
    })
}

/// Mark a snapshot as deleting. Idempotent: an already deleting snapshot comes
/// back unchanged.
///
/// # Errors
///
/// [`SnapshotError::UnknownSnapshot`], sqlite failures.
pub fn snapshot_mark_deleting(
    tx: &Transaction<'_>,
    snapshot_id: &str,
) -> Result<SnapshotRow, SnapshotError> {
    let row = snapshot_get(tx, snapshot_id)?.ok_or_else(|| SnapshotError::UnknownSnapshot {
        snapshot_id: snapshot_id.to_owned(),
    })?;
    if row.state == SnapshotState::Deleting {
        return Ok(row);
    }
    tx.execute(
        "UPDATE chunk_snapshots SET state = 'deleting' WHERE id = ?1",
        params![snapshot_id],
    )?;
    Ok(SnapshotRow {
        state: SnapshotState::Deleting,
        ..row
    })
}

/// Drop every ref of a snapshot, keeping the snapshot row itself. Returns how
/// many refs went.
///
/// # Errors
///
/// [`SnapshotError::UnknownSnapshot`], sqlite failures.
pub fn snapshot_drop_refs(tx: &Transaction<'_>, snapshot_id: &str) -> Result<u32, SnapshotError> {
    if snapshot_get(tx, snapshot_id)?.is_none() {
        return Err(SnapshotError::UnknownSnapshot {
            snapshot_id: snapshot_id.to_owned(),
        });
    }
    let dropped = tx.execute(
        "DELETE FROM chunk_snapshot_refs WHERE snapshot_id = ?1",
        params![snapshot_id],
    )?;
    Ok(u32::try_from(dropped).unwrap_or(u32::MAX))
}

/// Delete a snapshot row that was already marked deleting; its refs cascade.
/// Idempotent: `false` when the row was already gone.
///
/// # Errors
///
/// [`SnapshotError::NotDeleting`] for an active snapshot (mark it first), sqlite
/// failures.
pub fn snapshot_delete(tx: &Transaction<'_>, snapshot_id: &str) -> Result<bool, SnapshotError> {
    let Some(row) = snapshot_get(tx, snapshot_id)? else {
        return Ok(false);
    };
    if row.state != SnapshotState::Deleting {
        return Err(SnapshotError::NotDeleting {
            snapshot_id: snapshot_id.to_owned(),
            state: row.state,
        });
    }
    tx.execute(
        "DELETE FROM chunk_snapshots WHERE id = ?1",
        params![snapshot_id],
    )?;
    Ok(true)
}

// ---------------------------------------------------------------------------
// reading
// ---------------------------------------------------------------------------

/// One snapshot row, when the catalog holds it.
///
/// # Errors
///
/// sqlite failures, or [`CatalogError::CorruptRow`].
pub fn snapshot_get(conn: &Connection, id: &str) -> CatalogResult<Option<SnapshotRow>> {
    let mut statement = conn.prepare("SELECT * FROM chunk_snapshots WHERE id = ?1")?;
    let mut rows = statement.query(params![id])?;
    match rows.next()? {
        Some(row) => Ok(Some(SnapshotRow::from_row(row)?)),
        None => Ok(None),
    }
}

/// The snapshot with this operator-visible name, when one exists.
///
/// # Errors
///
/// sqlite failures, or [`CatalogError::CorruptRow`].
pub fn snapshot_find_by_name(conn: &Connection, name: &str) -> CatalogResult<Option<SnapshotRow>> {
    let mut statement = conn.prepare("SELECT * FROM chunk_snapshots WHERE name = ?1")?;
    let mut rows = statement.query(params![name])?;
    match rows.next()? {
        Some(row) => Ok(Some(SnapshotRow::from_row(row)?)),
        None => Ok(None),
    }
}

/// Every snapshot, oldest first.
///
/// # Errors
///
/// sqlite failures, or [`CatalogError::CorruptRow`].
pub fn snapshot_list(conn: &Connection) -> CatalogResult<Vec<SnapshotRow>> {
    let mut statement =
        conn.prepare("SELECT * FROM chunk_snapshots ORDER BY created_at_ms ASC, id ASC")?;
    let mut rows = statement.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(SnapshotRow::from_row(row)?);
    }
    Ok(out)
}

/// Every ref of one snapshot, in file-key order.
///
/// # Errors
///
/// sqlite failures, or [`CatalogError::CorruptRow`].
pub fn snapshot_refs(conn: &Connection, snapshot_id: &str) -> CatalogResult<Vec<SnapshotRefRow>> {
    let mut statement = conn.prepare(
        "SELECT * FROM chunk_snapshot_refs WHERE snapshot_id = ?1 ORDER BY file_key ASC",
    )?;
    let mut rows = statement.query(params![snapshot_id])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(SnapshotRefRow::from_row(row)?);
    }
    Ok(out)
}

/// One ref row, when the snapshot pins that file.
///
/// # Errors
///
/// sqlite failures, or [`CatalogError::CorruptRow`].
pub fn snapshot_ref_get(
    conn: &Connection,
    snapshot_id: &str,
    file_key: &str,
) -> CatalogResult<Option<SnapshotRefRow>> {
    let mut statement =
        conn.prepare("SELECT * FROM chunk_snapshot_refs WHERE snapshot_id = ?1 AND file_key = ?2")?;
    let mut rows = statement.query(params![snapshot_id, file_key])?;
    match rows.next()? {
        Some(row) => Ok(Some(SnapshotRefRow::from_row(row)?)),
        None => Ok(None),
    }
}

/// Every ref held by an **active** snapshot (deleting ones no longer pin
/// anything for GC): the reachability input for the mark phase.
///
/// # Errors
///
/// sqlite failures, or [`CatalogError::CorruptRow`].
pub fn active_snapshot_refs(conn: &Connection) -> CatalogResult<Vec<SnapshotRefRow>> {
    let mut statement = conn.prepare(
        "SELECT r.snapshot_id, r.file_key, r.generation, r.manifest_sha256
         FROM chunk_snapshot_refs r
         JOIN chunk_snapshots s ON s.id = r.snapshot_id
         WHERE s.state = 'active'
         ORDER BY r.snapshot_id ASC, r.file_key ASC",
    )?;
    let mut rows = statement.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(SnapshotRefRow::from_row(row)?);
    }
    Ok(out)
}

/// Is `(file_key, generation)` kept complete by a live file's current
/// generation or by a ref held by an active snapshot?
///
/// GC prunes the refs of unreachable chunks only from generations no live
/// file or active snapshot reads; restore/verify insists on every manifest ref
/// for a pinned generation. `live_files` yields `(file_key, generation)` for
/// each live file row and `pinned_refs` yields `(file_key, generation)` for
/// each ref of an active snapshot.
#[must_use]
pub fn generation_is_pinned<'a>(
    file_key: &str,
    generation: u64,
    live_files: impl IntoIterator<Item = (&'a str, u64)>,
    pinned_refs: impl IntoIterator<Item = (&'a str, u64)>,
) -> bool {
    live_files
        .into_iter()
        .any(|(key, current)| key == file_key && current == generation)
        || pinned_refs
            .into_iter()
            .any(|(key, pinned)| key == file_key && pinned == generation)
}

fn stored(field: &'static str, value: u64) -> Result<i64, SnapshotError> {
    i64::try_from(value).map_err(|_| SnapshotError::OutOfRange { field, value })
}
