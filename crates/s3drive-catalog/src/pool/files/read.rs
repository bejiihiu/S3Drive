//! Reads over the file tables: the file row (tombstone included), one committed
//! generation, its refs, and the GC reachability set.

use rusqlite::{Connection, params};

use crate::federation::model::shown;
use crate::federation::{FederationError, Result as CatalogResult};
use crate::pool::model::{ChunkId, ChunkRefRow, ChunkRow, FileRow, GenerationRow, validate_key};

/// The row of `chunk_files` for `file_key`, tombstone included.
///
/// A tombstone comes back rather than `None`: the caller has to tell "never
/// existed" from "deleted", and the two are different answers to a create.
///
/// # Errors
///
/// [`FederationError::InvalidKey`] for a key this catalog cannot hold,
/// sqlite failures, or [`FederationError::CorruptRow`] for a row this build
/// cannot interpret.
pub fn file_get(conn: &Connection, file_key: &str) -> CatalogResult<Option<FileRow>> {
    validate_key("file key", file_key)?;
    let mut statement = conn.prepare(
        "SELECT file_key, file_ref, generation, size, chunk_size, manifest_sha256, head_etag,
                state, created_at_ms, modified_at_ms, deleted_at_ms
           FROM chunk_files
          WHERE file_key = ?1",
    )?;
    let mut rows = statement.query(params![file_key])?;
    match rows.next()? {
        Some(row) => FileRow::from_row(row).map(Some),
        None => Ok(None),
    }
}

/// One generation row of a file, when it was committed.
///
/// # Errors
///
/// [`FederationError::InvalidKey`] for an unusable file key, sqlite failures,
/// or [`FederationError::CorruptRow`] for a row this build cannot interpret.
pub fn generation_get(
    conn: &Connection,
    file_key: &str,
    generation: u64,
) -> CatalogResult<Option<GenerationRow>> {
    validate_key("file key", file_key)?;
    let Ok(generation) = i64::try_from(generation) else {
        // a generation past i64 cannot have a row; the schema stores i64
        return Ok(None);
    };
    let mut statement = conn.prepare(
        "SELECT file_key, generation, manifest_key, manifest_sha256, size, chunk_size,
                chunk_count, parent_generation, created_at_ms
           FROM chunk_generations
          WHERE file_key = ?1 AND generation = ?2",
    )?;
    let mut rows = statement.query(params![file_key, generation])?;
    match rows.next()? {
        Some(row) => GenerationRow::from_row(row).map(Some),
        None => Ok(None),
    }
}

/// Every ref of one committed generation, in chunk order.
///
/// # Errors
///
/// [`FederationError::InvalidKey`] for an unusable file key, sqlite failures,
/// or [`FederationError::CorruptRow`] for a row this build cannot interpret.
pub fn refs_of_generation(
    conn: &Connection,
    file_key: &str,
    generation: u64,
) -> CatalogResult<Vec<ChunkRefRow>> {
    validate_key("file key", file_key)?;
    let Ok(generation) = i64::try_from(generation) else {
        return Ok(Vec::new());
    };
    let mut statement = conn.prepare(
        "SELECT file_key, generation, chunk_index, chunk_id, size, checksum, encoding,
                blocks_digest
           FROM chunk_refs
          WHERE file_key = ?1 AND generation = ?2
          ORDER BY chunk_index ASC",
    )?;
    let mut rows = statement.query(params![file_key, generation])?;
    let mut refs = Vec::new();
    while let Some(row) = rows.next()? {
        refs.push(ChunkRefRow::from_row(row)?);
    }
    Ok(refs)
}

/// The chunk ids the GC mark pass has to keep: the current generation of every
/// live file, active snapshot refs, non-terminal chunk transactions and open
/// uploads (design §5.8).
///
/// Older generations of a live file are not reachable on their own; a snapshot
/// pinning that generation is what makes them reachable.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] for a chunk id that is
/// not 64 lowercase hex.
pub fn reachable_chunks(conn: &Connection) -> CatalogResult<std::collections::HashSet<ChunkId>> {
    let mut reachable = std::collections::HashSet::new();
    collect_chunk_ids(
        conn,
        "chunk_refs",
        "SELECT r.chunk_id
           FROM chunk_refs r
           JOIN chunk_files f ON f.file_key = r.file_key AND f.generation = r.generation
          WHERE f.state = 'live'",
        &mut reachable,
    )?;
    collect_chunk_ids(
        conn,
        "chunk_snapshot_refs",
        "SELECT DISTINCT r.chunk_id
           FROM chunk_snapshot_refs s
           JOIN chunk_snapshots sn ON sn.id = s.snapshot_id
           JOIN chunk_refs r ON r.file_key = s.file_key AND r.generation = s.generation
          WHERE sn.state = 'active'",
        &mut reachable,
    )?;
    collect_chunk_ids(
        conn,
        "chunk_txn_chunks",
        "SELECT DISTINCT c.chunk_id
           FROM chunk_txn_chunks c
           JOIN chunk_transactions t ON t.id = c.txn_id
          WHERE t.state NOT IN ('complete', 'aborted')",
        &mut reachable,
    )?;
    collect_chunk_ids(
        conn,
        "chunk_upload_chunks",
        "SELECT DISTINCT c.chunk_id
           FROM chunk_upload_chunks c
           JOIN chunk_uploads u ON u.upload_id = c.upload_id
          WHERE u.state = 'open'",
        &mut reachable,
    )?;
    Ok(reachable)
}

/// Collect chunk ids from one reachability query, refusing a row whose id is not
/// 64 lowercase hex.
fn collect_chunk_ids(
    conn: &Connection,
    table: &'static str,
    sql: &str,
    into: &mut std::collections::HashSet<ChunkId>,
) -> CatalogResult<()> {
    let mut statement = conn.prepare(sql)?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let raw: String = row.get(0)?;
        let id = ChunkId::parse(&raw).map_err(|error| FederationError::CorruptRow {
            table,
            id: shown(&raw),
            reason: error.to_string(),
        })?;
        into.insert(id);
    }
    Ok(())
}

/// Read one `chunks` row directly, for the agreement check before a commit.
pub(super) fn chunk_row_of(conn: &Connection, id: &ChunkId) -> CatalogResult<Option<ChunkRow>> {
    let mut statement = conn.prepare(
        "SELECT id, size, checksum, encoding, copies, block_size, block_digests, ready,
                created_at_ms
           FROM chunks
          WHERE id = ?1",
    )?;
    let mut rows = statement.query(params![id.as_str()])?;
    match rows.next()? {
        Some(row) => ChunkRow::from_row(row).map(Some),
        None => Ok(None),
    }
}
