//! The catalog snapshot a verify pass walks: files, generations, refs, chunks
//! with their pieces, snapshots, capacities and declared member domains.

use std::collections::BTreeMap;

use s3drive_catalog::pool::model::{FileState, GenerationRow, SnapshotRow, SnapshotState};
use s3drive_catalog::pool::snapshots::{
    generation_is_pinned as pinned_generation, snapshot_list, snapshot_refs as snapshot_refs_of,
};
use s3drive_catalog::pool::{ChunkRefRow, FileRow};

use crate::engine::pool::Assembly;
use crate::error::CliError;
use crate::pool::store;

pub(super) struct CatalogState {
    pub(super) files: Vec<FileRow>,
    pub(super) generations: Vec<GenerationRow>,
    pub(super) refs: Vec<ChunkRefRow>,
    pub(super) chunks: Vec<store::ChunkWithPieces>,
    pub(super) snapshots: Vec<SnapshotRow>,
    pub(super) snapshot_refs: Vec<s3drive_catalog::pool::SnapshotRefRow>,
    pub(super) capacities: Vec<s3drive_catalog::pool::ledger::MemberCapacityRow>,
    pub(super) member_domains: BTreeMap<String, String>,
}

impl CatalogState {
    pub(super) fn read(assembly: &Assembly) -> Result<Self, CliError> {
        let guard = assembly
            .catalog()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (files, generations, refs, snapshots, snapshot_refs, capacities) = guard
            .read_with(|conn| -> Result<_, CliError> {
                let files = read_rows(conn, "SELECT * FROM chunk_files ORDER BY file_key ASC", FileRow::from_row)?;
                let generations = read_rows(
                    conn,
                    "SELECT * FROM chunk_generations ORDER BY file_key ASC, generation ASC",
                    GenerationRow::from_row,
                )?;
                let refs = read_rows(
                    conn,
                    "SELECT * FROM chunk_refs ORDER BY file_key ASC, generation ASC, chunk_index ASC",
                    ChunkRefRow::from_row,
                )?;
                let snapshots = snapshot_list(conn)
                    .map_err(|error| CliError::integrity(format!("the pool catalog: {error}")))?;
                let mut ref_rows = Vec::new();
                for snapshot in &snapshots {
                    let mut rows = snapshot_refs_of(conn, &snapshot.id)
                        .map_err(|error| CliError::integrity(format!("the pool catalog: {error}")))?;
                    ref_rows.append(&mut rows);
                }
                let capacities =
                    s3drive_catalog::pool::ledger::member_capacities(conn)
                        .map_err(|error| CliError::integrity(format!("the pool ledger: {error}")))?;
                Ok((files, generations, refs, snapshots, ref_rows, capacities))
            })?;
        drop(guard);
        let chunks = store::all_chunks(assembly)?;
        let mut member_domains = BTreeMap::new();
        for spec in assembly.pool().members.iter() {
            member_domains.insert(spec.id.as_str().to_owned(), spec.failure_domain().key());
        }
        Ok(Self {
            files,
            generations,
            refs,
            chunks,
            snapshots,
            snapshot_refs,
            capacities,
            member_domains,
        })
    }
}

fn read_rows<T>(
    conn: &rusqlite::Connection,
    sql: &str,
    map: impl Fn(&rusqlite::Row<'_>) -> s3drive_catalog::pool::Result<T>,
) -> Result<Vec<T>, CliError> {
    let mut statement = conn
        .prepare(sql)
        .map_err(|error| CliError::integrity(format!("the pool catalog: {error}")))?;
    let mut rows = statement
        .query([])
        .map_err(|error| CliError::integrity(format!("the pool catalog: {error}")))?;
    let mut out = Vec::new();
    while let Some(row) = rows
        .next()
        .map_err(|error| CliError::integrity(format!("the pool catalog: {error}")))?
    {
        out.push(
            map(row).map_err(|error| CliError::integrity(format!("the pool catalog: {error}")))?,
        );
    }
    Ok(out)
}

/// Is this generation kept complete by a live file's current generation or an
/// active snapshot pin? GC prunes refs of unreachable chunks only from
/// generations no live file or active snapshot reads.
pub(super) fn generation_is_pinned(state: &CatalogState, file_key: &str, generation: u64) -> bool {
    pinned_generation(
        file_key,
        generation,
        state
            .files
            .iter()
            .filter(|file| file.state == FileState::Live)
            .map(|file| (file.file_key.as_str(), file.generation)),
        state
            .snapshots
            .iter()
            .filter(|snapshot| snapshot.state == SnapshotState::Active)
            .flat_map(|snapshot| {
                state
                    .snapshot_refs
                    .iter()
                    .filter(move |reference| reference.snapshot_id == snapshot.id)
            })
            .map(|reference| (reference.file_key.as_str(), reference.generation)),
    )
}
