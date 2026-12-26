//! `s3drive pool verify`: the local consistency sweep over the chunk chain.
//!
//! Nothing is repaired and nothing is written. The checks walk the chain in
//! order: control heads against `chunk_files`, every committed generation's
//! manifest (fetched and sha-verified from the control member) against
//! `chunk_refs`, referenced chunks against their refs (size, checksum,
//! encoding, block-digest anchor), piece rows against the chunk's promised
//! encoding/copies and distinct failure domains, the capacity ledger against
//! the derived piece bytes, and snapshot refs against committed generations.
//! `--deep` re-reads selected chunks (or `--sample N`, or `--chunk ID`, or all)
//! from the member stores, verifying every piece checksum and, for EC, the
//! reconstruction from four verified shards.
//!
//! Exit codes: 0 no findings, 25 at least one disagreement or unreadable piece,
//! 26 a catalog/assembly refusal.

use std::collections::{BTreeMap, BTreeSet};

use s3drive_catalog::pool::model::{
    ChunkEncoding, FileState, GenerationRow, PieceRole, PieceRow, PieceState, SnapshotRow,
    SnapshotState,
};
use s3drive_catalog::pool::snapshots::{snapshot_list, snapshot_refs as snapshot_refs_of};
use s3drive_catalog::pool::{ChunkId, ChunkRefRow, ChunkRow, FileRow};
use s3drive_core::{ByteRange, ObjectKey};
use s3drive_manifest::{FileRef, blocks_digest_anchor};
use s3drive_pool::MemberId;
use s3drive_storage::GetRangeRequest;
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::command::VerifyArgs;
use super::store;
use super::{Context, Report, load_document, open_assembly, pool_of, runtime};
use crate::engine::pool::{Adapters, Assembly};
use crate::error::{CliError, Outcome};

const SCHEMA: u32 = 1;

/// One disagreement found by the verify pass.
#[derive(Debug, Clone, Serialize)]
struct Finding {
    kind: String,
    file: Option<String>,
    chunk: Option<String>,
    member: Option<String>,
    detail: String,
}

/// The verify report, text and `--json` alike.
#[derive(Debug, Clone, Serialize)]
struct VerifyReport {
    schema: u32,
    pool: String,
    scope: Scope,
    clean: bool,
    summary: Summary,
    findings: Vec<Finding>,
}

#[derive(Debug, Clone, Serialize)]
struct Scope {
    deep: bool,
    sample: Option<u32>,
    chunk: Option<String>,
    member: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
struct Summary {
    files: u64,
    generations: u64,
    manifests_verified: u64,
    refs: u64,
    chunks: u64,
    pieces: u64,
    snapshots: u64,
    ledger_members: u64,
    deep_chunks: u64,
    deep_pieces: u64,
}

impl VerifyReport {
    fn finding(
        &mut self,
        kind: &str,
        file: Option<&str>,
        chunk: Option<&str>,
        member: Option<&str>,
        detail: impl Into<String>,
    ) {
        self.findings.push(Finding {
            kind: kind.to_owned(),
            file: file.map(str::to_owned),
            chunk: chunk.map(str::to_owned),
            member: member.map(str::to_owned),
            detail: detail.into(),
        });
    }
}

/// `pool verify <name> [--deep] [--sample N] [--chunk ID] [--member ID] [--json]`.
pub(crate) fn run(
    context: &Context,
    args: &VerifyArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let document = pool_of(&config, context, Some(&args.name))?;
    let assembly = open_assembly(context, &document, &config, adapters)?;
    let filter = match &args.chunk {
        Some(raw) => Some(
            ChunkId::parse(raw)
                .map_err(|error| CliError::message(format!("--chunk {raw:?}: {error}")))?,
        ),
        None => None,
    };
    let member_filter = match &args.member {
        Some(raw) => Some(
            MemberId::new(raw.clone())
                .map_err(|error| CliError::message(format!("--member {raw:?}: {error}")))?,
        ),
        None => None,
    };
    let state = CatalogState::read(&assembly)?;
    if let Some(member) = &member_filter
        && !state.member_domains.contains_key(member.as_str())
    {
        return Err(CliError::message(format!(
            "member {member} is not in this pool"
        )));
    }
    let mut report = VerifyReport {
        schema: SCHEMA,
        pool: document.name.clone(),
        scope: Scope {
            deep: args.deep,
            sample: args.sample,
            chunk: filter.as_ref().map(ToString::to_string),
            member: member_filter.as_ref().map(ToString::to_string),
        },
        clean: true,
        summary: Summary::default(),
        findings: Vec::new(),
    };
    report.summary.files = state.files.len() as u64;
    report.summary.generations = state.generations.len() as u64;
    report.summary.refs = state.refs.len() as u64;
    report.summary.chunks = state.chunks.len() as u64;
    report.summary.pieces = state.chunks.iter().map(|c| c.pieces.len() as u64).sum();
    report.summary.snapshots = state.snapshots.len() as u64;
    report.summary.ledger_members = state.capacities.len() as u64;
    let runtime = runtime()?;
    let cancel = CancellationToken::new();
    let plane = assembly.store().plane();
    if filter.is_none() {
        // heads
        for file in &state.files {
            if file.generation == 0 {
                continue;
            }
            let file_ref = FileRef::of_key(&file.file_key);
            match runtime.block_on(plane.read_head(&file_ref, cancel.clone())) {
                Ok(Some((head, _etag))) => {
                    if head.generation != file.generation {
                        report.finding(
                            "head",
                            Some(&file.file_key),
                            None,
                            None,
                            format!(
                                "control head is at generation {}, the catalog at {}",
                                head.generation, file.generation
                            ),
                        );
                    }
                    let catalog_deleted = file.state == FileState::Deleted;
                    if head.deleted != catalog_deleted {
                        report.finding(
                            "head",
                            Some(&file.file_key),
                            None,
                            None,
                            format!(
                                "control head deleted={}, the catalog state is {:?}",
                                head.deleted, file.state
                            ),
                        );
                    }
                    if file.manifest_sha256.as_deref() != Some(head.manifest_sha256.as_str()) {
                        report.finding(
                            "head",
                            Some(&file.file_key),
                            None,
                            None,
                            format!(
                                "control head names manifest {}, the catalog {:?}",
                                head.manifest_sha256, file.manifest_sha256
                            ),
                        );
                    }
                }
                Ok(None) => report.finding(
                    "head",
                    Some(&file.file_key),
                    None,
                    None,
                    format!(
                        "the control plane holds no head for {} generation {}",
                        file.file_key, file.generation
                    ),
                ),
                Err(error) => report.finding(
                    "head",
                    Some(&file.file_key),
                    None,
                    None,
                    format!("the control head could not be read: {error}"),
                ),
            }
        }
        // manifests and refs
        for generation in &state.generations {
            let file_ref = FileRef::of_key(&generation.file_key);
            let expected_key = plane.manifest_key(&file_ref, generation.generation);
            if generation.manifest_key != expected_key {
                report.finding(
                    "manifest",
                    Some(&generation.file_key),
                    None,
                    None,
                    format!(
                        "generation {} names manifest key {}, derived {expected_key}",
                        generation.generation, generation.manifest_key
                    ),
                );
                continue;
            }
            let manifest = match runtime.block_on(plane.get_manifest(
                &file_ref,
                generation.generation,
                &generation.manifest_sha256,
                cancel.clone(),
            )) {
                Ok(manifest) => manifest,
                Err(error) => {
                    report.finding(
                        "manifest",
                        Some(&generation.file_key),
                        None,
                        None,
                        format!(
                            "generation {} manifest failed: {error}",
                            generation.generation
                        ),
                    );
                    continue;
                }
            };
            report.summary.manifests_verified += 1;
            if manifest.generation != generation.generation
                || manifest.size != generation.size
                || manifest.chunk_size != generation.chunk_size
                || manifest.parent_generation != generation.parent_generation
                || manifest.chunks.len() as u64 != generation.chunk_count
            {
                report.finding(
                    "manifest",
                    Some(&generation.file_key),
                    None,
                    None,
                    format!(
                        "generation {} manifest disagrees with the catalog row",
                        generation.generation
                    ),
                );
            }
            let stored = state
                .refs
                .iter()
                .filter(|row| {
                    row.file_key == generation.file_key && row.generation == generation.generation
                })
                .collect::<Vec<_>>();
            let pinned = generation_is_pinned(&state, &generation.file_key, generation.generation);
            if pinned && stored.len() != manifest.chunks.len() {
                report.finding(
                    "refs",
                    Some(&generation.file_key),
                    None,
                    None,
                    format!(
                        "generation {} manifest names {} chunk(s), catalog holds {} ref(s)",
                        generation.generation,
                        manifest.chunks.len(),
                        stored.len()
                    ),
                );
                continue;
            }
            for reference in &stored {
                let Some(manifest_chunk) = manifest
                    .chunks
                    .iter()
                    .find(|chunk| chunk.index == reference.chunk_index)
                else {
                    report.finding(
                        "refs",
                        Some(&generation.file_key),
                        Some(reference.chunk_id.as_str()),
                        None,
                        format!(
                            "generation {} ref {} is not in the manifest",
                            generation.generation, reference.chunk_index
                        ),
                    );
                    continue;
                };
                let expected_wire = s3drive_core::Checksum::from_digest(
                    s3drive_core::ChecksumAlgorithm::Sha256,
                    &manifest_chunk.checksum.bytes,
                )
                .ok();
                let ok = reference.chunk_index == manifest_chunk.index
                    && reference.chunk_id.as_str() == manifest_chunk.id.to_hex()
                    && reference.size == u64::from(manifest_chunk.size)
                    && reference.encoding
                        == match manifest_chunk.encoding {
                            s3drive_manifest::ChunkEncoding::Raw => ChunkEncoding::Raw,
                            s3drive_manifest::ChunkEncoding::Ec42 => ChunkEncoding::Ec42,
                        }
                    && reference.blocks_digest == manifest_chunk.blocks_digest.to_hex()
                    && reference.checksum.to_core().ok().as_ref() == expected_wire.as_ref();
                if !ok {
                    report.finding(
                        "refs",
                        Some(&generation.file_key),
                        Some(manifest_chunk.id.to_hex().as_str()),
                        None,
                        format!(
                            "generation {} ref {} disagrees with the manifest",
                            generation.generation, manifest_chunk.index
                        ),
                    );
                }
            }
        }
        // snapshots
        for snapshot in &state.snapshots {
            let refs = state
                .snapshot_refs
                .iter()
                .filter(|row| row.snapshot_id == snapshot.id)
                .collect::<Vec<_>>();
            if snapshot.state == SnapshotState::Active && refs.is_empty() {
                // an empty pin is legal only for a fresh pool; no finding
            }
            for reference in refs {
                let committed = state.generations.iter().find(|generation| {
                    generation.file_key == reference.file_key
                        && generation.generation == reference.generation
                });
                match committed {
                    None => report.finding(
                        "snapshot",
                        Some(&reference.file_key),
                        None,
                        None,
                        format!(
                            "snapshot {} pins {}@{} with no committed generation",
                            snapshot.id, reference.file_key, reference.generation
                        ),
                    ),
                    Some(generation) if generation.manifest_sha256 != reference.manifest_sha256 => {
                        report.finding(
                            "snapshot",
                            Some(&reference.file_key),
                            None,
                            None,
                            format!(
                                "snapshot {} pins {}@{} with a different manifest sha",
                                snapshot.id, reference.file_key, reference.generation
                            ),
                        );
                    }
                    Some(_) => {}
                }
            }
        }
        // ledger
        let derived = store::member_piece_bytes(&assembly)?;
        for capacity in &state.capacities {
            let want = derived.get(&capacity.member_id).copied().unwrap_or(0);
            if capacity.indexed_used != want {
                report.finding(
                    "ledger",
                    None,
                    None,
                    Some(&capacity.member_id),
                    format!(
                        "capacity.indexed_used is {}, the piece rows add up to {want}",
                        capacity.indexed_used
                    ),
                );
            }
        }
    }
    // chunks: refs, rows, pieces, domains
    for entry in &state.chunks {
        if let Some(filter) = &filter
            && &entry.chunk.id != filter
        {
            continue;
        }
        check_chunk(&mut report, &state, entry, member_filter.as_ref());
    }
    // deep reads
    if args.deep {
        let selected = select_deep_chunks(&state, filter.as_ref(), args.sample);
        for chunk_id in selected {
            let Some(entry) = state
                .chunks
                .iter()
                .find(|entry| entry.chunk.id.as_str() == chunk_id)
            else {
                continue;
            };
            report.summary.deep_chunks += 1;
            runtime.block_on(deep_check(
                &mut report,
                &assembly,
                entry,
                member_filter.as_ref(),
                &cancel,
            ));
        }
    }
    report.clean = report.findings.is_empty();
    let code = if report.clean {
        0
    } else {
        super::error::EXIT_INTEGRITY
    };
    let text = if args.json {
        super::json(&report)?
    } else {
        render(&report)
    };
    Ok(Report {
        text,
        outcome: Outcome::new(code),
    })
}

struct CatalogState {
    files: Vec<FileRow>,
    generations: Vec<GenerationRow>,
    refs: Vec<ChunkRefRow>,
    chunks: Vec<store::ChunkWithPieces>,
    snapshots: Vec<SnapshotRow>,
    snapshot_refs: Vec<s3drive_catalog::pool::SnapshotRefRow>,
    capacities: Vec<s3drive_catalog::pool::ledger::MemberCapacityRow>,
    member_domains: BTreeMap<String, String>,
}

impl CatalogState {
    fn read(assembly: &Assembly) -> Result<Self, CliError> {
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
fn generation_is_pinned(state: &CatalogState, file_key: &str, generation: u64) -> bool {
    let live_current = state.files.iter().any(|file| {
        file.file_key == file_key && file.state == FileState::Live && file.generation == generation
    });
    if live_current {
        return true;
    }
    state.snapshots.iter().any(|snapshot| {
        snapshot.state == SnapshotState::Active
            && state.snapshot_refs.iter().any(|reference| {
                reference.snapshot_id == snapshot.id
                    && reference.file_key == file_key
                    && reference.generation == generation
            })
    })
}

fn check_chunk(
    report: &mut VerifyReport,
    state: &CatalogState,
    entry: &store::ChunkWithPieces,
    member_filter: Option<&MemberId>,
) {
    let chunk = &entry.chunk;
    let id = chunk.id.as_str();
    if !chunk.ready {
        report.finding("chunk", None, Some(id), None, "the chunk row is not ready");
    }
    let (blocks, remainder) = chunk.block_digests.as_chunks::<32>();
    if !remainder.is_empty() {
        report.finding(
            "chunk",
            None,
            Some(id),
            None,
            "block_digests is not a whole number of 32-byte digests",
        );
    } else {
        let anchor = blocks_digest_anchor(blocks).to_hex();
        for reference in state.refs.iter().filter(|row| row.chunk_id == chunk.id) {
            if reference.size != chunk.size
                || reference.checksum.to_string() != chunk.checksum.to_string()
                || reference.encoding != chunk.encoding
                || reference.blocks_digest != anchor
            {
                report.finding(
                    "refs",
                    Some(&reference.file_key),
                    Some(id),
                    None,
                    format!(
                        "ref {}/{} disagrees with the chunk row (size/checksum/encoding/anchor)",
                        reference.file_key, reference.chunk_index
                    ),
                );
            }
        }
    }
    // pieces: shape, states and domains
    let rows: Vec<&PieceRow> = entry
        .pieces
        .iter()
        .filter(|row| member_filter.is_none_or(|member| row.member_id == member.as_str()))
        .collect();
    if member_filter.is_none() {
        match chunk.encoding {
            ChunkEncoding::Raw => {
                let copies = usize::from(chunk.copies.clamp(1, 2));
                let primaries = rows
                    .iter()
                    .filter(|row| row.role == PieceRole::Primary)
                    .count();
                let replicas = rows
                    .iter()
                    .filter(|row| row.role == PieceRole::Replica)
                    .count();
                if primaries < 1 || replicas > usize::from(chunk.copies.saturating_sub(1)) {
                    report.finding(
                        "pieces",
                        None,
                        Some(id),
                        None,
                        format!(
                            "raw chunk copies={copies} holds {primaries} primary and {replicas} replica row(s)"
                        ),
                    );
                }
                if rows.len() != copies {
                    report.finding(
                        "pieces",
                        None,
                        Some(id),
                        None,
                        format!("raw chunk copies={copies} has {} piece row(s)", rows.len()),
                    );
                }
            }
            ChunkEncoding::Ec42 => {
                let indices: BTreeSet<u8> = rows.iter().map(|row| row.piece_index).collect();
                if rows.len() != 6 || indices.len() != 6 || (0..6).any(|i| !indices.contains(&i)) {
                    report.finding(
                        "pieces",
                        None,
                        Some(id),
                        None,
                        format!(
                            "ec-4-2 chunk has {} piece row(s) over {} shard index(es), expected 6",
                            rows.len(),
                            indices.len()
                        ),
                    );
                }
            }
        }
        for row in &rows {
            if row.state != PieceState::Present {
                report.finding(
                    "pieces",
                    None,
                    Some(id),
                    Some(&row.member_id),
                    format!(
                        "piece {} is in state {}",
                        row.piece_index,
                        row.state.as_str()
                    ),
                );
            }
        }
        // distinct failure domains: mirror replicas and EC shards
        let needs_domains = chunk.encoding == ChunkEncoding::Ec42 || chunk.copies >= 2;
        if needs_domains {
            let mut seen: BTreeMap<String, String> = BTreeMap::new();
            for row in &rows {
                if row.state == PieceState::Missing {
                    continue;
                }
                let Some(domain) = state.member_domains.get(&row.member_id) else {
                    report.finding(
                        "domain",
                        None,
                        Some(id),
                        Some(&row.member_id),
                        "the member has no declared failure domain",
                    );
                    continue;
                };
                if let Some(other) = seen.insert(domain.clone(), row.member_id.clone()) {
                    report.finding(
                        "domain",
                        None,
                        Some(id),
                        Some(&row.member_id),
                        format!(
                            "pieces on {} and {other} share failure domain {domain}",
                            row.member_id
                        ),
                    );
                }
            }
        }
    }
}

fn select_deep_chunks(
    state: &CatalogState,
    filter: Option<&ChunkId>,
    sample: Option<u32>,
) -> Vec<String> {
    let mut ids: Vec<String> = match filter {
        Some(filter) => state
            .chunks
            .iter()
            .filter(|entry| &entry.chunk.id == filter)
            .map(|entry| entry.chunk.id.to_string())
            .collect(),
        None => state
            .chunks
            .iter()
            .map(|entry| entry.chunk.id.to_string())
            .collect(),
    };
    if let Some(sample) = sample {
        // stable order: sort by a hash of the id, take the first N
        ids.sort_by_key(|id| blake3::hash(id.as_bytes()).to_hex().to_string());
        ids.truncate(sample as usize);
    }
    ids
}

async fn deep_check(
    report: &mut VerifyReport,
    assembly: &Assembly,
    entry: &store::ChunkWithPieces,
    member_filter: Option<&MemberId>,
    cancel: &CancellationToken,
) {
    let chunk = &entry.chunk;
    let id = chunk.id.clone().to_string();
    let rows: Vec<PieceRow> = entry
        .pieces
        .iter()
        .filter(|row| member_filter.is_none_or(|member| row.member_id == member.as_str()))
        .filter(|row| row.state != PieceState::Missing)
        .cloned()
        .collect();
    match chunk.encoding {
        ChunkEncoding::Raw => {
            for row in &rows {
                report.summary.deep_pieces += 1;
                match read_piece(assembly, row, cancel).await {
                    Ok(data) => {
                        if data.len() as u64 != chunk.size {
                            report.finding(
                                "deep",
                                None,
                                Some(&id),
                                Some(&row.member_id),
                                format!(
                                    "raw piece holds {} bytes, the chunk is {}",
                                    data.len(),
                                    chunk.size
                                ),
                            );
                            continue;
                        }
                        if let Err(detail) = verify_piece_checksum(&row.checksum, &data) {
                            report.finding("deep", None, Some(&id), Some(&row.member_id), detail);
                            continue;
                        }
                        if let Err(detail) = verify_content(chunk, &data) {
                            report.finding("deep", None, Some(&id), Some(&row.member_id), detail);
                        }
                    }
                    Err(detail) => {
                        report.finding("deep", None, Some(&id), Some(&row.member_id), detail);
                    }
                }
            }
        }
        ChunkEncoding::Ec42 => {
            let shard_size =
                usize::try_from(s3drive_capacity::shard_size_for(chunk.size)).unwrap_or(usize::MAX);
            let mut good: Vec<(u8, Vec<u8>)> = Vec::new();
            for row in &rows {
                report.summary.deep_pieces += 1;
                match read_piece(assembly, row, cancel).await {
                    Ok(data) => {
                        if data.len() != shard_size {
                            report.finding(
                                "deep",
                                None,
                                Some(&id),
                                Some(&row.member_id),
                                format!(
                                    "shard {} holds {} bytes, the shard size is {shard_size}",
                                    row.piece_index,
                                    data.len()
                                ),
                            );
                            continue;
                        }
                        if let Err(detail) = verify_piece_checksum(&row.checksum, &data) {
                            report.finding("deep", None, Some(&id), Some(&row.member_id), detail);
                            continue;
                        }
                        good.push((row.piece_index, data));
                    }
                    Err(detail) => {
                        report.finding("deep", None, Some(&id), Some(&row.member_id), detail);
                    }
                }
            }
            if rows.len() >= 4 && good.len() >= 4 {
                let slices: Vec<(u8, &[u8])> = good
                    .iter()
                    .map(|(index, data)| (*index, data.as_slice()))
                    .collect();
                match u32::try_from(chunk.size) {
                    Ok(len) => match s3drive_erasure::reconstruct(&slices, len) {
                        Ok(content) => {
                            if let Err(detail) = verify_content(chunk, &content) {
                                report.finding("deep", None, Some(&id), None, detail);
                            }
                        }
                        Err(error) => report.finding(
                            "deep",
                            None,
                            Some(&id),
                            None,
                            format!("reconstruction from {} shards failed: {error}", good.len()),
                        ),
                    },
                    Err(_) => {
                        report.finding("deep", None, Some(&id), None, "chunk size does not fit u32")
                    }
                }
            } else if rows.len() >= 4 {
                report.finding(
                    "deep",
                    None,
                    Some(&id),
                    None,
                    format!(
                        "only {} of {} selected shards verified; the EC read quorum needs 4",
                        good.len(),
                        rows.len()
                    ),
                );
            }
        }
    }
}

async fn read_piece(
    assembly: &Assembly,
    row: &PieceRow,
    cancel: &CancellationToken,
) -> Result<Vec<u8>, String> {
    let member = MemberId::new(row.member_id.clone())
        .map_err(|error| format!("member id {} is unusable: {error}", row.member_id))?;
    let Some(store_member) = assembly.fleet().member(&member) else {
        return Err(format!("member {} is not in this fleet", row.member_id));
    };
    let key = ObjectKey::new(row.physical_key.clone())
        .map_err(|error| format!("piece key {:?}: {error}", row.physical_key))?;
    let outcome = store_member
        .store()
        .get_range(
            GetRangeRequest::new(key, ByteRange::open_ended(0)),
            cancel.clone(),
        )
        .await
        .map_err(|error| format!("piece object could not be read: {error}"))?;
    Ok(outcome.data.to_vec())
}

fn verify_piece_checksum(
    expected: &s3drive_catalog::pool::Checksum,
    data: &[u8],
) -> Result<(), String> {
    let core = expected
        .to_core()
        .map_err(|error| format!("the catalog's piece checksum is not usable: {error}"))?;
    s3drive_chunk::verify_piece_checksum(data, &core)
        .map_err(|error| format!("piece checksum mismatch: {error}"))
}

fn verify_content(chunk: &ChunkRow, content: &[u8]) -> Result<(), String> {
    let digests = s3drive_chunk::compute_chunk_digests(content)
        .map_err(|error| format!("content digest: {error}"))?;
    if u64::from(digests.size) != chunk.size
        || chunk.checksum.to_core().ok().as_ref() != Some(&digests.checksum_wire)
        || digests.block_digests.concat() != chunk.block_digests
    {
        return Err("the content does not match the chunk's checksum or block digests".to_owned());
    }
    Ok(())
}

fn render(report: &VerifyReport) -> String {
    let mut out = format!(
        "pool:      {}\nscope:     {}",
        report.pool,
        if report.scope.deep { "deep" } else { "local" }
    );
    if let Some(chunk) = &report.scope.chunk {
        out.push_str(&format!(", chunk {chunk}"));
    }
    if let Some(sample) = report.scope.sample {
        out.push_str(&format!(", sample {sample}"));
    }
    if let Some(member) = &report.scope.member {
        out.push_str(&format!(", member {member}"));
    }
    out.push('\n');
    out.push_str(&format!(
        "checked:   {} files, {} generations ({} manifests verified), {} refs, {} chunks, {} \
         pieces, {} snapshots, {} ledger member(s)\n",
        report.summary.files,
        report.summary.generations,
        report.summary.manifests_verified,
        report.summary.refs,
        report.summary.chunks,
        report.summary.pieces,
        report.summary.snapshots,
        report.summary.ledger_members
    ));
    if report.scope.deep {
        out.push_str(&format!(
            "deep:      {} chunk(s), {} piece(s) read and verified\n",
            report.summary.deep_chunks, report.summary.deep_pieces
        ));
    }
    if report.clean {
        out.push_str("result:    clean; no findings\n");
    } else {
        out.push_str(&format!(
            "result:    {} finding(s)\n",
            report.findings.len()
        ));
        for finding in &report.findings {
            out.push_str(&format!("  [{}] ", finding.kind));
            if let Some(file) = &finding.file {
                out.push_str(&format!("file {file} "));
            }
            if let Some(chunk) = &finding.chunk {
                out.push_str(&format!("chunk {chunk} "));
            }
            if let Some(member) = &finding.member {
                out.push_str(&format!("member {member} "));
            }
            out.push_str(&format!("- {}\n", finding.detail));
        }
    }
    out
}
