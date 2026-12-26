//! `s3drive pool repair`: rebuild missing or untrusted pieces from verified
//! sources.
//!
//! `s3drive_replication::pieces::repair_tasks` says which piece of which chunk
//! is missing and where it belongs; this verb fetches the bytes, verifies them,
//! writes the new piece `CreateNew`, confirms it, swaps or inserts the catalog
//! row (same `IMMEDIATE` transaction as the ledger delta), and only then drops
//! the old untrusted copy under its recorded etag. EC chunks reconstruct the
//! content from four verified shards and re-encode the missing shard; a chunk
//! below the read quorum is unrecoverable and exits 25.
//!
//! Exit codes: 0 every planned repair done (or nothing to repair); 25 an
//! unrecoverable chunk, a blocked repair or a failed one; 26 a refusal (the
//! catalog/plan cannot be read, bad arguments).

use std::sync::{Arc, PoisonError};

use bytes::Bytes;
use s3drive_capacity::shard_size_for;
use s3drive_catalog::pool::journal::{
    IntentOutcome, NewPieceIntent, begin_piece_intent, finish_piece_intent,
};
use s3drive_catalog::pool::model::{
    Checksum as CatalogChecksum, ChunkEncoding, PieceOp, PieceRole, PieceState,
};
use s3drive_catalog::pool::{
    ChunkId, ChunkRow, NewPiece, PieceRow, PieceSwap, piece_mark_state, piece_swap_member,
    piece_upsert,
};
use s3drive_core::{ByteRange, ObjectKey, ReadCondition, WriteCondition};
use s3drive_pool::{MemberId, MemberMode};
use s3drive_replication::ReplicationError;
use s3drive_replication::pieces::{RepairTask, repair_tasks};
use s3drive_storage::{DeleteRequest, GetRangeRequest, HeadRequest, PutRequest, StorageError};
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::command::RepairArgs;
use super::store;
use super::{Context, Report, bytes_of, load_document, open_assembly, pool_of, runtime};
use crate::engine::pool::{Adapters, Assembly};
use crate::error::CliError;

const SCHEMA: u32 = 1;

/// One repair problem, as the report lists it.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct Finding {
    /// chunk id the problem is about.
    pub chunk: String,
    /// piece index, when the problem is one piece.
    pub piece: Option<u8>,
    /// member involved, when one is.
    pub member: Option<String>,
    /// what happened, in one sentence.
    pub detail: String,
}

/// The whole repair report, text and `--json` alike.
#[derive(Debug, Clone, Serialize)]
struct RepairReport {
    schema: u32,
    pool: String,
    dry_run: bool,
    chunk: Option<String>,
    chunks_checked: u64,
    tasks: u64,
    repaired: u64,
    repaired_bytes: u64,
    truncated: bool,
    unrecoverable: Vec<Finding>,
    blocked: Vec<Finding>,
    failures: Vec<Finding>,
}

/// `pool repair <name> [--dry-run] [--chunk ID] [--max-bytes] [--max-moves]
/// [--max-bandwidth] [--max-concurrency] [--json]`.
pub(crate) fn run(
    context: &Context,
    args: &RepairArgs,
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
    let health = store::health_map(&assembly)?;
    let candidates = store::piece_candidates(&assembly)?;
    let chunks = store::all_chunks(&assembly)?;
    let throttle = store::throttle(args.max_bandwidth, args.max_concurrency, None)?;
    let runtime = runtime()?;
    let cancel = CancellationToken::new();
    let plan = Plan {
        pool_name: document.name.clone(),
        max_moves: args.max_moves,
        max_bytes: args.max_bytes,
        dry_run: args.dry_run,
    };
    let report = runtime.block_on(async {
        let mut report = RepairReport {
            schema: SCHEMA,
            pool: document.name.clone(),
            dry_run: args.dry_run,
            chunk: filter.as_ref().map(ToString::to_string),
            chunks_checked: 0,
            tasks: 0,
            repaired: 0,
            repaired_bytes: 0,
            truncated: false,
            unrecoverable: Vec::new(),
            blocked: Vec::new(),
            failures: Vec::new(),
        };
        let mut moves = 0usize;
        let mut bytes_spent = 0u64;
        'chunks: for entry in &chunks {
            if let Some(filter) = &filter
                && &entry.chunk.id != filter
            {
                continue;
            }
            report.chunks_checked += 1;
            let tasks = match repair_tasks(&entry.chunk, &entry.pieces, &health, &candidates) {
                Ok(tasks) => tasks,
                Err(ReplicationError::Unrecoverable {
                    available, needed, ..
                }) => {
                    report.unrecoverable.push(Finding {
                        chunk: entry.chunk.id.to_string(),
                        piece: None,
                        member: None,
                        detail: format!(
                            "unrecoverable: {available} piece(s) hold bytes, the read quorum is \
                             {needed}"
                        ),
                    });
                    continue;
                }
                Err(error) => {
                    report.blocked.push(Finding {
                        chunk: entry.chunk.id.to_string(),
                        piece: None,
                        member: None,
                        detail: format!("cannot plan a repair: {error}"),
                    });
                    continue;
                }
            };
            for task in &tasks {
                if let Some(max) = plan.max_moves
                    && moves >= max
                {
                    report.truncated = true;
                    break 'chunks;
                }
                if let Some(max) = plan.max_bytes
                    && bytes_spent >= max
                {
                    report.truncated = true;
                    break 'chunks;
                }
                report.tasks += 1;
                if plan.dry_run {
                    moves += 1;
                    bytes_spent = bytes_spent.saturating_add(task.bytes);
                    continue;
                }
                match throttle.acquire_bytes(task.bytes, &cancel).await {
                    Ok(_permit) => {}
                    Err(_) => {
                        report.truncated = true;
                        break 'chunks;
                    }
                }
                match execute_task(&assembly, &plan, entry, task, &cancel).await {
                    Ok(outcome) => {
                        report.repaired += 1;
                        report.repaired_bytes = report.repaired_bytes.saturating_add(outcome);
                        moves += 1;
                        bytes_spent = bytes_spent.saturating_add(outcome);
                    }
                    Err(RepairFailure::Failed(detail)) => {
                        report.failures.push(Finding {
                            chunk: entry.chunk.id.to_string(),
                            piece: Some(task.piece_index),
                            member: Some(task.target.to_string()),
                            detail,
                        });
                    }
                    Err(RepairFailure::Cancelled) => {
                        report.truncated = true;
                        break 'chunks;
                    }
                }
            }
        }
        Ok::<RepairReport, CliError>(report)
    })?;
    let exit_failure = !report.unrecoverable.is_empty()
        || !report.blocked.is_empty()
        || !report.failures.is_empty();
    let outcome = if exit_failure {
        super::error::EXIT_INTEGRITY
    } else {
        0
    };
    let text = if args.json {
        super::json(&report)?
    } else {
        render(&report)
    };
    Ok(Report {
        text,
        outcome: crate::error::Outcome::new(outcome),
    })
}

struct Plan {
    pool_name: String,
    max_moves: Option<usize>,
    max_bytes: Option<u64>,
    dry_run: bool,
}

enum RepairFailure {
    Failed(String),
    Cancelled,
}

fn fail(detail: impl Into<String>) -> RepairFailure {
    RepairFailure::Failed(detail.into())
}

/// Rebuild and commit one task.
async fn execute_task(
    assembly: &Assembly,
    plan: &Plan,
    entry: &store::ChunkWithPieces,
    task: &RepairTask,
    cancel: &CancellationToken,
) -> Result<u64, RepairFailure> {
    if cancel.is_cancelled() {
        return Err(RepairFailure::Cancelled);
    }
    let chunk = &entry.chunk;
    let target = MemberId::new(task.target.as_str())
        .map_err(|error| fail(format!("target member id: {error}")))?;
    let target_member = assembly
        .fleet()
        .member(&target)
        .ok_or_else(|| fail(format!("member {} is not in this fleet", task.target)))?;
    let target_spec = assembly
        .pool()
        .members
        .iter()
        .find(|spec| spec.id == target)
        .cloned()
        .ok_or_else(|| {
            fail(format!(
                "member {} is not in the pool document",
                task.target
            ))
        })?;
    if target_spec.mode == MemberMode::Attach {
        return Err(fail(format!(
            "member {} is in attach mode; repair only places pieces on managed or import members",
            task.target
        )));
    }
    let shard = match chunk.encoding {
        ChunkEncoding::Raw => None,
        ChunkEncoding::Ec42 => Some(task.piece_index),
    };
    let physical_key = piece_key(chunk, shard)?;
    let target_store = Arc::clone(target_member.store());
    let piece_bytes = fetch_piece_bytes(assembly, chunk, &entry.pieces, task, cancel).await?;
    let piece_len = piece_bytes.len() as u64;
    let core_checksum = s3drive_chunk::piece_checksum(&piece_bytes)
        .map_err(|error| fail(format!("piece checksum: {error}")))?;
    let piece_checksum = CatalogChecksum::from_core(&core_checksum);
    // raw pieces must hash to the chunk's own content checksum
    if chunk.encoding == ChunkEncoding::Raw
        && chunk.checksum.to_core().ok().as_ref() != Some(&core_checksum)
    {
        return Err(fail(
            "the rebuilt raw piece does not hash to the chunk's content checksum".to_owned(),
        ));
    }
    let old_row = task.missing_member.as_ref().and_then(|member| {
        entry
            .pieces
            .iter()
            .find(|row| row.member_id == member.as_str() && row.piece_index == task.piece_index)
            .cloned()
    });
    // a stale copy on the same member blocks CreateNew at the same key: remove
    // it under its recorded etag first, never blindly
    if let Some(old) = &old_row
        && old.member_id == task.target.as_str()
        && old.state != PieceState::Missing
    {
        let Some(etag) = old.member_etag.clone() else {
            return Err(fail(
                "the untrusted copy on the target member has no recorded etag; its delete \
                 cannot be guarded"
                    .to_owned(),
            ));
        };
        let key = ObjectKey::new(physical_key.clone())
            .map_err(|error| fail(format!("piece key {physical_key:?}: {error}")))?;
        let parsed = s3drive_core::Etag::new(etag)
            .map_err(|error| fail(format!("recorded etag: {error}")))?;
        let request = DeleteRequest {
            key,
            condition: ReadCondition::new(Some(parsed), None),
        };
        match target_store.delete(request, cancel.clone()).await {
            Ok(()) | Err(StorageError::NotFound { .. }) => {}
            Err(StorageError::PreconditionFailed | StorageError::ConditionalConflict) => {
                return Err(fail(
                    "the old copy changed under its recorded etag; nothing was replaced".to_owned(),
                ));
            }
            Err(error) => {
                return Err(fail(format!(
                    "the old copy could not be removed before repair: {error}"
                )));
            }
        }
    }
    let intent_seq = begin_intent(
        assembly,
        chunk,
        task,
        &physical_key,
        &piece_checksum,
        piece_len,
    )?;
    let key = ObjectKey::new(physical_key.clone())
        .map_err(|error| fail(format!("piece key {physical_key:?}: {error}")))?;
    let request = PutRequest {
        key: key.clone(),
        data: Bytes::from(piece_bytes.clone()),
        condition: WriteCondition::CreateNew,
        checksum: Some(core_checksum),
        content_type: None,
    };
    let landed = match target_store.put(request, cancel.clone()).await {
        Ok(outcome) => (
            outcome
                .revision
                .etag
                .as_ref()
                .map(|etag| etag.as_str().to_owned()),
            outcome.size,
        ),
        Err(StorageError::PreconditionFailed | StorageError::ConditionalConflict) => {
            // our own earlier attempt may have landed: adopt only when the bytes
            // match, otherwise refuse (a foreign object is never overwritten)
            let read = target_store
                .get_range(
                    GetRangeRequest::new(key.clone(), ByteRange::open_ended(0)),
                    cancel.clone(),
                )
                .await
                .map_err(|error| {
                    fail(format!(
                        "the existing target object cannot be read: {error}"
                    ))
                })?;
            if read.data.as_ref() != piece_bytes.as_slice() {
                let _ = abort_intent(assembly, intent_seq);
                return Err(fail(
                    "the target member already holds a different object at the piece key"
                        .to_owned(),
                ));
            }
            let head = target_store
                .head(HeadRequest::new(key.clone()), cancel.clone())
                .await
                .map_err(|error| fail(format!("the adopted target object has no head: {error}")))?;
            (
                head.revision
                    .etag
                    .as_ref()
                    .map(|etag| etag.as_str().to_owned()),
                head.size,
            )
        }
        Err(StorageError::Cancelled) => {
            let _ = abort_intent(assembly, intent_seq);
            return Err(RepairFailure::Cancelled);
        }
        Err(error) => {
            let _ = abort_intent(assembly, intent_seq);
            return Err(fail(format!("the new piece could not be written: {error}")));
        }
    };
    let now_ms = super::now_ms();
    let key_digest = s3drive_pool::piece_key_digest(
        &target_spec.prefix,
        &plan.pool_name,
        chunk.id.as_str(),
        shard,
    );
    let fingerprint = s3drive_chunk::member_endpoint_fingerprint(&target_spec);
    let catalog = Arc::clone(assembly.catalog());
    let commit = {
        let mut guard = catalog.lock().unwrap_or_else(PoisonError::into_inner);
        guard.write_immediate(|tx| -> Result<(), store::TxError> {
            match task.missing_member.as_ref().map(|member| member.as_str()) {
                Some(old) if old != task.target.as_str() => {
                    piece_swap_member(
                        tx,
                        PieceSwap {
                            chunk_id: chunk.id.clone(),
                            piece_index: task.piece_index,
                            from_member: old.to_owned(),
                            to_member: task.target.to_string(),
                            physical_key: physical_key.clone(),
                            key_digest: key_digest.clone(),
                            endpoint_fingerprint: fingerprint.clone(),
                            checksum: piece_checksum.clone(),
                            member_etag: landed.0.clone(),
                            member_size: Some(landed.1),
                            now_ms,
                        },
                    )
                    .map_err(|error| store::TxError::Detail(format!("the piece swap: {error}")))?;
                }
                Some(_) => {
                    piece_mark_state(
                        tx,
                        s3drive_catalog::pool::PieceStateMark {
                            chunk_id: chunk.id.clone(),
                            piece_index: task.piece_index,
                            member_id: task.target.to_string(),
                            state: PieceState::Present,
                            member_etag: landed.0.clone(),
                            member_size: Some(landed.1),
                            now_ms,
                        },
                    )
                    .map_err(|error| store::TxError::Detail(format!("the piece mark: {error}")))?;
                }
                None => {
                    piece_upsert(
                        tx,
                        NewPiece {
                            chunk_id: chunk.id.clone(),
                            piece_index: task.piece_index,
                            role: task.role,
                            member_id: task.target.to_string(),
                            physical_key: physical_key.clone(),
                            key_digest,
                            endpoint_fingerprint: fingerprint,
                            checksum: piece_checksum.clone(),
                            member_etag: landed.0.clone(),
                            member_size: Some(landed.1),
                            state: PieceState::Present,
                            verified_at_ms: Some(now_ms),
                            written_at_ms: now_ms,
                        },
                    )
                    .map_err(|error| {
                        store::TxError::Detail(format!("the piece insert: {error}"))
                    })?;
                }
            }
            finish_piece_intent(tx, intent_seq, IntentOutcome::Applied, now_ms)
                .map_err(|error| store::TxError::Detail(format!("the repair intent: {error}")))?;
            finish_piece_intent(tx, intent_seq, IntentOutcome::Committed, now_ms)
                .map_err(|error| store::TxError::Detail(format!("the repair intent: {error}")))?;
            Ok(())
        })
    };
    if let Err(error) = commit {
        return Err(fail(error.to_string()));
    }
    // the old untrusted copy is gone from the catalog; remove its object under
    // the recorded etag when it lived elsewhere and the member answers
    if let Some(old) = &old_row
        && old.member_id != task.target.as_str()
        && old.state != PieceState::Missing
        && let Some(etag) = old.member_etag.clone()
        && let Ok(old_id) = MemberId::new(old.member_id.clone())
        && let Some(old_member) = assembly.fleet().member(&old_id)
        && let Ok(old_key) = ObjectKey::new(old.physical_key.clone())
        && let Ok(parsed) = s3drive_core::Etag::new(etag)
    {
        let request = DeleteRequest {
            key: old_key,
            condition: ReadCondition::new(Some(parsed), None),
        };
        let _ = old_member.store().delete(request, cancel.clone()).await;
    }
    Ok(piece_len)
}

fn begin_intent(
    assembly: &Assembly,
    chunk: &ChunkRow,
    task: &RepairTask,
    physical_key: &str,
    checksum: &CatalogChecksum,
    bytes: u64,
) -> Result<u64, RepairFailure> {
    let intent = NewPieceIntent::new(
        PieceOp::RepairPiece,
        chunk.id.clone(),
        task.piece_index,
        bytes,
        checksum.clone(),
    )
    .destination(task.target.to_string())
    .destination_physical(physical_key.to_owned());
    let catalog = Arc::clone(assembly.catalog());
    let mut guard = catalog.lock().unwrap_or_else(PoisonError::into_inner);
    guard
        .write_immediate(|tx| begin_piece_intent(tx, intent.clone(), super::now_ms()))
        .map_err(|error| fail(format!("the repair intent: {error}")))
}

fn abort_intent(assembly: &Assembly, seq: u64) -> Result<(), CliError> {
    let catalog = Arc::clone(assembly.catalog());
    let mut guard = catalog.lock().unwrap_or_else(PoisonError::into_inner);
    let now_ms = super::now_ms();
    let _ = guard.write_immediate(|tx| -> Result<(), store::TxError> {
        let _ = finish_piece_intent(tx, seq, IntentOutcome::Failed, now_ms);
        let _ = finish_piece_intent(tx, seq, IntentOutcome::Abandoned, now_ms);
        Ok(())
    });
    Ok(())
}

/// Fetch or reconstruct the content of `chunk` from the task's sources.
async fn fetch_piece_bytes(
    assembly: &Assembly,
    chunk: &ChunkRow,
    pieces: &[PieceRow],
    task: &RepairTask,
    cancel: &CancellationToken,
) -> Result<Vec<u8>, RepairFailure> {
    if task.source.len() != task.source_members.len() {
        return Err(fail(
            "the repair task's source lists do not line up".to_owned(),
        ));
    }
    match chunk.encoding {
        ChunkEncoding::Raw => {
            let source_member = &task.source_members[0];
            let row = pieces
                .iter()
                .find(|row| {
                    row.member_id == source_member.as_str()
                        && row.piece_index == 0
                        && row.role != PieceRole::Shard
                })
                .ok_or_else(|| fail("the source piece row is gone".to_owned()))?;
            let data = read_member(assembly, source_member, &row.physical_key, cancel).await?;
            if data.len() as u64 != chunk.size {
                return Err(fail(format!(
                    "the source piece holds {} bytes, the chunk is {}",
                    data.len(),
                    chunk.size
                )));
            }
            let core = row
                .checksum
                .to_core()
                .map_err(|error| fail(format!("source piece checksum shape: {error}")))?;
            s3drive_chunk::verify_piece_checksum(&data, &core)
                .map_err(|error| fail(format!("the source piece failed its checksum: {error}")))?;
            verify_content(chunk, &data)?;
            Ok(data)
        }
        ChunkEncoding::Ec42 => {
            let shard_size = usize::try_from(shard_size_for(chunk.size))
                .map_err(|error| fail(format!("shard size: {error}")))?;
            let mut present: Vec<(u8, Vec<u8>)> = Vec::with_capacity(task.source.len());
            for (shard, source_member) in task.source.iter().zip(&task.source_members) {
                let row = pieces
                    .iter()
                    .find(|row| {
                        row.member_id == source_member.as_str()
                            && row.piece_index == *shard
                            && row.role == PieceRole::Shard
                    })
                    .ok_or_else(|| fail(format!("the source shard {shard} row is gone")))?;
                let data = read_member(assembly, source_member, &row.physical_key, cancel).await?;
                if data.len() != shard_size {
                    return Err(fail(format!(
                        "source shard {shard} holds {} bytes, the shard size is {shard_size}",
                        data.len()
                    )));
                }
                let core = row.checksum.to_core().map_err(|error| {
                    fail(format!("source shard {shard} checksum shape: {error}"))
                })?;
                s3drive_chunk::verify_piece_checksum(&data, &core)
                    .map_err(|error| fail(format!("source shard {shard}: {error}")))?;
                present.push((*shard, data));
            }
            let slices: Vec<(u8, &[u8])> = present
                .iter()
                .map(|(index, data)| (*index, data.as_slice()))
                .collect();
            let content_len = u32::try_from(chunk.size)
                .map_err(|_| fail("chunk size does not fit u32".to_owned()))?;
            let content = s3drive_erasure::reconstruct(&slices, content_len)
                .map_err(|error| fail(format!("reconstruction failed: {error}")))?;
            verify_content(chunk, &content)?;
            let set = s3drive_erasure::encode(&content)
                .map_err(|error| fail(format!("re-encoding failed: {error}")))?;
            let index = usize::from(task.piece_index);
            set.shards
                .get(index)
                .cloned()
                .ok_or_else(|| fail("the task's shard index is out of range".to_owned()))
        }
    }
}

async fn read_member(
    assembly: &Assembly,
    member: &MemberId,
    physical_key: &str,
    cancel: &CancellationToken,
) -> Result<Vec<u8>, RepairFailure> {
    let store_member = assembly
        .fleet()
        .member(member)
        .ok_or_else(|| fail(format!("source member {member} is not in this fleet")))?;
    let key = ObjectKey::new(physical_key.to_owned())
        .map_err(|error| fail(format!("source piece key: {error}")))?;
    let outcome = store_member
        .store()
        .get_range(
            GetRangeRequest::new(key, ByteRange::open_ended(0)),
            cancel.clone(),
        )
        .await
        .map_err(|error| {
            fail(format!(
                "source piece {physical_key} could not be read: {error}"
            ))
        })?;
    Ok(outcome.data.to_vec())
}

fn verify_content(chunk: &ChunkRow, content: &[u8]) -> Result<(), RepairFailure> {
    let digests = s3drive_chunk::compute_chunk_digests(content)
        .map_err(|error| fail(format!("content digest: {error}")))?;
    if u64::from(digests.size) != chunk.size
        || chunk.checksum.to_core().ok().as_ref() != Some(&digests.checksum_wire)
        || digests.block_digests.concat() != chunk.block_digests
    {
        return Err(fail(
            "the rebuilt content does not match the chunk's checksum/block digests".to_owned(),
        ));
    }
    Ok(())
}

fn piece_key(chunk: &ChunkRow, shard: Option<u8>) -> Result<String, RepairFailure> {
    let id = s3drive_pool::ChunkId::parse(chunk.id.as_str())
        .map_err(|error| fail(format!("chunk id: {error}")))?;
    let key = s3drive_pool::chunk_object_key(&id, shard)
        .map_err(|error| fail(format!("piece key derivation: {error}")))?;
    Ok(key.as_str().to_owned())
}

fn render(report: &RepairReport) -> String {
    let mut out = format!(
        "pool:        {}\nmode:        {}\nchecked:     {} chunk(s)\ntasks:       {}{}\nrepaired:    \
         {}{} ({})\n",
        report.pool,
        if report.dry_run { "dry run" } else { "repair" },
        report.chunks_checked,
        report.tasks,
        if report.truncated {
            " (truncated by budget)"
        } else {
            ""
        },
        report.repaired,
        if report.dry_run { " planned" } else { "" },
        bytes_of(Some(report.repaired_bytes))
    );
    if !report.unrecoverable.is_empty() {
        out.push_str("unrecoverable:\n");
        for finding in &report.unrecoverable {
            out.push_str(&format!("  chunk {}: {}\n", finding.chunk, finding.detail));
        }
    }
    if !report.blocked.is_empty() {
        out.push_str("blocked:\n");
        for finding in &report.blocked {
            out.push_str(&format!("  chunk {}: {}\n", finding.chunk, finding.detail));
        }
    }
    if !report.failures.is_empty() {
        out.push_str("failures:\n");
        for finding in &report.failures {
            out.push_str(&format!(
                "  chunk {} piece {} on {}: {}\n",
                finding.chunk,
                finding
                    .piece
                    .map_or_else(|| "-".to_owned(), |p| p.to_string()),
                finding.member.as_deref().unwrap_or("-"),
                finding.detail
            ));
        }
    }
    out
}
