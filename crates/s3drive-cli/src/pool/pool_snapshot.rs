//! `s3drive pool snapshot create|list|show|delete`: pins over committed
//! generations.
//!
//! A snapshot is one `chunk_snapshots` row, its `chunk_snapshot_refs` pins, an
//! immutable control record (`<cp>/snapshots/<id>.json`) and a `snapshot-created`
//! journal record at a bumped `pool_state.seq`, so a catalog restore replays the
//! pin. `delete` tombstones the row, drops its refs and appends `snapshot-deleted`;
//! the chunks it pinned become GC candidates after the grace. Snapshots pin only
//! committed generations of live files (generation >= 1 with a manifest digest).
//!
//! Exit codes: 0 done; 1 an unknown snapshot/file or nothing to pin; 26 the
//! control plane refused.

use std::sync::PoisonError;

use s3drive_catalog::pool::snapshots::{
    NewSnapshot, NewSnapshotRef, check_generation_pin, create_snapshot, new_snapshot_id,
    snapshot_add_ref, snapshot_delete, snapshot_drop_refs, snapshot_find_by_name, snapshot_get,
    snapshot_list, snapshot_mark_deleting, snapshot_refs,
};
use s3drive_catalog::pool::{FileState, SnapshotRefRow, SnapshotRow, SnapshotState, file_get};
use s3drive_manifest::FileRef as ManifestFileRef;
use s3drive_transaction::{
    JournalKind, SNAPSHOT_CREATED_PAYLOAD_FORMAT, SNAPSHOT_DELETED_PAYLOAD_FORMAT,
    SNAPSHOT_FORMAT_VERSION, SnapshotCreatedPayload, SnapshotCreatedRef, SnapshotDeletedPayload,
    SnapshotRecord, SnapshotRef,
};
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::command::{
    SnapshotCommand, SnapshotCreateArgs, SnapshotDeleteArgs, SnapshotListArgs, SnapshotShowArgs,
};
use super::error::PoolError;
use super::store;
use super::{Context, Report, load_document, open_assembly, pool_of, runtime};
use crate::engine::pool::{Adapters, Assembly};
use crate::error::CliError;

/// `pool snapshot ...`.
pub(crate) fn run(
    context: &Context,
    command: SnapshotCommand,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    match command {
        SnapshotCommand::Create(args) => create(context, &args, adapters),
        SnapshotCommand::List(args) => list(context, &args, adapters),
        SnapshotCommand::Show(args) => show(context, &args, adapters),
        SnapshotCommand::Delete(args) => delete(context, &args, adapters),
    }
}

fn opened(
    context: &Context,
    name: &str,
    adapters: &dyn Adapters,
) -> Result<(String, Assembly), CliError> {
    let config = load_document(context)?;
    let document = pool_of(&config, context, Some(name))?;
    let assembly = open_assembly(context, &document, &config, adapters)?;
    Ok((document.name, assembly))
}

/// `snapshot create <pool> [--name NAME] [--file KEY ...]`.
fn create(
    context: &Context,
    args: &SnapshotCreateArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let (pool_name, assembly) = opened(context, &args.pool, adapters)?;
    let id = new_snapshot_id();
    let name = args.name.clone().unwrap_or_else(|| id.clone());
    let plane = assembly.store().plane();
    let record_key = plane
        .snapshot_key(&id)
        .map_err(|error| CliError::message(format!("snapshot id: {error}")))?;
    // select the rows to pin
    let refs: Vec<(String, u64, String)> = {
        let guard = assembly
            .catalog()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.read_with(|conn| -> Result<Vec<(String, u64, String)>, CliError> {
            let mut out = Vec::new();
            if args.file.is_empty() {
                let mut statement = conn
                    .prepare(
                        "SELECT file_key, file_ref, generation, size, chunk_size, \
                             manifest_sha256, head_etag, state, created_at_ms, modified_at_ms, \
                             deleted_at_ms FROM chunk_files WHERE state = 'live' \
                             ORDER BY file_key ASC",
                    )
                    .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
                let mut rows = statement
                    .query([])
                    .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?
                {
                    let file_key: String = row
                        .get("file_key")
                        .map_err(|error| CliError::message(error.to_string()))?;
                    let file_ref: String = row
                        .get("file_ref")
                        .map_err(|error| CliError::message(error.to_string()))?;
                    if file_ref != ManifestFileRef::of_key(&file_key).to_string() {
                        return Err(CliError::integrity(format!(
                            "file {file_key:?} carries a file_ref that is not blake3 of its key"
                        )));
                    }
                    let file = s3drive_catalog::pool::FileRow::from_row(row).map_err(|error| {
                        CliError::integrity(format!("the pool catalog: {error}"))
                    })?;
                    if file.state != FileState::Live || file.generation == 0 {
                        continue;
                    }
                    if let Some(sha) = file.manifest_sha256 {
                        out.push((file.file_key, file.generation, sha));
                    }
                }
            } else {
                for key in &args.file {
                    let file = file_get(conn, key)
                        .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
                    let Some(file) = file else {
                        return Err(CliError::message(format!(
                            "the pool catalog knows no file {key:?}"
                        )));
                    };
                    if file.state != FileState::Live || file.generation == 0 {
                        return Err(CliError::message(format!(
                            "file {key:?} has no live committed generation to pin"
                        )));
                    }
                    let Some(sha) = file.manifest_sha256 else {
                        return Err(CliError::message(format!(
                            "file {key:?} has no committed manifest to pin"
                        )));
                    };
                    out.push((file.file_key, file.generation, sha));
                }
            }
            out.sort();
            out.dedup();
            // refuse a generation that cannot be pinned before the immutable
            // control record is written: a GC pass between selecting the live
            // generations and this transaction (or a catalog whose refs/chunks
            // were already pruned behind it) must not leave an orphan record
            for (key, generation, sha) in &out {
                check_generation_pin(conn, key, *generation, sha).map_err(|error| {
                    CliError::Pool(PoolError::ChunkRefusal(format!(
                        "file {key:?} cannot be pinned into a snapshot: {error}"
                    )))
                })?;
            }
            Ok(out)
        })
    }?;
    if refs.is_empty() {
        return Err(CliError::message(
            "nothing to pin: the pool holds no live committed generation",
        ));
    }
    let runtime = runtime()?;
    let cancel = CancellationToken::new();
    let record = SnapshotRecord {
        format: SNAPSHOT_FORMAT_VERSION,
        epoch: plane.epoch().to_owned(),
        id: id.clone(),
        name: name.clone(),
        created_at_ms: i64::try_from(context.now_ms).unwrap_or(i64::MAX),
        refs: refs
            .iter()
            .map(|(key, generation, sha)| SnapshotRef {
                file_ref: ManifestFileRef::of_key(key),
                generation: *generation,
                manifest_sha256: sha.clone(),
            })
            .collect(),
    };
    // the control record is immutable and CreateNew: write it first, then the
    // catalog rows and the journal record at the seq the rows bumped
    runtime
        .block_on(plane.put_snapshot(&record, cancel.clone()))
        .map_err(|error| {
            CliError::Pool(PoolError::ChunkRefusal(format!(
                "the snapshot record could not be written: {error}"
            )))
        })?;
    let seq = {
        let mut guard = assembly
            .catalog()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard
            .write_immediate(|tx| -> Result<u64, store::TxError> {
                let now_ms = super::now_ms();
                let seq = s3drive_catalog::pool::journal::bump_seq(tx, now_ms)
                    .map_err(|error| store::TxError::Detail(format!("pool_state.seq: {error}")))?;
                let new = NewSnapshot {
                    id: id.clone(),
                    name: Some(name.clone()),
                    record_key: record_key.clone(),
                };
                create_snapshot(tx, new, now_ms)
                    .map_err(|error| store::TxError::Detail(format!("snapshot create: {error}")))?;
                for (key, generation, sha) in &refs {
                    snapshot_add_ref(
                        tx,
                        &id,
                        NewSnapshotRef {
                            file_key: key.clone(),
                            generation: *generation,
                            manifest_sha256: sha.clone(),
                        },
                    )
                    .map_err(|error| {
                        store::TxError::Detail(format!("snapshot ref {key}: {error}"))
                    })?;
                }
                Ok(seq)
            })
            .map_err(|error| {
                CliError::Pool(PoolError::ChunkRefusal(format!(
                    "the snapshot rows could not be written: {error}"
                )))
            })?
    };
    let payload = SnapshotCreatedPayload {
        format: SNAPSHOT_CREATED_PAYLOAD_FORMAT,
        id: id.clone(),
        name: name.clone(),
        record_key,
        created_at_ms: context.now_ms,
        refs: refs
            .iter()
            .map(|(key, generation, sha)| SnapshotCreatedRef {
                file_key: key.clone(),
                generation: *generation,
                manifest_sha256: sha.clone(),
            })
            .collect(),
    };
    let payload_bytes = payload
        .to_json()
        .map_err(|error| CliError::message(format!("the snapshot payload: {error}")))?;
    runtime
        .block_on(plane.append_journal_at(
            seq,
            JournalKind::SnapshotCreated,
            &payload_bytes,
            cancel,
        ))
        .map_err(|error| {
            CliError::Pool(PoolError::ChunkRefusal(format!(
                "the snapshot journal record at seq {seq} could not be appended: {error}"
            )))
        })?;
    let _ = pool_name;
    Ok(Report::done(format!(
        "pool:     {}\nsnapshot:  {} ({}), seq {}\n  pinned {} generation(s):\n{}note:     the \
         snapshot is active; its chunks stay out of GC until `pool snapshot delete`\n",
        pool_name,
        name,
        id,
        seq,
        refs.len(),
        refs.iter()
            .map(|(key, generation, sha)| format!(
                "    {key} generation {generation} (manifest {})\n",
                &sha[..sha.len().min(16)]
            ))
            .collect::<String>()
    )))
}

#[derive(Debug, Serialize)]
struct SnapshotLine {
    id: String,
    name: Option<String>,
    state: String,
    created_at_ms: u64,
    record_key: String,
    refs: usize,
}

fn state_word(state: SnapshotState) -> &'static str {
    match state {
        SnapshotState::Active => "active",
        SnapshotState::Deleting => "deleting",
    }
}

fn list(
    context: &Context,
    args: &SnapshotListArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let (pool_name, assembly) = opened(context, &args.pool, adapters)?;
    let lines = {
        let guard = assembly
            .catalog()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.read_with(|conn| -> Result<Vec<SnapshotLine>, CliError> {
            let rows = snapshot_list(conn)
                .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let refs = snapshot_refs(conn, &row.id)
                    .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?
                    .len();
                out.push(SnapshotLine {
                    state: state_word(row.state).to_owned(),
                    id: row.id,
                    name: row.name,
                    created_at_ms: row.created_at_ms,
                    record_key: row.record_key,
                    refs,
                });
            }
            Ok(out)
        })
    }?;
    if args.json {
        return Ok(Report::done(super::json(&lines)?));
    }
    let mut text = format!("pool: {pool_name}\n");
    if lines.is_empty() {
        text.push_str("snapshots: none\n");
    } else {
        text.push_str(&format!("snapshots: {}\n", lines.len()));
        for line in &lines {
            text.push_str(&format!(
                "  {} {} [{}] {} ref(s), created {} ms\n",
                line.id,
                line.name.as_deref().unwrap_or("-"),
                line.state,
                line.refs,
                line.created_at_ms
            ));
        }
    }
    Ok(Report::done(text))
}

#[derive(Debug, Serialize)]
struct SnapshotDetail {
    id: String,
    name: Option<String>,
    state: String,
    created_at_ms: u64,
    record_key: String,
    refs: Vec<RefLine>,
}

#[derive(Debug, Serialize)]
struct RefLine {
    file_key: String,
    generation: u64,
    manifest_sha256: String,
}

/// Find a snapshot by id, then by operator-visible name.
fn find(conn: &rusqlite::Connection, key: &str) -> Result<Option<SnapshotRow>, CliError> {
    if let Some(row) = snapshot_get(conn, key)
        .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?
    {
        return Ok(Some(row));
    }
    snapshot_find_by_name(conn, key)
        .map_err(|error| CliError::message(format!("the pool catalog: {error}")))
}

fn detail(assembly: &Assembly, key: &str) -> Result<Option<SnapshotDetail>, CliError> {
    let guard = assembly
        .catalog()
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    guard.read_with(|conn| -> Result<Option<SnapshotDetail>, CliError> {
        let Some(row) = find(conn, key)? else {
            return Ok(None);
        };
        let refs: Vec<RefLine> = snapshot_refs(conn, &row.id)
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?
            .into_iter()
            .map(|reference: SnapshotRefRow| RefLine {
                file_key: reference.file_key,
                generation: reference.generation,
                manifest_sha256: reference.manifest_sha256,
            })
            .collect();
        Ok(Some(SnapshotDetail {
            state: state_word(row.state).to_owned(),
            id: row.id,
            name: row.name,
            created_at_ms: row.created_at_ms,
            record_key: row.record_key,
            refs,
        }))
    })
}

fn show(
    context: &Context,
    args: &SnapshotShowArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let (pool_name, assembly) = opened(context, &args.pool, adapters)?;
    let Some(snapshot) = detail(&assembly, &args.id)? else {
        return Err(CliError::message(format!(
            "the pool holds no snapshot {:?} (neither an id nor a name matches)",
            args.id
        )));
    };
    if args.json {
        return Ok(Report::done(super::json(&snapshot)?));
    }
    let mut text = format!(
        "pool:     {pool_name}\nsnapshot: {} ({}) [{}]\nrecord:   {}\ncreated:  {} ms\npins:     \
         {}\n",
        snapshot.name.as_deref().unwrap_or("-"),
        snapshot.id,
        snapshot.state,
        snapshot.record_key,
        snapshot.created_at_ms,
        snapshot.refs.len()
    );
    for reference in &snapshot.refs {
        text.push_str(&format!(
            "  {} generation {} (manifest {})\n",
            reference.file_key, reference.generation, reference.manifest_sha256
        ));
    }
    Ok(Report::done(text))
}

fn delete(
    context: &Context,
    args: &SnapshotDeleteArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let (pool_name, assembly) = opened(context, &args.pool, adapters)?;
    let plane = assembly.store().plane();
    let seq = {
        let mut guard = assembly
            .catalog()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard
            .write_immediate(|tx| -> Result<Option<(u64, u64)>, store::TxError> {
                let Some(row) = find(tx, &args.id)
                    .map_err(|error| store::TxError::Detail(error.to_string()))?
                else {
                    return Ok(None);
                };
                let now_ms = super::now_ms();
                let dropped = if row.state == SnapshotState::Deleting {
                    snapshot_drop_refs(tx, &row.id).map_err(|error| {
                        store::TxError::Detail(format!("snapshot refs: {error}"))
                    })?
                } else {
                    snapshot_mark_deleting(tx, &row.id).map_err(|error| {
                        store::TxError::Detail(format!("snapshot mark: {error}"))
                    })?;
                    snapshot_drop_refs(tx, &row.id).map_err(|error| {
                        store::TxError::Detail(format!("snapshot refs: {error}"))
                    })?
                };
                snapshot_delete(tx, &row.id)
                    .map_err(|error| store::TxError::Detail(format!("snapshot delete: {error}")))?;
                let seq = s3drive_catalog::pool::journal::bump_seq(tx, now_ms)
                    .map_err(|error| store::TxError::Detail(format!("pool_state.seq: {error}")))?;
                Ok(Some((seq, u64::from(dropped))))
            })
            .map_err(|error| {
                CliError::Pool(PoolError::ChunkRefusal(format!(
                    "the snapshot could not be dropped: {error}"
                )))
            })?
    };
    let Some((seq, dropped)) = seq else {
        return Err(CliError::message(format!(
            "the pool holds no snapshot {:?}",
            args.id
        )));
    };
    let runtime = runtime()?;
    let cancel = CancellationToken::new();
    let payload = SnapshotDeletedPayload {
        format: SNAPSHOT_DELETED_PAYLOAD_FORMAT,
        id: args.id.clone(),
    };
    let payload_bytes = payload
        .to_json()
        .map_err(|error| CliError::message(format!("the snapshot payload: {error}")))?;
    runtime
        .block_on(plane.append_journal_at(
            seq,
            JournalKind::SnapshotDeleted,
            &payload_bytes,
            cancel,
        ))
        .map_err(|error| {
            CliError::Pool(PoolError::ChunkRefusal(format!(
                "the snapshot delete journal record at seq {seq} could not be appended: {error}"
            )))
        })?;
    Ok(Report::done(format!(
        "pool:     {pool_name}\nsnapshot: {} dropped ({dropped} ref(s) released), seq {seq}\nnote:     \
         its chunks become GC candidates after the grace period\n",
        args.id
    )))
}
