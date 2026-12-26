//! Replaying a validated snapshot body and the journal records above its
//! watermark into a fresh catalog.
//!
//! Everything runs inside the catalog's own `write_immediate` doors. The fresh
//! catalog is stamped with the snapshot's epoch and seq first, so the replayed
//! `file-commit`/`file-delete` records bump `pool_state.seq` onto exactly the
//! seq the chain gave them; a record whose commit lands on another seq is
//! refused as a disagreement.

use rusqlite::{Transaction, params};
use s3drive_catalog::pool::journal::bump_seq;
use s3drive_catalog::pool::snapshots::{
    NewSnapshot, NewSnapshotRef, create_snapshot, snapshot_add_ref, snapshot_delete,
    snapshot_drop_refs, snapshot_get, snapshot_mark_deleting,
};
use s3drive_catalog::pool::{
    Checksum as CatalogChecksum, ChunkEncoding as CatalogEncoding, ChunkId as CatalogChunkId,
    FileRef as CatalogFileRef, FileState, FileTombstone, FilesError, GenerationCommit, NewChunk,
    NewChunkRef, PoolCatalog, chunk_insert, commit_generation, file_get, tombstone_file,
};
use s3drive_core::encoding::base64_decode;

use super::wire::{
    ChunkWire, FileWire, GenerationWire, MemberWire, PieceWire, RefWire, SnapshotBody,
    SnapshotRefWire, SnapshotRowWire,
};
use crate::errors::TxnError;
use crate::publish::{
    FileCommitPayload, FileDeletePayload, SnapshotCreatedPayload, SnapshotDeletedPayload,
};

/// One journal record prepared for replay: its manifest was fetched and
/// sha-verified and its refs were derived from the manifest bytes.
#[derive(Debug, Clone)]
pub(crate) enum PreparedRecord {
    Commit {
        seq: u64,
        payload: FileCommitPayload,
        refs: Vec<NewChunkRef>,
    },
    Delete {
        seq: u64,
        payload: FileDeletePayload,
    },
    SnapshotCreated {
        seq: u64,
        payload: SnapshotCreatedPayload,
    },
    SnapshotDeleted {
        seq: u64,
        payload: SnapshotDeletedPayload,
    },
}

/// How many rows a replay wrote.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ReplayCounts {
    pub members: u64,
    pub chunks: u64,
    pub files: u64,
    pub generations: u64,
    pub refs: u64,
    pub pieces: u64,
    pub snapshots: u64,
    pub snapshot_refs: u64,
    pub records: u64,
}

/// Stamp `epoch` and `seq` on the fresh catalog's `pool_state` row.
pub(crate) fn stamp_state(
    catalog: &mut PoolCatalog,
    epoch: &str,
    seq: u64,
    now_ms: u64,
) -> Result<(), TxnError> {
    let seq = to_i64("seq", seq)?;
    let now = to_i64("now_ms", now_ms)?;
    catalog.write_immediate(|tx| -> Result<(), TxnError> {
        let changed = tx.execute(
            "UPDATE pool_state SET epoch = ?1, seq = ?2, updated_at_ms = ?3 WHERE id = 1",
            params![epoch, seq, now],
        )?;
        if changed != 1 {
            return Err(TxnError::SnapshotDisagrees {
                what: "pool_state".to_owned(),
                detail: "the fresh catalog has no pool_state row".to_owned(),
            });
        }
        Ok(())
    })
}

/// Insert every row of the snapshot body.
pub(crate) fn apply_body(
    catalog: &mut PoolCatalog,
    body: &SnapshotBody,
    now_ms: u64,
) -> Result<ReplayCounts, TxnError> {
    let mut counts = ReplayCounts {
        members: body.members.len() as u64,
        chunks: body.chunks.len() as u64,
        files: body.files.len() as u64,
        generations: body.generations.len() as u64,
        refs: body.refs.len() as u64,
        pieces: body.pieces.len() as u64,
        snapshots: body.snapshots.len() as u64,
        snapshot_refs: body.snapshot_refs.len() as u64,
        records: 0,
    };
    let _ = now_ms;
    catalog.write_immediate(|tx| -> Result<(), TxnError> {
        for member in &body.members {
            insert_member(tx, member)?;
        }
        for chunk in &body.chunks {
            insert_chunk(tx, chunk)?;
        }
        for file in &body.files {
            insert_file(tx, file)?;
        }
        for generation in &body.generations {
            insert_generation(tx, generation)?;
        }
        for reference in &body.refs {
            insert_ref(tx, reference)?;
        }
        for piece in &body.pieces {
            insert_piece(tx, piece)?;
        }
        for snapshot in &body.snapshots {
            insert_snapshot(tx, snapshot)?;
        }
        for reference in &body.snapshot_refs {
            insert_snapshot_ref(tx, reference)?;
        }
        rebuild_capacity(tx, &body.members)?;
        Ok(())
    })?;
    counts.records = 0;
    Ok(counts)
}

/// Replay the prepared records in order; every commit must bump `pool_state.seq`
/// onto the record's own seq.
pub(crate) fn apply_records(
    catalog: &mut PoolCatalog,
    records: &[PreparedRecord],
) -> Result<u64, TxnError> {
    let mut applied = 0u64;
    for record in records {
        catalog.write_immediate(|tx| -> Result<(), TxnError> {
            match record {
                PreparedRecord::Commit { seq, payload, refs } => {
                    apply_commit(tx, *seq, payload, refs)
                }
                PreparedRecord::Delete { seq, payload } => apply_delete(tx, *seq, payload),
                PreparedRecord::SnapshotCreated { seq, payload } => {
                    apply_snapshot_created(tx, *seq, payload)
                }
                PreparedRecord::SnapshotDeleted { seq, payload } => {
                    apply_snapshot_deleted(tx, *seq, payload)
                }
            }
        })?;
        applied += 1;
    }
    Ok(applied)
}

fn apply_commit(
    tx: &mut Transaction<'_>,
    seq: u64,
    payload: &FileCommitPayload,
    refs: &[NewChunkRef],
) -> Result<(), TxnError> {
    let file_ref = CatalogFileRef::parse(&payload.file_ref)?;
    let commit = GenerationCommit {
        file_key: payload.file_key.clone(),
        file_ref,
        base_generation: payload.generation.saturating_sub(1),
        manifest_key: payload.manifest_key.clone(),
        manifest_sha256: payload.manifest_sha256.clone(),
        size: payload.size,
        chunk_size: payload.chunk_size,
        head_etag: None,
        refs: refs.to_vec(),
        now_ms: payload.committed_at_ms,
    };
    let disagree = |detail: String| TxnError::SnapshotDisagrees {
        what: format!("journal record {seq}"),
        detail,
    };
    match commit_generation(tx, commit) {
        Ok(outcome) => {
            if outcome.seq != seq {
                return Err(disagree(format!(
                    "the commit landed on seq {}, not {seq}",
                    outcome.seq
                )));
            }
            Ok(())
        }
        Err(FilesError::VersionConflict {
            expected, found, ..
        }) => Err(disagree(format!(
            "file {} is at generation {found}, the commit expects {expected}",
            payload.file_key
        ))),
        Err(error @ FilesError::ChunkNotFound(_)) | Err(error @ FilesError::InvalidRef { .. }) => {
            Err(disagree(format!(
                "the generation names a chunk the snapshot does not hold: {error}"
            )))
        }
        Err(other) => Err(other.into()),
    }
}

fn apply_delete(
    tx: &mut Transaction<'_>,
    seq: u64,
    payload: &FileDeletePayload,
) -> Result<(), TxnError> {
    let disagree = |detail: String| TxnError::SnapshotDisagrees {
        what: format!("journal record {seq}"),
        detail,
    };
    let Some(file) = file_get(tx, &payload.file_key)? else {
        return Err(disagree(format!(
            "file {} is not in the snapshot",
            payload.file_key
        )));
    };
    if file.generation != payload.base_generation {
        return Err(disagree(format!(
            "file {} is at generation {}, the delete expects base {}",
            payload.file_key, file.generation, payload.base_generation
        )));
    }
    if let Some(sha) = &payload.manifest_sha256
        && file.manifest_sha256.as_deref() != Some(sha.as_str())
    {
        return Err(disagree(format!(
            "file {} carries another manifest sha than the delete record",
            payload.file_key
        )));
    }
    if file.state == FileState::Deleted {
        return Err(disagree(format!(
            "file {} is already deleted in the snapshot",
            payload.file_key
        )));
    }
    let tombstone = FileTombstone {
        file_key: payload.file_key.clone(),
        base_generation: payload.base_generation,
        head_etag: None,
        now_ms: payload.deleted_at_ms,
    };
    let outcome = tombstone_file(tx, tombstone)?;
    if outcome.seq != seq {
        return Err(disagree(format!(
            "the tombstone landed on seq {}, not {seq}",
            outcome.seq
        )));
    }
    Ok(())
}

fn apply_snapshot_created(
    tx: &mut Transaction<'_>,
    seq: u64,
    payload: &SnapshotCreatedPayload,
) -> Result<(), TxnError> {
    let disagree = |detail: String| TxnError::SnapshotDisagrees {
        what: format!("journal record {seq}"),
        detail,
    };
    if snapshot_get(tx, &payload.id)?.is_some() {
        return Err(disagree(format!(
            "snapshot {} already exists in the snapshot",
            payload.id
        )));
    }
    create_snapshot(
        tx,
        NewSnapshot {
            id: payload.id.clone(),
            name: Some(payload.name.clone()),
            record_key: payload.record_key.clone(),
        },
        payload.created_at_ms,
    )?;
    for reference in &payload.refs {
        snapshot_add_ref(
            tx,
            &payload.id,
            NewSnapshotRef {
                file_key: reference.file_key.clone(),
                generation: reference.generation,
                manifest_sha256: reference.manifest_sha256.clone(),
            },
        )
        .map_err(|error| disagree(format!("snapshot ref refused: {error}")))?;
    }
    let landed = bump_seq(tx, payload.created_at_ms)?;
    if landed != seq {
        return Err(disagree(format!(
            "the snapshot created landed on seq {landed}, not {seq}"
        )));
    }
    Ok(())
}

fn apply_snapshot_deleted(
    tx: &mut Transaction<'_>,
    seq: u64,
    payload: &SnapshotDeletedPayload,
) -> Result<(), TxnError> {
    if snapshot_get(tx, &payload.id)?.is_some() {
        snapshot_mark_deleting(tx, &payload.id)?;
        snapshot_drop_refs(tx, &payload.id)?;
        snapshot_delete(tx, &payload.id)?;
    }
    let landed = bump_seq(tx, 0)?;
    if landed != seq {
        return Err(TxnError::SnapshotDisagrees {
            what: format!("journal record {seq}"),
            detail: format!("the snapshot delete landed on seq {landed}, not {seq}"),
        });
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// row inserts
// ---------------------------------------------------------------------------

fn insert_member(tx: &Transaction<'_>, m: &MemberWire) -> Result<(), TxnError> {
    tx.execute(
        "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
                capacity_limit, failure_domain, health, lifecycle, health_at_ms, added_at_ms,
                detached_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
        params![
            m.id,
            m.provider,
            m.endpoint,
            m.region,
            m.bucket,
            m.prefix,
            m.mode,
            m.weight,
            m.capacity_limit,
            m.failure_domain,
            m.health,
            m.lifecycle,
            m.health_at_ms,
            m.added_at_ms,
            m.detached_at_ms,
        ],
    )?;
    Ok(())
}

fn insert_chunk(tx: &mut Transaction<'_>, chunk: &ChunkWire) -> Result<(), TxnError> {
    let id = CatalogChunkId::parse(&chunk.id)?;
    let checksum = CatalogChecksum::parse(&chunk.checksum)?;
    let encoding = match chunk.encoding.as_str() {
        "raw" => CatalogEncoding::Raw,
        "ec-4-2" => CatalogEncoding::Ec42,
        other => {
            return Err(TxnError::SnapshotDisagrees {
                what: "chunks".to_owned(),
                detail: format!("unknown encoding {other:?}"),
            });
        }
    };
    let block_digests =
        base64_decode(&chunk.block_digests).map_err(|error| TxnError::SnapshotDisagrees {
            what: "chunks".to_owned(),
            detail: format!("chunk {id} block_digests is not base64: {error}"),
        })?;
    let copies = u8::try_from(chunk.copies).map_err(|_| TxnError::SnapshotDisagrees {
        what: "chunks".to_owned(),
        detail: format!("chunk {id} copies {} is not 1 or 2", chunk.copies),
    })?;
    let new = NewChunk::new(
        id,
        nonneg("chunk size", chunk.size)?,
        checksum,
        encoding,
        copies,
        block_digests,
        nonneg("chunk created_at_ms", chunk.created_at_ms)?,
    )
    .with_ready(chunk.ready);
    chunk_insert(tx, new)?;
    Ok(())
}

fn insert_file(tx: &Transaction<'_>, file: &FileWire) -> Result<(), TxnError> {
    tx.execute(
        "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size,
                manifest_sha256, head_etag, state, created_at_ms, modified_at_ms, deleted_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            file.file_key,
            file.file_ref,
            file.generation,
            file.size,
            file.chunk_size,
            file.manifest_sha256,
            file.head_etag,
            file.state,
            file.created_at_ms,
            file.modified_at_ms,
            file.deleted_at_ms,
        ],
    )?;
    Ok(())
}

fn insert_generation(tx: &Transaction<'_>, g: &GenerationWire) -> Result<(), TxnError> {
    tx.execute(
        "INSERT INTO chunk_generations(file_key, generation, manifest_key, manifest_sha256,
                size, chunk_size, chunk_count, parent_generation, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            g.file_key,
            g.generation,
            g.manifest_key,
            g.manifest_sha256,
            g.size,
            g.chunk_size,
            g.chunk_count,
            g.parent_generation,
            g.created_at_ms,
        ],
    )?;
    Ok(())
}

fn insert_ref(tx: &Transaction<'_>, r: &RefWire) -> Result<(), TxnError> {
    tx.execute(
        "INSERT INTO chunk_refs(file_key, generation, chunk_index, chunk_id, size, checksum,
                encoding, blocks_digest)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            r.file_key,
            r.generation,
            r.chunk_index,
            r.chunk_id,
            r.size,
            r.checksum,
            r.encoding,
            r.blocks_digest,
        ],
    )?;
    Ok(())
}

fn insert_piece(tx: &Transaction<'_>, p: &PieceWire) -> Result<(), TxnError> {
    tx.execute(
        "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                key_digest, endpoint_fingerprint, checksum, member_etag, member_size, state,
                verified_at_ms, written_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![
            p.chunk_id,
            p.piece_index,
            p.role,
            p.member_id,
            p.physical_key,
            p.key_digest,
            p.endpoint_fingerprint,
            p.checksum,
            p.member_etag,
            p.member_size,
            p.state,
            p.verified_at_ms,
            p.written_at_ms,
        ],
    )?;
    Ok(())
}

fn insert_snapshot(tx: &Transaction<'_>, s: &SnapshotRowWire) -> Result<(), TxnError> {
    tx.execute(
        "INSERT INTO chunk_snapshots(id, name, state, record_key, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![s.id, s.name, s.state, s.record_key, s.created_at_ms],
    )?;
    Ok(())
}

fn insert_snapshot_ref(tx: &Transaction<'_>, r: &SnapshotRefWire) -> Result<(), TxnError> {
    tx.execute(
        "INSERT INTO chunk_snapshot_refs(snapshot_id, file_key, generation, manifest_sha256)
         VALUES (?1, ?2, ?3, ?4)",
        params![r.snapshot_id, r.file_key, r.generation, r.manifest_sha256],
    )?;
    Ok(())
}

/// Recompute `capacity.indexed_used` from the piece rows just inserted so the
/// ledger invariant holds on the restored file from the first read.
fn rebuild_capacity(tx: &Transaction<'_>, members: &[MemberWire]) -> Result<(), TxnError> {
    for member in members {
        let bytes: i64 = tx.query_row(
            "SELECT COALESCE(SUM(CASE WHEN ch.encoding = 'ec-4-2'
                                      THEN ((ch.size + 3) / 4 + 1) / 2 * 2
                                      ELSE ch.size END), 0)
               FROM chunk_pieces p JOIN chunks ch ON ch.id = p.chunk_id
              WHERE p.member_id = ?1",
            params![member.id],
            |row| row.get(0),
        )?;
        tx.execute(
            "INSERT INTO capacity(member_id, indexed_used) VALUES (?1, ?2)
             ON CONFLICT(member_id) DO UPDATE SET indexed_used = excluded.indexed_used",
            params![member.id, bytes],
        )?;
    }
    Ok(())
}

fn nonneg(field: &'static str, value: i64) -> Result<u64, TxnError> {
    u64::try_from(value).map_err(|_| TxnError::SnapshotDisagrees {
        what: "snapshot body".to_owned(),
        detail: format!("{field} {value} is negative"),
    })
}

fn to_i64(field: &'static str, value: u64) -> Result<i64, TxnError> {
    i64::try_from(value).map_err(|_| TxnError::OutOfRange { field, value })
}
