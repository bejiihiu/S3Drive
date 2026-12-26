//! Short catalog transactions of the piece writer.
//!
//! Every function here opens one `IMMEDIATE` transaction on the shared
//! [`PoolCatalog`] and closes it before returning: no transaction and no lock
//! is ever held across a member call. The piece protocol is two such
//! transactions around the member writes plus one per verification mark:
//!
//! - [`prepare_write`] inserts the chunk row (`ready = 0`), takes one ledger
//!   reservation per piece and writes one `write_piece` intent per piece, linking
//!   each reservation to its intent — all in one unit, so a refusal leaves no
//!   half-claimed room and no orphan intent;
//! - [`commit_pieces`] writes the unverified piece rows, releases the
//!   reservations (the bytes are now counted through the rows), and settles
//!   each intent `pending -> applied -> committed` in one unit;
//! - [`mark_present`] / [`mark_stale`] record the VERIFY result;
//! - [`mark_ready`] flips `chunks.ready` once every piece is present;
//! - [`rollback`] gives the room back, abandons (or leaves failed for recovery)
//!   the intents and removes an empty chunk row when nothing pins it.
//!
//! A committed piece intent does **not** bump `pool_state.seq`: the watermark is
//! the control-journal sequence, one record per file commit or delete; T19
//! pinned that and the catalog statements follow it.

use std::sync::{Arc, Mutex, MutexGuard};

use s3drive_capacity::{PoolLimits, member_total};
use s3drive_catalog::pool::gc::delete_swept_chunk;
use s3drive_catalog::pool::journal::{self, IntentOutcome, PieceIntentDetail};
use s3drive_catalog::pool::ledger::{self, MemberLimit, NewReservation, ReservationId};
use s3drive_catalog::pool::{
    Checksum as CatalogChecksum, ChunkEncoding as CatalogEncoding, ChunkId as CatalogChunkId,
    ChunkRow, NewChunk, NewPiece, PieceRole as CatalogRole, PieceRow,
    PieceState as CatalogPieceState, PieceStateMark, PoolCatalog, chunk_get, chunk_insert,
    chunk_mark_ready, piece_mark_state, piece_upsert, pieces_of_chunk,
};
use s3drive_manifest::{ChunkEncoding, ChunkId, Protection};
use s3drive_pool::PieceRole;
use s3drive_transaction::PieceIntent;

use s3drive_core::Checksum;

use crate::digests::ChunkDigests;
use crate::errors::ChunkError;
use crate::piece_write::error::PieceWriteError;
use crate::piece_write::plan::{PlannedPiece, copies_of};
use crate::piece_write::transfer::PutLanded;
use crate::plan::ExistingChunk;

type CatResult<T> = std::result::Result<T, PieceWriteError>;

fn lock_catalog(catalog: &Arc<Mutex<PoolCatalog>>) -> CatResult<MutexGuard<'_, PoolCatalog>> {
    catalog.lock().map_err(|_| PieceWriteError::CatalogLock)
}

/// Read one catalog value under the shared lock.
pub(super) fn with_read<T>(
    catalog: &Arc<Mutex<PoolCatalog>>,
    f: impl FnOnce(&rusqlite::Connection) -> CatResult<T>,
) -> CatResult<T> {
    let guard = lock_catalog(catalog)?;
    guard.read_with(f)
}

/// Run one `IMMEDIATE` catalog transaction under the shared lock.
fn with_write<T>(
    catalog: &Arc<Mutex<PoolCatalog>>,
    f: impl FnOnce(&mut rusqlite::Transaction<'_>) -> CatResult<T>,
) -> CatResult<T> {
    let mut guard = lock_catalog(catalog)?;
    guard.write_immediate(f)
}

/// Convert a manifest chunk id to the catalog's closed id.
pub(super) fn catalog_chunk_id(id: &ChunkId) -> CatResult<CatalogChunkId> {
    CatalogChunkId::parse(&id.to_hex()).map_err(PieceWriteError::from)
}

/// The catalog spelling of a core checksum.
pub(super) fn catalog_checksum(checksum: &Checksum) -> CatalogChecksum {
    CatalogChecksum::from_core(checksum)
}

/// The catalog spelling of an encoding.
pub(super) fn catalog_encoding(encoding: ChunkEncoding) -> CatalogEncoding {
    match encoding {
        ChunkEncoding::Raw => CatalogEncoding::Raw,
        ChunkEncoding::Ec42 => CatalogEncoding::Ec42,
    }
}

/// The catalog's piece role for a placement role.
pub(super) fn catalog_role(role: PieceRole) -> CatalogRole {
    match role {
        PieceRole::Primary => CatalogRole::Primary,
        PieceRole::Replica => CatalogRole::Replica,
        PieceRole::Shard => CatalogRole::Shard,
    }
}

/// The placement role for a stored piece row.
pub(super) fn placement_role(role: CatalogRole) -> PieceRole {
    match role {
        CatalogRole::Primary => PieceRole::Primary,
        CatalogRole::Replica => PieceRole::Replica,
        CatalogRole::Shard => PieceRole::Shard,
    }
}

/// The core checksum of a stored row, refusing anything that is not the
/// SHA-256 wire form this build writes.
pub(super) fn core_checksum(checksum: &CatalogChecksum) -> CatResult<Checksum> {
    checksum.to_core().map_err(|_| {
        ChunkError::Integrity {
            what: "catalog checksum".to_owned(),
            expected: "a SHA-256 wire value".to_owned(),
            actual: "an unreadable or foreign digest".to_owned(),
        }
        .into()
    })
}

/// What the catalog already holds for a chunk id.
pub(super) enum Existing {
    /// A ready chunk with the same content: reuse it, upload nothing.
    Ready {
        /// The stored chunk row.
        row: ChunkRow,
        /// Every piece row of the chunk.
        pieces: Vec<PieceRow>,
    },
    /// A row exists with the same content but is not ready yet.
    Pending,
    /// A row exists with different content (or shape): a collision.
    Collision,
}

/// Classify an existing chunk row against the content being written.
pub(super) fn classify(
    conn: &rusqlite::Connection,
    cat_id: &CatalogChunkId,
    size: u64,
    checksum: &CatalogChecksum,
    encoding: CatalogEncoding,
    copies: u8,
) -> CatResult<Option<Existing>> {
    let Some(row) = chunk_get(conn, cat_id)? else {
        return Ok(None);
    };
    let same_content = row.size == size
        && row.checksum == *checksum
        && row.encoding == encoding
        && row.copies == copies;
    if !same_content {
        return Ok(Some(Existing::Collision));
    }
    if row.ready {
        let pieces = pieces_of_chunk(conn, cat_id)?;
        Ok(Some(Existing::Ready { row, pieces }))
    } else {
        Ok(Some(Existing::Pending))
    }
}

/// Look a chunk id up for the dedup probe: a pure catalog read mapped to the
/// planner's [`ExistingChunk`] vocabulary. A catalog that cannot answer is a
/// dedup miss (`Pending`), so a broken read never turns into a wrong refusal.
pub(super) fn dedup_lookup(catalog: &Arc<Mutex<PoolCatalog>>, id: &ChunkId) -> ExistingChunk {
    let Ok(cat_id) = catalog_chunk_id(id) else {
        return ExistingChunk::Pending;
    };
    let looked = with_read(catalog, |conn| Ok(chunk_get(conn, &cat_id)?));
    match looked {
        Ok(None) => ExistingChunk::Absent,
        Ok(Some(row)) if !row.ready => ExistingChunk::Pending,
        Ok(Some(row)) => {
            let digest = row
                .checksum
                .to_core()
                .ok()
                .and_then(|checksum| crate::digests::digest_of_wire(&checksum).ok());
            match digest {
                Some(checksum) => ExistingChunk::Ready {
                    size: u32::try_from(row.size).unwrap_or(u32::MAX),
                    checksum,
                },
                None => ExistingChunk::Different {
                    size: u32::try_from(row.size).unwrap_or(u32::MAX),
                    checksum: s3drive_manifest::Digest32::sha256([0u8; 32]),
                },
            }
        }
        Err(_) => ExistingChunk::Pending,
    }
}

/// The reserve + intent slots one prepared chunk owns (aligned with the planned
/// pieces).
#[derive(Debug, Clone)]
pub(super) struct PreparedSlot {
    /// The ledger reservation id.
    pub(super) reservation: ReservationId,
    /// The `piece_journal` row id.
    pub(super) seq: u64,
}

/// What [`prepare_write`] produced.
pub(super) enum Prepared {
    /// The chunk row is inserted, room is reserved and every intent is pending.
    Prepared(Vec<PreparedSlot>),
    /// A concurrent writer (or an earlier attempt) already stored the chunk
    /// ready: nothing was inserted; the existing rows are handed back.
    Reuse {
        /// The stored chunk row.
        row: ChunkRow,
        /// Every piece row of the chunk.
        pieces: Vec<PieceRow>,
    },
}

/// The one catalog transaction before any member call: classify against a race,
/// insert the chunk row, reserve room for every piece and write its intent.
///
/// All of it is one unit. If the chunk turned out to be ready in the meantime we
/// return [`Prepared::Reuse`] with no write; if it is pending or a collision the
/// transaction rolls back and the refusal is typed.
#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_write(
    catalog: &Arc<Mutex<PoolCatalog>>,
    manifest_id: &ChunkId,
    digests: &ChunkDigests,
    encoding: ChunkEncoding,
    protection: Protection,
    pieces: &[PlannedPiece],
    limits: &PoolLimits,
    now_ms: u64,
) -> CatResult<Prepared> {
    let cat_id = catalog_chunk_id(manifest_id)?;
    let checksum = catalog_checksum(&digests.checksum_wire);
    let cat_encoding = catalog_encoding(encoding);
    let copies = copies_of(protection);
    let size = u64::from(digests.size);
    let block_digests: Vec<u8> = digests
        .block_digests
        .iter()
        .flat_map(|digest| digest.iter().copied())
        .collect();

    with_write(catalog, |tx| {
        if let Some(existing) = classify(tx, &cat_id, size, &checksum, cat_encoding, copies)? {
            return match existing {
                Existing::Ready { row, pieces } => Ok(Prepared::Reuse { row, pieces }),
                Existing::Pending => Err(PieceWriteError::ChunkPending {
                    chunk_id: *manifest_id,
                }),
                Existing::Collision => Err(ChunkError::DedupCollision(*manifest_id).into()),
            };
        }
        let open = journal::open_piece_intents_for_chunk(tx, &cat_id)?;
        if let Some(first) = open.first() {
            return Err(PieceWriteError::IntentOpen {
                chunk_id: *manifest_id,
                seq: first.seq,
            });
        }
        chunk_insert(
            tx,
            NewChunk::new(
                cat_id.clone(),
                size,
                checksum.clone(),
                cat_encoding,
                copies,
                block_digests,
                now_ms,
            ),
        )?;

        let member_rows = ledger::member_capacities(tx)?;
        let mut slots = Vec::with_capacity(pieces.len());
        for piece in pieces {
            let bytes = u64::try_from(piece.bytes.len()).unwrap_or(u64::MAX);
            let limit = member_rows
                .iter()
                .find(|row| row.member_id == piece.member.as_str())
                .and_then(|row| row.as_capacity())
                .map_or_else(MemberLimit::undeclared, |mut capacity| {
                    capacity.limit = piece.capacity_limit;
                    match member_total(&capacity, limits) {
                        Some(total) => MemberLimit::of(total),
                        None => MemberLimit::undeclared(),
                    }
                })
                .with_reserve(limits.reserve);
            let reservation = ledger::reserve(
                tx,
                NewReservation {
                    member_id: piece.member.as_str(),
                    chunk_id: &cat_id,
                    piece_index: piece.piece_index,
                    bytes,
                    owner: None,
                },
                limit,
                now_ms,
            )?;
            let intent = PieceIntent::write(
                *manifest_id,
                piece.piece_index,
                bytes,
                piece.digest,
                piece.member.as_str(),
                piece.physical_key.as_str(),
            )
            .to_new_piece_intent()?;
            let seq = journal::begin_piece_intent(tx, intent, now_ms)?;
            ledger::link_reservation(tx, &reservation, seq)?;
            slots.push(PreparedSlot { reservation, seq });
        }
        Ok(Prepared::Prepared(slots))
    })
}

/// Commit every piece row as `unverified` in one catalog transaction: upsert
/// with the landed etag/size, release the reservation (the row now carries the
/// bytes in `indexed_used`), and settle the intent `pending -> applied ->
/// committed`. The ledger delta happens inside `piece_upsert`'s reconcile.
pub(super) fn commit_pieces(
    catalog: &Arc<Mutex<PoolCatalog>>,
    manifest_id: &ChunkId,
    pieces: &[PlannedPiece],
    slots: &[PreparedSlot],
    landed: &[PutLanded],
    now_ms: u64,
) -> CatResult<()> {
    if pieces.len() != slots.len() || pieces.len() != landed.len() {
        return Err(ChunkError::Chunking(
            "piece commit plan and outcomes disagree in length".to_owned(),
        )
        .into());
    }
    let cat_id = catalog_chunk_id(manifest_id)?;
    with_write(catalog, |tx| {
        for ((piece, slot), outcome) in pieces.iter().zip(slots).zip(landed) {
            let new = NewPiece {
                chunk_id: cat_id.clone(),
                piece_index: piece.piece_index,
                role: catalog_role(piece.role),
                member_id: piece.member.as_str().to_owned(),
                physical_key: piece.physical_key.clone(),
                key_digest: piece.key_digest.clone(),
                endpoint_fingerprint: piece.endpoint_fingerprint.clone(),
                checksum: catalog_checksum(&piece.checksum),
                member_etag: outcome.etag.clone(),
                member_size: Some(outcome.size),
                state: CatalogPieceState::Unverified,
                verified_at_ms: None,
                written_at_ms: now_ms,
            };
            piece_upsert(tx, new)?;
            ledger::release(tx, &slot.reservation)?;
            journal::finish_piece_intent(tx, slot.seq, IntentOutcome::Applied, now_ms)?;
            journal::finish_piece_intent(tx, slot.seq, IntentOutcome::Committed, now_ms)?;
        }
        Ok(())
    })
}

/// Record one piece as verified present (VERIFY step).
pub(super) fn mark_present(
    catalog: &Arc<Mutex<PoolCatalog>>,
    manifest_id: &ChunkId,
    piece_index: u8,
    member: &str,
    etag: Option<&str>,
    size: u64,
    now_ms: u64,
) -> CatResult<()> {
    let cat_id = catalog_chunk_id(manifest_id)?;
    let member = member.to_owned();
    let etag = etag.map(str::to_owned);
    with_write(catalog, |tx| {
        piece_mark_state(
            tx,
            PieceStateMark {
                chunk_id: cat_id,
                piece_index,
                member_id: member,
                state: CatalogPieceState::Present,
                member_etag: etag,
                member_size: Some(size),
                now_ms,
            },
        )?;
        Ok(())
    })
}

/// Flag one piece as stale after a VERIFY mismatch. The recorded etag/size stay
/// as they were; the row now says "not what the catalog promised" so GC/repair
/// can act on it.
pub(super) fn mark_stale(
    catalog: &Arc<Mutex<PoolCatalog>>,
    manifest_id: &ChunkId,
    piece_index: u8,
    member: &str,
    now_ms: u64,
) -> CatResult<()> {
    let cat_id = catalog_chunk_id(manifest_id)?;
    let member = member.to_owned();
    with_write(catalog, |tx| {
        piece_mark_state(
            tx,
            PieceStateMark {
                chunk_id: cat_id,
                piece_index,
                member_id: member,
                state: CatalogPieceState::Stale,
                member_etag: None,
                member_size: None,
                now_ms,
            },
        )?;
        Ok(())
    })
}

/// Mark the chunk ready once every piece is present.
pub(super) fn mark_ready(
    catalog: &Arc<Mutex<PoolCatalog>>,
    manifest_id: &ChunkId,
    now_ms: u64,
) -> CatResult<()> {
    let cat_id = catalog_chunk_id(manifest_id)?;
    with_write(catalog, |tx| {
        chunk_mark_ready(tx, &cat_id, now_ms)?;
        Ok(())
    })
}

/// How one intent is settled during a rollback: abandoned when the attempt
/// definitely left nothing behind, failed when the bytes may have landed and
/// recovery has to decide.
pub(super) struct RollbackIntent {
    /// The `piece_journal` row.
    pub(super) seq: u64,
    /// `IntentOutcome::Abandoned` or `IntentOutcome::Failed`.
    pub(super) outcome: IntentOutcome,
    /// The refusal to record in the row's detail, when there is one.
    pub(super) detail: Option<PieceIntentDetail>,
}

/// Give the reservations back, settle the intents and drop the chunk row when
/// nothing pins it any more (no open intent, no piece row, unreferenced).
///
/// A `Failed` intent is deliberately left open: `gc_reachable` (T28) pins the
/// chunk row while a write intent is non-terminal, and recovery (T21) HEADs the
/// key to either adopt our bytes or abandon them. Only when every intent is
/// abandoned does this remove the empty chunk row.
pub(super) fn rollback(
    catalog: &Arc<Mutex<PoolCatalog>>,
    manifest_id: &ChunkId,
    reservations: &[ReservationId],
    intents: &[RollbackIntent],
    now_ms: u64,
) -> CatResult<()> {
    let cat_id = catalog_chunk_id(manifest_id)?;
    with_write(catalog, |tx| {
        for reservation in reservations {
            ledger::release(tx, reservation)?;
        }
        for intent in intents {
            if let Some(detail) = &intent.detail {
                journal::set_piece_intent_detail(tx, intent.seq, detail, now_ms)?;
            }
            journal::finish_piece_intent(tx, intent.seq, intent.outcome, now_ms)?;
        }
        if intents
            .iter()
            .all(|intent| intent.outcome == IntentOutcome::Abandoned)
        {
            // the row is unpinned once the intents are terminal; the sweep
            // helper refuses to delete it if anything still references it.
            let _ = delete_swept_chunk(tx, &cat_id)?;
        }
        Ok(())
    })
}
