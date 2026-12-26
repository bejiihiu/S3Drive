//! The catalog and journal half of a piece move: snapshots, intents, the swap
//! transaction, and the orchestration of copy → verify → swap → delete.

use std::time::Instant;

use tokio_util::sync::CancellationToken;

use s3drive_catalog::pool::ChunkId;
use s3drive_catalog::pool::journal::{self, IntentOutcome, NewPieceIntent};
use s3drive_catalog::pool::{
    Checksum as StoredChecksum, ChunksError, PieceIntentRow, PieceIntentState, PieceOp, PieceRow,
    PieceSwap, chunk_get, piece_swap_member, pieces_of_chunk,
};
use s3drive_core::{Checksum, Etag};
use s3drive_storage::{HeadRequest, StorageError};

use super::ChunkSnapshot;
use super::Ends;
use super::io::{self, Costs, Landed, drop_source, now_ms, piece_digest, stored_checksum};
use crate::piece::MoveRequest;
use crate::piece::PieceMoveOutcome;
use crate::throttle::{Throttle, ThrottleError};
use crate::{LandedCopy, MoveCtx, MoveError, Verification};

pub(super) fn label_of(request: &MoveRequest) -> String {
    format!("{}/{}", request.chunk_id, request.piece_index)
}

// ---------------------------------------------------------------------------
// catalog reads and journal rows
// ---------------------------------------------------------------------------

pub(super) async fn load_snapshot(
    ctx: &MoveCtx,
    request: &MoveRequest,
) -> Result<ChunkSnapshot, MoveError> {
    let chunk_id = request.chunk_id.clone();
    ctx.catalog_call(move |catalog| {
        catalog.read_with(|conn| -> Result<ChunkSnapshot, MoveError> {
            let Some(chunk) = chunk_get(conn, &chunk_id)? else {
                return Err(MoveError::SourceMissing {
                    key: chunk_id.to_string(),
                    reason: "the chunk is not in the catalog".to_owned(),
                });
            };
            let pieces = pieces_of_chunk(conn, &chunk_id)?;
            Ok(ChunkSnapshot { chunk, pieces })
        })
    })
    .await
}

pub(super) async fn open_intent(
    ctx: &MoveCtx,
    request: &MoveRequest,
) -> Result<Option<PieceIntentRow>, MoveError> {
    let chunk_id = request.chunk_id.clone();
    let rows = ctx
        .catalog_call(move |catalog| {
            catalog.read_with(|conn| -> Result<Vec<PieceIntentRow>, MoveError> {
                Ok(journal::open_piece_intents_for_chunk(conn, &chunk_id)?)
            })
        })
        .await?;
    Ok(rows.into_iter().rev().find(|row| {
        row.op == PieceOp::MovePiece
            && row.piece_index == request.piece_index
            && row.src_member.as_deref() == Some(request.from_member.as_str())
            && row.dst_member.as_deref() == Some(request.to_member.as_str())
            && row.src_physical.as_deref() == Some(request.physical_key.as_str())
            && row.dst_physical.as_deref() == Some(request.physical_key.as_str())
    }))
}

pub(super) async fn begin_intent(
    ctx: &MoveCtx,
    request: &MoveRequest,
    etag: &Etag,
) -> Result<u64, MoveError> {
    let intent = NewPieceIntent::new(
        PieceOp::MovePiece,
        request.chunk_id.clone(),
        request.piece_index,
        request.bytes,
        request.checksum.clone(),
    )
    .source(request.from_member.as_str())
    .source_physical(request.physical_key.as_str())
    .source_etag(etag.as_str())
    .destination(request.to_member.as_str())
    .destination_physical(request.physical_key.as_str());
    let now = now_ms();
    ctx.catalog_call(move |catalog| {
        catalog.write(move |tx| journal::begin_piece_intent(tx, intent, now))
    })
    .await
}

pub(super) async fn close_intent(ctx: &MoveCtx, seq: u64) -> Result<(), MoveError> {
    let now = now_ms();
    ctx.catalog_call(move |catalog| {
        catalog.write(|tx| journal::finish_piece_intent(tx, seq, IntentOutcome::Committed, now))
    })
    .await
}

pub(super) async fn abandon_intent(ctx: &MoveCtx, seq: u64) {
    let now = now_ms();
    let answer = ctx
        .catalog_call(move |catalog| {
            catalog.write(|tx| journal::finish_piece_intent(tx, seq, IntentOutcome::Abandoned, now))
        })
        .await;
    if let Err(error) = answer {
        tracing::warn!(seq, %error, "an abandoned piece move intent could not be closed");
    }
}

// ---------------------------------------------------------------------------
// copy → verify → swap → delete
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub(super) async fn copy_and_commit(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    open: Option<PieceIntentRow>,
    expected_digest: Checksum,
    throttle: &Throttle,
    cancel: &CancellationToken,
) -> Result<PieceMoveOutcome, MoveError> {
    let (seq, resumed) = match open {
        Some(row) if row.state == PieceIntentState::Pending => (row.seq, true),
        Some(row) => {
            abandon_intent(ctx, row.seq).await;
            (
                begin_intent(ctx, request, &ends.expected_etag).await?,
                false,
            )
        }
        None => (
            begin_intent(ctx, request, &ends.expected_etag).await?,
            false,
        ),
    };
    let mut costs = Costs::default();

    let landed = match io::land(
        ctx,
        request,
        ends,
        throttle,
        resumed,
        &expected_digest,
        &mut costs,
        cancel,
    )
    .await
    {
        Ok(landed) => landed,
        Err(error) => {
            // nothing of ours is at the destination (or the member refused the
            // create): the intent has nothing to wait for. an uncertain storage
            // answer or a cancellation keeps the row open for recovery/resume.
            let abandon = match &error {
                MoveError::DestinationExists { .. }
                | MoveError::DestinationDiffers { .. }
                | MoveError::SourceChanged { .. }
                | MoveError::SourceCopyMissing { .. }
                | MoveError::ChecksumNotWire { .. }
                | MoveError::InvalidKey { .. }
                | MoveError::TooLarge { .. } => true,
                MoveError::Cancelled | MoveError::Throttle(ThrottleError::Cancelled) => false,
                MoveError::Throttle(_) => true,
                _ => false,
            };
            if abandon {
                abandon_intent(ctx, seq).await;
            }
            return Err(error);
        }
    };

    let verified = if landed.adopted {
        // land read the adopted copy back and matched it against our digest
        Verification::Reread {
            bytes: request.bytes,
        }
    } else {
        match io::verify(ctx, request, ends, throttle, &landed, &mut costs, cancel).await {
            Ok(verified) => verified,
            Err(
                error
                @ (MoveError::DestinationDiffers { .. } | MoveError::VerifyUnavailable { .. }),
            ) => {
                io::discard(ctx, request, ends, &landed, seq).await;
                return Err(error);
            }
            Err(error) => return Err(error),
        }
    };

    commit(ctx, request, ends, &landed, seq).await?;

    let mut outcome = PieceMoveOutcome {
        chunk_id: request.chunk_id.clone(),
        piece_index: request.piece_index,
        from_member: request.from_member.clone(),
        to_member: request.to_member.clone(),
        seq,
        bytes: request.bytes,
        bytes_read: costs.bytes_read,
        bytes_written: costs.bytes_written,
        requests: costs.requests,
        verified,
        destination: landed.info.clone(),
        source_removed: false,
        leftover: None,
        resumed,
    };
    let (removed, leftover) = drop_source(ctx, ends, request, cancel).await;
    outcome.requests += 1;
    outcome.source_removed = removed;
    outcome.leftover = leftover;
    if removed && !cancel.is_cancelled() {
        close_intent(ctx, seq).await?;
    }
    Ok(outcome)
}

pub(super) async fn finish_after_swap(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    landed_row: &PieceRow,
    seq: u64,
    cancel: &CancellationToken,
) -> Result<PieceMoveOutcome, MoveError> {
    let (removed, leftover) = drop_source(ctx, ends, request, cancel).await;
    if removed && !cancel.is_cancelled() {
        close_intent(ctx, seq).await?;
    }
    Ok(PieceMoveOutcome {
        chunk_id: request.chunk_id.clone(),
        piece_index: request.piece_index,
        from_member: request.from_member.clone(),
        to_member: request.to_member.clone(),
        seq,
        bytes: request.bytes,
        bytes_read: 0,
        bytes_written: 0,
        requests: 1,
        verified: Verification::Recorded,
        destination: landed_info(request, landed_row),
        source_removed: removed,
        leftover,
        resumed: true,
    })
}

pub(super) async fn complete_outcome(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    landed_row: &PieceRow,
    cancel: &CancellationToken,
) -> Result<PieceMoveOutcome, MoveError> {
    let mut requests = 0_u64;
    let mut source_removed = false;
    let mut leftover = None;
    let started = Instant::now();
    let answer = ends
        .source
        .head(HeadRequest::new(ends.key.clone()), cancel.clone())
        .await;
    ctx.observe(&ends.source_id, started, &answer).await;
    requests += 1;
    match answer {
        Ok(_found) => {
            let (removed, why) = drop_source(ctx, ends, request, cancel).await;
            requests += 1;
            source_removed = removed;
            leftover = why;
        }
        Err(StorageError::NotFound { .. }) => source_removed = true,
        Err(error) => {
            leftover = Some(format!("the source member did not answer: {error}"));
        }
    }
    Ok(PieceMoveOutcome {
        chunk_id: request.chunk_id.clone(),
        piece_index: request.piece_index,
        from_member: request.from_member.clone(),
        to_member: request.to_member.clone(),
        seq: 0,
        bytes: request.bytes,
        bytes_read: 0,
        bytes_written: 0,
        requests,
        verified: Verification::Recorded,
        destination: landed_info(request, landed_row),
        source_removed,
        leftover,
        resumed: true,
    })
}

fn landed_info(request: &MoveRequest, row: &PieceRow) -> LandedCopy {
    LandedCopy {
        member: row.member_id.clone(),
        physical_key: row.physical_key.clone(),
        etag: row.member_etag.clone(),
        size: row.member_size.unwrap_or(request.bytes),
    }
}

async fn commit(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    landed: &Landed,
    seq: u64,
) -> Result<(), MoveError> {
    let now = now_ms();
    let chunk_id: ChunkId = request.chunk_id.clone();
    let piece_index = request.piece_index;
    let from = request.from_member.as_str().to_owned();
    let to = request.to_member.as_str().to_owned();
    let physical = request.physical_key.clone();
    let expected_fingerprint = ends.destination_fingerprint.clone();
    let checksum: StoredChecksum = stored_checksum(&landed.digest);
    let etag = landed.info.etag.clone();
    let size = request.bytes;

    let answer: Result<(), MoveError> = ctx
        .catalog_call(move |catalog| {
            catalog.write_immediate(|tx| -> Result<(), MoveError> {
                // the destination row's provenance derives from the catalog's
                // own member and pool rows, never from the source row
                use rusqlite::OptionalExtension as _;
                let pool_name: Option<String> = tx
                    .query_row("SELECT name FROM pool_state WHERE id = 1", [], |row| {
                        row.get(0)
                    })
                    .optional()?;
                let Some(pool_name) = pool_name else {
                    return Err(MoveError::Catalog(
                        s3drive_catalog::pool::CatalogError::CorruptRow {
                            table: "pool_state",
                            id: "1".to_owned(),
                            reason: "the row is missing".to_owned(),
                        },
                    ));
                };
                let member: Option<(String, String, String)> = tx
                    .query_row(
                        "SELECT prefix, endpoint, bucket FROM members WHERE id = ?1",
                        rusqlite::params![to],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()?;
                let Some((prefix, endpoint, bucket)) = member else {
                    return Err(MoveError::Chunks(ChunksError::UnknownMember(to.clone())));
                };
                let Some(chunk) = chunk_get(tx, &chunk_id)? else {
                    return Err(MoveError::Chunks(ChunksError::ChunkNotFound(
                        chunk_id.clone(),
                    )));
                };
                let shard = match chunk.encoding {
                    s3drive_catalog::pool::ChunkEncoding::Raw => None,
                    s3drive_catalog::pool::ChunkEncoding::Ec42 => Some(piece_index),
                };
                let key_digest =
                    s3drive_pool::piece_key_digest(&prefix, &pool_name, chunk_id.as_str(), shard);
                let fingerprint =
                    s3drive_pool::member_endpoint_fingerprint(&to, &endpoint, &bucket, &prefix);
                if fingerprint != expected_fingerprint {
                    return Err(MoveError::Chunks(ChunksError::InvalidProvenance {
                        chunk_id: chunk_id.clone(),
                        field: "endpoint fingerprint",
                        reason: format!(
                            "the move context fingerprint for member {to} does not match the \
                             catalog member row"
                        ),
                    }));
                }
                piece_swap_member(
                    tx,
                    PieceSwap {
                        chunk_id: chunk_id.clone(),
                        piece_index,
                        from_member: from.clone(),
                        to_member: to.clone(),
                        physical_key: physical.clone(),
                        key_digest: key_digest.clone(),
                        endpoint_fingerprint: fingerprint.clone(),
                        checksum: checksum.clone(),
                        member_etag: etag.clone(),
                        member_size: Some(size),
                        now_ms: now,
                    },
                )?;
                journal::finish_piece_intent(tx, seq, IntentOutcome::Applied, now)?;
                Ok(())
            })
        })
        .await;

    match answer {
        Ok(()) => Ok(()),
        Err(error) => {
            let discards = matches!(
                &error,
                MoveError::Chunks(
                    ChunksError::PieceExists { .. }
                        | ChunksError::PieceNotFound { .. }
                        | ChunksError::InvalidProvenance { .. }
                )
            );
            if discards {
                io::discard(ctx, request, ends, landed, seq).await;
            }
            Err(flavour_commit_error(error, request))
        }
    }
}

fn flavour_commit_error(error: MoveError, request: &MoveRequest) -> MoveError {
    match error {
        MoveError::Chunks(ChunksError::PieceExists { .. }) => MoveError::DestinationExists {
            key: label_of(request),
            member: request.to_member.as_str().to_owned(),
        },
        MoveError::Chunks(ChunksError::PieceNotFound { .. }) => MoveError::SourceCopyMissing {
            member: request.from_member.as_str().to_owned(),
        },
        other => other,
    }
}

/// Re-export for the entry module: the digest check lives with the bytes, the
/// entry needs it before any member call.
pub(super) fn check_checksum(stored: &StoredChecksum, label: &str) -> Result<Checksum, MoveError> {
    piece_digest(stored, label)
}
