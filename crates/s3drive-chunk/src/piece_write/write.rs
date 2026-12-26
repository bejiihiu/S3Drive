//! Orchestration of one chunk write: classify, place, prepare, upload under a
//! concurrency bound, roll back on failure, commit piece rows, verify and mark
//! the chunk ready.

use std::sync::Arc;

use futures_util::stream::{self, StreamExt};
use s3drive_catalog::pool::journal::{IntentOutcome, PieceIntentDetail};
use s3drive_catalog::pool::ledger::{ReservationId, member_capacities};
use s3drive_catalog::pool::{ChunkRow, PieceRow, PieceState as StoredPieceState};
use s3drive_fleet::MemberStore;
use s3drive_manifest::{ChunkEncoding, ChunkId, MAX_CHUNK_SIZE, Protection};
use s3drive_pool::MemberId;
use tokio_util::sync::CancellationToken;

use crate::digests::{ChunkDigests, compute_chunk_digests};
use crate::errors::ChunkError;

use super::PieceWriter;
use super::catalog::{self, Existing, Prepared, PreparedSlot};
use super::error::PieceWriteError;
use super::plan::{self, PlannedPiece};
use super::transfer::{self, DeleteOutcome, PutLanded, PutResult, VerifyOutcome};
use super::types::{ChunkWrite, ChunkWriteState, WrittenChunk, WrittenPiece};

impl PieceWriter {
    /// Write one chunk through the piece protocol.
    ///
    /// `now_ms` stamps the chunk row, reservations, intents, piece rows and
    /// verification marks of this call. `cancel` is honoured before every
    /// member call, inside the uploads and on each verification read; a
    /// cancellation after a member call may have landed leaves that piece's
    /// intent `failed` for recovery, never a silent success.
    ///
    /// # Errors
    ///
    /// [`PieceWriteError`]: geometry/policy refusal, placement with no
    /// candidate, admission/ledger refusal, a member put failure, a foreign
    /// object under our key (`PieceCollision`), a dedup id holding other
    /// content (`DedupCollision`), a chunk still pending or pinned by an open
    /// intent, a verify mismatch (`Integrity`) or cancellation.
    pub async fn write_chunk(
        &self,
        write: ChunkWrite<'_>,
        now_ms: u64,
        cancel: &CancellationToken,
    ) -> Result<WrittenChunk, PieceWriteError> {
        if cancel.is_cancelled() {
            return Err(ChunkError::Cancelled.into());
        }
        let content = write.content;
        let len = content.len() as u64;
        if len == 0 {
            return Err(ChunkError::Chunking(
                "chunk 0 is empty; a zero-byte file has no chunks".to_owned(),
            )
            .into());
        }
        if len > MAX_CHUNK_SIZE {
            return Err(ChunkError::TooLarge {
                what: "chunk",
                bytes: len,
                limit: MAX_CHUNK_SIZE,
            }
            .into());
        }
        if len > self.policy.chunk_size {
            return Err(ChunkError::Chunking(format!(
                "chunk is {len} bytes, larger than chunk_size {}",
                self.policy.chunk_size
            ))
            .into());
        }
        let digests = compute_chunk_digests(content)?;
        let protection = write.protection;
        let encoding = match protection {
            Protection::Single | Protection::Mirror2 => ChunkEncoding::Raw,
            Protection::Ec42 => ChunkEncoding::Ec42,
        };
        let copies = plan::copies_of(protection);

        // early classification: a dedup reuse or a collision costs no
        // placement and no member call
        match self.classify(&write.chunk_id, len, &digests, encoding, copies)? {
            Some(Existing::Ready { row, pieces }) => {
                return self
                    .reused_chunk(&write, &digests, encoding, protection, copies, row, pieces);
            }
            Some(Existing::Pending) => {
                return Err(PieceWriteError::ChunkPending {
                    chunk_id: write.chunk_id,
                });
            }
            Some(Existing::Collision) => {
                return Err(ChunkError::DedupCollision(write.chunk_id).into());
            }
            None => {}
        }

        let pool = self.fleet.pool();
        let capacities = catalog::with_read(&self.catalog, |conn| Ok(member_capacities(conn)?))?;
        let candidates = plan::build_candidates(&self.fleet, &capacities, &self.limits)?;
        let planned = plan::place_pieces(
            self.placement.as_ref(),
            &write,
            &digests,
            protection,
            &candidates,
            &pool,
        )?;

        let slots: Vec<PreparedSlot> = match catalog::prepare_write(
            &self.catalog,
            &write.chunk_id,
            &digests,
            encoding,
            protection,
            &planned,
            &self.limits,
            now_ms,
        )? {
            Prepared::Prepared(slots) => slots,
            Prepared::Reuse { row, pieces } => {
                return self
                    .reused_chunk(&write, &digests, encoding, protection, copies, row, pieces);
            }
        };
        let reservations: Vec<ReservationId> =
            slots.iter().map(|slot| slot.reservation.clone()).collect();

        // --- member writes, bounded by policy.write_concurrency -----------
        let put_token = cancel.child_token();
        let concurrency = self.policy.write_concurrency.max(1);
        let outcomes: Vec<(usize, PutResult)> = stream::iter(0..planned.len())
            .map(|index| {
                let piece = &planned[index];
                let store = self.fleet.member(&piece.member);
                let token = put_token.clone();
                async move {
                    let result = match store {
                        Some(store) => transfer::put_piece(&store, piece, &token).await,
                        None => PutResult::Failed {
                            error: PieceWriteError::MissingMember {
                                member: piece.member.clone(),
                            },
                            definite: true,
                        },
                    };
                    if matches!(result, PutResult::Failed { .. }) {
                        token.cancel();
                    }
                    (index, result)
                }
            })
            .buffer_unordered(concurrency)
            .collect()
            .await;

        let mut by_index: Vec<Option<PutResult>> = (0..planned.len()).map(|_| None).collect();
        for (index, result) in outcomes {
            by_index[index] = Some(result);
        }

        if by_index
            .iter()
            .any(|slot| !matches!(slot, Some(PutResult::Landed(_))))
        {
            let states: Vec<RollbackPieceState> = by_index
                .iter()
                .map(|slot| match slot {
                    Some(PutResult::Landed(landed)) => RollbackPieceState {
                        landed: Some(landed.clone()),
                        definitive: false,
                        error: None,
                    },
                    Some(PutResult::Failed { error, definite }) => RollbackPieceState {
                        landed: None,
                        definitive: *definite,
                        error: Some(error.to_string()),
                    },
                    None => RollbackPieceState {
                        landed: None,
                        definitive: false,
                        error: Some("the piece was never attempted".to_owned()),
                    },
                })
                .collect();
            let cause = take_failure(&mut by_index, cancel);
            return match self
                .rollback_prepared(
                    &write.chunk_id,
                    &planned,
                    &reservations,
                    &slots,
                    &states,
                    now_ms,
                )
                .await
            {
                Ok(()) => Err(cause),
                Err(rollback) => Err(PieceWriteError::Rollback {
                    cause: Box::new(cause),
                    rollback: Box::new(rollback),
                }),
            };
        }

        let mut landed: Vec<PutLanded> = Vec::with_capacity(planned.len());
        for slot in by_index {
            match slot {
                Some(PutResult::Landed(info)) => landed.push(info),
                _ => {
                    return Err(ChunkError::Chunking(
                        "a put outcome vanished between collection and commit".to_owned(),
                    )
                    .into());
                }
            }
        }

        // --- commit piece rows (one catalog transaction) -------------------
        if let Err(cause) = catalog::commit_pieces(
            &self.catalog,
            &write.chunk_id,
            &planned,
            &slots,
            &landed,
            now_ms,
        ) {
            let states: Vec<RollbackPieceState> = landed
                .iter()
                .map(|info| RollbackPieceState {
                    landed: Some(info.clone()),
                    definitive: false,
                    error: Some(cause.to_string()),
                })
                .collect();
            return match self
                .rollback_prepared(
                    &write.chunk_id,
                    &planned,
                    &reservations,
                    &slots,
                    &states,
                    now_ms,
                )
                .await
            {
                Ok(()) => Err(cause),
                Err(rollback) => Err(PieceWriteError::Rollback {
                    cause: Box::new(cause),
                    rollback: Box::new(rollback),
                }),
            };
        }

        // --- verify: HEAD (and GET when needed), promote present ----------
        let mut written_pieces = Vec::with_capacity(planned.len());
        for (index, piece) in planned.iter().enumerate() {
            let store = self.member_store(&piece.member)?;
            let recorded_etag = landed[index].etag.as_deref();
            match transfer::verify_piece(&store, piece, recorded_etag, cancel).await {
                VerifyOutcome::Present { etag, size } => {
                    catalog::mark_present(
                        &self.catalog,
                        &write.chunk_id,
                        piece.piece_index,
                        piece.member.as_str(),
                        etag.as_deref(),
                        size,
                        now_ms,
                    )?;
                    written_pieces.push(WrittenPiece {
                        piece_index: piece.piece_index,
                        role: piece.role,
                        member: piece.member.clone(),
                        physical_key: piece.physical_key.clone(),
                        key_digest: piece.key_digest.clone(),
                        endpoint_fingerprint: piece.endpoint_fingerprint.clone(),
                        checksum: piece.checksum.clone(),
                        bytes: piece.bytes.len() as u64,
                        etag,
                        state: StoredPieceState::Present,
                        verified_at_ms: Some(now_ms),
                        adopted: landed[index].adopted,
                    });
                }
                VerifyOutcome::Mismatch { expected, actual } => {
                    // flag the piece stale so GC/repair can act on it; the
                    // chunk stays not ready and the caller aborts its
                    // transaction. Never delete on a verify mismatch: the
                    // object may not be ours any more.
                    crate::observe::integrity_failure();
                    catalog::mark_stale(
                        &self.catalog,
                        &write.chunk_id,
                        piece.piece_index,
                        piece.member.as_str(),
                        now_ms,
                    )?;
                    return Err(ChunkError::Integrity {
                        what: format!(
                            "piece {} of chunk {} on member {}",
                            piece.piece_index, write.chunk_id, piece.member
                        ),
                        expected,
                        actual,
                    }
                    .into());
                }
                VerifyOutcome::Unavailable(error) => return Err(error),
            }
        }
        catalog::mark_ready(&self.catalog, &write.chunk_id, now_ms)?;

        let written_bytes: u64 = landed
            .iter()
            .filter(|info| !info.adopted)
            .map(|info| info.size)
            .sum();
        Ok(WrittenChunk {
            chunk_id: write.chunk_id,
            size: len,
            checksum: digests.checksum_wire,
            blocks_digest: digests.blocks_digest,
            block_digests: digests.block_digests,
            encoding,
            copies,
            protection,
            pieces: written_pieces,
            bytes: written_bytes,
            ready: true,
            state: ChunkWriteState::Written,
        })
    }

    fn member_store(&self, member: &MemberId) -> Result<Arc<MemberStore>, PieceWriteError> {
        self.fleet
            .member(member)
            .ok_or_else(|| PieceWriteError::MissingMember {
                member: member.clone(),
            })
    }

    fn classify(
        &self,
        manifest_id: &ChunkId,
        size: u64,
        digests: &ChunkDigests,
        encoding: ChunkEncoding,
        copies: u8,
    ) -> Result<Option<Existing>, PieceWriteError> {
        let cat_id = catalog::catalog_chunk_id(manifest_id)?;
        let checksum = catalog::catalog_checksum(&digests.checksum_wire);
        let cat_encoding = catalog::catalog_encoding(encoding);
        catalog::with_read(&self.catalog, |conn| {
            catalog::classify(conn, &cat_id, size, &checksum, cat_encoding, copies)
        })
    }

    /// Roll back a prepared chunk after a put or catalog-commit refusal: delete
    /// landed objects conditionally under our own etag, then release the
    /// reservations, settle the intents and drop the empty chunk row when
    /// nothing pins it.
    async fn rollback_prepared(
        &self,
        chunk_id: &ChunkId,
        planned: &[PlannedPiece],
        reservations: &[ReservationId],
        slots: &[PreparedSlot],
        states: &[RollbackPieceState],
        now_ms: u64,
    ) -> Result<(), PieceWriteError> {
        // cleanup must run even when the caller's token already fired
        let cleanup = CancellationToken::new();
        let mut deleted = vec![false; planned.len()];
        for (index, state) in states.iter().enumerate() {
            let Some(landed) = &state.landed else {
                continue;
            };
            let Some(store) = self.fleet.member(&planned[index].member) else {
                continue;
            };
            deleted[index] = matches!(
                transfer::delete_own_piece(
                    &store,
                    &planned[index].physical_key,
                    landed.etag.as_deref(),
                    &cleanup,
                )
                .await,
                DeleteOutcome::Confirmed
            );
        }
        let intents: Vec<catalog::RollbackIntent> = states
            .iter()
            .enumerate()
            .map(|(index, state)| {
                let outcome = if state.landed.is_some() {
                    if deleted[index] {
                        IntentOutcome::Abandoned
                    } else {
                        // the object is still there (or its etag is unknown):
                        // recovery has to HEAD it before settling.
                        IntentOutcome::Failed
                    }
                } else if state.definitive {
                    IntentOutcome::Abandoned
                } else {
                    IntentOutcome::Failed
                };
                catalog::RollbackIntent {
                    seq: slots[index].seq,
                    outcome,
                    detail: Some(PieceIntentDetail {
                        error: state
                            .error
                            .clone()
                            .or_else(|| Some("piece write rolled back".to_owned())),
                        ..PieceIntentDetail::default()
                    }),
                }
            })
            .collect();
        catalog::rollback(&self.catalog, chunk_id, reservations, &intents, now_ms)
    }

    /// Build the [`WrittenChunk`] for a chunk the catalog already holds ready.
    #[allow(clippy::too_many_arguments)]
    fn reused_chunk(
        &self,
        write: &ChunkWrite<'_>,
        digests: &ChunkDigests,
        encoding: ChunkEncoding,
        protection: Protection,
        copies: u8,
        row: ChunkRow,
        pieces: Vec<PieceRow>,
    ) -> Result<WrittenChunk, PieceWriteError> {
        let expected_pieces = usize::from(protection_pieces(protection));
        if pieces.len() != expected_pieces {
            return Err(PieceWriteError::ChunkCorrupt {
                chunk_id: write.chunk_id,
                reason: format!(
                    "ready chunk holds {} piece(s), {expected_pieces} expected",
                    pieces.len()
                ),
            });
        }
        let mut written = Vec::with_capacity(pieces.len());
        for piece in pieces {
            let member = MemberId::new(piece.member_id.clone()).map_err(|_| {
                PieceWriteError::ChunkCorrupt {
                    chunk_id: write.chunk_id,
                    reason: format!("piece names an unusable member id {:?}", piece.member_id),
                }
            })?;
            let per_piece_bytes = match encoding {
                ChunkEncoding::Raw => row.size,
                ChunkEncoding::Ec42 => u64::from(s3drive_capacity::shard_size_for(row.size)),
            };
            let checksum = catalog::core_checksum(&piece.checksum)?;
            written.push(WrittenPiece {
                piece_index: piece.piece_index,
                role: catalog::placement_role(piece.role),
                member,
                physical_key: piece.physical_key,
                key_digest: piece.key_digest,
                endpoint_fingerprint: piece.endpoint_fingerprint,
                checksum,
                bytes: per_piece_bytes,
                etag: piece.member_etag,
                state: piece.state,
                verified_at_ms: piece.verified_at_ms,
                adopted: false,
            });
        }
        Ok(WrittenChunk {
            chunk_id: write.chunk_id,
            size: row.size,
            checksum: digests.checksum_wire.clone(),
            blocks_digest: digests.blocks_digest,
            block_digests: digests.block_digests.clone(),
            encoding,
            copies,
            protection,
            pieces: written,
            bytes: 0,
            ready: row.ready,
            state: ChunkWriteState::Reused,
        })
    }
}

/// How many piece rows a protection promises.
const fn protection_pieces(protection: Protection) -> u8 {
    match protection {
        Protection::Single => 1,
        Protection::Mirror2 => 2,
        Protection::Ec42 => 6,
    }
}

/// One piece's state as rollback sees it: either it landed with an etag or it
/// failed, and a failure can be definite (nothing stored) or ambiguous.
struct RollbackPieceState {
    landed: Option<PutLanded>,
    definitive: bool,
    error: Option<String>,
}

/// Pick the error to report after a failed put phase by moving it out of the
/// outcome slot: the caller's cancellation when it fired, otherwise the first
/// non-cancelled refusal (a sibling cancelled by the fail-fast token is not the
/// story). The slot is left holding [`ChunkError::Cancelled`] because rollback
/// has already described the failure in its own states.
fn take_failure(outcomes: &mut [Option<PutResult>], cancel: &CancellationToken) -> PieceWriteError {
    if cancel.is_cancelled() {
        return ChunkError::Cancelled.into();
    }
    let mut fallback: Option<PieceWriteError> = None;
    for slot in outcomes {
        if let Some(PutResult::Failed { error, .. }) = slot {
            if !error.is_cancelled() {
                return std::mem::replace(error, ChunkError::Cancelled.into());
            }
            if fallback.is_none() {
                fallback = Some(std::mem::replace(error, ChunkError::Cancelled.into()));
            }
        }
    }
    fallback.unwrap_or_else(|| {
        ChunkError::Chunking("the put phase failed without an error outcome".to_owned()).into()
    })
}
