//! Move one piece, end to end: read and verify the source bytes, write the
//! destination created-new, prove it arrived, swap the catalog row in one
//! transaction, then — and only then — delete the source under its recorded etag.
//!
//! The object mover's promises hold here unchanged (intent before bytes, source
//! deleted only after the destination is verified, a crash settled by asking the
//! member what it holds). Two chunk rules are added before a byte moves:
//!
//! - the destination's failure domain is not one another live piece of the same
//!   chunk already occupies (mirror-2 / ec-4-2);
//! - an EC shard only moves while at least four other shards stay readable, so
//!   the chunk never drops below its read quorum during the copy.
//!
//! ## The journal
//!
//! The intent is a `piece_journal` row (`move_piece`) written with the catalog's
//! own `begin_piece_intent` before any member call. `applied` is written in the
//! same transaction as `piece_swap_member` and means "the catalog points at the
//! destination, the source delete is still outstanding"; `committed` follows the
//! source delete and bumps the watermark. The same function resumes a crash:
//! a pending row lets the destination head be adopted or the copy retried; an
//! applied row finishes the source delete.

mod io;
mod ops;

use std::sync::Arc;

use s3drive_catalog::pool::{ChunkEncoding, ChunkId, ChunkRow, PieceRow, PieceState};
use s3drive_core::{Etag, ObjectKey, ReadCondition, WriteCondition};
use s3drive_pool::MemberId;
use s3drive_storage::{ObjectStore, StorageError};
use tokio_util::sync::CancellationToken;

use crate::piece::{MIN_EC_READABLE, MoveRequest};
use crate::throttle::Throttle;
use crate::{LandedCopy, MoveCtx, MoveError, MoveOptions, Verification};

pub(crate) struct ChunkSnapshot {
    pub(crate) chunk: ChunkRow,
    pub(crate) pieces: Vec<PieceRow>,
}

impl ChunkSnapshot {
    pub(crate) fn piece(&self, index: u8, member: &str) -> Option<&PieceRow> {
        self.pieces
            .iter()
            .find(|row| row.piece_index == index && row.member_id == member)
    }
}

/// The two ends of one piece move, resolved before any member call.
pub(crate) struct Ends {
    pub(crate) key: ObjectKey,
    pub(crate) source: Arc<dyn ObjectStore>,
    pub(crate) destination: Arc<dyn ObjectStore>,
    pub(crate) source_id: MemberId,
    pub(crate) destination_id: MemberId,
    pub(crate) source_condition: ReadCondition,
    pub(crate) expected_etag: Etag,
    pub(crate) destination_fingerprint: String,
}

/// What one executed piece move cost and left behind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceMoveOutcome {
    /// The chunk the piece belongs to.
    pub chunk_id: ChunkId,
    /// The piece index.
    pub piece_index: u8,
    /// Where the piece came from.
    pub from_member: MemberId,
    /// Where the piece now lives.
    pub to_member: MemberId,
    /// The journal row this run used; `0` when it inherited none.
    pub seq: u64,
    /// The piece's size, which is what the copy is checked against.
    pub bytes: u64,
    /// Bytes this run pulled off a member (source reads plus any read-back).
    pub bytes_read: u64,
    /// Bytes this run handed to the destination (`0` when it adopted a copy).
    pub bytes_written: u64,
    /// Member calls this run made, the source delete included.
    pub requests: u64,
    /// How the destination was confirmed.
    pub verified: Verification,
    /// The new copy.
    pub destination: LandedCopy,
    /// Is the source copy gone?
    pub source_removed: bool,
    /// Why the source copy is still there, when it is.
    pub leftover: Option<String>,
    /// Did this run finish a move an earlier run (or a crash) had started?
    pub resumed: bool,
}

/// Execute one piece move and report what it cost.
///
/// Order: intent, read (under the source's etag, hashing), write created-new,
/// verify, swap in one catalog transaction, delete the source under its etag.
/// Re-running the same request is safe: an open intent is reused, a destination
/// that already holds our bytes is adopted, and a move already complete does
/// nothing but look.
///
/// # Errors
///
/// [`MoveError`]: a source that changed, a destination that already holds a
/// foreign object, a catalog that moved (the piece slot taken, the row gone),
/// verification that cannot be honest, a failure-domain conflict or an EC shard
/// that cannot leave without breaking the read quorum, a cancelled token, or a
/// member/catalog refusal.
pub async fn execute_move(
    ctx: &MoveCtx,
    request: &MoveRequest,
    throttle: &Throttle,
    cancel: &CancellationToken,
) -> Result<PieceMoveOutcome, MoveError> {
    if cancel.is_cancelled() {
        return Err(MoveError::Cancelled);
    }
    // one piece move is one operation against the run's budget, before anything is spent
    throttle.take_op()?;

    let ends = resolve(ctx, request)?;
    preflight(request, &ends, ctx.options(), throttle)?;
    let label = piece_label(request);
    let expected_digest = ops::check_checksum(&request.checksum, &label)?;

    let snapshot = ops::load_snapshot(ctx, request).await?;
    let expected_bytes = expected_piece_bytes(&snapshot.chunk, request.piece_index);
    if request.bytes != expected_bytes {
        return Err(MoveError::SourceChanged {
            key: label,
            reason: format!(
                "the chunk stores a {expected_bytes}-byte piece, the request says {}",
                request.bytes
            ),
        });
    }

    let open = ops::open_intent(ctx, request).await?;
    let source_row = snapshot
        .piece(request.piece_index, request.from_member.as_str())
        .cloned();
    let destination_row = snapshot
        .piece(request.piece_index, request.to_member.as_str())
        .cloned();

    match (source_row, destination_row) {
        (Some(_), Some(_)) => Err(MoveError::DestinationExists {
            key: label,
            member: request.to_member.as_str().to_owned(),
        }),
        (None, Some(landed)) => match open {
            Some(row) if row.state == s3drive_catalog::pool::PieceIntentState::Applied => {
                ops::finish_after_swap(ctx, request, &ends, &landed, row.seq, cancel).await
            }
            Some(row) => Err(MoveError::IntentOutOfStep {
                seq: row.seq,
                state: row.state.as_str(),
            }),
            None => ops::complete_outcome(ctx, request, &ends, &landed, cancel).await,
        },
        (None, None) => Err(MoveError::SourceCopyMissing {
            member: request.from_member.as_str().to_owned(),
        }),
        (Some(source_row), None) => {
            validate_source_row(&source_row, request, &ends, &label)?;
            check_guards(ctx, &snapshot, request)?;
            ops::copy_and_commit(
                ctx,
                request,
                &ends,
                &source_row,
                open,
                expected_digest,
                throttle,
                cancel,
            )
            .await
        }
    }
}

fn piece_label(request: &MoveRequest) -> String {
    format!("{}/{}", request.chunk_id, request.piece_index)
}

/// The bytes one piece of this chunk accounts for.
pub(crate) fn expected_piece_bytes(chunk: &ChunkRow, _piece_index: u8) -> u64 {
    match chunk.encoding {
        ChunkEncoding::Raw => chunk.size,
        ChunkEncoding::Ec42 => u64::from(s3drive_capacity::shard_size_for(chunk.size)),
    }
}

fn resolve(ctx: &MoveCtx, request: &MoveRequest) -> Result<Ends, MoveError> {
    if request.from_member == request.to_member {
        return Err(MoveError::DestinationIsSource {
            member: request.from_member.as_str().to_owned(),
        });
    }
    let key =
        ObjectKey::new(request.physical_key.clone()).map_err(|error| MoveError::InvalidKey {
            reason: format!("the piece physical key {:?}: {error}", request.physical_key),
        })?;
    let Some(expected_etag) = request.expected_etag.clone() else {
        return Err(MoveError::SourceEtagMissing {
            chunk: request.chunk_id.to_string(),
            piece_index: request.piece_index,
            member: request.from_member.as_str().to_owned(),
        });
    };
    let source_condition = ReadCondition::new(Some(expected_etag.clone()), None);
    let destination_fingerprint = ctx
        .member_facts(request.to_member.as_str())
        .and_then(|facts| facts.endpoint_fingerprint.clone())
        .ok_or_else(|| MoveError::MemberFactsMissing {
            member: request.to_member.as_str().to_owned(),
            fact: "endpoint fingerprint",
        })?;
    Ok(Ends {
        key,
        source: ctx.member_or_err(request.from_member.as_str())?,
        destination: ctx.member_or_err(request.to_member.as_str())?,
        source_id: request.from_member.clone(),
        destination_id: request.to_member.clone(),
        source_condition,
        expected_etag,
        destination_fingerprint,
    })
}

fn preflight(
    request: &MoveRequest,
    ends: &Ends,
    options: MoveOptions,
    throttle: &Throttle,
) -> Result<(), MoveError> {
    if request.bytes == 0 {
        return Err(MoveError::InvalidKey {
            reason: "a piece move of zero bytes is not a piece".to_owned(),
        });
    }
    if !ends
        .destination
        .capabilities()
        .supports_condition(&WriteCondition::CreateNew)
    {
        return Err(MoveError::DestinationNotGuarded {
            member: request.to_member.as_str().to_owned(),
        });
    }
    // the source delete is part of the move protocol: without a confirmed
    // `If-Match` on DeleteObject the source could only be left behind as an
    // uncatalogued orphan or removed unconditionally, so refuse before any
    // byte moves.
    if !ends.source.conditional_delete().is_confirmed() {
        return Err(MoveError::Storage(StorageError::provider(
            Some("ConditionalDeleteUnsupported".to_owned()),
            format!(
                "member {} has not confirmed conditional deletes (If-Match on DeleteObject), \
                 so the source piece of a move could not be removed safely",
                request.from_member
            ),
        )));
    }
    if options.read_buffer == 0 || options.read_buffer > throttle.burst_bytes() {
        return Err(MoveError::WindowNotAdmissible {
            knob: "read_buffer",
            bytes: options.read_buffer,
            burst: throttle.burst_bytes(),
        });
    }
    // convert the catalog checksum to the one wire value right here, before any
    // byte moves: a row in another spelling is refused with no member call
    let _ = ops::check_checksum(&request.checksum, &piece_label(request))?;
    Ok(())
}

fn validate_source_row(
    row: &PieceRow,
    request: &MoveRequest,
    ends: &Ends,
    label: &str,
) -> Result<(), MoveError> {
    if row.state == PieceState::Missing {
        return Err(MoveError::SourceCopyMissing {
            member: request.from_member.as_str().to_owned(),
        });
    }
    if row.physical_key != request.physical_key {
        return Err(MoveError::SourceChanged {
            key: label.to_owned(),
            reason: format!(
                "the catalog records the piece under {:?}, the request says {:?}",
                row.physical_key, request.physical_key
            ),
        });
    }
    if row.checksum != request.checksum {
        return Err(MoveError::SourceChanged {
            key: label.to_owned(),
            reason: "the catalog's checksum for the piece changed since it was planned".to_owned(),
        });
    }
    if row.member_etag.as_deref() != Some(ends.expected_etag.as_str()) {
        return Err(MoveError::SourceChanged {
            key: label.to_owned(),
            reason: format!(
                "member {} recorded etag {:?}, the plan expects {:?}",
                request.from_member, row.member_etag, ends.expected_etag
            ),
        });
    }
    Ok(())
}

/// The failure-domain and EC read-quorum guard, checked before any member call.
fn check_guards(
    ctx: &MoveCtx,
    snapshot: &ChunkSnapshot,
    request: &MoveRequest,
) -> Result<(), MoveError> {
    let chunk = &snapshot.chunk;
    let label = request.chunk_id.to_string();
    let needs_domain_guard = chunk.encoding == ChunkEncoding::Ec42 || chunk.copies >= 2;

    if needs_domain_guard {
        let destination_domain =
            member_domain(ctx, request.to_member.as_str()).ok_or_else(|| {
                MoveError::DomainUnverified {
                    chunk: label.clone(),
                    member: request.to_member.as_str().to_owned(),
                }
            })?;
        for row in &snapshot.pieces {
            if row.chunk_id != chunk.id || row.state == PieceState::Missing {
                continue;
            }
            let moved_source = row.piece_index == request.piece_index
                && row.member_id == request.from_member.as_str();
            if moved_source {
                continue;
            }
            let domain =
                member_domain(ctx, &row.member_id).ok_or_else(|| MoveError::DomainUnverified {
                    chunk: label.clone(),
                    member: row.member_id.clone(),
                })?;
            if domain == destination_domain {
                return Err(MoveError::ChunkDomainConflict {
                    chunk: label.clone(),
                    member: request.to_member.as_str().to_owned(),
                    domain: destination_domain.key(),
                });
            }
        }
    }

    if chunk.encoding == ChunkEncoding::Ec42 {
        let mut slots = std::collections::BTreeSet::new();
        for row in &snapshot.pieces {
            if row.chunk_id != chunk.id
                || row.piece_index == request.piece_index
                || row.state == PieceState::Missing
            {
                continue;
            }
            if member_reachable(ctx, &row.member_id) {
                slots.insert(row.piece_index);
            }
        }
        let available = u8::try_from(slots.len()).unwrap_or(u8::MAX);
        if available < MIN_EC_READABLE {
            return Err(MoveError::ChunkUnavailableInFlight {
                chunk: label,
                piece_index: request.piece_index,
                available,
                needed: MIN_EC_READABLE,
            });
        }
    }
    Ok(())
}

fn member_domain(ctx: &MoveCtx, member: &str) -> Option<s3drive_pool::FailureDomain> {
    if let Some(facts) = ctx.member_facts(member)
        && let Some(domain) = &facts.failure_domain
    {
        return Some(domain.clone());
    }
    let id = MemberId::new(member).ok()?;
    let pool = ctx.pool()?;
    pool.member(&id).map(s3drive_pool::FailureDomain::derive)
}

fn member_reachable(ctx: &MoveCtx, member: &str) -> bool {
    match ctx.member_facts(member).and_then(|facts| facts.health) {
        Some(health) => health.serves_reads(),
        None => true,
    }
}
