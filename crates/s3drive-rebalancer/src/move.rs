//! One move, end to end: copy the bytes, prove they arrived, then — and only
//! then — drop the copy they came from.
//!
//! This is the executor the plan and the throttle were built for. It is the one
//! place in the rebalancer that touches a member or the catalog, and it exists to
//! keep a single promise: **the source is deleted only after the destination is
//! confirmed.** Everything else here is in service of that sentence.
//!
//! ## The order, and why it is this order
//!
//! 1. **The intent goes down first** (`journal::begin_intent`), before a byte
//!    moves, so a crash leaves a question recovery can answer by asking a member
//!    instead of a lost copy.
//! 2. **Read the source in windows**, hashing as we go, with the source's own etag
//!    as `If-Match`: a source that changed under us fails the read loudly instead
//!    of being copied half-old. Up to one put's worth of bytes is held in one
//!    buffer and written once, so a short, corrupt or refused window stops the move
//!    *before* anything reaches the destination; a bigger object is streamed part
//!    by part through the destination's multipart lifecycle instead, and the digest
//!    is checked before the complete (`move::multipart`).
//! 3. **Write the destination with `CreateNew`** and our checksum attached. A move
//!    never overwrites an object that appeared at the destination — that is a
//!    different decision, and it is not this function's.
//! 4. **Verify**: the member's own checksum when both ends confirm one,
//!    otherwise a read-back with byte equality. Deciding not to verify is not an
//!    option: a destination nobody can check is a [`MoveError::VerifyUnavailable`]
//!    and the move does not start.
//! 5. **Commit in one catalog transaction**: the revision the move was planned
//!    against has to still be there, the source location row is dropped, the
//!    destination recorded, the ledger adjusted. The pool revision does *not* move
//!    — that is the whole point of a move.
//! 6. **Delete the source** under its own `If-Match`, then close the journal row.
//!    A failed delete is reported and the row is left open; nothing loops, and
//!    nothing counts as done that is not done.
//!
//! ## What the journal means here
//!
//! `applied` is written in the same transaction as the swap and means "the catalog
//! points at the destination, the source delete is still outstanding"; `committed`
//! is written after the source is gone. The catalog has no `cleaned` state, so this
//! is how the "`committed` → `cleaned`" lifecycle lands in the vocabulary that
//! exists: an `applied` move row *is* the crash window between the swap and the
//! delete, and recovery's forward path settles it (the matrix' fourth row).
//!
//! ## Resume
//!
//! The same function finishes a move a crash interrupted, and it settles it the way
//! the crash matrix does: by asking the destination member what it holds. An open intent for
//! this exact request is reused, not duplicated; a destination that already has our
//! bytes of the right size is adopted and read back instead of written again;
//! nothing is re-derived from memory. A repeated request on a finished move looks
//! and does not write.
//!
//! ## What this build does and does not do
//!
//! An object above the single-put ceiling goes to the destination through its
//! multipart lifecycle, part by part, under the same intent row: the upload id is
//! journaled, a resume adopts it, a rollback aborts it (`move::multipart`). A
//! destination that has no multipart support is a typed refusal naming the member,
//! not a half-done copy.

mod bytes;
mod catalog;
mod drop;
mod multipart;
mod types;

pub use drop::{DropError, DropOutcome, execute_drop};
pub use types::{
    DEFAULT_PART_SIZE, DEFAULT_READ_BUFFER, LandedCopy, MoveCtx, MoveError, MoveKind, MoveOptions,
    MoveOutcome, Verification, VerifyMode,
};

use s3drive_core::{
    Checksum, ChecksumAlgorithm, Etag, MAX_PART_NUMBER, ObjectKey, ReadCondition, WriteCondition,
};
use s3drive_pool::MemberId;
use s3drive_storage::ObjectStore;
use tokio_util::sync::CancellationToken;

use std::sync::Arc;

use super::plan::MoveRequest;
use super::throttle::Throttle;
use catalog::{
    Next, abandon_intent, begin_intent, close_intent, commit, complete_outcome,
    finish_after_commit, load_snapshot, open_intent, plan_next,
};

/// The two ends of one move, resolved before any I/O: a request this build cannot
/// honour costs nothing.
pub(super) struct Ends {
    pub(super) key: ObjectKey,
    pub(super) source_key: ObjectKey,
    pub(super) source: Arc<dyn ObjectStore>,
    pub(super) destination: Arc<dyn ObjectStore>,
    pub(super) source_id: MemberId,
    pub(super) destination_id: MemberId,
    pub(super) source_condition: ReadCondition,
}

/// What one run spent, counted as it goes.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct Costs {
    pub(super) bytes_read: u64,
    pub(super) bytes_written: u64,
    pub(super) requests: u64,
}

/// A copy that is at the destination, with the digest of the bytes it should hold.
pub(super) struct Landed {
    pub(super) info: LandedCopy,
    /// The object's digest, in the one spelling every producer and consumer uses
    /// (base64 for sha256): this is what goes to the member's put and to the catalog.
    pub(super) digest: Checksum,
    /// Did an earlier attempt write these bytes (so this run read them back to learn
    /// their digest)?
    pub(super) adopted: bool,
}

/// Execute one move (or one replica write) and report what it cost.
///
/// The order is the module's promise: intent, read, write, verify, commit, delete. A
/// crash anywhere leaves the journal row open and the catalog in one of two states —
/// the copy on the source or the copy on the destination — and `recovery::recover`
/// settles it from the member's own answer.
///
/// Re-running the same request is safe: an open intent is reused, a destination that
/// already holds our bytes is adopted, and a move that is already complete does
/// nothing but look.
///
/// # Errors
///
/// [`MoveError`]: a source that changed, a destination that already holds
/// something, a revision that moved, verification that cannot be honest, a
/// cancelled token, or a member/catalog refusal.
pub async fn execute_move(
    ctx: &MoveCtx,
    request: &MoveRequest,
    kind: MoveKind,
    throttle: &Throttle,
    cancel: &CancellationToken,
) -> Result<MoveOutcome, MoveError> {
    if cancel.is_cancelled() {
        return Err(MoveError::Cancelled);
    }
    // one move is one operation against the run's budget, before anything is spent
    throttle.take_op()?;

    let ends = resolve(request, ctx)?;
    preflight(request, &ends, ctx.options(), throttle)?;

    let snapshot = load_snapshot(ctx, request).await?;
    let open = open_intent(ctx, request, kind).await?;

    let mut costs = Costs::default();
    match plan_next(request, kind, &snapshot, open)? {
        Next::Complete => {
            Ok(complete_outcome(ctx, request, kind, &snapshot, &ends, &mut costs, cancel).await)
        }
        Next::Settle { seq } => {
            close_intent(ctx, seq).await?;
            Ok(complete_outcome(ctx, request, kind, &snapshot, &ends, &mut costs, cancel).await)
        }
        Next::Finish { seq, landed } => {
            finish_after_commit(ctx, request, seq, &landed, &ends, costs, cancel).await
        }
        Next::Copy { open } => {
            let (seq, resumed, journaled_upload) = match open {
                Some(row) if row.state == s3drive_catalog::federation::JournalState::Pending => {
                    (row.seq, true, journaled_upload(&row))
                }
                Some(row) => {
                    // a row an earlier attempt left `failed` (or any other finished state).
                    // the edge into `applied` exists, but nothing in this row says *this*
                    // run wrote those bytes, so adopting it would claim a write nobody can
                    // account for. the row is closed and this run writes its own; a copy the
                    // failed attempt did leave at the destination is what the sweep picks up
                    abandon_intent(ctx, row.seq).await;
                    (begin_intent(ctx, request, kind).await?, false, None)
                }
                None => (begin_intent(ctx, request, kind).await?, false, None),
            };

            // the copy, then the proof, then one transaction, then the source delete
            let landed = if request.bytes > ctx.options().single_put_max {
                let answer = multipart::land(
                    ctx,
                    request,
                    &ends,
                    throttle,
                    resumed,
                    journaled_upload,
                    seq,
                    &mut costs,
                    cancel,
                )
                .await;
                match answer {
                    Ok(landed) => landed,
                    Err(failed) => {
                        // the object only exists once its complete landed, so a
                        // failure before that leaves the destination clean and the
                        // intent with nothing to wait for. At or after the complete
                        // the row stays open for recovery, which settles it by
                        // asking the member; a cancelled run keeps the row
                        // and its upload for the next run to resume
                        if failed.ended == multipart::Ended::GaveUp {
                            abandon_intent(ctx, seq).await;
                        }
                        return Err(failed.error);
                    }
                }
            } else {
                match bytes::land(ctx, request, &ends, throttle, resumed, &mut costs, cancel).await
                {
                    Ok(landed) => landed,
                    // the destination refused the create, so nothing of ours is there:
                    // the intent has nothing to wait for
                    Err(error @ MoveError::DestinationExists { .. }) => {
                        abandon_intent(ctx, seq).await;
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                }
            };
            let verified = if landed.adopted {
                // an adopted copy is read back by `land` itself: the digest the
                // crashed attempt computed is not in the journal, so nothing else
                // can vouch for those bytes
                Verification::Reread {
                    bytes: request.bytes,
                }
            } else {
                match bytes::verify(ctx, request, &ends, throttle, &landed, &mut costs, cancel)
                    .await
                {
                    Ok(verified) => verified,
                    // an unverified or differing copy is taken back before the error
                    // travels: the source is still the only copy anybody can trust
                    Err(
                        error @ (MoveError::DestinationDiffers { .. }
                        | MoveError::VerifyUnavailable { .. }),
                    ) => {
                        catalog::discard(ctx, request, &ends, &landed, seq).await;
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                }
            };
            commit(ctx, request, kind, &ends, &landed, seq).await?;

            let mut outcome = MoveOutcome {
                key: request.key.clone(),
                kind,
                seq,
                bytes: request.bytes,
                bytes_read: costs.bytes_read,
                bytes_written: costs.bytes_written,
                requests: costs.requests,
                verified,
                destination: landed.info.clone(),
                source_removed: kind == MoveKind::Replicate,
                leftover: None,
                resumed,
            };
            if kind == MoveKind::Move {
                let (removed, leftover) = bytes::drop_source(ctx, &ends, request, cancel).await;
                outcome.requests += 1;
                outcome.source_removed = removed;
                outcome.leftover = leftover;
                // a run that is not allowed to finish leaves the row for recovery: the
                // delete is durable, the record is not the authority on it
                if removed && !cancel.is_cancelled() {
                    close_intent(ctx, seq).await?;
                }
            }
            Ok(outcome)
        }
    }
}

// ---------------------------------------------------------------------------
// preflight: no catalog, no bytes
// ---------------------------------------------------------------------------

/// The upload id an open intent recorded, if it has one this build can read.
///
/// A detail that does not parse is not a reason to refuse the move: the id is an
/// optimisation (it lets the run adopt the member's parts), and a fresh upload is
/// always a correct answer. It is loud, because a row this build cannot read is a
/// row somebody should look at.
fn journaled_upload(row: &s3drive_catalog::federation::JournalRow) -> Option<String> {
    let text = row.detail.as_deref()?;
    match s3drive_catalog::federation::journal::IntentDetail::parse(row.seq, text) {
        Ok(detail) => detail.upload_id,
        Err(error) => {
            tracing::warn!(
                seq = row.seq,
                %error,
                "an open move intent carries a detail this build cannot read; its upload \
                 will not be adopted"
            );
            None
        }
    }
}

fn resolve(request: &MoveRequest, ctx: &MoveCtx) -> Result<Ends, MoveError> {
    let source_condition = match request.src_etag.as_deref() {
        Some(raw) => ReadCondition::new(
            Some(
                Etag::new(raw.to_owned()).map_err(|error| MoveError::InvalidKey {
                    reason: format!("the source member's etag {raw:?} is not usable: {error}"),
                })?,
            ),
            None,
        ),
        None => ReadCondition::unconditional(),
    };
    Ok(Ends {
        key: parse_key(&request.key)?,
        source_key: parse_key(&request.src_physical)?,
        source: ctx.member_or_err(request.from.as_str())?,
        destination: ctx.member_or_err(request.to.as_str())?,
        source_id: request.from.clone(),
        destination_id: request.to.clone(),
        source_condition,
    })
}

/// Everything a move can refuse before it asks the catalog or a member anything.
fn preflight(
    request: &MoveRequest,
    ends: &Ends,
    options: MoveOptions,
    throttle: &Throttle,
) -> Result<(), MoveError> {
    if request.from == request.to {
        return Err(MoveError::DestinationIsSource {
            member: request.from.as_str().to_owned(),
        });
    }
    // the plan's digest has to be comparable before a byte is read: a row in another
    // spelling fails the check only *after* the copy, and a refusal that late looks
    // exactly like a source that really changed under the move (`SourceChanged`)
    bytes::known_digest(&request.checksum, &request.key)?;
    if !ends
        .destination
        .capabilities()
        .supports_condition(&WriteCondition::CreateNew)
    {
        return Err(MoveError::DestinationNotGuarded {
            member: request.to.as_str().to_owned(),
        });
    }
    for (knob, bytes) in [
        ("read_buffer", options.read_buffer),
        ("part_size", options.part_size),
    ] {
        if bytes == 0 || bytes > throttle.burst_bytes() {
            return Err(MoveError::WindowNotAdmissible {
                knob,
                bytes,
                burst: throttle.burst_bytes(),
            });
        }
    }
    if request.bytes > options.single_put_max {
        // a streamed copy needs the destination's multipart lifecycle, and a
        // complete it can guard; either answer is a refusal that names the member
        // before a byte leaves the source
        let capabilities = ends.destination.capabilities();
        if !capabilities.multipart {
            return Err(MoveError::DestinationLacksMultipart {
                member: request.to.as_str().to_owned(),
                bytes: request.bytes,
                ceiling: options.single_put_max,
            });
        }
        if !capabilities.supports_complete_condition(&WriteCondition::CreateNew) {
            return Err(MoveError::CompleteNotGuarded {
                member: request.to.as_str().to_owned(),
            });
        }
        let parts = request.bytes.div_ceil(options.part_size);
        if parts > u64::from(MAX_PART_NUMBER) {
            return Err(MoveError::TooManyParts {
                bytes: request.bytes,
                part_size: options.part_size,
                max: MAX_PART_NUMBER,
                needed: request.bytes.div_ceil(u64::from(MAX_PART_NUMBER)),
            });
        }
    }
    if options.verify == VerifyMode::ProviderChecksum {
        let wanted = ChecksumAlgorithm::Sha256;
        for (member, store) in [
            (request.from.as_str(), &ends.source),
            (request.to.as_str(), &ends.destination),
        ] {
            if !store.capabilities().supports_checksum(wanted) {
                return Err(MoveError::VerifyUnavailable {
                    mode: options.verify,
                    reason: format!(
                        "member {member} has not confirmed {wanted} checksums; probe the \
                         endpoints or set verify = \"reread\""
                    ),
                });
            }
        }
    }
    Ok(())
}

fn parse_key(raw: &str) -> Result<ObjectKey, MoveError> {
    ObjectKey::new(raw.to_owned()).map_err(|error| MoveError::InvalidKey {
        reason: format!("{raw:?}: {error}"),
    })
}
