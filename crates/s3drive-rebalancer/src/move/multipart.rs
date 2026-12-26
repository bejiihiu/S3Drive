//! The streamed half of a move: an object too big for one put goes across through
//! the destination's multipart lifecycle.
//!
//! ## Why this exists
//!
//! Draining a member is the reason the rebalancer exists, and a member holds real
//! files: an object above one put's worth of bytes had to be movable or the drain
//! was decoration. The upload id is what makes it safe — the member hands it out
//! *after* the intent row is already on disk, so it is written into the row's
//! `detail` ([`crate::move::catalog::note_upload`]) and from then on a crash has
//! something to ask: a resume adopts that upload, a rollback aborts it.
//!
//! ## The shape
//!
//! 1. **Ask the destination what the crash left** (a resume only): `head` at the
//!    physical key. Found at the right size means the crash came after the complete,
//!    and the copy is adopted and read back exactly like the single-put path;
//!    `NotFound` means nothing landed (a multipart object does not exist before its
//!    complete), so the upload is continued.
//! 2. **Adopt the journaled upload**, if the member still knows it: `list_parts`
//!    is the authority on what is really there (`NoSuchUpload` means start a fresh
//!    one, and the old one is the member's to expire).
//! 3. **One part per window**: read the source under its own etag, hash it into the
//!    object's digest, and send it *unless* `list_parts` already reported that part
//!    number at that exact size, which is the whole point of resuming.
//! 4. **Complete with `CreateNew`**, so a move never rebases onto an object that
//!    appeared at the destination, and only a completed upload can be the object.
//! 5. Verify, swap the catalog, delete the source: exactly the steps the single-put
//!    path takes, because the caller runs them.
//!
//! ## What a streamed copy costs and what it cannot promise
//!
//! Every source byte is read once (a resumed run reads the parts it adopts again:
//! the digest is of the *object*, and a part the crashed attempt sent left no digest
//! behind), every part of the object is written once, and the bytes are proven by
//! the verification of the completed object. Parts go up without per-part digests
//! and the complete carries no composite checksum: the composite value providers
//! define is not the object's sha256, so writing it anywhere as "the checksum of this
//! object" would be a lie, and a streamed run cannot know the whole-object digest
//! before it has read the last part.
//!
//! ## Rollback
//!
//! Any failure after the upload exists aborts it (best effort, with a token of its
//! own: the run's token may be exactly what failed). A member that cannot be asked
//! leaves the parts live on the member, and the intent row keeps the upload id, so a
//! later pass can abort what this one could not. Nothing is ever deleted at the
//! source before the destination is confirmed, at any stage.

use std::collections::BTreeMap;
use std::time::Instant;

use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use s3drive_core::{
    CompletedPart, Etag, PartNumber, UploadId, WriteCondition, validate_completed_parts,
};
use s3drive_storage::{
    AbortMultipartRequest, CompleteMultipartRequest, CreateMultipartRequest, HeadRequest,
    StorageError, UploadPartRequest,
};

use super::super::plan::MoveRequest;
use super::super::throttle::Throttle;
use super::bytes::{self, charge, read_back, read_window};
use super::{Costs, Ends, Landed, LandedCopy, MoveCtx, MoveError};

/// What a streamed write answered when it could not land: the caller's error, and
/// what that failure means for the intent row and the parts the member holds.
///
/// The difference decides who owns the row. A failure that cannot have left an
/// object (a refused part, a source that changed under the run, a definite refusal at
/// complete) is the end of this move: the upload is aborted and the row may be
/// abandoned. A failure at or after the complete means the object might be there, and
/// the row must stay open for recovery, which settles it by asking the member.
/// A cancelled run is neither: its parts and its upload id are exactly what the next
/// run resumes, so nothing is aborted and the row stays open.
pub(super) struct StreamedFailure {
    pub(super) error: MoveError,
    pub(super) ended: Ended,
}

/// How a failed streamed write left the intent and the member's parts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Ended {
    /// This move is over and nothing of ours is at the destination: abort the
    /// upload, the row has nothing to wait for.
    GaveUp,
    /// The complete was called and its answer is not trustworthy: the object may be
    /// at the destination, so the row stays open.
    Uncertain,
    /// The run was cancelled. The parts are a resume's whole value, so they stay.
    Paused,
}

/// How many parts a streamed copy of `bytes` is cut into.
fn part_count(bytes: u64, part_size: u64) -> u64 {
    if bytes == 0 || part_size == 0 {
        0
    } else {
        bytes.div_ceil(part_size)
    }
}

/// Where part `number` (1-based) starts and how long it is, if it exists at all.
fn part_span(bytes: u64, part_size: u64, number: u64) -> Option<(u64, u64)> {
    let start = number.checked_sub(1)?.checked_mul(part_size)?;
    if start >= bytes {
        return None;
    }
    Some((start, (bytes - start).min(part_size)))
}

/// Carry the object to the destination through its multipart lifecycle.
///
/// `journaled` is the upload id an earlier attempt wrote into the intent's `detail`
/// (only meaningful when `resumed`); `seq` is the intent row this run works under,
/// so the upload id this run creates is journaled before the first part goes up.
#[allow(clippy::too_many_arguments)]
pub(super) async fn land(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    throttle: &Throttle,
    resumed: bool,
    journaled: Option<String>,
    seq: u64,
    costs: &mut Costs,
    cancel: &CancellationToken,
) -> Result<Landed, StreamedFailure> {
    if resumed {
        let started = Instant::now();
        let answer = ends
            .destination
            .head(HeadRequest::new(ends.key.clone()), cancel.clone())
            .await;
        ctx.observe(&ends.destination_id, started, &answer).await;
        match answer {
            Ok(found) => {
                costs.requests += 1;
                if found.size != request.bytes {
                    return Err(StreamedFailure {
                        error: MoveError::DestinationDiffers {
                            key: request.key.clone(),
                            expected: request.bytes,
                            found: found.size,
                        },
                        ended: Ended::GaveUp,
                    });
                }
                // the complete landed and the catalog never heard about it: the
                // copy is ours, and reading it back is the only way to learn the
                // digest the crashed attempt never recorded
                let info = LandedCopy {
                    member: request.to.as_str().to_owned(),
                    physical_key: request.key.clone(),
                    etag: found.revision.etag.map(|etag| etag.as_str().to_owned()),
                    size: found.size,
                };
                let digest = read_back(ctx, ends, throttle, &info, costs, cancel)
                    .await
                    .map_err(|error| StreamedFailure {
                        ended: if error.is_cancelled() {
                            Ended::Paused
                        } else {
                            Ended::Uncertain
                        },
                        error,
                    })?;
                return Ok(Landed {
                    info,
                    digest,
                    adopted: true,
                });
            }
            Err(StorageError::NotFound { .. }) => costs.requests += 1,
            Err(StorageError::Cancelled) => {
                return Err(StreamedFailure {
                    error: MoveError::Cancelled,
                    ended: Ended::Paused,
                });
            }
            Err(error) => {
                return Err(StreamedFailure {
                    error: MoveError::Storage(error),
                    ended: Ended::GaveUp,
                });
            }
        }
    }

    // whatever upload this run created or adopted, so a failure can abort it
    let mut upload: Option<UploadId> = None;
    let mut at_complete = false;
    let answer = stream(
        ctx,
        request,
        ends,
        throttle,
        resumed,
        journaled,
        seq,
        &mut upload,
        &mut at_complete,
        costs,
        cancel,
    )
    .await;
    match answer {
        Ok(landed) => Ok(landed),
        Err(error) => {
            let ended = if error.is_cancelled() {
                Ended::Paused
            } else if at_complete {
                Ended::Uncertain
            } else {
                Ended::GaveUp
            };
            if ended == Ended::GaveUp
                && let Some(upload_id) = upload
            {
                abort(ctx, ends, &upload_id, costs).await;
            }
            Err(StreamedFailure { error, ended })
        }
    }
}

/// The upload itself: adopt or create, send what is missing, complete.
#[allow(clippy::too_many_arguments)]
async fn stream(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    throttle: &Throttle,
    resumed: bool,
    journaled: Option<String>,
    seq: u64,
    upload: &mut Option<UploadId>,
    at_complete: &mut bool,
    costs: &mut Costs,
    cancel: &CancellationToken,
) -> Result<Landed, MoveError> {
    let part_size = ctx.options().part_size;
    let total = part_count(request.bytes, part_size);

    // part number -> what the member says it already holds there
    let mut held: BTreeMap<u64, (u64, Option<Etag>)> = BTreeMap::new();
    let mut adopted: Option<UploadId> = None;
    if resumed && let Some(raw) = journaled {
        match UploadId::new(raw.clone()) {
            Ok(upload_id) => match list_parts(ctx, ends, &upload_id, costs, cancel).await {
                Ok(parts) => {
                    for part in parts {
                        held.insert(u64::from(part.part_number.get()), (part.size, part.etag));
                    }
                    adopted = Some(upload_id);
                }
                Err(StorageError::NoSuchUpload(_)) | Err(StorageError::NotFound { .. }) => {
                    tracing::info!(
                        object = %request.key,
                        upload = %raw,
                        "the journaled multipart upload is gone; starting a fresh one"
                    );
                }
                Err(error) => return Err(MoveError::Storage(error)),
            },
            Err(error) => tracing::warn!(
                object = %request.key,
                upload = %raw,
                %error,
                "the journal holds an upload id this build cannot use; starting a fresh one"
            ),
        }
    }

    let upload_id = match adopted {
        Some(upload_id) => {
            *upload = Some(upload_id.clone());
            upload_id
        }
        None => {
            let created = create(ctx, ends, costs, cancel).await?;
            // journal it before the first part: from here on a crash has something
            // to abort, and a resume has something to adopt
            *upload = Some(created.clone());
            super::catalog::note_upload(ctx, seq, created.as_str()).await?;
            created
        }
    };

    let mut hasher = Sha256::new();
    let mut completed: Vec<CompletedPart> = Vec::new();
    for number in 1..=total {
        if cancel.is_cancelled() {
            return Err(MoveError::Cancelled);
        }
        let (offset, len) = part_span(request.bytes, part_size, number)
            .ok_or_else(|| invalid_cut(request.bytes, part_size, number))?;
        // read under the source's own etag: every byte is hashed, including the
        // ones the member already has, because the digest is of the object and a
        // crashed attempt left no per-part digest to reuse
        let data = read_window(ctx, request, ends, throttle, offset, len, costs, cancel).await?;
        hasher.update(&data);

        let part_no = part_number(number)?;
        let already_there = held
            .get(&number)
            .and_then(|(size, etag)| (*size == len).then(|| etag.clone()).flatten());
        if let Some(etag) = already_there {
            // the member has this part at the right size: sending it again is the
            // re-upload a resume exists to avoid
            completed.push(CompletedPart::new(part_no, etag));
            continue;
        }
        let permit = charge(throttle, len, cancel).await?;
        let started = Instant::now();
        let answer = ends
            .destination
            .upload_part(
                UploadPartRequest::new(ends.key.clone(), upload_id.clone(), part_no, data),
                cancel.clone(),
            )
            .await;
        drop(permit);
        ctx.observe(&ends.destination_id, started, &answer).await;
        costs.requests += 1;
        match answer {
            Ok(uploaded) => {
                costs.bytes_written += len;
                completed.push(CompletedPart::new(part_number(number)?, uploaded.etag));
            }
            Err(StorageError::Cancelled) => return Err(MoveError::Cancelled),
            Err(error) => return Err(MoveError::Storage(error)),
        }
    }

    let digest = bytes::digest_of(&hasher.finalize())?;
    if let Some(known) = bytes::known_digest(&request.checksum, &request.key)?
        && known != digest
    {
        // too late to refuse before the write (the parts are already up), so the
        // upload is aborted instead of completed and nothing becomes the object
        return Err(MoveError::SourceChanged {
            key: request.key.clone(),
            reason: format!(
                "the bytes hash to {}, the catalog recorded {}; nothing was completed",
                bytes::describe(&digest),
                bytes::describe(&known)
            ),
        });
    }
    validate_completed_parts(&completed).map_err(|error| MoveError::InvalidKey {
        reason: format!("the parts of a streamed move are not a legal list: {error}"),
    })?;

    // the answer to this call may be lost, so the row must not be abandoned until
    // the caller has asked the destination what it holds
    *at_complete = true;
    let complete = CompleteMultipartRequest {
        key: ends.key.clone(),
        upload_id: upload_id.clone(),
        parts: completed,
        condition: WriteCondition::CreateNew,
        checksum: None,
    };
    let started = Instant::now();
    let answer = ends
        .destination
        .complete_multipart(complete, cancel.clone())
        .await;
    ctx.observe(&ends.destination_id, started, &answer).await;
    costs.requests += 1;
    match answer {
        Ok(outcome) => {
            // spent: a completed upload has nothing left to abort
            *upload = None;
            Ok(Landed {
                info: LandedCopy {
                    member: request.to.as_str().to_owned(),
                    physical_key: request.key.clone(),
                    etag: outcome.revision.etag.map(|etag| etag.as_str().to_owned()),
                    size: request.bytes,
                },
                digest,
                adopted: false,
            })
        }
        Err(StorageError::PreconditionFailed | StorageError::ConditionalConflict) => {
            // a definite answer that the object at the destination is not ours
            *at_complete = false;
            Err(MoveError::DestinationExists {
                key: request.key.clone(),
                member: request.to.as_str().to_owned(),
            })
        }
        Err(StorageError::Cancelled) => Err(MoveError::Cancelled),
        Err(error) => Err(MoveError::Storage(error)),
    }
}

/// Open one upload at the destination, with no checksum algorithm: the composite
/// value a multipart object carries is not the object's digest, so asking for one
/// would only produce a number nothing can compare against.
async fn create(
    ctx: &MoveCtx,
    ends: &Ends,
    costs: &mut Costs,
    cancel: &CancellationToken,
) -> Result<UploadId, MoveError> {
    let started = Instant::now();
    let answer = ends
        .destination
        .create_multipart(
            CreateMultipartRequest::new(ends.key.clone()),
            cancel.clone(),
        )
        .await;
    ctx.observe(&ends.destination_id, started, &answer).await;
    costs.requests += 1;
    match answer {
        Ok(created) => Ok(created.upload_id),
        Err(StorageError::Cancelled) => Err(MoveError::Cancelled),
        Err(error) => Err(MoveError::Storage(error)),
    }
}

/// Every part the upload holds, page by page.
async fn list_parts(
    ctx: &MoveCtx,
    ends: &Ends,
    upload_id: &UploadId,
    costs: &mut Costs,
    cancel: &CancellationToken,
) -> Result<Vec<s3drive_core::PartInfo>, StorageError> {
    let mut parts = Vec::new();
    let mut marker: Option<PartNumber> = None;
    loop {
        let mut request =
            s3drive_storage::ListPartsRequest::new(ends.key.clone(), upload_id.clone());
        request.part_number_marker = marker;
        let started = Instant::now();
        let page = ends.destination.list_parts(request, cancel.clone()).await;
        ctx.observe(&ends.destination_id, started, &page).await;
        costs.requests += 1;
        let page = match page {
            Ok(page) => page,
            Err(error) => return Err(error),
        };
        parts.extend(page.parts);
        match page.next_part_number_marker {
            // a member that truncates without moving the marker would loop here
            // forever; one repeated page means the walk is over
            Some(next) if page.is_truncated && marker.as_ref() != Some(&next) => {
                marker = Some(next);
            }
            _ => break,
        }
    }
    Ok(parts)
}

/// Abort the upload, best effort, with a token of its own.
///
/// The failure that brought us here is the one the caller gets; an abort that also
/// fails is a warning, and the intent row keeps the upload id for a pass that can
/// ask a member that is alive by then.
async fn abort(ctx: &MoveCtx, ends: &Ends, upload_id: &UploadId, costs: &mut Costs) {
    let request = AbortMultipartRequest {
        key: ends.key.clone(),
        upload_id: upload_id.clone(),
    };
    let started = Instant::now();
    let answer = ends
        .destination
        .abort_multipart(request, CancellationToken::new())
        .await;
    ctx.observe(&ends.destination_id, started, &answer).await;
    costs.requests += 1;
    match answer {
        Ok(()) | Err(StorageError::NoSuchUpload(_)) => {}
        Err(error) => tracing::warn!(
            object = ends.key.as_str(),
            upload = %upload_id.as_str(),
            %error,
            "a failed streamed move could not abort its upload; the parts are the member's \
             until a sweep that can reach it ends them"
        ),
    }
}

fn part_number(number: u64) -> Result<PartNumber, MoveError> {
    // preflight refused a cut past the last part number, so this conversion is a
    // value the run already promised; a failure here is a bug, not a member's answer
    let number = u32::try_from(number).map_err(|_| MoveError::InvalidKey {
        reason: format!("part {number} does not fit a part number"),
    })?;
    PartNumber::new(number).map_err(|error| MoveError::InvalidKey {
        reason: format!("part {number} is not a part number: {error}"),
    })
}

fn invalid_cut(bytes: u64, part_size: u64, number: u64) -> MoveError {
    MoveError::InvalidKey {
        reason: format!("part {number} of a {bytes}-byte object cut at {part_size} does not exist"),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn an_object_is_cut_into_consecutive_parts() {
        assert_eq!(part_count(12, 5), 3);
        assert_eq!(part_span(12, 5, 1), Some((0, 5)));
        assert_eq!(part_span(12, 5, 2), Some((5, 5)));
        assert_eq!(part_span(12, 5, 3), Some((10, 2)));
        assert_eq!(part_span(12, 5, 4), None, "past the end");
        assert_eq!(part_span(10, 5, 2), Some((5, 5)), "exactly full");
        assert_eq!(part_count(0, 5), 0, "an empty object has no parts");
        assert_eq!(part_span(12, 5, 0), None, "part 0 does not exist");
        assert_eq!(part_count(1, u64::MAX), 1);
    }

    /// The spans of one cut tile the object exactly: no byte twice, no byte missed.
    #[test]
    fn the_parts_of_a_cut_tile_the_object() {
        for (bytes, part) in [(20 * 1024 * 1024, 8 * 1024 * 1024), (17, 5), (5, 5), (6, 5)] {
            let total = part_count(bytes, part);
            let mut covered = 0;
            for number in 1..=total {
                let (offset, len) = part_span(bytes, part, number).unwrap();
                assert_eq!(offset, covered, "part {number} starts where the last ended");
                covered += len;
            }
            assert_eq!(covered, bytes, "the cut covers the whole object");
        }
    }
}
