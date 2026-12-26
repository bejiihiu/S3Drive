//! The byte-moving half of a move: read the source in windows, write it
//! created-new, prove it arrived, drop the source.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use s3drive_catalog::federation::{Checksum as StoredChecksum, DigestShape};
use s3drive_core::{ByteRange, Checksum, ChecksumAlgorithm, Etag, ReadCondition, WriteCondition};
use s3drive_storage::{DeleteRequest, GetRangeRequest, HeadRequest, PutRequest, StorageError};

use super::super::plan::MoveRequest;
use super::super::throttle::{Permit, Throttle};
use super::{Costs, Ends, Landed, LandedCopy, MoveCtx, MoveError, Verification, VerifyMode};

/// Put the bytes at the destination — or adopt the ones an interrupted attempt
/// already wrote — and come back with the digest they must hold.
pub(super) async fn land(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    throttle: &Throttle,
    resumed: bool,
    costs: &mut Costs,
    cancel: &CancellationToken,
) -> Result<Landed, MoveError> {
    if resumed {
        // the crash matrix' question, asked before writing again: what does the destination
        // already hold under this physical key?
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
                    return Err(MoveError::DestinationDiffers {
                        key: request.key.clone(),
                        expected: request.bytes,
                        found: found.size,
                    });
                }
                let info = LandedCopy {
                    member: request.to.as_str().to_owned(),
                    physical_key: request.key.clone(),
                    etag: found.revision.etag.map(|etag| etag.as_str().to_owned()),
                    size: found.size,
                };
                // the digest is whatever those bytes hash to; reading them back is
                // the only way to learn a value the crashed attempt never recorded
                let digest = read_back(ctx, ends, throttle, &info, costs, cancel).await?;
                return Ok(Landed {
                    info,
                    digest,
                    adopted: true,
                });
            }
            Err(StorageError::NotFound { .. }) => costs.requests += 1,
            Err(error) => return Err(MoveError::Storage(error)),
        }
    }

    let (digest, buffer) = copy_source(ctx, request, ends, throttle, costs, cancel).await?;
    let put = PutRequest {
        key: ends.key.clone(),
        data: buffer.into(),
        condition: WriteCondition::CreateNew,
        // already the algorithm's wire form: the provider header and the catalog row
        // this commit writes take the same string
        checksum: Some(digest.clone()),
        content_type: None,
    };
    let permit = charge(throttle, request.bytes, cancel).await?;
    let started = Instant::now();
    let answer = ends.destination.put(put, cancel.clone()).await;
    drop(permit);
    ctx.observe(&ends.destination_id, started, &answer).await;
    costs.requests += 1;
    match answer {
        Ok(outcome) => {
            costs.bytes_written += request.bytes;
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
            Err(MoveError::DestinationExists {
                key: request.key.clone(),
                member: request.to.as_str().to_owned(),
            })
        }
        Err(StorageError::Cancelled) => Err(MoveError::Cancelled),
        Err(error) => Err(MoveError::Storage(error)),
    }
}

/// Read the whole source in windows, hashing as it goes, and hand back the digest
/// and the bytes.
///
/// The digest is a [`Checksum`] from the moment it exists: the comparison below is one
/// wire value against another, so the encoding a stored row happens to use can only
/// ever be *refused* ([`known_digest`]), never silently reconciled.
async fn copy_source(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    throttle: &Throttle,
    costs: &mut Costs,
    cancel: &CancellationToken,
) -> Result<(Checksum, Vec<u8>), MoveError> {
    let capacity = usize::try_from(request.bytes).map_err(|_| MoveError::TooLarge {
        bytes: request.bytes,
        ceiling: u64::try_from(usize::MAX).unwrap_or(u64::MAX),
    })?;
    let mut buffer: Vec<u8> = Vec::with_capacity(capacity);
    let mut hasher = Sha256::new();
    let mut offset = 0_u64;
    while offset < request.bytes {
        let window = ctx.window(request.bytes - offset);
        let data = read_window(ctx, request, ends, throttle, offset, window, costs, cancel).await?;
        hasher.update(&data);
        buffer.extend_from_slice(&data);
        offset += window;
    }
    let digest = digest_of(&hasher.finalize())?;
    if let Some(known) = known_digest(&request.checksum, &request.key)?
        && known != digest
    {
        return Err(MoveError::SourceChanged {
            key: request.key.clone(),
            reason: format!(
                "the bytes hash to {}, the catalog recorded {}; nothing was written",
                describe(&digest),
                describe(&known)
            ),
        });
    }
    Ok((digest, buffer))
}

/// Read one window of the source under the source copy's own etag.
///
/// Every read a move makes goes through here, so the two things that decide whether
/// the bytes are the ones the plan saw — the `If-Match` and the length — are checked
/// in one place: a source that changed under the move fails the read loudly instead
/// of being copied half-old, and a short range is never extended with whatever the
/// member happened to send.
#[allow(clippy::too_many_arguments)]
pub(super) async fn read_window(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    throttle: &Throttle,
    offset: u64,
    window: u64,
    costs: &mut Costs,
    cancel: &CancellationToken,
) -> Result<bytes::Bytes, MoveError> {
    if cancel.is_cancelled() {
        return Err(MoveError::Cancelled);
    }
    let permit = charge(throttle, window, cancel).await?;
    let started = Instant::now();
    let read = ends
        .source
        .get_range(
            GetRangeRequest {
                key: ends.source_key.clone(),
                range: range_at(offset, window)?,
                condition: ends.source_condition.clone(),
                expected_checksum: None,
            },
            cancel.clone(),
        )
        .await;
    drop(permit);
    ctx.observe(&ends.source_id, started, &read).await;
    let read = match read {
        Ok(read) => read,
        Err(StorageError::Cancelled) => return Err(MoveError::Cancelled),
        Err(StorageError::PreconditionFailed) => {
            return Err(MoveError::SourceChanged {
                key: request.key.clone(),
                reason: format!(
                    "member {} no longer holds the copy the plan read",
                    request.from
                ),
            });
        }
        Err(StorageError::NotFound { .. }) => {
            return Err(MoveError::SourceCopyMissing {
                member: request.from.as_str().to_owned(),
            });
        }
        Err(error) => return Err(MoveError::Storage(error)),
    };
    costs.requests += 1;
    if let Some(total) = read.total_size
        && total != request.bytes
    {
        return Err(MoveError::SourceChanged {
            key: request.key.clone(),
            reason: format!(
                "member {} holds {total} bytes, the plan says {}",
                request.from, request.bytes
            ),
        });
    }
    if read.data.len() as u64 != window {
        return Err(MoveError::SourceChanged {
            key: request.key.clone(),
            reason: format!(
                "a {window}-byte window at {offset} came back as {} bytes",
                read.data.len()
            ),
        });
    }
    costs.bytes_read += window;
    Ok(read.data)
}

/// Prove the destination holds the bytes we wrote.
pub(super) async fn verify(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    throttle: &Throttle,
    landed: &Landed,
    costs: &mut Costs,
    cancel: &CancellationToken,
) -> Result<Verification, MoveError> {
    match ctx.options().verify {
        VerifyMode::Reread => {
            let seen = read_back(ctx, ends, throttle, &landed.info, costs, cancel).await?;
            if seen != landed.digest {
                return Err(MoveError::DestinationDiffers {
                    key: request.key.clone(),
                    expected: request.bytes,
                    found: request.bytes,
                });
            }
            Ok(Verification::Reread {
                bytes: request.bytes,
            })
        }
        VerifyMode::ProviderChecksum => {
            let started = Instant::now();
            let head = ends
                .destination
                .head(
                    HeadRequest {
                        key: ends.key.clone(),
                        condition: condition_of(landed.info.etag.clone()),
                    },
                    cancel.clone(),
                )
                .await;
            ctx.observe(&ends.destination_id, started, &head).await;
            costs.requests += 1;
            let head = match head {
                Ok(head) => head,
                Err(error) => return Err(MoveError::Storage(error)),
            };
            if head.size != request.bytes {
                return Err(MoveError::DestinationDiffers {
                    key: request.key.clone(),
                    expected: request.bytes,
                    found: head.size,
                });
            }
            match head.checksum.as_ref() {
                // one wire value against another: same algorithm, same spelling
                Some(seen) if *seen == landed.digest => Ok(Verification::ProviderChecksum),
                Some(_) => Err(MoveError::DestinationDiffers {
                    key: request.key.clone(),
                    expected: request.bytes,
                    found: head.size,
                }),
                None => Err(MoveError::VerifyUnavailable {
                    mode: ctx.options().verify,
                    reason: format!(
                        "member {} stored the object but reported no checksum for it",
                        request.to
                    ),
                }),
            }
        }
    }
}

/// Read one destination copy back in windows and hash it.
pub(super) async fn read_back(
    ctx: &MoveCtx,
    ends: &Ends,
    throttle: &Throttle,
    copy: &LandedCopy,
    costs: &mut Costs,
    cancel: &CancellationToken,
) -> Result<Checksum, MoveError> {
    let condition = condition_of(copy.etag.clone());
    let mut hasher = Sha256::new();
    let mut offset = 0_u64;
    while offset < copy.size {
        if cancel.is_cancelled() {
            return Err(MoveError::Cancelled);
        }
        let window = ctx.window(copy.size - offset);
        let permit = charge(throttle, window, cancel).await?;
        let started = Instant::now();
        let read = ends
            .destination
            .get_range(
                GetRangeRequest {
                    key: ends.key.clone(),
                    range: range_at(offset, window)?,
                    condition: condition.clone(),
                    expected_checksum: None,
                },
                cancel.clone(),
            )
            .await;
        drop(permit);
        ctx.observe(&ends.destination_id, started, &read).await;
        let read = match read {
            Ok(read) => read,
            Err(StorageError::Cancelled) => return Err(MoveError::Cancelled),
            Err(error) => return Err(MoveError::Storage(error)),
        };
        costs.requests += 1;
        costs.bytes_read += window;
        if read.data.len() as u64 != window {
            return Err(MoveError::DestinationDiffers {
                key: copy.physical_key.clone(),
                expected: copy.size,
                found: offset + read.data.len() as u64,
            });
        }
        hasher.update(&read.data);
        offset += window;
    }
    digest_of(&hasher.finalize())
}

/// Delete the source copy under its own etag, and say honestly what happened.
pub(super) async fn drop_source(
    ctx: &MoveCtx,
    ends: &Ends,
    request: &MoveRequest,
    cancel: &CancellationToken,
) -> (bool, Option<String>) {
    let started = Instant::now();
    let answer = ends
        .source
        .delete(
            DeleteRequest {
                key: ends.source_key.clone(),
                condition: ends.source_condition.clone(),
            },
            cancel.clone(),
        )
        .await;
    ctx.observe(&ends.source_id, started, &answer).await;
    match answer {
        Ok(()) | Err(StorageError::NotFound { .. }) => (true, None),
        Err(error) => (
            false,
            Some(format!(
                "member {} kept the source copy: {error}",
                request.from
            )),
        ),
    }
}

/// Ask the throttle for `bytes`, holding one concurrency slot while it does.
pub(super) async fn charge(
    throttle: &Throttle,
    bytes: u64,
    cancel: &CancellationToken,
) -> Result<Permit, MoveError> {
    let permitted = throttle.burst_bytes().max(1);
    let permit = throttle.acquire(0, cancel).await?;
    let mut left = bytes;
    while left > 0 {
        let step = left.min(permitted);
        drop(throttle.acquire(step, cancel).await?);
        left -= step;
    }
    Ok(permit)
}

fn range_at(offset: u64, window: u64) -> Result<ByteRange, MoveError> {
    ByteRange::from_start_len(offset, window).map_err(|error| MoveError::InvalidKey {
        reason: format!("a {window}-byte window at {offset}: {error}"),
    })
}

pub(super) fn condition_of(etag: Option<String>) -> ReadCondition {
    match etag.and_then(|raw| Etag::new(raw).ok()) {
        Some(etag) => ReadCondition::new(Some(etag), None),
        None => ReadCondition::unconditional(),
    }
}

/// The digest the catalog recorded for this object, in the spelling both sides use.
///
/// A hint in another shape — a hex digest stored by an older build or by a producer
/// that has since been fixed — is a **typed refusal**, not a comparison. Re-encoding it
/// here would make a real difference between the bytes and the catalog look like a
/// match, and the move would delete the source of an object nobody verified.
///
/// # Errors
///
/// [`MoveError::ChecksumNotWire`] naming the stored value and the shape it had to have.
pub(super) fn known_digest(
    checksum: &Option<StoredChecksum>,
    key: &str,
) -> Result<Option<Checksum>, MoveError> {
    let Some(stored) = checksum else {
        return Ok(None);
    };
    match stored.to_core() {
        Ok(known) if known.clone().algorithm() == ChecksumAlgorithm::Sha256 => Ok(Some(known)),
        // a digest in another algorithm is not something this move can compare with the
        // sha256 it computes; a hint nobody can use is not a broken row
        Ok(_) | Err(DigestShape::UnknownAlgorithm(_)) => Ok(None),
        Err(shape) => Err(MoveError::ChecksumNotWire {
            key: key.to_owned(),
            reason: shape.to_string(),
        }),
    }
}

/// A raw sha256 digest as the one value everything else compares against.
pub(super) fn digest_of(digest: &[u8]) -> Result<Checksum, MoveError> {
    Checksum::from_digest(ChecksumAlgorithm::Sha256, digest).map_err(|error| {
        MoveError::InvalidKey {
            reason: format!("a computed digest is not a checksum: {error}"),
        }
    })
}

/// A digest written for a human: the wire value, and the hex a reader can compare
/// against an older log line.
pub(super) fn describe(checksum: &Checksum) -> String {
    let algorithm = checksum.clone().algorithm();
    match checksum.hex() {
        Some(hex) => format!("{algorithm}:{} (hex {hex})", checksum.value()),
        None => format!("{algorithm}:{}", checksum.value()),
    }
}

/// A checksum as the catalog stores it: the value goes in exactly as the wire spells it.
pub(super) fn stored_checksum(digest: &Checksum) -> StoredChecksum {
    StoredChecksum::from_core(digest)
}

/// The wall clock, for the catalog's stamps. The *planner* never reads a clock; the
/// executor has to say when a copy was written.
pub(super) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| u64::try_from(since.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}
