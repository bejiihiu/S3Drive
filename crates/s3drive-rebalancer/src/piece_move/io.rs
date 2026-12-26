//! The byte-moving half of a piece move: read the source in windows, write it
//! created-new, prove it arrived, take back a copy that failed verification, and
//! delete the source under its recorded etag.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use s3drive_catalog::pool::Checksum as StoredChecksum;
use s3drive_core::{ByteRange, Checksum, ChecksumAlgorithm, Etag, ReadCondition, WriteCondition};
use s3drive_storage::{DeleteRequest, GetRangeRequest, HeadRequest, PutRequest, StorageError};

use super::Ends;
use super::ops::{abandon_intent, label_of};
use crate::piece::MoveRequest;
use crate::throttle::{Permit, Throttle};
use crate::{LandedCopy, MoveCtx, MoveError, Verification, VerifyMode};

/// What one run spent, counted as it goes.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct Costs {
    pub(super) bytes_read: u64,
    pub(super) bytes_written: u64,
    pub(super) requests: u64,
}

/// A copy that is at the destination, with the digest it should hold.
pub(super) struct Landed {
    pub(super) info: LandedCopy,
    pub(super) digest: Checksum,
    pub(super) adopted: bool,
}

/// Convert the catalog's stored checksum into the one wire value the mover hashes
/// against: SHA-256 base64, or a typed refusal.
pub(super) fn piece_digest(stored: &StoredChecksum, label: &str) -> Result<Checksum, MoveError> {
    let value = stored
        .to_core()
        .map_err(|shape| MoveError::ChecksumNotWire {
            key: label.to_owned(),
            reason: shape.to_string(),
        })?;
    if value.clone().algorithm() != ChecksumAlgorithm::Sha256 {
        return Err(MoveError::ChecksumNotWire {
            key: label.to_owned(),
            reason: format!(
                "the piece checksum is {}, piece verification hashes SHA256",
                value.algorithm()
            ),
        });
    }
    Ok(value)
}

pub(super) fn stored_checksum(digest: &Checksum) -> StoredChecksum {
    StoredChecksum::from_core(digest)
}

fn digest_of(digest: &[u8]) -> Result<Checksum, MoveError> {
    Checksum::from_digest(ChecksumAlgorithm::Sha256, digest).map_err(|error| {
        MoveError::InvalidKey {
            reason: format!("a computed digest is not a checksum: {error}"),
        }
    })
}

pub(super) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| u64::try_from(since.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn condition_of(etag: Option<String>) -> ReadCondition {
    match etag.and_then(|raw| Etag::new(raw).ok()) {
        Some(etag) => ReadCondition::new(Some(etag), None),
        None => ReadCondition::unconditional(),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn land(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    throttle: &Throttle,
    resumed: bool,
    expected_digest: &Checksum,
    costs: &mut Costs,
    cancel: &CancellationToken,
) -> Result<Landed, MoveError> {
    if resumed {
        // what does the destination already hold under this physical key? an
        // earlier attempt may have written the bytes and lost the answer
        let started = Instant::now();
        let answer = ends
            .destination
            .head(HeadRequest::new(ends.key.clone()), cancel.clone())
            .await;
        ctx.observe(&ends.destination_id, started, &answer).await;
        costs.requests += 1;
        match answer {
            Ok(found) => {
                if found.size != request.bytes {
                    return Err(MoveError::DestinationDiffers {
                        key: label_of(request),
                        expected: request.bytes,
                        found: found.size,
                    });
                }
                let info = LandedCopy {
                    member: request.to_member.as_str().to_owned(),
                    physical_key: request.physical_key.clone(),
                    etag: found.revision.etag.map(|etag| etag.as_str().to_owned()),
                    size: found.size,
                };
                let digest = read_back(ctx, ends, throttle, &info, costs, cancel).await?;
                if &digest != expected_digest {
                    return Err(MoveError::DestinationExists {
                        key: label_of(request),
                        member: request.to_member.as_str().to_owned(),
                    });
                }
                return Ok(Landed {
                    info,
                    digest,
                    adopted: true,
                });
            }
            Err(StorageError::NotFound { .. }) => {}
            Err(StorageError::Cancelled) => return Err(MoveError::Cancelled),
            Err(error) => return Err(MoveError::Storage(error)),
        }
    }

    let (digest, buffer) =
        copy_source(ctx, request, ends, throttle, expected_digest, costs, cancel).await?;
    let put = PutRequest {
        key: ends.key.clone(),
        data: buffer.into(),
        condition: WriteCondition::CreateNew,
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
                    member: request.to_member.as_str().to_owned(),
                    physical_key: request.physical_key.clone(),
                    etag: outcome.revision.etag.map(|etag| etag.as_str().to_owned()),
                    size: request.bytes,
                },
                digest,
                adopted: false,
            })
        }
        Err(StorageError::PreconditionFailed | StorageError::ConditionalConflict) => {
            // the key is taken: adopt our own crashed write if it holds our bytes,
            // refuse a foreign object
            let head = ends
                .destination
                .head(HeadRequest::new(ends.key.clone()), cancel.clone())
                .await;
            costs.requests += 1;
            match head {
                Ok(found) if found.size == request.bytes => {
                    let info = LandedCopy {
                        member: request.to_member.as_str().to_owned(),
                        physical_key: request.physical_key.clone(),
                        etag: found.revision.etag.map(|etag| etag.as_str().to_owned()),
                        size: found.size,
                    };
                    let seen = read_back(ctx, ends, throttle, &info, costs, cancel).await?;
                    if &seen == expected_digest {
                        Ok(Landed {
                            info,
                            digest: seen,
                            adopted: true,
                        })
                    } else {
                        Err(MoveError::DestinationExists {
                            key: label_of(request),
                            member: request.to_member.as_str().to_owned(),
                        })
                    }
                }
                Ok(_) | Err(StorageError::NotFound { .. }) => Err(MoveError::DestinationExists {
                    key: label_of(request),
                    member: request.to_member.as_str().to_owned(),
                }),
                Err(StorageError::Cancelled) => Err(MoveError::Cancelled),
                Err(error) => Err(MoveError::Storage(error)),
            }
        }
        Err(StorageError::Cancelled) => Err(MoveError::Cancelled),
        Err(error) => Err(MoveError::Storage(error)),
    }
}

#[allow(clippy::too_many_arguments)]
async fn copy_source(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    throttle: &Throttle,
    expected_digest: &Checksum,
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
        let data =
            read_source_window(ctx, request, ends, throttle, offset, window, costs, cancel).await?;
        hasher.update(&data);
        buffer.extend_from_slice(&data);
        offset += window;
    }
    let digest = digest_of(&hasher.finalize())?;
    if &digest != expected_digest {
        return Err(MoveError::SourceChanged {
            key: label_of(request),
            reason: format!(
                "the source bytes hash to {}, the catalog records {}; nothing was written",
                digest, expected_digest
            ),
        });
    }
    Ok((digest, buffer))
}

#[allow(clippy::too_many_arguments)]
async fn read_source_window(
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
                key: ends.key.clone(),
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
                key: label_of(request),
                reason: format!(
                    "member {} no longer holds the copy the plan read",
                    request.from_member
                ),
            });
        }
        Err(StorageError::NotFound { .. }) => {
            return Err(MoveError::SourceCopyMissing {
                member: request.from_member.as_str().to_owned(),
            });
        }
        Err(error) => return Err(MoveError::Storage(error)),
    };
    costs.requests += 1;
    if let Some(total) = read.total_size
        && total != request.bytes
    {
        return Err(MoveError::SourceChanged {
            key: label_of(request),
            reason: format!(
                "member {} holds {total} bytes, the plan says {}",
                request.from_member, request.bytes
            ),
        });
    }
    if read.data.len() as u64 != window {
        return Err(MoveError::SourceChanged {
            key: label_of(request),
            reason: format!(
                "a {window}-byte window at {offset} came back as {} bytes",
                read.data.len()
            ),
        });
    }
    costs.bytes_read += window;
    Ok(read.data)
}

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
                    key: label_of(request),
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
                Err(StorageError::Cancelled) => return Err(MoveError::Cancelled),
                Err(error) => return Err(MoveError::Storage(error)),
            };
            if head.size != request.bytes {
                return Err(MoveError::DestinationDiffers {
                    key: label_of(request),
                    expected: request.bytes,
                    found: head.size,
                });
            }
            match head.checksum.as_ref() {
                Some(seen) if *seen == landed.digest => Ok(Verification::ProviderChecksum),
                Some(_) => Err(MoveError::DestinationDiffers {
                    key: label_of(request),
                    expected: request.bytes,
                    found: head.size,
                }),
                None => Err(MoveError::VerifyUnavailable {
                    mode: ctx.options().verify,
                    reason: format!(
                        "member {} stored the piece but reported no checksum for it",
                        request.to_member
                    ),
                }),
            }
        }
    }
}

async fn read_back(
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

pub(super) async fn discard(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    landed: &Landed,
    seq: u64,
) {
    if landed.info.etag.is_none() {
        tracing::warn!(
            seq,
            member = %request.to_member,
            "a refused piece move left bytes at the destination with no etag; the intent stays \
             open and the copy is not deleted without a condition"
        );
        return;
    }
    if !ends.destination.conditional_delete().is_confirmed() {
        tracing::warn!(
            seq,
            member = %request.to_member,
            "a refused piece move left bytes at the destination and the member has not \
             confirmed conditional deletes; the intent stays open and no unconditional delete \
             is issued"
        );
        return;
    }
    let started = Instant::now();
    let removed = ends
        .destination
        .delete(
            DeleteRequest {
                key: ends.key.clone(),
                condition: condition_of(landed.info.etag.clone()),
            },
            CancellationToken::new(),
        )
        .await;
    ctx.observe(&ends.destination_id, started, &removed).await;
    match removed {
        Ok(()) | Err(StorageError::NotFound { .. }) => abandon_intent(ctx, seq).await,
        Err(error) => tracing::warn!(
            seq,
            member = %request.to_member,
            %error,
            "a refused piece move left bytes at the destination that could not be deleted; \
             the intent stays open for recovery"
        ),
    }
}

pub(super) async fn drop_source(
    ctx: &MoveCtx,
    ends: &Ends,
    request: &MoveRequest,
    cancel: &CancellationToken,
) -> (bool, Option<String>) {
    if !ends.source.conditional_delete().is_confirmed() {
        return (
            false,
            Some(format!(
                "member {} has not confirmed conditional deletes (If-Match on DeleteObject); \
                 the source piece is kept instead of deleted unconditionally",
                request.from_member
            )),
        );
    }
    let started = Instant::now();
    let answer = ends
        .source
        .delete(
            DeleteRequest {
                key: ends.key.clone(),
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
                "member {} kept the source piece: {error}",
                request.from_member
            )),
        ),
    }
}

async fn charge(
    throttle: &Throttle,
    bytes: u64,
    cancel: &CancellationToken,
) -> Result<Permit, MoveError> {
    Ok(throttle.acquire_bytes(bytes, cancel).await?)
}

fn range_at(offset: u64, window: u64) -> Result<ByteRange, MoveError> {
    ByteRange::from_start_len(offset, window).map_err(|error| MoveError::InvalidKey {
        reason: format!("a {window}-byte window at {offset}: {error}"),
    })
}
