//! The byte-moving half of a move: read the source in windows, write it
//! created-new, prove it arrived, drop the source.

use std::fmt::Write as _;
use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use s3drive_catalog::federation::Checksum as StoredChecksum;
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
        // §3.5's question, asked before writing again: what does the destination
        // already hold under this physical key?
        match ends
            .destination
            .head(HeadRequest::new(ends.key.clone()), cancel.clone())
            .await
        {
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
        checksum: Some(core_checksum(&digest)?),
        content_type: None,
    };
    let permit = charge(throttle, request.bytes, cancel).await?;
    let answer = ends.destination.put(put, cancel.clone()).await;
    drop(permit);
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
async fn copy_source(
    ctx: &MoveCtx,
    request: &MoveRequest,
    ends: &Ends,
    throttle: &Throttle,
    costs: &mut Costs,
    cancel: &CancellationToken,
) -> Result<(String, Vec<u8>), MoveError> {
    let capacity = usize::try_from(request.bytes).map_err(|_| MoveError::TooLarge {
        bytes: request.bytes,
        ceiling: u64::try_from(usize::MAX).unwrap_or(u64::MAX),
    })?;
    let mut buffer: Vec<u8> = Vec::with_capacity(capacity);
    let mut hasher = Sha256::new();
    let mut offset = 0_u64;
    while offset < request.bytes {
        let window = ctx.window(request.bytes - offset);
        let data = read_window(request, ends, throttle, offset, window, costs, cancel).await?;
        hasher.update(&data);
        buffer.extend_from_slice(&data);
        offset += window;
    }
    let digest = hex(&hasher.finalize());
    if let Some(known) = known_sha256(&request.checksum)
        && known != digest
    {
        return Err(MoveError::SourceChanged {
            key: request.key.clone(),
            reason: format!(
                "the bytes hash to {digest}, the catalog recorded {known}; nothing was written"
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
pub(super) async fn read_window(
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

/// Prove the destination holds the bytes we wrote (§6.4).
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
                Some(seen)
                    if seen.clone().algorithm() == ChecksumAlgorithm::Sha256
                        && seen.value() == landed.digest =>
                {
                    Ok(Verification::ProviderChecksum)
                }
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
) -> Result<String, MoveError> {
    let condition = condition_of(copy.etag.clone());
    let mut hasher = Sha256::new();
    let mut offset = 0_u64;
    while offset < copy.size {
        if cancel.is_cancelled() {
            return Err(MoveError::Cancelled);
        }
        let window = ctx.window(copy.size - offset);
        let permit = charge(throttle, window, cancel).await?;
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
    Ok(hex(&hasher.finalize()))
}

/// Delete the source copy under its own etag, and say honestly what happened.
pub(super) async fn drop_source(
    ends: &Ends,
    request: &MoveRequest,
    cancel: &CancellationToken,
) -> (bool, Option<String>) {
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

/// The digest a stored checksum names, when it is a sha256 one.
pub(super) fn known_sha256(checksum: &Option<StoredChecksum>) -> Option<&str> {
    checksum
        .as_ref()
        .filter(|stored| stored.algorithm.eq_ignore_ascii_case("sha256"))
        .map(|stored| stored.value.as_str())
}

fn core_checksum(digest: &str) -> Result<Checksum, MoveError> {
    Checksum::new(ChecksumAlgorithm::Sha256, digest.to_owned()).map_err(|error| {
        MoveError::InvalidKey {
            reason: error.to_string(),
        }
    })
}

/// A checksum as the catalog stores it: the tag travels with the value.
pub(super) fn stored_checksum(digest: &str) -> StoredChecksum {
    StoredChecksum {
        algorithm: "sha256".to_owned(),
        value: digest.to_owned(),
    }
}

pub(super) fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// The wall clock, for the catalog's stamps. The *planner* never reads a clock; the
/// executor has to say when a copy was written.
pub(super) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| u64::try_from(since.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}
