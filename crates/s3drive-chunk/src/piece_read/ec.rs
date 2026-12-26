//! EC 4+2 reads: direct data-shard slice, else reconstruct from four verified
//! shards.
//!
//! Storage is systematic: data shards 0..4 are plain content slices, shard `s`
//! holding content `[s * shard_size, (s + 1) * shard_size)` zero-padded to the
//! shard size. A 1 MiB content block therefore lives in one data shard for
//! normal chunk sizes (one GET) and may straddle adjacent data shards for a
//! short last chunk whose even shard size is not a multiple of 1 MiB.
//!
//! The healthy path reads only the slices the block needs, assembles the
//! block and checks it against `chunks.block_digests`. On any failure
//! (missing row, offline member, 404, transport refusal, wrong length,
//! digest mismatch) the fallback is the Reed-Solomon quorum: fetch whole
//! shards, verify each against its `chunk_pieces.checksum` *before* the
//! decoder sees it (the codec undoes erasures, not corruption), collect four
//! distinct verified shards, reconstruct the whole content, verify size,
//! content checksum and every block digest, then slice the requested block.
//!
//! Refusals: fewer than four shards still holding bytes when reconstruction
//! is needed is [`ChunkError::Unrecoverable`]; four or more present but fewer
//! than four verified, with at least one checksum/length mismatch, is
//! [`ChunkError::Integrity`] (fail closed); only transport/unavailability
//! failures are [`ChunkError::Unavailable`].

use bytes::Bytes;
use s3drive_catalog::pool::{ChunkRow, PieceRow};
use s3drive_erasure::reconstruct;
use s3drive_manifest::Digest32;
use s3drive_replication::ec::READ_QUORUM;
use tokio_util::sync::CancellationToken;

use crate::digests::{compute_chunk_digests, verify_block, verify_piece_checksum};
use crate::errors::ChunkError;

use super::PieceReader;
use super::fetch::{AttemptError, fetch_piece_range, prepare_target, summarize};
use super::shape::{ChunkShape, EcSlice};

/// Why the direct data-shard path did not produce a verified block.
enum DirectFailure {
    /// The caller cancelled; stop the read.
    Cancelled,
    /// Try reconstruction; the fields are folded into the final error if
    /// reconstruction cannot supply four verified shards either.
    Failed {
        // boxed so this internal enum stays small while ChunkError carries
        // the crate's full refusal vocabulary
        last_integrity: Option<Box<ChunkError>>,
        reasons: Vec<String>,
    },
}

/// Read one EC block: direct data-shard slices first, full reconstruction on
/// any direct failure.
pub(super) async fn fetch_ec_block(
    reader: &PieceReader,
    shape: &ChunkShape,
    chunk: &ChunkRow,
    ordered: &[PieceRow],
    block_index: usize,
    cancel: &CancellationToken,
) -> Result<Bytes, ChunkError> {
    let shard_size = shape.shard_size()?;
    let slices = shape.ec_slices(block_index)?;
    match direct_read(
        reader,
        shape,
        ordered,
        block_index,
        &slices,
        shard_size,
        cancel,
    )
    .await
    {
        Ok(bytes) => Ok(bytes),
        Err(DirectFailure::Cancelled) => Err(ChunkError::Cancelled),
        Err(DirectFailure::Failed {
            last_integrity,
            reasons,
        }) => {
            reconstruct_block(
                reader,
                shape,
                chunk,
                ordered,
                block_index,
                shard_size,
                last_integrity.map(|boxed| *boxed),
                reasons,
                cancel,
            )
            .await
        }
    }
}

/// Try to serve the block from the data shard slice(s) the mapping names.
async fn direct_read(
    reader: &PieceReader,
    shape: &ChunkShape,
    ordered: &[PieceRow],
    block_index: usize,
    slices: &[EcSlice],
    shard_size: u32,
    cancel: &CancellationToken,
) -> Result<Bytes, DirectFailure> {
    let mut last_integrity: Option<ChunkError> = None;
    let mut reasons: Vec<String> = Vec::new();

    if slices.len() == 1 {
        let slice = slices[0];
        let mut tried = 0_usize;
        for row in ordered.iter().filter(|row| row.piece_index == slice.shard) {
            tried += 1;
            if cancel.is_cancelled() {
                return Err(DirectFailure::Cancelled);
            }
            let target = match prepare_target(reader, row) {
                Ok(target) => target,
                Err(AttemptError::Cancelled) => return Err(DirectFailure::Cancelled),
                Err(AttemptError::Integrity {
                    what,
                    expected,
                    actual,
                }) => {
                    last_integrity = Some(ChunkError::Integrity {
                        what,
                        expected,
                        actual,
                    });
                    continue;
                }
                Err(AttemptError::Unavailable(reason)) => {
                    reasons.push(format!("{}: {reason}", row.member_id));
                    continue;
                }
            };
            let bytes = match fetch_piece_range(
                &target,
                &row.member_id,
                slice.shard_offset,
                slice.len as u64,
                u64::from(shard_size),
                cancel,
            )
            .await
            {
                Ok(bytes) => bytes,
                Err(AttemptError::Cancelled) => return Err(DirectFailure::Cancelled),
                Err(AttemptError::Integrity {
                    what,
                    expected,
                    actual,
                }) => {
                    reader.note_corrupt(row);
                    last_integrity = Some(ChunkError::Integrity {
                        what,
                        expected,
                        actual,
                    });
                    continue;
                }
                Err(AttemptError::Unavailable(reason)) => {
                    reasons.push(reason);
                    continue;
                }
            };
            match verify_block(shape.size, block_index, &bytes, &shape.digests) {
                Ok(()) => return Ok(bytes),
                Err(error) => {
                    reader.note_corrupt(row);
                    crate::observe::integrity_failure();
                    last_integrity = Some(error);
                }
            }
        }
        if tried == 0 {
            reasons.push(format!("no data shard {} piece holds bytes", slice.shard));
        }
        return Err(DirectFailure::Failed {
            last_integrity: last_integrity.map(Box::new),
            reasons,
        });
    }

    // A block straddling data shards (short last chunk): fetch each slice and
    // assemble, then verify the whole block. Duplicate rows for one shard are
    // tried in read_order; a digest mismatch across slices falls back to
    // reconstruction, which verifies shard checksums individually.
    let Some(block_len) = shape.block_len(block_index) else {
        return Err(DirectFailure::Failed {
            last_integrity: Some(Box::new(ChunkError::Integrity {
                what: "ec block length".to_owned(),
                expected: "a mapped block".to_owned(),
                actual: "out of range".to_owned(),
            })),
            reasons,
        });
    };
    let mut out = vec![0_u8; block_len];
    for slice in slices {
        let mut tried = 0_usize;
        let mut got: Option<Bytes> = None;
        for row in ordered.iter().filter(|row| row.piece_index == slice.shard) {
            tried += 1;
            if cancel.is_cancelled() {
                return Err(DirectFailure::Cancelled);
            }
            let target = match prepare_target(reader, row) {
                Ok(target) => target,
                Err(AttemptError::Cancelled) => return Err(DirectFailure::Cancelled),
                Err(AttemptError::Integrity {
                    what,
                    expected,
                    actual,
                }) => {
                    last_integrity = Some(ChunkError::Integrity {
                        what,
                        expected,
                        actual,
                    });
                    continue;
                }
                Err(AttemptError::Unavailable(reason)) => {
                    reasons.push(format!("{}: {reason}", row.member_id));
                    continue;
                }
            };
            match fetch_piece_range(
                &target,
                &row.member_id,
                slice.shard_offset,
                slice.len as u64,
                u64::from(shard_size),
                cancel,
            )
            .await
            {
                Ok(bytes) => {
                    got = Some(bytes);
                    break;
                }
                Err(AttemptError::Cancelled) => return Err(DirectFailure::Cancelled),
                Err(AttemptError::Integrity {
                    what,
                    expected,
                    actual,
                }) => {
                    reader.note_corrupt(row);
                    last_integrity = Some(ChunkError::Integrity {
                        what,
                        expected,
                        actual,
                    });
                }
                Err(AttemptError::Unavailable(reason)) => reasons.push(reason),
            }
        }
        let Some(bytes) = got else {
            if tried == 0 {
                reasons.push(format!("no data shard {} piece holds bytes", slice.shard));
            }
            return Err(DirectFailure::Failed {
                last_integrity: last_integrity.map(Box::new),
                reasons,
            });
        };
        let Some(dest) = out.get_mut(slice.out_offset..slice.out_offset + slice.len) else {
            return Err(DirectFailure::Failed {
                last_integrity: Some(Box::new(ChunkError::Integrity {
                    what: "ec slice offset".to_owned(),
                    expected: format!("within {block_len}"),
                    actual: slice.out_offset.to_string(),
                })),
                reasons,
            });
        };
        dest.copy_from_slice(&bytes);
    }
    match verify_block(shape.size, block_index, &out, &shape.digests) {
        Ok(()) => Ok(Bytes::from(out)),
        Err(error) => Err(DirectFailure::Failed {
            last_integrity: Some(Box::new(error)),
            reasons,
        }),
    }
}

/// Reconstruct the chunk from four verified shards and verify the content.
#[allow(clippy::too_many_arguments)]
async fn reconstruct_block(
    reader: &PieceReader,
    shape: &ChunkShape,
    chunk: &ChunkRow,
    ordered: &[PieceRow],
    block_index: usize,
    shard_size: u32,
    mut last_integrity: Option<ChunkError>,
    mut reasons: Vec<String>,
    cancel: &CancellationToken,
) -> Result<Bytes, ChunkError> {
    let mut present = [false; 6];
    for row in ordered {
        if let Some(slot) = present.get_mut(usize::from(row.piece_index)) {
            *slot = true;
        }
    }
    let available = u8::try_from(present.iter().filter(|held| **held).count()).unwrap_or(u8::MAX);
    if available < READ_QUORUM {
        return Err(ChunkError::Unrecoverable {
            chunk: shape.id.to_hex(),
            available,
            needed: READ_QUORUM,
        });
    }

    let mut verified: Vec<(u8, Vec<u8>)> = Vec::with_capacity(usize::from(READ_QUORUM));
    let mut done = [false; 6];
    for row in ordered {
        if verified.len() >= usize::from(READ_QUORUM) {
            break;
        }
        if cancel.is_cancelled() {
            return Err(ChunkError::Cancelled);
        }
        let slot = usize::from(row.piece_index);
        if slot >= 6 || done[slot] {
            continue;
        }
        let target = match prepare_target(reader, row) {
            Ok(target) => target,
            Err(AttemptError::Cancelled) => return Err(ChunkError::Cancelled),
            Err(AttemptError::Integrity {
                what,
                expected,
                actual,
            }) => {
                last_integrity = Some(ChunkError::Integrity {
                    what,
                    expected,
                    actual,
                });
                continue;
            }
            Err(AttemptError::Unavailable(reason)) => {
                reasons.push(format!("{}: {reason}", row.member_id));
                continue;
            }
        };
        let bytes = match fetch_piece_range(
            &target,
            &row.member_id,
            0,
            u64::from(shard_size),
            u64::from(shard_size),
            cancel,
        )
        .await
        {
            Ok(bytes) => bytes,
            Err(AttemptError::Cancelled) => return Err(ChunkError::Cancelled),
            Err(AttemptError::Integrity {
                what,
                expected,
                actual,
            }) => {
                reader.note_corrupt(row);
                last_integrity = Some(ChunkError::Integrity {
                    what,
                    expected,
                    actual,
                });
                continue;
            }
            Err(AttemptError::Unavailable(reason)) => {
                reasons.push(format!("{}: {reason}", row.member_id));
                continue;
            }
        };
        // The codec cannot detect corruption inside a shard: check the
        // catalog's piece checksum before this shard can reach the decoder.
        let expected = match row.checksum.to_core() {
            Ok(checksum) => checksum,
            Err(shape_error) => {
                last_integrity = Some(ChunkError::Integrity {
                    what: format!("shard {} piece checksum row", row.piece_index),
                    expected: "SHA256:<base64>".to_owned(),
                    actual: format!(
                        "{}:{} ({shape_error})",
                        row.checksum.algorithm, row.checksum.value
                    ),
                });
                continue;
            }
        };
        match verify_piece_checksum(&bytes, &expected) {
            Ok(()) => {
                verified.push((row.piece_index, bytes.to_vec()));
                done[slot] = true;
            }
            Err(error) => {
                reader.note_corrupt(row);
                last_integrity = Some(error);
            }
        }
    }

    if verified.len() < usize::from(READ_QUORUM) {
        if let Some(error) = last_integrity {
            return Err(error);
        }
        return Err(ChunkError::Unavailable {
            what: format!("chunk {} block {block_index} (ec reconstruct)", shape.id),
            reason: summarize(ordered.len(), &reasons),
        });
    }

    let present_shards: Vec<(u8, &[u8])> = verified
        .iter()
        .map(|(index, bytes)| (*index, bytes.as_slice()))
        .collect();
    let content = reconstruct(&present_shards, shape.size)?;
    crate::observe::erasure_reconstruct();
    verify_reconstructed(chunk, shape, &content)?;

    let Some((start, len)) = shape.block_range(block_index) else {
        return Err(ChunkError::Integrity {
            what: "block index".to_owned(),
            expected: format!("0..{}", shape.block_count()),
            actual: block_index.to_string(),
        });
    };
    let start = start as usize;
    let Some(block) = content.get(start..start.saturating_add(len)) else {
        return Err(ChunkError::Integrity {
            what: "reconstructed block slice".to_owned(),
            expected: format!("{len} bytes at {start}"),
            actual: format!("{} bytes of content", content.len()),
        });
    };
    Ok(Bytes::copy_from_slice(block))
}

/// Check the reconstructed content against the chunk row: exact size, content
/// checksum and every block digest. A mismatch here is fail-closed: the
/// caller never gets unverified bytes.
fn verify_reconstructed(
    chunk: &ChunkRow,
    shape: &ChunkShape,
    content: &[u8],
) -> Result<(), ChunkError> {
    if content.len() != shape.size as usize {
        return Err(ChunkError::Integrity {
            what: "reconstructed chunk size".to_owned(),
            expected: shape.size.to_string(),
            actual: content.len().to_string(),
        });
    }
    let actual = compute_chunk_digests(content)?;
    let expected_checksum =
        chunk
            .checksum
            .to_core()
            .map_err(|shape_error| ChunkError::Integrity {
                what: "chunk checksum row".to_owned(),
                expected: "SHA256:<base64>".to_owned(),
                actual: format!(
                    "{}:{} ({shape_error})",
                    chunk.checksum.algorithm, chunk.checksum.value
                ),
            })?;
    if actual.checksum_wire != expected_checksum {
        return Err(ChunkError::Integrity {
            what: "reconstructed chunk checksum".to_owned(),
            expected: expected_checksum.to_string(),
            actual: actual.checksum_wire.to_string(),
        });
    }
    if actual.block_digests.len() != shape.digests.len() {
        return Err(ChunkError::Integrity {
            what: "reconstructed block digest count".to_owned(),
            expected: shape.digests.len().to_string(),
            actual: actual.block_digests.len().to_string(),
        });
    }
    for (index, (expected, produced)) in shape
        .digests
        .iter()
        .zip(actual.block_digests.iter())
        .enumerate()
    {
        if expected != produced {
            return Err(ChunkError::Integrity {
                what: format!("reconstructed block {index} digest"),
                expected: Digest32::sha256(*expected).to_hex(),
                actual: Digest32::sha256(*produced).to_hex(),
            });
        }
    }
    Ok(())
}
