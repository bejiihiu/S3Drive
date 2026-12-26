//! Member calls for the read path: one validated range GET per attempt and
//! the raw-copy fallback ladder.
//!
//! A member response is untrusted data: the byte count must match what was
//! asked, a reported total size must match the object the catalog promised,
//! and the assembled block must hash to `chunks.block_digests`. A short or
//! long body is an integrity failure (our requests always lie inside the
//! object, so "short only at EOF" can never excuse a missing tail), and a
//! transport refusal is "this copy was unavailable, try the next one".
//!
//! `AttemptError` is the per-candidate verdict; the caller folds a list of
//! them into one typed [`ChunkError`]: any integrity failure wins over plain
//! unavailability (fail closed), cancellation stops immediately, and no
//! candidates at all is unrecoverable.

use std::sync::Arc;

use bytes::Bytes;
use s3drive_catalog::pool::PieceRow;
use s3drive_core::{ByteRange, ObjectKey};
use s3drive_pool::MemberId;
use s3drive_storage::{GetRangeRequest, ObjectStore, StorageError};
use tokio_util::sync::CancellationToken;

use crate::digests::verify_block;
use crate::errors::ChunkError;

use super::PieceReader;
use super::shape::ChunkShape;

/// Why one candidate copy did not produce the requested bytes.
#[derive(Debug)]
pub(super) enum AttemptError {
    /// The caller cancelled; stop the whole read.
    Cancelled,
    /// The bytes came back but cannot be trusted (length, size, digest).
    Integrity {
        /// What failed.
        what: String,
        /// What the catalog/request promised.
        expected: String,
        /// What the member produced.
        actual: String,
    },
    /// The member could not serve the bytes (offline, 404, transport
    /// refusal, detached member, unusable row). Try the next copy.
    Unavailable(String),
}

impl AttemptError {
    /// Turn the integrity half into a [`ChunkError`].
    #[allow(dead_code)]
    pub(super) fn into_integrity(self) -> Option<ChunkError> {
        match self {
            Self::Integrity {
                what,
                expected,
                actual,
            } => Some(ChunkError::Integrity {
                what,
                expected,
                actual,
            }),
            Self::Cancelled | Self::Unavailable(_) => None,
        }
    }
}

/// A piece row resolved to a live member adapter and a validated object key.
pub(super) struct Target {
    /// Adapter of the member that holds the piece.
    pub(super) store: Arc<dyn ObjectStore>,
    /// Object key on that member (derived from the catalog row, never taken
    /// from user input).
    pub(super) key: ObjectKey,
}

/// Resolve a piece row to its member adapter and object key.
///
/// An unparseable member id or a missing member is "unavailable" (a hostile
/// row must not panic or abort the fallback); an unparseable physical key is
/// an integrity failure (the catalog lied about the key shape).
pub(super) fn prepare_target(reader: &PieceReader, row: &PieceRow) -> Result<Target, AttemptError> {
    let member = MemberId::new(row.member_id.clone()).map_err(|error| {
        AttemptError::Unavailable(format!(
            "member id {:?} is unusable: {error}",
            row.member_id
        ))
    })?;
    let store = reader
        .store_for(&member)
        .ok_or_else(|| AttemptError::Unavailable(format!("member {member} is not attached")))?;
    let key =
        ObjectKey::new(row.physical_key.clone()).map_err(|error| AttemptError::Integrity {
            what: format!("piece physical key {:?}", row.physical_key),
            expected: "a valid relative object key".to_owned(),
            actual: error.to_string(),
        })?;
    Ok(Target { store, key })
}

/// Issue one range GET and check the shape of the answer before anybody
/// believes a byte of it.
///
/// `start` and `len` address a slice of an object whose total size the catalog
/// says is `expected_object_size` (the raw chunk or one EC shard). The range
/// is always closed and inside that size, so the body must have exactly `len`
/// bytes; a `total_size` answer, when present, must equal the expected size.
pub(super) async fn fetch_piece_range(
    target: &Target,
    member: &str,
    start: u64,
    len: u64,
    expected_object_size: u64,
    cancel: &CancellationToken,
) -> Result<Bytes, AttemptError> {
    if cancel.is_cancelled() {
        return Err(AttemptError::Cancelled);
    }
    let range = ByteRange::from_start_len(start, len).map_err(|error| {
        AttemptError::Unavailable(format!("range {start}+{len} refused: {error}"))
    })?;
    let request = GetRangeRequest::new(target.key.clone(), range);
    let outcome = match target.store.get_range(request, cancel.clone()).await {
        Ok(outcome) => outcome,
        Err(StorageError::Cancelled) => return Err(AttemptError::Cancelled),
        // NotFound lands here too: an offline member answering 404 is not a
        // deletion, it is a copy we cannot use right now.
        Err(error) => {
            return Err(AttemptError::Unavailable(format!("{member}: {error}")));
        }
    };
    let got = outcome.data.len() as u64;
    if got != len {
        return Err(AttemptError::Integrity {
            what: format!("range {start}+{len} length from member {member}"),
            expected: len.to_string(),
            actual: got.to_string(),
        });
    }
    if let Some(total) = outcome.total_size
        && total != expected_object_size
    {
        return Err(AttemptError::Integrity {
            what: format!("object total size from member {member}"),
            expected: expected_object_size.to_string(),
            actual: total.to_string(),
        });
    }
    Ok(outcome.data)
}

/// Fetch one raw block by trying the ordered copies until one verifies.
///
/// The GET asks for exactly the block's bytes inside the raw chunk object
/// (one range GET per copy, at most 1 MiB). A copy that comes back broken in
/// length/size is recorded as an integrity failure; a copy that comes back
/// wrong at the same length fails [`verify_block`] and is recorded the same
/// way. The next copy is always tried; if nothing verified, the last
/// integrity failure is returned (never unverified bytes), else the read is
/// unavailable, else (no candidates) unrecoverable.
pub(super) async fn fetch_raw_block(
    reader: &PieceReader,
    shape: &ChunkShape,
    ordered: &[PieceRow],
    block_index: usize,
    cancel: &CancellationToken,
) -> Result<Bytes, ChunkError> {
    let Some((block_start, block_len)) = shape.block_range(block_index) else {
        return Err(ChunkError::Integrity {
            what: "block index".to_owned(),
            expected: format!("0..{}", shape.block_count()),
            actual: block_index.to_string(),
        });
    };
    let mut last_integrity: Option<ChunkError> = None;
    let mut reasons: Vec<String> = Vec::new();

    for row in ordered {
        if cancel.is_cancelled() {
            return Err(ChunkError::Cancelled);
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
            block_start,
            block_len as u64,
            u64::from(shape.size),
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
                last_integrity = Some(ChunkError::Integrity {
                    what: format!("{what} (member {})", row.member_id),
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
            Err(error) => last_integrity = Some(error),
        }
    }

    if let Some(error) = last_integrity {
        return Err(error);
    }
    if ordered.is_empty() {
        return Err(ChunkError::Unrecoverable {
            chunk: shape.id.to_hex(),
            available: 0,
            needed: 1,
        });
    }
    Err(ChunkError::Unavailable {
        what: format!("chunk {} block {block_index}", shape.id),
        reason: summarize(ordered.len(), &reasons),
    })
}

/// Join a handful of failure reasons into one bounded error string.
pub(super) fn summarize(attempts: usize, reasons: &[String]) -> String {
    if reasons.is_empty() {
        return format!("{attempts} candidate copies produced no usable bytes");
    }
    let shown: Vec<&str> = reasons.iter().take(3).map(String::as_str).collect();
    if reasons.len() > 3 {
        format!("{}; ... ({} failures)", shown.join("; "), reasons.len())
    } else {
        shown.join("; ")
    }
}
