//! HEAD of the pinned chunks' piece objects on their members.

use std::collections::BTreeSet;

use s3drive_catalog::pool::model::{ChunkEncoding, ChunkRow};
use s3drive_core::ObjectKey;
use s3drive_storage::{HeadRequest, StorageError};
use tokio_util::sync::CancellationToken;

use super::Restored;
use crate::errors::{ControlError, TxnError};
use crate::restore::RestoreOptions;

/// HEAD every piece object of the pinned chunks on its member: a missing
/// object, a different size or a different etag is a disagreement; an
/// unreachable member is an honest storage refusal, never "exists". A pinned
/// piece whose member has no adapter is a typed "adapters required" refusal.
pub(super) async fn verify_piece_objects(
    restored: &Restored,
    live_chunks: &BTreeSet<String>,
    opts: &RestoreOptions,
    cancel: &CancellationToken,
) -> Result<(), TxnError> {
    let mut problems: Vec<String> = Vec::new();
    let mut unverified: Vec<String> = Vec::new();
    let mut first_transport: Option<StorageError> = None;
    for chunk_id in live_chunks {
        let (Some(chunk), Some(pieces)) =
            (restored.chunks.get(chunk_id), restored.pieces.get(chunk_id))
        else {
            // reported by the piece-row check before this pass
            continue;
        };
        let expected_size = expected_piece_size(chunk);
        for piece in pieces {
            if cancel.is_cancelled() {
                return Err(ControlError::Cancelled.into());
            }
            let label = format!(
                "chunk {chunk_id} piece {} ({:?}) on member {} at {}",
                piece.piece_index, piece.role, piece.member_id, piece.physical_key
            );
            let Some(store) = opts.members.get(&piece.member_id) else {
                return Err(TxnError::MemberAdaptersRequired {
                    member: piece.member_id.clone(),
                });
            };
            let object_key = ObjectKey::new(piece.physical_key.clone()).map_err(|error| {
                TxnError::SnapshotDisagrees {
                    what: "piece objects".to_owned(),
                    detail: format!("{label}: physical key is unusable: {error}"),
                }
            })?;
            match store
                .head(HeadRequest::new(object_key), cancel.clone())
                .await
            {
                Ok(meta) => {
                    if meta.size != expected_size {
                        problems.push(format!(
                            "{label}: object is {} bytes, expected {expected_size}",
                            meta.size
                        ));
                    }
                    if let (Some(want), Some(have)) =
                        (piece.member_etag.as_deref(), meta.revision.etag.as_ref())
                        && want != have.as_str()
                    {
                        problems.push(format!(
                            "{label}: object etag {have} disagrees with the catalog etag {want}"
                        ));
                    }
                }
                Err(StorageError::NotFound { .. }) => {
                    problems.push(format!("{label}: object is missing"));
                }
                Err(StorageError::Cancelled) if cancel.is_cancelled() => {
                    return Err(ControlError::Cancelled.into());
                }
                Err(error) => {
                    unverified.push(format!("{label}: {error}"));
                    if first_transport.is_none() {
                        first_transport = Some(error);
                    }
                }
            }
        }
    }
    if !problems.is_empty() {
        if !unverified.is_empty() {
            problems.push(format!("could not be verified: {}", unverified.join("; ")));
        }
        return Err(TxnError::SnapshotDisagrees {
            what: "piece objects".to_owned(),
            detail: problems.join("; "),
        });
    }
    if let Some(error) = first_transport {
        return Err(error.into());
    }
    Ok(())
}

/// The size a piece object of `chunk` has on its member: the chunk's own size
/// for a raw chunk, the EC shard size for an `ec-4-2` chunk.
fn expected_piece_size(chunk: &ChunkRow) -> u64 {
    match chunk.encoding {
        ChunkEncoding::Raw => chunk.size,
        ChunkEncoding::Ec42 => u64::from(s3drive_capacity::shard_size_for(chunk.size)),
    }
}
