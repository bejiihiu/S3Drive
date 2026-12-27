//! Asking a member about a piece object and deriving the catalog provenance a
//! recovered piece row has to carry.

use rusqlite::{OptionalExtension as _, Transaction};
use s3drive_catalog::pool::model::{ChunkEncoding, ChunkRow, PieceRole};
use s3drive_core::{ByteRange, Etag, ObjectKey, ReadCondition};
use s3drive_storage::{DeleteRequest, GetRangeRequest, HeadRequest, ObjectStore, StorageError};
use tokio_util::sync::CancellationToken;

use crate::errors::{ControlError, TxnError};
use crate::recovery::RecoveryOptions;

/// One piece lookup answered by a member.
pub(super) enum Probe {
    Absent,
    Present { etag: Option<String>, matches: bool },
    Unreachable(String),
}

/// One head lookup answered by a member.
pub(super) enum HeadProbe {
    Absent,
    Present { etag: Option<String> },
    Unreachable(String),
}

pub(super) async fn probe_piece(
    store: &std::sync::Arc<dyn ObjectStore>,
    key: &str,
    expected_bytes: u64,
    expected_checksum: &str,
    op: s3drive_catalog::pool::model::PieceOp,
    cancel: &CancellationToken,
) -> Result<Probe, TxnError> {
    let object_key = ObjectKey::new(key.to_owned()).map_err(|error| TxnError::InvalidIntent {
        op,
        reason: format!("physical key is unusable: {error}"),
    })?;
    let len = expected_bytes.saturating_add(1);
    let range = ByteRange::from_start_len(0, len).map_err(|error| TxnError::InvalidIntent {
        op,
        reason: format!("piece size {expected_bytes} is unusable: {error}"),
    })?;
    let request = GetRangeRequest::new(object_key, range);
    match store.get_range(request, cancel.clone()).await {
        Ok(outcome) => {
            let etag = outcome
                .revision
                .etag
                .as_ref()
                .map(|etag| etag.as_str().to_owned());
            let matches = outcome.data.len() as u64 == expected_bytes
                && outcome
                    .total_size
                    .is_none_or(|total| total == expected_bytes)
                && sha256_wire(&outcome.data) == expected_checksum;
            Ok(Probe::Present { etag, matches })
        }
        Err(StorageError::NotFound { .. }) => Ok(Probe::Absent),
        Err(StorageError::Cancelled) if cancel.is_cancelled() => {
            Err(ControlError::Cancelled.into())
        }
        Err(error) => Ok(Probe::Unreachable(error.to_string())),
    }
}

pub(super) async fn head_piece(
    store: &std::sync::Arc<dyn ObjectStore>,
    key: &str,
    op: s3drive_catalog::pool::model::PieceOp,
    cancel: &CancellationToken,
) -> Result<HeadProbe, TxnError> {
    let object_key = ObjectKey::new(key.to_owned()).map_err(|error| TxnError::InvalidIntent {
        op,
        reason: format!("physical key is unusable: {error}"),
    })?;
    match store
        .head(HeadRequest::new(object_key), cancel.clone())
        .await
    {
        Ok(meta) => Ok(HeadProbe::Present {
            etag: meta
                .revision
                .etag
                .as_ref()
                .map(|etag| etag.as_str().to_owned()),
        }),
        Err(StorageError::NotFound { .. }) => Ok(HeadProbe::Absent),
        Err(StorageError::Cancelled) if cancel.is_cancelled() => {
            Err(ControlError::Cancelled.into())
        }
        Err(error) => Ok(HeadProbe::Unreachable(error.to_string())),
    }
}

pub(super) fn delete_request(
    key: &str,
    etag: &str,
    op: s3drive_catalog::pool::model::PieceOp,
) -> Result<DeleteRequest, TxnError> {
    let object_key = ObjectKey::new(key.to_owned()).map_err(|error| TxnError::InvalidIntent {
        op,
        reason: format!("source physical key is unusable: {error}"),
    })?;
    let etag = Etag::new(etag.to_owned()).map_err(|error| TxnError::InvalidIntent {
        op,
        reason: format!("source etag is unusable: {error}"),
    })?;
    let mut request = DeleteRequest::new(object_key);
    request.condition = ReadCondition::new(Some(etag), None);
    Ok(request)
}

/// Which role a new destination row takes: the existing row's role when the
/// same member already holds the slot, otherwise the next free raw slot, or
/// `shard` for EC. `None` means the chunk cannot take another piece there.
pub(super) fn role_for(
    chunk: &ChunkRow,
    rows: &[s3drive_catalog::pool::model::PieceRow],
    piece_index: u8,
    member: &str,
) -> Option<PieceRole> {
    match chunk.encoding {
        s3drive_catalog::pool::model::ChunkEncoding::Ec42 => Some(PieceRole::Shard),
        s3drive_catalog::pool::model::ChunkEncoding::Raw => {
            if piece_index != 0 {
                return None;
            }
            if let Some(existing) = rows
                .iter()
                .find(|piece| piece.piece_index == piece_index && piece.member_id == member)
            {
                return Some(existing.role);
            }
            if rows.iter().any(|piece| piece.role == PieceRole::Primary) {
                if chunk.copies >= 2 && !rows.iter().any(|piece| piece.role == PieceRole::Replica) {
                    Some(PieceRole::Replica)
                } else {
                    None
                }
            } else {
                Some(PieceRole::Primary)
            }
        }
    }
}

/// The canonical provenance a recovered piece row has to carry: the key digest
/// derives from the member prefix, pool name, chunk and shard; the endpoint
/// fingerprint comes from the options when the caller supplied one and is
/// otherwise derived from the member's catalog row.
pub(super) struct Provenance {
    pub(super) key_digest: String,
    pub(super) endpoint_fingerprint: String,
}

pub(super) fn derived_provenance(
    tx: &Transaction<'_>,
    chunk: &ChunkRow,
    piece_index: u8,
    member: &str,
    opts: &RecoveryOptions,
) -> Result<Provenance, TxnError> {
    let row: Option<(String, String, String)> = tx
        .query_row(
            "SELECT prefix, endpoint, bucket FROM members WHERE id = ?1",
            rusqlite::params![member],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((prefix, endpoint, bucket)) = row else {
        return Err(TxnError::Chunks(
            s3drive_catalog::pool::ChunksError::UnknownMember(member.to_owned()),
        ));
    };
    let name: Option<String> = tx
        .query_row("SELECT name FROM pool_state WHERE id = 1", [], |row| {
            row.get(0)
        })
        .optional()?;
    let Some(name) = name else {
        return Err(TxnError::Catalog(
            s3drive_catalog::pool::CatalogError::CorruptRow {
                table: "pool_state",
                id: "1".to_owned(),
                reason: "the row is missing".to_owned(),
            },
        ));
    };
    let shard = match chunk.encoding {
        ChunkEncoding::Raw => None,
        ChunkEncoding::Ec42 => Some(piece_index),
    };
    let key_digest = s3drive_pool::piece_key_digest(&prefix, &name, chunk.id.as_str(), shard);
    let endpoint_fingerprint = opts.fingerprints.get(member).cloned().unwrap_or_else(|| {
        s3drive_pool::member_endpoint_fingerprint(member, &endpoint, &bucket, &prefix)
    });
    Ok(Provenance {
        key_digest,
        endpoint_fingerprint,
    })
}

/// The catalog's wire checksum spelling of `bytes`.
fn sha256_wire(bytes: &[u8]) -> String {
    let digest: [u8; 32] = {
        use sha2::{Digest as _, Sha256};
        Sha256::digest(bytes).into()
    };
    format!("sha256:{}", s3drive_core::encoding::base64_encode(&digest))
}
