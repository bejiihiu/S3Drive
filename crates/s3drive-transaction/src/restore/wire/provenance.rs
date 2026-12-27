//! Re-deriving every piece row's provenance from the snapshot's own chunk and
//! member rows and the pool name the catalog will be opened with.

use s3drive_catalog::pool::model::{ChunkId, canonical_piece_key};

use super::SnapshotBody;
use crate::errors::TxnError;

/// Re-derive every piece row's provenance from the snapshot's own chunk and
/// member rows and the pool name the catalog will be opened with. A body whose
/// `physical_key`, `key_digest` or `endpoint_fingerprint` does not match the
/// canonical derivation is refused as a disagreement instead of being replayed
/// into a catalog the strict piece doors would later refuse to read.
///
/// # Errors
///
/// [`TxnError::SnapshotDisagrees`] naming the first piece whose provenance does
/// not derive.
pub(crate) fn validate_piece_provenance(
    body: &SnapshotBody,
    pool_name: &str,
) -> Result<(), TxnError> {
    let bad = |detail: String| TxnError::SnapshotDisagrees {
        what: "pieces".to_owned(),
        detail,
    };
    for piece in &body.pieces {
        let Some(chunk) = body.chunks.iter().find(|chunk| chunk.id == piece.chunk_id) else {
            return Err(bad(format!("piece names unknown chunk {}", piece.chunk_id)));
        };
        let Some(member) = body
            .members
            .iter()
            .find(|member| member.id == piece.member_id)
        else {
            return Err(bad(format!(
                "piece on chunk {} names unknown member {}",
                piece.chunk_id, piece.member_id
            )));
        };
        let piece_index = u8::try_from(piece.piece_index).map_err(|_| {
            bad(format!(
                "chunk {} has piece_index {}",
                piece.chunk_id, piece.piece_index
            ))
        })?;
        let shard = if chunk.encoding == "ec-4-2" {
            Some(piece_index)
        } else {
            None
        };
        let chunk_id = ChunkId::parse(&piece.chunk_id)?;
        let canonical = canonical_piece_key(&chunk_id, shard)
            .map_err(|error| bad(format!("chunk {}: {error}", piece.chunk_id)))?;
        if piece.physical_key != canonical {
            return Err(bad(format!(
                "chunk {} piece on {} names {:?}, not the canonical key {:?}",
                piece.chunk_id, piece.member_id, piece.physical_key, canonical
            )));
        }
        let expected_digest =
            s3drive_pool::piece_key_digest(&member.prefix, pool_name, &piece.chunk_id, shard);
        if piece.key_digest != expected_digest {
            return Err(bad(format!(
                "chunk {} piece on {} carries a key digest that is not the derivation for \
                 member prefix {:?}, pool {pool_name:?}, chunk and shard",
                piece.chunk_id, piece.member_id, member.prefix
            )));
        }
        let expected_fingerprint = s3drive_pool::member_endpoint_fingerprint(
            &member.id,
            &member.endpoint,
            &member.bucket,
            &member.prefix,
        );
        if piece.endpoint_fingerprint != expected_fingerprint {
            return Err(bad(format!(
                "chunk {} piece on {} carries an endpoint fingerprint that is not the \
                 derivation for the member's id, endpoint, bucket and prefix",
                piece.chunk_id, piece.member_id
            )));
        }
    }
    Ok(())
}
