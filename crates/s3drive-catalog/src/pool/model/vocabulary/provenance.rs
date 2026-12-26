//! Piece provenance checks: the canonical physical key derived from a chunk id
//! and shard, and the digest shapes a piece row may carry.
//!
//! The derivation formulas themselves live in `s3drive-pool::provenance` (the
//! catalog cannot depend on `s3drive-chunk`, which depends on the catalog). This
//! module turns them into the row-level rules the catalog enforces in its write
//! doors and in `from_row`: a `chunk_pieces` row cannot redirect a read or a
//! delete to another chunk's key, the control plane or a foreign member.

use s3drive_pool::{ChunkId as PoolChunkId, chunk_object_key, parse_chunk_object_key};

use super::{ChunkId, PieceRole, validate_key};
use crate::federation::model::shown;
use crate::federation::{FederationError, Result};

/// Spelling prefix of `chunk_pieces.key_digest`.
pub const KEY_DIGEST_PREFIX: &str = "blake3:";

/// Spelling prefix of `chunk_pieces.endpoint_fingerprint`.
pub const ENDPOINT_FINGERPRINT_PREFIX: &str = "sha256:";

/// Refuse a digest that is not `prefix` followed by 64 lowercase hex characters.
///
/// # Errors
///
/// [`FederationError::InvalidKey`] naming the field and the escaped value.
pub fn validate_digest_spelling(
    field: &'static str,
    value: &str,
    prefix: &'static str,
) -> Result<()> {
    let rest = value.strip_prefix(prefix);
    let well_formed = rest.is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    });
    if !well_formed {
        return Err(FederationError::InvalidKey {
            field,
            value: shown(value),
            reason: "it must be the prefix followed by 64 lowercase hex characters",
        });
    }
    Ok(())
}

/// The shard tag a piece row carries: `None` for a raw piece, `Some(index)` for
/// an EC shard (the piece index is the shard number).
#[must_use]
pub const fn piece_shard(role: PieceRole, piece_index: u8) -> Option<u8> {
    match role {
        PieceRole::Shard => Some(piece_index),
        PieceRole::Primary | PieceRole::Replica => None,
    }
}

/// The one canonical physical key a piece may name: derived from the chunk id
/// and the shard, never from a row's choice.
///
/// # Errors
///
/// [`FederationError::InvalidKey`] when the chunk id cannot be parsed or the
/// shard cannot derive an object key (the chunk id is already closed, so this
/// is a last guard).
pub fn canonical_piece_key(chunk_id: &ChunkId, shard: Option<u8>) -> Result<String> {
    let pool_id =
        PoolChunkId::parse(chunk_id.as_str()).map_err(|_| FederationError::InvalidKey {
            field: "chunk id",
            value: shown(chunk_id.as_str()),
            reason: "it is not a chunk id",
        })?;
    chunk_object_key(&pool_id, shard)
        .map(|key| key.as_str().to_owned())
        .map_err(|_| FederationError::InvalidKey {
            field: "physical key",
            value: shown(chunk_id.as_str()),
            reason: "the shard cannot derive a chunk key",
        })
}

/// Check that `physical_key` is exactly the canonical key of `(chunk_id, shard)`.
///
/// This refuses a key of another chunk, another shard, another kind
/// (raw/EC), a `.s3drive/` control key and any non-canonical spelling.
///
/// # Errors
///
/// [`FederationError::InvalidKey`] naming `physical key` and the escaped value.
pub fn validate_canonical_piece_key(
    chunk_id: &ChunkId,
    shard: Option<u8>,
    physical_key: &str,
) -> Result<()> {
    let expected = canonical_piece_key(chunk_id, shard)?;
    if physical_key != expected {
        return Err(FederationError::InvalidKey {
            field: "physical key",
            value: shown(physical_key),
            reason: "it is not the canonical chunk key derived from the chunk id and shard",
        });
    }
    Ok(())
}

/// Structural check of a stored piece key using only the row's own columns:
/// the key parses as a canonical chunk key, names the same chunk id and uses
/// the shard tag the role/index imply.
///
/// This is what `PieceRow::from_row` can prove without the `chunks` or `members`
/// rows in hand; the write doors go further and re-derive the digest and the
/// member fingerprint.
///
/// # Errors
///
/// a plain reason when the key is malformed or names another chunk/shard.
pub fn check_piece_key_row(
    chunk_id: &ChunkId,
    role: PieceRole,
    piece_index: u8,
    physical_key: &str,
) -> std::result::Result<(), String> {
    validate_key("physical key", physical_key).map_err(|error| error.to_string())?;
    let Some(parsed) = parse_chunk_object_key(physical_key) else {
        return Err("the key is not a canonical chunk object key".to_owned());
    };
    if parsed.id.to_hex() != chunk_id.as_str() {
        return Err("the key names another chunk".to_owned());
    }
    let expected_shard = piece_shard(role, piece_index);
    if parsed.shard != expected_shard {
        return Err(format!(
            "the key is for shard {:?}, the row is piece_index {piece_index} with role {}",
            parsed.shard,
            role.as_str()
        ));
    }
    Ok(())
}
