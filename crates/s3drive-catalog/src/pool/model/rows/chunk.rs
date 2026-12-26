//! Chunk rows: the content (`chunks`) and its stored pieces (`chunk_pieces`).

use rusqlite::Row;

use super::super::vocabulary::{
    CHUNK_BLOCK_SIZE, Checksum, ChunkEncoding, ChunkId, ENDPOINT_FINGERPRINT_PREFIX,
    KEY_DIGEST_PREFIX, MAX_CHUNK_BYTES, MAX_PIECE_INDEX, PieceRole, PieceState,
    check_piece_key_row, validate_digest_spelling, validate_key, validate_member_id,
};
use super::common::{bool_of, checksum_of, corrupt, opt_u64_of, u8_of, u32_of, u64_of};
use crate::pool::Result;
/// One row of `chunks`: a unique chunk's bytes and the digest bookkeeping that
/// lets any read be verified block by block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkRow {
    /// The chunk id (64 lowercase hex).
    pub id: ChunkId,
    /// Logical size of the chunk content, `1..=64 MiB`.
    pub size: u64,
    /// Content checksum in the catalog's `algorithm:value` spelling.
    pub checksum: Checksum,
    /// Raw bytes or EC 4+2.
    pub encoding: ChunkEncoding,
    /// How many raw pieces are expected (1 or 2); always 1 for `ec-4-2`.
    pub copies: u8,
    /// Block digest width; always [`CHUNK_BLOCK_SIZE`].
    pub block_size: u32,
    /// Concatenated 32-byte SHA-256 digests, one per `block_size` block.
    pub block_digests: Vec<u8>,
    /// `true` only after VERIFY: dedup reuse and refs require it.
    pub ready: bool,
    /// When the row was written, ms since the epoch.
    pub created_at_ms: u64,
}

impl ChunkRow {
    /// Read one row of `chunks`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unparseable id/checksum/encoding,
    /// a size or digest list outside the schema's windows, or a sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let raw_id: String = row.get("id")?;
        let bad = |reason: String| corrupt("chunks", &raw_id, reason);
        let id = ChunkId::parse(&raw_id).map_err(|error| bad(error.to_string()))?;
        let size = u64_of(row.get("size")?, "chunks", &raw_id, "size")?;
        if size == 0 || size > MAX_CHUNK_BYTES {
            return Err(bad(format!("size {size} is outside 1..={MAX_CHUNK_BYTES}")));
        }
        let checksum = checksum_of(row.get("checksum")?, "chunks", &raw_id)?;
        let encoding_text: String = row.get("encoding")?;
        let encoding = ChunkEncoding::from_db(&encoding_text)
            .ok_or_else(|| bad(format!("unknown encoding {encoding_text:?}")))?;
        let copies = u8_of(row.get("copies")?, "chunks", &raw_id, "copies")?;
        if !(1..=2).contains(&copies) {
            return Err(bad(format!("copies {copies} is not 1 or 2")));
        }
        if encoding == ChunkEncoding::Ec42 && copies != 1 {
            return Err(bad(format!("ec-4-2 chunk carries {copies} copies")));
        }
        let block_size = u32_of(row.get("block_size")?, "chunks", &raw_id, "block_size")?;
        if block_size != CHUNK_BLOCK_SIZE {
            return Err(bad(format!(
                "block_size {block_size} is not {CHUNK_BLOCK_SIZE}"
            )));
        }
        let block_digests: Vec<u8> = row.get("block_digests")?;
        let expected = size.div_ceil(u64::from(block_size)) * 32;
        if block_digests.len() as u64 != expected {
            return Err(bad(format!(
                "block_digests holds {} bytes, expected {expected}",
                block_digests.len()
            )));
        }
        Ok(Self {
            id,
            size,
            checksum,
            encoding,
            copies,
            block_size,
            block_digests,
            ready: bool_of(row.get("ready")?, "chunks", &raw_id, "ready")?,
            created_at_ms: u64_of(
                row.get("created_at_ms")?,
                "chunks",
                &raw_id,
                "created_at_ms",
            )?,
        })
    }
}

/// One row of `chunk_pieces`: one piece of one chunk on one member — the only
/// table that names a member for a chunk's bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceRow {
    /// The chunk this piece holds.
    pub chunk_id: ChunkId,
    /// Piece index: 0 for raw pieces, the shard number 0..=5 for EC.
    pub piece_index: u8,
    /// Primary, replica or shard.
    pub role: PieceRole,
    /// The member holding the bytes.
    pub member_id: String,
    /// The key the member really stores.
    pub physical_key: String,
    /// Digest of the key derivation (member prefix, pool, chunk id, shard).
    pub key_digest: String,
    /// Fingerprint of the member endpoint when this piece was written.
    pub endpoint_fingerprint: String,
    /// Checksum of the stored piece bytes.
    pub checksum: Checksum,
    /// The member's own etag at last verification; the condition for deletes.
    pub member_etag: Option<String>,
    /// Size the member reported, when it did.
    pub member_size: Option<u64>,
    /// What the catalog believes about the piece right now.
    pub state: PieceState,
    /// When the piece was last verified, ms since the epoch.
    pub verified_at_ms: Option<u64>,
    /// When the piece row was written, ms since the epoch.
    pub written_at_ms: u64,
}

impl PieceRow {
    /// Read one row of `chunk_pieces`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unparseable id/checksum/enum, an
    /// index outside 0..=5, a raw piece at a non-zero index, an unusable member
    /// id or key, or a sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let raw_chunk: String = row.get("chunk_id")?;
        let piece_index = u8_of(
            row.get("piece_index")?,
            "chunk_pieces",
            &raw_chunk,
            "piece_index",
        )?;
        let member_id: String = row.get("member_id")?;
        let id_text = format!("{raw_chunk}/{piece_index}/{member_id}");
        let bad = |reason: String| corrupt("chunk_pieces", &id_text, reason);
        let chunk_id = ChunkId::parse(&raw_chunk).map_err(|error| bad(error.to_string()))?;
        if piece_index > MAX_PIECE_INDEX {
            return Err(bad(format!(
                "piece_index {piece_index} is above {MAX_PIECE_INDEX}"
            )));
        }
        let role_text: String = row.get("role")?;
        let role = PieceRole::from_db(&role_text)
            .ok_or_else(|| bad(format!("unknown piece role {role_text:?}")))?;
        if role != PieceRole::Shard && piece_index != 0 {
            return Err(bad(format!("{role:?} piece carries index {piece_index}")));
        }
        validate_member_id(&member_id).map_err(|error| bad(error.to_string()))?;
        let physical_key: String = row.get("physical_key")?;
        check_piece_key_row(&chunk_id, role, piece_index, &physical_key).map_err(&bad)?;
        let key_digest: String = row.get("key_digest")?;
        validate_digest_spelling("key digest", &key_digest, KEY_DIGEST_PREFIX)
            .map_err(|error| bad(error.to_string()))?;
        let endpoint_fingerprint: String = row.get("endpoint_fingerprint")?;
        validate_digest_spelling(
            "endpoint fingerprint",
            &endpoint_fingerprint,
            ENDPOINT_FINGERPRINT_PREFIX,
        )
        .map_err(|error| bad(error.to_string()))?;
        let checksum = checksum_of(row.get("checksum")?, "chunk_pieces", &id_text)?;
        let member_etag: Option<String> = row.get("member_etag")?;
        if let Some(etag) = &member_etag {
            validate_key("member etag", etag).map_err(|error| bad(error.to_string()))?;
        }
        let state_text: String = row.get("state")?;
        let state = PieceState::from_db(&state_text)
            .ok_or_else(|| bad(format!("unknown piece state {state_text:?}")))?;
        Ok(Self {
            chunk_id,
            piece_index,
            role,
            member_id,
            physical_key,
            key_digest,
            endpoint_fingerprint,
            checksum,
            member_etag,
            member_size: opt_u64_of(
                row.get("member_size")?,
                "chunk_pieces",
                &id_text,
                "member_size",
            )?,
            state,
            verified_at_ms: opt_u64_of(
                row.get("verified_at_ms")?,
                "chunk_pieces",
                &id_text,
                "verified_at_ms",
            )?,
            written_at_ms: u64_of(
                row.get("written_at_ms")?,
                "chunk_pieces",
                &id_text,
                "written_at_ms",
            )?,
        })
    }
}
