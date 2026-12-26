//! Journal and transaction rows: piece intents (`piece_journal`), file commits
//! (`chunk_transactions`) and their planned chunks (`chunk_txn_chunks`).

use rusqlite::Row;

use super::super::vocabulary::{
    Checksum, ChunkEncoding, ChunkId, FileRef, MAX_PIECE_INDEX, PieceIntentState, PieceOp,
    TxnChunkState, TxnKind, TxnState, validate_file_key, validate_hex64, validate_key,
};
use super::common::{checksum_of, corrupt, opt_key, opt_member, u8_of, u32_of, u64_of};
use crate::pool::Result;
/// One row of `piece_journal`: a piece intent written before the member call and
/// what became of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceIntentRow {
    /// Row id, also the `pool_state.seq` watermark once settled.
    pub seq: u64,
    /// What kind of piece work this is.
    pub op: PieceOp,
    /// The chunk the piece belongs to.
    pub chunk_id: ChunkId,
    /// Piece index (0 for raw, 0..=5 for EC shards).
    pub piece_index: u8,
    /// Source member (move, delete), when there is one.
    pub src_member: Option<String>,
    /// Physical key on the source member.
    pub src_physical: Option<String>,
    /// Source member etag the delete/move condition uses.
    pub src_etag: Option<String>,
    /// Destination member (write, move, repair), when there is one.
    pub dst_member: Option<String>,
    /// Physical key on the destination member, written at intent time.
    pub dst_physical: Option<String>,
    /// Size of the piece bytes.
    pub bytes: u64,
    /// Expected checksum of the piece bytes.
    pub checksum: Checksum,
    /// Where the intent stands.
    pub state: PieceIntentState,
    /// How many recovery passes have looked at it.
    pub attempts: u32,
    /// When the intent was written, ms since the epoch.
    pub created_at_ms: u64,
    /// When the row last changed, ms since the epoch.
    pub touched_at_ms: u64,
    /// JSON the writer may attach (error text, candidates, ...).
    pub detail: Option<String>,
}

impl PieceIntentRow {
    /// Read one row of `piece_journal`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unparseable id/checksum/enum, a
    /// piece index outside 0..=5, an unusable member id or key, zero bytes, or a
    /// sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let seq = u64_of(row.get("seq")?, "piece_journal", "row", "seq")?;
        let id_text = seq.to_string();
        let bad = |reason: String| corrupt("piece_journal", &id_text, reason);
        let op_text: String = row.get("op")?;
        let op = PieceOp::from_db(&op_text)
            .ok_or_else(|| bad(format!("unknown journal op {op_text:?}")))?;
        let raw_chunk: String = row.get("chunk_id")?;
        let chunk_id = ChunkId::parse(&raw_chunk).map_err(|error| bad(error.to_string()))?;
        let piece_index = u8_of(
            row.get("piece_index")?,
            "piece_journal",
            &id_text,
            "piece_index",
        )?;
        if piece_index > MAX_PIECE_INDEX {
            return Err(bad(format!(
                "piece_index {piece_index} is above {MAX_PIECE_INDEX}"
            )));
        }
        let src_member: Option<String> = row.get("src_member")?;
        opt_member(&src_member).map_err(|error| bad(error.to_string()))?;
        let dst_member: Option<String> = row.get("dst_member")?;
        opt_member(&dst_member).map_err(|error| bad(error.to_string()))?;
        let src_physical: Option<String> = row.get("src_physical")?;
        opt_key("source physical key", &src_physical).map_err(|error| bad(error.to_string()))?;
        let dst_physical: Option<String> = row.get("dst_physical")?;
        opt_key("destination physical key", &dst_physical)
            .map_err(|error| bad(error.to_string()))?;
        let src_etag: Option<String> = row.get("src_etag")?;
        opt_key("source etag", &src_etag).map_err(|error| bad(error.to_string()))?;
        let bytes = u64_of(row.get("bytes")?, "piece_journal", &id_text, "bytes")?;
        if bytes == 0 {
            return Err(bad("piece bytes is zero".to_owned()));
        }
        let checksum = checksum_of(row.get("checksum")?, "piece_journal", &id_text)?;
        let state_text: String = row.get("state")?;
        let state = PieceIntentState::from_db(&state_text)
            .ok_or_else(|| bad(format!("unknown journal state {state_text:?}")))?;
        Ok(Self {
            seq,
            op,
            chunk_id,
            piece_index,
            src_member,
            src_physical,
            src_etag,
            dst_member,
            dst_physical,
            bytes,
            checksum,
            state,
            attempts: u32_of(row.get("attempts")?, "piece_journal", &id_text, "attempts")?,
            created_at_ms: u64_of(
                row.get("created_at_ms")?,
                "piece_journal",
                &id_text,
                "created_at_ms",
            )?,
            touched_at_ms: u64_of(
                row.get("touched_at_ms")?,
                "piece_journal",
                &id_text,
                "touched_at_ms",
            )?,
            detail: row.get("detail")?,
        })
    }
}

/// One row of `chunk_transactions`: a file commit in flight and its FSM state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkTxnRow {
    /// Transaction id (uuid v7).
    pub id: String,
    /// Put, multipart, delete or copy.
    pub kind: TxnKind,
    /// The logical file being committed.
    pub file_key: String,
    /// `blake3(file_key)`.
    pub file_ref: FileRef,
    /// The multipart upload this transaction owns, when it is a multipart one.
    pub upload_id: Option<String>,
    /// Generation the commit expects to replace.
    pub base_generation: u64,
    /// Generation this commit creates; always `base_generation + 1`.
    pub new_generation: u64,
    /// FSM state.
    pub state: TxnState,
    /// Chunk size the generation is being written with.
    pub chunk_size: u64,
    /// Logical file size being committed.
    pub size: u64,
    /// Control-plane manifest key, once GENERATE/COMMIT filled it in.
    pub manifest_key: Option<String>,
    /// Manifest SHA-256 (hex), once COMMIT filled it in.
    pub manifest_sha256: Option<String>,
    /// ETag the control-plane transaction record was last written with.
    pub control_etag: Option<String>,
    /// JSON detail the writer may attach.
    pub detail: Option<String>,
    /// When the transaction started, ms since the epoch.
    pub created_at_ms: u64,
    /// When the row last changed, ms since the epoch.
    pub touched_at_ms: u64,
}

impl ChunkTxnRow {
    /// Read one row of `chunk_transactions`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unparseable id/file_ref/checksum,
    /// an unknown kind or state, a `new_generation` that is not `base + 1`, an
    /// unusable key, or a sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let id: String = row.get("id")?;
        let bad = |reason: String| corrupt("chunk_transactions", &id, reason);
        validate_key("transaction id", &id).map_err(|error| bad(error.to_string()))?;
        let kind_text: String = row.get("kind")?;
        let kind = TxnKind::from_db(&kind_text)
            .ok_or_else(|| bad(format!("unknown transaction kind {kind_text:?}")))?;
        let file_key: String = row.get("file_key")?;
        validate_file_key(&file_key).map_err(|error| bad(error.to_string()))?;
        let file_ref_text: String = row.get("file_ref")?;
        let file_ref = FileRef::parse(&file_ref_text).map_err(|error| bad(error.to_string()))?;
        let upload_id: Option<String> = row.get("upload_id")?;
        opt_key("upload id", &upload_id).map_err(|error| bad(error.to_string()))?;
        let base_generation = u64_of(
            row.get("base_generation")?,
            "chunk_transactions",
            &id,
            "base_generation",
        )?;
        let new_generation = u64_of(
            row.get("new_generation")?,
            "chunk_transactions",
            &id,
            "new_generation",
        )?;
        if base_generation.checked_add(1) != Some(new_generation) {
            return Err(bad(format!(
                "new_generation {new_generation} is not base_generation {base_generation} + 1"
            )));
        }
        let state_text: String = row.get("state")?;
        let state = TxnState::from_db(&state_text)
            .ok_or_else(|| bad(format!("unknown transaction state {state_text:?}")))?;
        let manifest_key: Option<String> = row.get("manifest_key")?;
        opt_key("manifest key", &manifest_key).map_err(|error| bad(error.to_string()))?;
        let manifest_sha256: Option<String> = row.get("manifest_sha256")?;
        if let Some(sha) = &manifest_sha256 {
            validate_hex64("manifest_sha256", sha).map_err(|error| bad(error.to_string()))?;
        }
        let control_etag: Option<String> = row.get("control_etag")?;
        opt_key("control etag", &control_etag).map_err(|error| bad(error.to_string()))?;
        Ok(Self {
            kind,
            file_key,
            file_ref,
            upload_id,
            base_generation,
            new_generation,
            state,
            chunk_size: u64_of(
                row.get("chunk_size")?,
                "chunk_transactions",
                &id,
                "chunk_size",
            )?,
            size: u64_of(row.get("size")?, "chunk_transactions", &id, "size")?,
            manifest_key,
            manifest_sha256,
            control_etag,
            detail: row.get("detail")?,
            created_at_ms: u64_of(
                row.get("created_at_ms")?,
                "chunk_transactions",
                &id,
                "created_at_ms",
            )?,
            touched_at_ms: u64_of(
                row.get("touched_at_ms")?,
                "chunk_transactions",
                &id,
                "touched_at_ms",
            )?,
            id,
        })
    }
}

/// One row of `chunk_txn_chunks`: a chunk planned for a transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnChunkRow {
    /// The transaction this row belongs to.
    pub txn_id: String,
    /// Position of the chunk in the new generation (0-based).
    pub chunk_index: u64,
    /// The chunk id (new or reused).
    pub chunk_id: ChunkId,
    /// Logical size of the chunk.
    pub size: u64,
    /// Content checksum.
    pub checksum: Checksum,
    /// Raw or EC 4+2.
    pub encoding: ChunkEncoding,
    /// Expected raw copies (1 or 2).
    pub copies: u8,
    /// Where this chunk stands in the transaction.
    pub state: TxnChunkState,
}

impl TxnChunkRow {
    /// Read one row of `chunk_txn_chunks`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unparseable id/checksum/enum, a
    /// zero size, copies outside 1..=2, or a sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let txn_id: String = row.get("txn_id")?;
        let chunk_index = u64_of(
            row.get("chunk_index")?,
            "chunk_txn_chunks",
            &txn_id,
            "chunk_index",
        )?;
        let id_text = format!("{txn_id}#{chunk_index}");
        let bad = |reason: String| corrupt("chunk_txn_chunks", &id_text, reason);
        validate_key("transaction id", &txn_id).map_err(|error| bad(error.to_string()))?;
        let raw_chunk: String = row.get("chunk_id")?;
        let chunk_id = ChunkId::parse(&raw_chunk).map_err(|error| bad(error.to_string()))?;
        let size = u64_of(row.get("size")?, "chunk_txn_chunks", &id_text, "size")?;
        if size == 0 {
            return Err(bad("chunk size is zero".to_owned()));
        }
        let checksum = checksum_of(row.get("checksum")?, "chunk_txn_chunks", &id_text)?;
        let encoding_text: String = row.get("encoding")?;
        let encoding = ChunkEncoding::from_db(&encoding_text)
            .ok_or_else(|| bad(format!("unknown encoding {encoding_text:?}")))?;
        let copies = u8_of(row.get("copies")?, "chunk_txn_chunks", &id_text, "copies")?;
        if !(1..=2).contains(&copies) {
            return Err(bad(format!("copies {copies} is not 1 or 2")));
        }
        let state_text: String = row.get("state")?;
        let state = TxnChunkState::from_db(&state_text)
            .ok_or_else(|| bad(format!("unknown txn chunk state {state_text:?}")))?;
        Ok(Self {
            txn_id,
            chunk_index,
            chunk_id,
            size,
            checksum,
            encoding,
            copies,
            state,
        })
    }
}
