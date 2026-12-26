//! What the piece writer takes in and what it hands back.
//!
//! The input is one chunk's bytes plus the protection resolved for the owning
//! file and the logical file path (so directory placement rules apply), or a
//! chunk id the caller already planned. The output is everything the caller
//! needs to build the manifest reference and the chunk transaction rows: the
//! chunk's content digest and block digests, every piece with its member, key,
//! etag and checksum, and whether anything was uploaded at all.

use s3drive_catalog::pool::PieceState;
use s3drive_core::Checksum;
use s3drive_manifest::{ChunkEncoding, ChunkId, Digest32, Protection};
use s3drive_pool::{MemberId, PieceRole};

/// One chunk to write: its content, planned id, protection and logical path.
#[derive(Debug, Clone)]
pub struct ChunkWrite<'a> {
    /// The chunk id the generation planned for these bytes (random or keyed by
    /// the dedup policy; the planner owns that decision).
    pub chunk_id: ChunkId,
    /// The chunk content, 1..=`chunk_size`. A zero-byte file has no chunks.
    pub content: &'a [u8],
    /// How the chunk is stored: one raw piece, two mirror pieces, or six EC
    /// shards.
    pub protection: Protection,
    /// The owning file's logical path, when known. It feeds directory placement
    /// rules; the physical piece keys still derive from the chunk id alone.
    pub path: Option<&'a str>,
}

impl<'a> ChunkWrite<'a> {
    /// A chunk write with no logical path (default placement strategy applies).
    #[must_use]
    pub fn new(chunk_id: ChunkId, content: &'a [u8], protection: Protection) -> Self {
        Self {
            chunk_id,
            content,
            protection,
            path: None,
        }
    }

    /// Attach the owning file's logical path for directory placement rules.
    #[must_use]
    pub fn with_path(mut self, path: &'a str) -> Self {
        self.path = Some(path);
        self
    }
}

/// Whether this call uploaded the chunk or found it already stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkWriteState {
    /// The chunk was new: every piece was uploaded (or adopted from our own
    /// earlier attempt), verified and marked ready.
    Written,
    /// A ready chunk with the same content was already in the catalog: nothing
    /// was uploaded, the existing rows are returned as they stand.
    Reused,
}

/// One piece of a written chunk, as the catalog now records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrittenPiece {
    /// Piece index: 0 for raw pieces, the shard number 0..=5 for EC shards.
    pub piece_index: u8,
    /// Primary, replica or shard.
    pub role: PieceRole,
    /// The member holding the piece.
    pub member: MemberId,
    /// The pool-relative physical key on that member (`s3drive/chunks/...`).
    pub physical_key: String,
    /// `blake3:` digest of the key derivation (`derive::piece_key_digest`).
    pub key_digest: String,
    /// `sha256:` fingerprint of the member identity the key was written for
    /// (`derive::member_endpoint_fingerprint`).
    pub endpoint_fingerprint: String,
    /// SHA-256 wire checksum of the stored piece bytes (the whole chunk for a
    /// raw piece, the shard for EC).
    pub checksum: Checksum,
    /// Bytes stored in this piece (whole chunk for raw, shard size for EC).
    pub bytes: u64,
    /// The member's own etag for the object, when it answered one. Deletes and
    /// moves are conditional on this; an etag-less row defers instead.
    pub etag: Option<String>,
    /// What the catalog believes about the piece right now (`present` after a
    /// successful write, the stored state for a reused chunk).
    pub state: PieceState,
    /// When the piece was last verified, ms since the unix epoch.
    pub verified_at_ms: Option<u64>,
    /// True when an existing object with our expected size and checksum was
    /// found under the key (`CreateNew` answered `PreconditionFailed`) and
    /// adopted instead of overwritten: our own earlier write or a retry.
    pub adopted: bool,
}

/// Everything a chunk write produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrittenChunk {
    /// The chunk id from the request.
    pub chunk_id: ChunkId,
    /// Logical content size in bytes.
    pub size: u64,
    /// SHA-256 wire checksum of the whole chunk content.
    pub checksum: Checksum,
    /// Anchor over the per-1-MiB block digests (manifest `blocks_digest`).
    pub blocks_digest: Digest32,
    /// Per-1-MiB SHA-256 digests of the chunk content.
    pub block_digests: Vec<[u8; 32]>,
    /// Raw or EC 4+2.
    pub encoding: ChunkEncoding,
    /// Raw copies expected (1 for single/EC, 2 for mirror-2).
    pub copies: u8,
    /// The protection the pieces were placed for.
    pub protection: Protection,
    /// Every piece, in piece order (raw: primary then replica; EC: shards
    /// 0..=5).
    pub pieces: Vec<WrittenPiece>,
    /// Physical bytes this call actually wrote (sum of newly uploaded piece
    /// sizes; 0 when the chunk was reused).
    pub bytes: u64,
    /// Whether the chunk row is marked ready (true on success).
    pub ready: bool,
    /// Uploaded now or reused from the catalog.
    pub state: ChunkWriteState,
}

impl WrittenChunk {
    /// True when the call found a ready chunk and wrote nothing.
    #[must_use]
    pub fn is_reused(&self) -> bool {
        self.state == ChunkWriteState::Reused
    }

    /// Total physical bytes the chunk's pieces occupy (reused or written).
    #[must_use]
    pub fn physical_bytes(&self) -> u64 {
        self.pieces.iter().map(|piece| piece.bytes).sum()
    }
}
