//! Chunk engine primitives: policy, chunking, digests and copy-on-write
//! generation planning.
//!
//! This crate is the pure core of `s3drive-chunk` (the pool's only
//! `ObjectStore`, design §3.1/§5). It owns:
//!
//! - the policy: chunk size profile, protection by logical path (longest
//!   prefix), dedup switch and resource limits ([`ChunkPolicy`]);
//! - chunk geometry: how a file splits into fixed-size chunks, including the
//!   zero-byte shape and the streaming splitter ([`plan_chunks`],
//!   [`ChunkSplitter`]);
//! - digests: per-chunk SHA-256 (wire form [`s3drive_core::Checksum`]), per
//!   1 MiB block digests, the `blocks_digest` anchor and the shard digests of
//!   an EC 4+2 chunk;
//! - copy-on-write planning: which chunks of a new generation reuse the base
//!   generation's ids, which are new, and how dedup ids are derived
//!   ([`plan_generation`]).
//!
//! Everything here is synchronous, pure and allocation-bounded: no bucket, no
//! catalog, no clock. The manifest vocabulary ([`ChunkId`], [`FileRef`],
//! [`Protection`], [`ChunkEncoding`], [`Digest32`], [`Manifest`],
//! [`ManifestChunk`], ...) is re-exported from `s3drive-manifest` and is the
//! only dictionary this crate speaks.
//!
//! The capacity and config crates still carry local copies of `Protection` /
//! `ChunkEncoding` until the cutover; the adapters in [`policy`] translate
//! between them instead of editing those crates.

#![warn(missing_docs)]

pub mod cache;
pub mod chunking;
pub mod digests;
pub mod errors;
pub mod migrate;
pub mod piece_read;
pub mod piece_write;
pub mod plan;
pub mod policy;
pub mod store;

mod multipart;
mod spool;

pub use cache::{BlockCache, CacheStats, ChunkBlockCache};
pub use chunking::{
    ChunkPlan, ChunkSpan, ChunkSpans, ChunkSplitter, plan_chunks, split_bytes, split_slice,
};
pub use digests::{
    ChunkDigests, block_count, checksum_wire, compute_block_digests, compute_chunk_digests,
    compute_chunk_digests_stream, digest_of_wire, ec_shard_digests, piece_checksum, shard_digest,
    shard_digests_of, verify_anchor, verify_block, verify_block_digest, verify_manifest_chunk,
    verify_piece_checksum,
};
pub use errors::ChunkError;
pub use migrate::{
    MigrateError, MigrateEstimate, MigrateFailure, MigrateIncomplete, MigrateOptions, MigratePaths,
    MigrateReport, MigrateRequest, migrate_v2,
};
pub use multipart::StaleUploadSweep;
pub use piece_read::{
    ChunkReader, LatencyFn, PieceReader, ReadMembers, chunk_range, fleet_health_map,
};
pub use piece_write::{
    CatalogDedupProbe, ChunkWrite, ChunkWriteState, PieceWriteError, PieceWriter, WrittenChunk,
    WrittenPiece, member_endpoint_fingerprint, piece_key_digest,
};
pub use plan::{
    ChunkDisposition, DedupProbe, ExistingChunk, NewChunk, PlannedChunk, PlannedGeneration,
    plan_generation,
};
pub use policy::{
    ChunkPolicy, ChunkRule, DEFAULT_BLOCK_CACHE_BYTES, DEFAULT_CHUNK_SIZE,
    DEFAULT_MAX_MANIFEST_BYTES, DEFAULT_READ_CONCURRENCY, DEFAULT_WRITE_CONCURRENCY,
    MAX_BLOCK_CACHE_BYTES, MAX_MANIFEST_BYTES, MAX_READ_CONCURRENCY, MAX_RULE_PATH_LEN,
    MAX_WRITE_CONCURRENCY, MIN_MANIFEST_BYTES, encoding_from_capacity, encoding_to_capacity,
    normalize_rule_path, protection_from_capacity, protection_from_config, protection_to_capacity,
    validate_rule_path,
};
pub use store::{
    ChunkStore, ChunkStoreBuilder, DeferReason, DeletePieceOutcome, LogicalPathResolver,
    PieceDeleter, StorePieceDeleter, dedup_key_from_chain_key,
};

// The manifest contract is the one vocabulary: ids, digests, protections and
// the bounds every chunk has to respect are defined there and only there.
pub use s3drive_manifest::{
    ALLOWED_CHUNK_SIZES, BLOCK_SIZE, ChunkEncoding, ChunkId, DIGEST_ALG_SHA256, Digest32, FileRef,
    MAX_CHUNK_SIZE, MAX_CHUNKS_PER_FILE, Manifest, ManifestChunk, ManifestError, Protection,
    blocks_digest_anchor,
};
