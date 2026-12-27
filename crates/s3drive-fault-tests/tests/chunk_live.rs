//! Env-gated live contract for the chunk engine: real `S3Store` adapters, the
//! real `PoolCatalog`, `Fleet`, `ChunkControlPlane`, placement engine and
//! `ChunkStore` against one S3-compatible endpoint.
//!
//! Without `S3DRIVE_CHUNK_LIVE_ENDPOINT` every test prints one `skip: ...` line
//! and passes without touching the network. The env contract and what the
//! prefix wrapper is for live in `chunk_live_support/mod.rs`; how to run it:
//!
//! ```text
//! $env:S3DRIVE_CHUNK_LIVE_ENDPOINT='http://127.0.0.1:8333'
//! $env:S3DRIVE_CHUNK_LIVE_BUCKET='s3drive-live'
//! $env:S3DRIVE_CHUNK_LIVE_KEY='...'; $env:S3DRIVE_CHUNK_LIVE_SECRET='...'
//! # optional: _REGION (default us-east-1), _PROVIDER (s3/r2/b2/minio/custom),
//! #           _PREFIX (key prefix under which the whole run lives)
//! cargo test -p s3drive-fault-tests --test chunk_live -- --test-threads=1
//! ```
//!
//! What is proved for real here:
//!
//! - `chunk_live_sections/raw.rs` — put/head/get_range across chunks and
//!   boundaries, CoW reuse of unchanged chunks (only the changed chunk's object
//!   is written), ref-clone copy without bytes moved, keyset listing and
//!   tombstone delete;
//! - `chunk_live_sections/mirror.rs` — mirror-2 over two prefix members and a
//!   read falling back to the surviving replica after one copy is physically
//!   deleted;
//! - `chunk_live_sections/ec.rs` — ec-4-2 over six prefix members: healthy
//!   reads, reconstruction with one and two shards physically gone, and a loud
//!   `Unavailable` when three are gone;
//! - `chunk_live_sections/multipart.rs` — the multipart spool seam with
//!   out-of-order parts that cross a chunk boundary, resume across a fresh
//!   store/catalog, complete under CreateNew/MatchEtag and abort;
//! - `chunk_live_sections/cas.rs` — the conditional head CAS on the real
//!   control member (exactly one winner from one base etag) and same-base put
//!   races at the store level;
//! - `chunk_live_sections/gc.rs` — conditional delete: guarded delete when the
//!   endpoint confirms it, GC deferral (never an unconditional delete) when it
//!   does not.
//!
//! What is not real here: all members share one endpoint and one bucket; their
//! names/domains are declared `named:` labels, not physically separate failure
//! domains (the engine only enforces the declared domains). Members are kept
//! apart by their `MemberSpec.prefix`, applied on the production path by
//! `Fleet`'s member stores (the same prefixing wrapper the mount uses).
//!
//! Cleanup is best-effort under each test's unique `chunk-live/<uuid>/<test>/`
//! prefix: failures are warnings naming the prefix, never a masked success.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod chunk_live_support;

#[path = "chunk_live_sections/raw.rs"]
mod raw;

#[path = "chunk_live_sections/mirror.rs"]
mod mirror;

#[path = "chunk_live_sections/ec.rs"]
mod ec;

#[path = "chunk_live_sections/multipart.rs"]
mod multipart;

#[path = "chunk_live_sections/cas.rs"]
mod cas;

#[path = "chunk_live_sections/gc.rs"]
mod gc;

use chunk_live_support::MIB;
use s3drive_chunk::ChunkPolicy;
use s3drive_core::{Etag, ReadCondition, Revision, WriteCondition};
use s3drive_manifest::Protection;
use s3drive_storage::StorageError;

fn policy(protection: Protection) -> ChunkPolicy {
    ChunkPolicy {
        chunk_size: chunk_live_support::CHUNK as u64,
        protection,
        block_cache_bytes: 8 * MIB,
        read_concurrency: 2,
        write_concurrency: 2,
        ..ChunkPolicy::default()
    }
}

fn rev_etag(revision: &Revision) -> Etag {
    revision
        .etag
        .clone()
        .expect("a committed file revision carries an etag")
}

fn read_cond(etag: &Etag) -> ReadCondition {
    ReadCondition {
        if_match: Some(etag.clone()),
        if_none_match: None,
    }
}

fn match_etag(etag: &Etag) -> WriteCondition {
    WriteCondition::MatchEtag(etag.clone())
}

fn assert_revision_generation(revision: &Revision, generation: u64) {
    let etag = revision.etag.as_ref().expect("revision etag");
    let text = etag.as_str();
    let prefix = format!("\"c{generation}-");
    assert!(
        text.starts_with(&prefix) && text.ends_with('"'),
        "expected a quoted c{generation}-<sha16> revision, got {text}"
    );
    let sha16 = &text[prefix.len()..text.len() - 1];
    assert_eq!(
        sha16.len(),
        16,
        "revision sha must be 16 hex digits: {text}"
    );
    assert!(
        sha16
            .chars()
            .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)),
        "revision sha must be lowercase hex: {text}"
    );
}

fn assert_precondition<T: std::fmt::Debug>(result: Result<T, StorageError>, what: &str) {
    match result {
        Ok(_) => panic!("{what}: expected PreconditionFailed, got Ok"),
        Err(StorageError::PreconditionFailed) => {}
        Err(other) => panic!("{what}: expected PreconditionFailed, got {other:?}"),
    }
}
