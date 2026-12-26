//! Shared fixtures for the piece-level tests: rows, health and candidates.
//!
//! Members are named by their failure domain (`d0`..`d5`), so a test can read
//! "the survivor is in d0 and the target must not be in d0" off the fixture
//! itself. Every builder is explicit and infallible on purpose: a fixture that
//! hides a row's state or a member's domain hides the bug the test is about.

#![allow(dead_code)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_catalog::pool::{
    Checksum, ChunkEncoding, ChunkId, ChunkRow, PieceRole, PieceRow, PieceState,
};
use s3drive_pool::{
    ConditionalWriteSupport, FailureDomain, MemberHealth, MemberId, MemberLifecycle, PieceCandidate,
};

use s3drive_replication::MemberHealthMap;

pub const MIB: u64 = 1024 * 1024;

/// A 64-hex chunk id whose first byte is `tag` (so two ids never collide).
pub fn chunk_id(tag: char) -> ChunkId {
    ChunkId::parse(&tag.to_string().repeat(64)).unwrap()
}

fn checksum() -> Checksum {
    Checksum::parse("sha256:9f86d081").unwrap()
}

/// One `chunks` row: raw with `copies` (1 or 2) or EC 4+2 with copies = 1.
pub fn chunk(id: &ChunkId, size: u64, encoding: ChunkEncoding, copies: u8) -> ChunkRow {
    let block_size = 1_048_576_u32;
    let blocks = size.div_ceil(u64::from(block_size)) as usize;
    ChunkRow {
        id: id.clone(),
        size,
        checksum: checksum(),
        encoding,
        copies,
        block_size,
        block_digests: vec![0u8; blocks * 32],
        ready: true,
        created_at_ms: 1,
    }
}

/// A raw single chunk.
pub fn single(id: &ChunkId, size: u64) -> ChunkRow {
    chunk(id, size, ChunkEncoding::Raw, 1)
}

/// A raw mirror-2 chunk.
pub fn mirror(id: &ChunkId, size: u64) -> ChunkRow {
    chunk(id, size, ChunkEncoding::Raw, 2)
}

/// An ec-4-2 chunk.
pub fn ec(id: &ChunkId, size: u64) -> ChunkRow {
    chunk(id, size, ChunkEncoding::Ec42, 1)
}

/// One `chunk_pieces` row.
pub fn piece(
    chunk: &ChunkId,
    index: u8,
    role: PieceRole,
    member: &str,
    state: PieceState,
) -> PieceRow {
    PieceRow {
        chunk_id: chunk.clone(),
        piece_index: index,
        role,
        member_id: member.to_owned(),
        physical_key: format!("s3drive/chunks/x/{member}/{index}"),
        key_digest: format!("key-digest-{member}-{index}"),
        endpoint_fingerprint: format!("fingerprint-{member}"),
        checksum: checksum(),
        member_etag: Some(format!("etag-{member}")),
        member_size: None,
        state,
        verified_at_ms: None,
        written_at_ms: 10,
    }
}

/// The primary piece of a raw chunk on `member`.
pub fn primary(chunk: &ChunkId, member: &str, state: PieceState) -> PieceRow {
    piece(chunk, 0, PieceRole::Primary, member, state)
}

/// The replica piece of a raw chunk on `member`.
pub fn replica(chunk: &ChunkId, member: &str, state: PieceState) -> PieceRow {
    piece(chunk, 0, PieceRole::Replica, member, state)
}

/// Shard `index` (0..=5) of an EC chunk on `member`.
pub fn shard(chunk: &ChunkId, index: u8, member: &str, state: PieceState) -> PieceRow {
    piece(chunk, index, PieceRole::Shard, member, state)
}

/// Shards 0..=5 with the state chosen per index by `state_of`.
pub fn shards<F>(chunk: &ChunkId, state_of: F) -> Vec<PieceRow>
where
    F: Fn(u8) -> PieceState,
{
    (0..6)
        .map(|index| shard(chunk, index, member_name(index), state_of(index)))
        .collect()
}

/// The member that holds shard `index` in the default EC fixture: `d0`..`d5`.
pub fn member_name(index: u8) -> &'static str {
    ["d0", "d1", "d2", "d3", "d4", "d5"][usize::from(index)]
}

/// A health map over the members named in the slice.
pub fn health(entries: &[(&str, MemberHealth)]) -> MemberHealthMap {
    let mut map = MemberHealthMap::new();
    for &(member, state) in entries {
        map.set(&MemberId::new(member).unwrap(), state);
    }
    map
}

/// Every member `d0`..`d5` healthy, which is the default answer for a fixture
/// that does not care about health.
pub fn all_healthy() -> MemberHealthMap {
    health(&[
        ("d0", MemberHealth::Healthy),
        ("d1", MemberHealth::Healthy),
        ("d2", MemberHealth::Healthy),
        ("d3", MemberHealth::Healthy),
        ("d4", MemberHealth::Healthy),
        ("d5", MemberHealth::Healthy),
    ])
}

/// A candidate member in `domain` with `free` bytes of room.
pub fn candidate(member: &str, domain: &str, state: MemberHealth, free: u64) -> PieceCandidate {
    PieceCandidate {
        id: MemberId::new(member).unwrap(),
        health: state,
        lifecycle: MemberLifecycle::Attached,
        failure_domain: FailureDomain::parse(domain).unwrap(),
        free,
        total: Some(free),
        weight: 1,
        latency_ema_micros: None,
        cost_micros_per_gib_month: None,
        max_object_bytes: u64::MAX,
        multipart: true,
        conditional_writes: ConditionalWriteSupport::Confirmed,
    }
}

/// One healthy candidate per `(member, domain)` pair, each with `free` bytes.
pub fn candidates(pairs: &[(&str, &str)], free: u64) -> Vec<PieceCandidate> {
    pairs
        .iter()
        .map(|(member, domain)| candidate(member, domain, MemberHealth::Healthy, free))
        .collect()
}
