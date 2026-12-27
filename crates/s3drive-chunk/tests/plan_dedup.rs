//! Generation planning with pool-scoped dedup: keyed ids, the catalog probe
//! and repeated content.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{CHUNK, as_new, content, manifest_of, policy};
use s3drive_chunk::{
    ChunkDisposition, ChunkError, ChunkId, ChunkPolicy, DedupProbe, ExistingChunk, Protection,
    compute_chunk_digests, plan_generation,
};

#[test]
fn dedup_off_gives_random_ids_and_pool_dedup_gives_keyed_ids() {
    let a = content(0x51, CHUNK as usize);
    let key = [0x9au8; 32];
    let chunks = as_new(&[&a]);

    // dedup off: random ids, even if a key is handed over
    let off_policy = policy(CHUNK);
    let first = plan_generation(
        None,
        &chunks,
        &off_policy,
        Protection::Single,
        Some(&key),
        None,
    )
    .unwrap();
    let second = plan_generation(
        None,
        &chunks,
        &off_policy,
        Protection::Single,
        Some(&key),
        None,
    )
    .unwrap();
    assert_eq!(first.chunks[0].disposition, ChunkDisposition::New);
    assert_ne!(first.chunks[0].id, second.chunks[0].id);
    assert_ne!(first.chunks[0].id, ChunkId::content_keyed(&key, &a));

    // dedup pool: deterministic keyed content id
    let pool_policy = ChunkPolicy {
        dedup: true,
        ..policy(CHUNK)
    };
    let expected = ChunkId::content_keyed(&key, &a);
    let first = plan_generation(
        None,
        &chunks,
        &pool_policy,
        Protection::Single,
        Some(&key),
        None,
    )
    .unwrap();
    let second = plan_generation(
        None,
        &chunks,
        &pool_policy,
        Protection::Single,
        Some(&key),
        None,
    )
    .unwrap();
    assert_eq!(first.chunks[0].id, expected);
    assert_eq!(first.chunks[0].id, second.chunks[0].id);
    assert_eq!(first.chunks[0].disposition, ChunkDisposition::New);
    assert_eq!(first.new_chunks, 1);
    assert_eq!(first.reused, 0);

    // another pool key gives another id for the same bytes
    let other_key = [0x9bu8; 32];
    let other = plan_generation(
        None,
        &chunks,
        &pool_policy,
        Protection::Single,
        Some(&other_key),
        None,
    )
    .unwrap();
    assert_ne!(other.chunks[0].id, expected);
    assert_eq!(other.chunks[0].id, ChunkId::content_keyed(&other_key, &a));

    // dedup on without a key is a policy refusal, not a silent random id
    let error =
        plan_generation(None, &chunks, &pool_policy, Protection::Single, None, None).unwrap_err();
    assert!(matches!(error, ChunkError::InvalidPolicy(_)), "{error:?}");
    assert!(error.to_string().contains("dedup"), "{error}");
}

#[test]
fn dedup_probe_decides_reuse_collision_or_pending_miss() {
    let a = content(0x61, CHUNK as usize);
    let key = [0x42u8; 32];
    let pool_policy = ChunkPolicy {
        dedup: true,
        ..policy(CHUNK)
    };
    let chunks = as_new(&[&a]);
    let candidate = ChunkId::content_keyed(&key, &a);
    let digests = compute_chunk_digests(&a).unwrap();
    let size = digests.size;
    let checksum = digests.checksum;

    // ready with the same size and checksum -> reuse the existing chunk
    let probe = move |_: &ChunkId| ExistingChunk::Ready { size, checksum };
    let plan = plan_generation(
        None,
        &chunks,
        &pool_policy,
        Protection::Single,
        Some(&key),
        Some(&probe as &dyn DedupProbe),
    )
    .unwrap();
    assert_eq!(plan.chunks[0].id, candidate);
    assert_eq!(plan.chunks[0].disposition, ChunkDisposition::ReusedExisting);
    assert_eq!(plan.reused, 1);
    assert_eq!(plan.new_chunks, 0);
    manifest_of(&plan).validate().unwrap();

    // ready with different bytes -> collision; Different likewise
    let wrong_checksum = {
        let mut digest = checksum;
        digest.bytes[0] ^= 0x01;
        digest
    };
    let colliding = move |_: &ChunkId| ExistingChunk::Ready {
        size,
        checksum: wrong_checksum,
    };
    let error = plan_generation(
        None,
        &chunks,
        &pool_policy,
        Protection::Single,
        Some(&key),
        Some(&colliding as &dyn DedupProbe),
    )
    .unwrap_err();
    assert!(
        matches!(&error, ChunkError::DedupCollision(id) if id == &candidate),
        "{error:?}"
    );

    let different = move |_: &ChunkId| ExistingChunk::Different { size: 1, checksum };
    let error = plan_generation(
        None,
        &chunks,
        &pool_policy,
        Protection::Single,
        Some(&key),
        Some(&different as &dyn DedupProbe),
    )
    .unwrap_err();
    assert!(
        matches!(&error, ChunkError::DedupCollision(id) if id == &candidate),
        "{error:?}"
    );

    // pending row -> dedup miss, random id, new chunk
    let pending = |_: &ChunkId| ExistingChunk::Pending;
    let plan = plan_generation(
        None,
        &chunks,
        &pool_policy,
        Protection::Single,
        Some(&key),
        Some(&pending as &dyn DedupProbe),
    )
    .unwrap();
    assert_eq!(plan.chunks[0].disposition, ChunkDisposition::New);
    assert_ne!(plan.chunks[0].id, candidate);
    assert_eq!(plan.new_chunks, 1);

    // absent -> keyed id, new chunk
    let absent = |_: &ChunkId| ExistingChunk::Absent;
    let plan = plan_generation(
        None,
        &chunks,
        &pool_policy,
        Protection::Single,
        Some(&key),
        Some(&absent as &dyn DedupProbe),
    )
    .unwrap();
    assert_eq!(plan.chunks[0].id, candidate);
    assert_eq!(plan.chunks[0].disposition, ChunkDisposition::New);
}

#[test]
fn repeated_content_is_refused_when_dedup_would_repeat_the_id() {
    let a = content(0x71, CHUNK as usize);
    let key = [0x11u8; 32];
    let chunks = as_new(&[&a, &a]);

    // dedup off: two independent random ids, both new
    let plan = plan_generation(
        None,
        &chunks,
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap();
    assert_eq!(plan.chunk_count(), 2);
    assert_ne!(plan.chunks[0].id, plan.chunks[1].id);
    manifest_of(&plan).validate().unwrap();

    // dedup pool: both chunks derive the same id -> a manifest cannot name it twice
    let pool_policy = ChunkPolicy {
        dedup: true,
        ..policy(CHUNK)
    };
    let error = plan_generation(
        None,
        &chunks,
        &pool_policy,
        Protection::Single,
        Some(&key),
        None,
    )
    .unwrap_err();
    let expected = ChunkId::content_keyed(&key, &a);
    assert!(
        matches!(&error, ChunkError::DuplicateChunk(id) if id == &expected),
        "{error:?}"
    );
}
