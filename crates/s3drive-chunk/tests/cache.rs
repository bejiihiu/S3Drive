//! Bounded, verified block cache: hit/miss, byte eviction, disable switch,
//! digest gate and key separation.

use std::sync::Arc;

use bytes::Bytes;
use s3drive_chunk::{BlockCache, ChunkError, ChunkId};
use sha2::{Digest as _, Sha256};

fn id(seed: u64) -> ChunkId {
    let text = format!("{seed:064x}");
    match ChunkId::parse(&text) {
        Ok(id) => id,
        Err(error) => panic!("test chunk id {seed} is invalid: {error}"),
    }
}

fn digest(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn block(seed: u8, len: usize) -> Bytes {
    Bytes::from(vec![seed; len])
}

const KIB: usize = 1024;
const MIB: usize = 1 << 20;

#[test]
fn a_stored_block_is_served_as_a_hit_and_counts() {
    let cache = BlockCache::new(4 * MIB);
    let chunk = id(1);
    let data = block(0xaa, MIB);
    let stored = cache.insert_verified(&chunk, 0, data.clone(), &digest(&data));
    assert!(matches!(stored, Ok(true)));

    let stats = cache.stats();
    assert_eq!(stats.hits, 0);
    assert_eq!(stats.misses, 0);
    assert_eq!(stats.entries, 1);
    assert_eq!(stats.bytes, MIB);
    assert_eq!(stats.capacity_bytes, 4 * MIB);

    let got = cache.get(&chunk, 0);
    assert_eq!(got, Some(data));
    let stats = cache.stats();
    assert_eq!(stats.hits, 1);
    assert_eq!(stats.misses, 0);

    assert_eq!(cache.get(&chunk, 1), None);
    let stats = cache.stats();
    assert_eq!(stats.hits, 1);
    assert_eq!(stats.misses, 1);
}

#[test]
fn eviction_follows_the_byte_budget_and_recency() {
    let cache = BlockCache::new(2 * MIB);
    let chunk = id(2);
    let a = block(1, MIB);
    let b = block(2, MIB);
    let c = block(3, MIB);
    assert!(matches!(
        cache.insert_verified(&chunk, 0, a.clone(), &digest(&a)),
        Ok(true)
    ));
    assert!(matches!(
        cache.insert_verified(&chunk, 1, b.clone(), &digest(&b)),
        Ok(true)
    ));

    // Touch a: b is now the least recently used of the two.
    assert_eq!(cache.get(&chunk, 0), Some(a.clone()));
    assert!(matches!(
        cache.insert_verified(&chunk, 2, c.clone(), &digest(&c)),
        Ok(true)
    ));

    assert_eq!(cache.get(&chunk, 0), Some(a));
    assert_eq!(cache.get(&chunk, 1), None);
    assert_eq!(cache.get(&chunk, 2), Some(c));
    let stats = cache.stats();
    assert_eq!(stats.evictions, 1);
    assert_eq!(stats.bytes, 2 * MIB);
    assert_eq!(stats.entries, 2);
}

#[test]
fn zero_capacity_disables_everything() {
    let cache = BlockCache::new(0);
    assert!(!cache.enabled());
    let chunk = id(3);
    let data = block(4, 16);
    assert_eq!(cache.get(&chunk, 0), None);
    assert!(matches!(
        cache.insert_verified(&chunk, 0, data.clone(), &digest(&data)),
        Ok(false)
    ));
    assert_eq!(cache.get(&chunk, 0), None);
    let stats = cache.stats();
    assert_eq!(stats.hits, 0);
    assert_eq!(stats.misses, 0);
    assert_eq!(stats.evictions, 0);
    assert_eq!(stats.bytes, 0);
    assert_eq!(stats.entries, 0);
    assert!(cache.is_empty());
}

#[test]
fn a_block_bigger_than_the_budget_is_not_stored() {
    let cache = BlockCache::new(MIB - 1);
    let chunk = id(4);
    let data = block(5, MIB);
    assert!(matches!(
        cache.insert_verified(&chunk, 0, data.clone(), &digest(&data)),
        Ok(false)
    ));
    assert_eq!(cache.get(&chunk, 0), None);
    assert_eq!(cache.len(), 0);
    assert_eq!(cache.bytes(), 0);
}

#[test]
fn a_digest_mismatch_is_refused_and_leaves_the_cache_alone() {
    let cache = BlockCache::new(4 * MIB);
    let chunk = id(5);
    let good = block(6, 1024);
    assert!(matches!(
        cache.insert_verified(&chunk, 0, good.clone(), &digest(&good)),
        Ok(true)
    ));

    let bad = block(7, 1024);
    let wrong = digest(&good);
    let result = cache.insert_verified(&chunk, 0, bad.clone(), &wrong);
    assert!(matches!(result, Err(ChunkError::Integrity { .. })));
    assert_eq!(cache.get(&chunk, 0), Some(good));
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.bytes(), 1024);

    let miss = cache.insert_verified(&chunk, 1, bad.clone(), &wrong);
    assert!(matches!(miss, Err(ChunkError::Integrity { .. })));
    assert_eq!(cache.get(&chunk, 1), None);
    assert_eq!(cache.len(), 1);
}

#[test]
fn the_key_is_chunk_id_plus_block_index() {
    let cache = BlockCache::new(4 * MIB);
    let one = id(10);
    let two = id(11);
    let left = block(1, KIB);
    let right = block(2, KIB);
    assert!(matches!(
        cache.insert_verified(&one, 0, left.clone(), &digest(&left)),
        Ok(true)
    ));
    assert!(matches!(
        cache.insert_verified(&one, 1, right.clone(), &digest(&right)),
        Ok(true)
    ));
    assert!(matches!(
        cache.insert_verified(&two, 0, right.clone(), &digest(&right)),
        Ok(true)
    ));

    assert_eq!(cache.get(&one, 0), Some(left));
    assert_eq!(cache.get(&one, 1), Some(right.clone()));
    assert_eq!(cache.get(&two, 0), Some(right));
    assert_eq!(cache.get(&two, 1), None);
    assert_eq!(cache.len(), 3);
    assert_eq!(cache.bytes(), 3 * KIB);
}

#[test]
fn replacing_a_key_does_not_double_count_its_bytes() {
    let cache = BlockCache::new(4 * MIB);
    let chunk = id(12);
    let first = block(1, 2 * KIB);
    let second = block(2, 3 * KIB);
    assert!(matches!(
        cache.insert_verified(&chunk, 0, first.clone(), &digest(&first)),
        Ok(true)
    ));
    assert!(matches!(
        cache.insert_verified(&chunk, 0, second.clone(), &digest(&second)),
        Ok(true)
    ));
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.bytes(), 3 * KIB);
    assert_eq!(cache.get(&chunk, 0), Some(second));
    assert_eq!(cache.stats().evictions, 0);
}

#[test]
fn a_short_tail_block_competes_for_the_same_byte_budget() {
    let cache = BlockCache::new(MIB + 64);
    let chunk = id(13);
    let full = block(1, MIB);
    let tail = block(2, 64);
    let another = block(3, 64);
    assert!(matches!(
        cache.insert_verified(&chunk, 0, full.clone(), &digest(&full)),
        Ok(true)
    ));
    assert!(matches!(
        cache.insert_verified(&chunk, 1, tail.clone(), &digest(&tail)),
        Ok(true)
    ));
    assert_eq!(cache.bytes(), MIB + 64);
    assert!(matches!(
        cache.insert_verified(&chunk, 2, another.clone(), &digest(&another)),
        Ok(true)
    ));
    // the full block was the oldest and is evicted; the two small ones fit
    assert_eq!(cache.get(&chunk, 0), None);
    assert_eq!(cache.get(&chunk, 1), Some(tail));
    assert_eq!(cache.get(&chunk, 2), Some(another));
    assert_eq!(cache.stats().evictions, 1);
}

#[test]
fn concurrent_inserts_and_lookups_stay_within_the_budget() {
    let cache = Arc::new(BlockCache::new(4 * KIB));
    let chunk = id(14);
    let mut handles = Vec::new();
    for thread in 0_u8..4 {
        let cache = Arc::clone(&cache);
        let chunk = chunk.clone();
        handles.push(std::thread::spawn(move || {
            for slot in 0..16_usize {
                let data = block(thread.wrapping_add(slot as u8), 256);
                let stored = cache.insert_verified(&chunk, slot, data.clone(), &digest(&data));
                assert!(matches!(stored, Ok(true) | Ok(false)));
                let _ = cache.get(&chunk, slot);
            }
        }));
    }
    for handle in handles {
        assert!(handle.join().is_ok());
    }
    let stats = cache.stats();
    assert!(stats.bytes <= 4 * KIB, "bytes {} over budget", stats.bytes);
    assert_eq!(stats.bytes, cache.bytes());
    assert_eq!(stats.entries, cache.len());
    assert!(stats.hits + stats.misses > 0);
}
