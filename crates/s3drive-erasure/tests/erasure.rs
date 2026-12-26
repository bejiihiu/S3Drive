//! Behaviour tests for the systematic 4+2 erasure codec, through the public API only.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use proptest::prelude::*;
use s3drive_erasure::{
    ErasureError, K, M, MAX_CONTENT_BYTES, SHARDS, ShardSet, encode, reconstruct, shard_size_for,
};
use sha2::Digest as _;

const MIB: u64 = 1024 * 1024;

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn sample(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(37).wrapping_add(11))
        .collect()
}

fn present<'a>(set: &'a ShardSet, indexes: &[u8]) -> Vec<(u8, &'a [u8])> {
    indexes
        .iter()
        .map(|&i| (i, set.shards[usize::from(i)].as_slice()))
        .collect()
}

fn combinations_of_four() -> Vec<[u8; 4]> {
    let mut out = Vec::new();
    for a in 0..SHARDS {
        for b in (a + 1)..SHARDS {
            for c in (b + 1)..SHARDS {
                for d in (c + 1)..SHARDS {
                    out.push([a, b, c, d]);
                }
            }
        }
    }
    out
}

#[test]
fn constants_are_the_4_plus_2_scheme() {
    assert_eq!((K, M, SHARDS), (4, 2, 6));
    assert_eq!(K + M, SHARDS);
    assert_eq!(MAX_CONTENT_BYTES, 64 * MIB);
}

#[test]
fn shard_size_is_ceil_div_k_rounded_up_to_even() {
    let cases: [(u64, u32); 20] = [
        (0, 2),
        (1, 2),
        (3, 2),
        (4, 2),
        (7, 2),
        (8, 2),
        (9, 4),
        (12, 4),
        (15, 4),
        (16, 4),
        (17, 6),
        (21, 6),
        (24, 6),
        (25, 8),
        (100, 26),
        (1000, 250),
        (1001, 252),
        (4 * MIB, MIB as u32),
        (16 * MIB, (4 * MIB) as u32),
        (MAX_CONTENT_BYTES, (16 * MIB) as u32),
    ];
    for (len, expected) in cases {
        let size = shard_size_for(len).unwrap();
        assert_eq!(size, expected, "len {len}");
        assert_eq!(size % 2, 0, "len {len}: shard size must be even");
        assert!(size >= 2, "len {len}: the codec refuses zero-sized shards");
        assert!(
            u64::from(size) * 4 >= len,
            "len {len}: padding covers content"
        );
    }
}

#[test]
fn shard_size_refuses_content_above_the_chunk_ceiling() {
    for len in [MAX_CONTENT_BYTES + 1, 1 << 34, u64::MAX] {
        let err = shard_size_for(len).unwrap_err();
        assert_eq!(
            err,
            ErasureError::TooLarge {
                content_len: len,
                limit: MAX_CONTENT_BYTES
            }
        );
    }
}

#[test]
fn encode_refuses_content_above_the_chunk_ceiling() {
    let big = vec![0u8; MAX_CONTENT_BYTES as usize + 1];
    let err = encode(&big).unwrap_err();
    assert_eq!(
        err,
        ErasureError::TooLarge {
            content_len: MAX_CONTENT_BYTES + 1,
            limit: MAX_CONTENT_BYTES
        }
    );
}

#[test]
fn encode_slices_content_into_data_shards_and_zero_pads_the_last() {
    // 37 bytes -> shard size 10, padded to 40.
    let content = sample(37);
    let set = encode(&content).unwrap();
    let shard_size = shard_size_for(content.len() as u64).unwrap() as usize;
    assert_eq!(shard_size, 10);
    for shard in &set.shards {
        assert_eq!(shard.len(), shard_size);
    }
    assert_eq!(&set.shards[0][..], &content[0..10]);
    assert_eq!(&set.shards[1][..], &content[10..20]);
    assert_eq!(&set.shards[2][..], &content[20..30]);
    assert_eq!(&set.shards[3][..7], &content[30..37]);
    assert_eq!(&set.shards[3][7..], &[0u8; 3]);
}

#[test]
fn empty_content_uses_the_minimum_even_shard_and_roundtrips() {
    let set = encode(&[]).unwrap();
    for shard in &set.shards {
        assert_eq!(shard.len(), 2);
        assert_eq!(shard.as_slice(), &[0u8, 0]);
    }
    assert_eq!(
        reconstruct(&present(&set, &[0, 1, 2, 3]), 0).unwrap(),
        Vec::<u8>::new()
    );
    assert_eq!(
        reconstruct(&present(&set, &[0, 1, 4, 5]), 0).unwrap(),
        Vec::<u8>::new()
    );
}

#[test]
fn tiny_content_shorter_than_one_shard_zero_pads_every_later_shard() {
    let content = vec![0xab];
    let set = encode(&content).unwrap();
    assert!(!set.shards[0].is_empty());
    assert_eq!(set.shards[0][0], 0xab);
    assert!(set.shards[0][1..].iter().all(|&b| b == 0));
    for shard in &set.shards[1..K as usize] {
        assert!(shard.iter().all(|&b| b == 0));
    }
    assert_eq!(
        reconstruct(&present(&set, &[1, 2, 4, 5]), content.len() as u32).unwrap(),
        content
    );
}

#[test]
fn golden_shard_bytes_for_a_fixed_input() {
    // 21 bytes -> shard size 6, padded to 24; the last data shard ends in three zeros.
    let content = sample(21);
    let set = encode(&content).unwrap();
    // Captured from reed-solomon-simd 3.1.0. If a codec bump changes these bytes,
    // every EC chunk ever written becomes unreadable - treat it as a format change.
    let got: Vec<String> = set.shards.iter().map(|s| hex(s)).collect();
    assert_eq!(
        got,
        [
            "0b30557a9fc4", // data 0
            "e90e33587da2", // data 1
            "c7ec11365b80", // data 2
            "a5caef000000", // data 3: 3 content bytes + 3 zero pad
            "87dc7e8e82bb", // parity 4
            "07c4e69a3b5d", // parity 5
        ]
    );
}

fn assert_roundtrips_from_any_four(len: usize) {
    let content = sample(len);
    let set = encode(&content).unwrap();
    let content_len = u32::try_from(len).unwrap();
    for subset in combinations_of_four() {
        let rebuilt = reconstruct(&present(&set, &subset), content_len).unwrap();
        assert_eq!(rebuilt, content, "len {len}, shards {subset:?}");
    }
    let all_reversed: Vec<u8> = (0..SHARDS).rev().collect();
    assert_eq!(
        reconstruct(&present(&set, &all_reversed), content_len).unwrap(),
        content,
        "len {len}, all six shards reversed"
    );
}

#[test]
fn boundary_lengths_roundtrip_from_any_four_shards() {
    let lengths = [
        0usize, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 21, 24, 25, 31, 32, 33, 100, 101, 1000, 1001,
    ];
    for len in lengths {
        assert_roundtrips_from_any_four(len);
    }
}

#[test]
fn max_content_roundtrips_from_parity_and_two_data_shards() {
    let len = MAX_CONTENT_BYTES as usize;
    let mut content = vec![0u8; len];
    content[0] = 0x11;
    content[len / 2] = 0x22;
    content[len - 1] = 0x33;
    let set = encode(&content).unwrap();
    for shard in &set.shards {
        assert_eq!(shard.len(), (16 * MIB) as usize);
    }
    // drop data shards 0 and 1: the codec has to rebuild them from 2 + 3 + both parities
    let rebuilt = reconstruct(&present(&set, &[2, 3, 4, 5]), MAX_CONTENT_BYTES as u32).unwrap();
    assert_eq!(rebuilt, content);
}

#[test]
fn reconstruct_refuses_too_few_shards() {
    let content = sample(33);
    let set = encode(&content).unwrap();
    let len = content.len() as u32;
    for count in 0..K as usize {
        let subset: Vec<u8> = (0..u8::try_from(count).unwrap()).collect();
        let err = reconstruct(&present(&set, &subset), len).unwrap_err();
        assert_eq!(
            err,
            ErasureError::TooFewShards {
                required: 4,
                got: count
            },
            "count {count}"
        );
    }
}

#[test]
fn reconstruct_refuses_out_of_range_shard_indexes() {
    let content = sample(33);
    let set = encode(&content).unwrap();
    let len = content.len() as u32;
    for bad in [SHARDS, SHARDS + 1, 200, 255] {
        let mut shards = present(&set, &[0, 1, 2]);
        shards.push((bad, set.shards[3].as_slice()));
        let err = reconstruct(&shards, len).unwrap_err();
        assert_eq!(err, ErasureError::BadShardIndex { index: bad });
    }
}

#[test]
fn reconstruct_refuses_duplicate_shard_indexes() {
    let content = sample(33);
    let set = encode(&content).unwrap();
    let len = content.len() as u32;
    let mut shards = present(&set, &[0, 1, 2]);
    shards.push((1, set.shards[1].as_slice()));
    assert_eq!(
        reconstruct(&shards, len).unwrap_err(),
        ErasureError::DuplicateShard { index: 1 }
    );
}

#[test]
fn reconstruct_refuses_truncated_oversized_and_empty_shards() {
    // 33 bytes -> shard size 10.
    let content = sample(33);
    let set = encode(&content).unwrap();
    let len = content.len() as u32;
    let size = shard_size_for(u64::from(len)).unwrap() as usize;
    assert_eq!(size, 10);
    let good = &set.shards[0];
    let mut oversized = good.to_vec();
    oversized.push(0);
    let bad_shards: [&[u8]; 4] = [&good[..size - 1], &oversized, &good[..size - 3], &[]];
    for bad in bad_shards {
        let shards: Vec<(u8, &[u8])> = vec![
            (0, bad),
            (1, set.shards[1].as_slice()),
            (2, set.shards[2].as_slice()),
            (3, set.shards[3].as_slice()),
        ];
        let err = reconstruct(&shards, len).unwrap_err();
        assert_eq!(
            err,
            ErasureError::BadShardSize {
                expected: size,
                got: bad.len()
            }
        );
    }
}

#[test]
fn reconstruct_refuses_content_len_above_the_chunk_ceiling() {
    let bytes = [0u8; 2];
    let above = u32::try_from(MAX_CONTENT_BYTES).unwrap() + 1;
    for len in [above, u32::MAX] {
        let err = reconstruct(&[(0, &bytes[..])], len).unwrap_err();
        assert_eq!(
            err,
            ErasureError::TooLarge {
                content_len: u64::from(len),
                limit: MAX_CONTENT_BYTES
            }
        );
    }
}

#[test]
fn corruption_inside_a_shard_is_not_detected_by_encode_or_reconstruct() {
    let content = sample(21);
    let set = encode(&content).unwrap();
    let len = content.len() as u32;
    let mut corrupt = set.shards[0].clone();
    corrupt[0] ^= 0xff;

    // decoder path: 3 data shards + both parities, one of the data shards corrupted
    let shards: Vec<(u8, &[u8])> = vec![
        (0, &corrupt),
        (1, &set.shards[1]),
        (2, &set.shards[2]),
        (4, &set.shards[4]),
        (5, &set.shards[5]),
    ];
    let rebuilt =
        reconstruct(&shards, len).expect("the codec cannot see corruption inside a shard");
    assert_eq!(rebuilt.len(), content.len());
    assert_ne!(rebuilt, content);

    // direct path: all four data shards present, one corrupted
    let shards: Vec<(u8, &[u8])> = vec![
        (0, &corrupt),
        (1, &set.shards[1]),
        (2, &set.shards[2]),
        (3, &set.shards[3]),
    ];
    let rebuilt = reconstruct(&shards, len).expect("reconstruct does not hash shards");
    assert_ne!(rebuilt, content);
}

#[test]
fn caller_can_gate_shards_with_a_digest_before_reconstructing() {
    let content = sample(21);
    let set = encode(&content).unwrap();
    let len = content.len() as u32;
    let digests: Vec<Vec<u8>> = set
        .shards
        .iter()
        .map(|shard| sha2::Sha256::digest(shard)[..].to_vec())
        .collect();

    let mut corrupt = set.shards[0].clone();
    corrupt[0] ^= 0xff;
    let fetched: Vec<(u8, &[u8])> = vec![
        (0, &corrupt),
        (1, &set.shards[1]),
        (2, &set.shards[2]),
        (4, &set.shards[4]),
        (5, &set.shards[5]),
    ];
    let verified: Vec<(u8, &[u8])> = fetched
        .into_iter()
        .filter(|(index, bytes)| {
            sha2::Sha256::digest(bytes)[..] == digests[usize::from(*index)][..]
        })
        .collect();
    assert_eq!(
        verified.len(),
        4,
        "the corrupt shard is dropped and four verified survivors remain"
    );
    assert!(verified.iter().all(|(index, _)| *index != 0));
    let rebuilt = reconstruct(&verified, len).unwrap();
    assert_eq!(rebuilt, content);
}

proptest! {
    #[test]
    fn any_subset_of_four_or_more_shards_rebuilds_the_content(
        content in prop::collection::vec(any::<u8>(), 0..=600),
        mask in 1u8..=0b0011_1111u8,
    ) {
        prop_assume!(mask.count_ones() >= u32::from(K));
        let set = encode(&content).unwrap();
        let mut indexes: Vec<u8> = (0..SHARDS).filter(|i| mask & (1 << i) != 0).collect();
        indexes.reverse();
        let rebuilt = reconstruct(&present(&set, &indexes), content.len() as u32).unwrap();
        prop_assert_eq!(rebuilt, content);
    }

    #[test]
    fn shard_size_is_the_smallest_even_covering_shard(len in 0u64..=MAX_CONTENT_BYTES) {
        let size = u64::from(shard_size_for(len).unwrap());
        let ceil = len.div_ceil(u64::from(K));
        prop_assert_eq!(size % 2, 0);
        prop_assert!(size >= 2);
        prop_assert!(size >= ceil);
        prop_assert!(size * u64::from(K) >= len);
        if len > 0 {
            prop_assert!(size - 2 < ceil);
        }
    }
}
