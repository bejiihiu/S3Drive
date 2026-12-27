//! Limits, hostile encodings and fuzzing for the manifest wire format:
//! every cap must fire before parsing/allocation, every malformed shape must
//! be a typed refusal, and a hostile byte string must never panic or wedge the
//! decoder.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::time::{Duration, Instant};

use ciborium::Value;
use common::{
    MIB, chunk, decode_change, decode_spliced, digest, empty_manifest, encode_value, field_mut,
    first_chunk_mut, manifest_value, sample_manifest, single_short_manifest, to_hex,
};
use proptest::prelude::*;
use s3drive_manifest::{
    ALLOWED_CHUNK_SIZES, BLOCK_SIZE, ChunkId, DIGEST_ALG_SHA256, Digest32, FileRef,
    HEAD_FORMAT_VERSION, HeadRecord, MANIFEST_FORMAT_VERSION, MAX_CHUNK_SIZE, MAX_CHUNKS_PER_FILE,
    Manifest, ManifestError, blocks_digest_anchor,
};
use sha2::{Digest as _, Sha256};

const GOLDEN_SAMPLE: &str = include_str!("golden_sample.hex");
const GOLDEN_EMPTY: &str = include_str!("golden_empty.hex");

fn from_hex(text: &str) -> Vec<u8> {
    let text: String = text.chars().filter(|ch| !ch.is_whitespace()).collect();
    assert!(text.len().is_multiple_of(2), "golden hex has an odd length");
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = hex_nibble(pair[0]);
        let lo = hex_nibble(pair[1]);
        out.push((hi << 4) | lo);
    }
    out
}

fn hex_nibble(byte: u8) -> u8 {
    match byte {
        b'0'..=b'9' => byte - b'0',
        b'a'..=b'f' => byte - b'a' + 10,
        other => panic!("not lowercase hex: {other}"),
    }
}

fn decode_within(
    bytes: &[u8],
    max_bytes: usize,
    budget: Duration,
) -> Result<Manifest, ManifestError> {
    let (sender, receiver) = std::sync::mpsc::channel();
    let input = bytes.to_vec();
    std::thread::spawn(move || {
        let _ = sender.send(Manifest::decode(&input, max_bytes));
    });
    match receiver.recv_timeout(budget) {
        Ok(result) => result,
        Err(_) => panic!("decode did not return within {budget:?}"),
    }
}

fn sample_head() -> HeadRecord {
    HeadRecord {
        format: HEAD_FORMAT_VERSION,
        epoch: "0194f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5b".to_owned(),
        file_ref: FileRef::of_key("s3drive/data/hello.bin"),
        generation: 3,
        manifest_key: ".s3drive/chunks/manifests/abcdef/00000000000000000003.cbor".to_owned(),
        manifest_sha256: "a".repeat(64),
        size: 4 * MIB + 1234,
        chunk_size: 4 * MIB,
        deleted: false,
        committed_at_ms: 1_765_000_000_000,
    }
}

// --- constant ceilings and boundaries -------------------------------------

#[test]
fn constants_pin_the_contract_ceilings() {
    assert_eq!(MANIFEST_FORMAT_VERSION, 1);
    assert_eq!(HEAD_FORMAT_VERSION, 1);
    assert_eq!(BLOCK_SIZE, 1 << 20);
    assert_eq!(MAX_CHUNKS_PER_FILE, 1_048_576);
    assert_eq!(MAX_CHUNK_SIZE, 64 << 20);
    assert_eq!(
        ALLOWED_CHUNK_SIZES,
        [4 << 20, 8 << 20, 16 << 20, 32 << 20, 64 << 20]
    );
    assert_eq!(DIGEST_ALG_SHA256, 1);
}

#[test]
fn chunk_over_the_absolute_ceiling_and_bad_profiles_are_limits() {
    let mut manifest = single_short_manifest();
    manifest.chunks[0].size = u32::try_from(MAX_CHUNK_SIZE + 1).unwrap();
    manifest.size = MAX_CHUNK_SIZE + 1;
    let error = manifest.validate().unwrap_err();
    assert!(
        matches!(
            error,
            ManifestError::Limit {
                what: "chunk size",
                limit,
                found
            } if limit == MAX_CHUNK_SIZE && found == MAX_CHUNK_SIZE + 1
        ),
        "{error:?}"
    );
    assert!(matches!(
        manifest.encode(1 << 30).unwrap_err(),
        ManifestError::Limit { .. }
    ));

    for profile in ALLOWED_CHUNK_SIZES {
        let mut valid = single_short_manifest();
        valid.chunk_size = profile;
        valid.validate().unwrap();
    }
    for bad in [0_u64, 1, 3 * MIB, 5 * MIB, 64 * MIB + 1, u64::MAX] {
        let mut manifest = single_short_manifest();
        manifest.chunk_size = bad;
        assert!(
            matches!(
                manifest.validate().unwrap_err(),
                ManifestError::Malformed(_)
            ),
            "chunk_size {bad} was accepted"
        );
    }
}

#[test]
fn more_chunks_than_the_ceiling_is_refused() {
    let sample = chunk(0, 1234);
    let mut chunks = Vec::with_capacity(MAX_CHUNKS_PER_FILE as usize + 1);
    for index in 0..=u64::from(MAX_CHUNKS_PER_FILE) {
        let mut item = sample.clone();
        item.index = index;
        chunks.push(item);
    }
    let manifest = Manifest {
        format: 1,
        file_ref: FileRef::of_key("k"),
        generation: 1,
        parent_generation: None,
        size: 1234,
        chunk_size: 4 * MIB,
        block_size: BLOCK_SIZE,
        chunks,
        created_at_ms: 0,
        enc: None,
    };
    let error = manifest.validate().unwrap_err();
    assert!(
        matches!(
            error,
            ManifestError::Limit {
                what: "chunks per file",
                limit,
                found
            } if limit == u64::from(MAX_CHUNKS_PER_FILE)
                && found == u64::from(MAX_CHUNKS_PER_FILE) + 1
        ),
        "{error:?}"
    );
}

// --- caps fire before parsing ---------------------------------------------

#[test]
fn byte_cap_is_checked_before_any_parser_runs_and_within_a_deadline() {
    let bytes = sample_manifest().encode(1 << 20).unwrap();
    let err = decode_within(&bytes, bytes.len() - 1, Duration::from_secs(2)).unwrap_err();
    assert!(
        matches!(err, ManifestError::TooLarge { bytes: actual, limit } if actual == bytes.len() && limit == bytes.len() - 1),
        "{err:?}"
    );
    assert_eq!(
        Manifest::decode(&bytes, bytes.len()).unwrap(),
        sample_manifest()
    );

    // a huge garbage buffer must be refused by the length check alone
    let garbage = vec![0xff_u8; 8 * 1024 * 1024];
    let started = Instant::now();
    let err = Manifest::decode(&garbage, 4096).unwrap_err();
    assert!(
        matches!(err, ManifestError::TooLarge { bytes, limit } if bytes == garbage.len() && limit == 4096),
        "{err:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "oversized garbage took {:?}",
        started.elapsed()
    );

    assert!(matches!(
        Manifest::decode(&bytes, 0).unwrap_err(),
        ManifestError::TooLarge { limit: 0, .. }
    ));
}

#[test]
fn huge_claimed_lengths_inside_fields_are_refused_fast_and_without_reserving() {
    // claimed array length 2^40 inside chunks
    let single = single_short_manifest().encode(1 << 20).unwrap();
    let chunks_header = [0x66, b'c', b'h', b'u', b'n', b'k', b's', 0x81];
    let huge_array = [
        0x66, b'c', b'h', b'u', b'n', b'k', b's', 0x9b, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00,
    ];
    let hostile = decode_spliced(&single, &chunks_header, &huge_array);
    let err = decode_within(&hostile, 1 << 20, Duration::from_secs(2)).unwrap_err();
    assert!(matches!(err, ManifestError::Malformed(_)), "{err:?}");

    // claimed byte-string length u64::MAX inside the chunk id
    let id_field = [0x62, b'i', b'd', 0x58, 0x20];
    let huge_bytes = [
        0x62, b'i', b'd', 0x5b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    ];
    let hostile = decode_spliced(&single, &id_field, &huge_bytes);
    let err = decode_within(&hostile, 1 << 20, Duration::from_secs(2)).unwrap_err();
    assert!(matches!(err, ManifestError::Malformed(_)), "{err:?}");

    // claimed map length bomb before the version probe can even finish
    let bomb = [0xbb, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff];
    let err = decode_within(&bomb, 1 << 20, Duration::from_secs(2)).unwrap_err();
    assert!(matches!(err, ManifestError::Malformed(_)), "{err:?}");
}

#[test]
fn deeply_nested_cbor_inside_an_unknown_field_is_refused_without_stack_overflow() {
    let bytes = sample_manifest().encode(1 << 20).unwrap();
    assert_eq!(bytes[0], 0xaa);
    let mut with_extra = bytes.clone();
    with_extra[0] = 0xab;
    let format_entry = [0x66, b'f', b'o', b'r', b'm', b'a', b't', 0x01];
    let mut replacement = format_entry.to_vec();
    replacement.extend_from_slice(&[0x66, b'f', b'u', b't', b'u', b'r', b'e']);
    // a raw nested CBOR value: 1000 nested one-element arrays around 0
    replacement.extend(std::iter::repeat_n(0x81_u8, 1_000));
    replacement.push(0x00);
    let hostile = decode_spliced(&with_extra, &format_entry, &replacement);
    let err = decode_within(&hostile, 1 << 20, Duration::from_secs(2)).unwrap_err();
    assert!(matches!(err, ManifestError::Malformed(_)), "{err:?}");

    // and nested arrays at the top level, no format anywhere
    let mut bytes = vec![0x81_u8; 2_000];
    bytes.push(0x00);
    let err = decode_within(&bytes, 1 << 20, Duration::from_secs(2)).unwrap_err();
    assert!(matches!(err, ManifestError::Malformed(_)), "{err:?}");
}

// --- structural refusals: wrong containers, floats, duplicates ------------

#[test]
fn wrong_containers_maps_floats_and_duplicate_keys_are_refused() {
    // chunks as a map instead of an array
    let error = decode_change(&sample_manifest(), |value| {
        *field_mut(value, "chunks") = Value::Map(Vec::new());
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");

    // chunks as a map with entries
    let error = decode_change(&sample_manifest(), |value| {
        *field_mut(value, "chunks") = Value::Map(vec![(Value::Text("0".into()), Value::Null)]);
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");

    // checksum digest as a map instead of a two-element array
    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        *field_mut(chunk, "checksum") = Value::Map(Vec::new());
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");

    // top-level array instead of a map
    let err = Manifest::decode(&[0x80], 1 << 20).unwrap_err();
    assert!(matches!(err, ManifestError::Malformed(_)), "{err:?}");

    // floats where integers belong (raw size, chunk size, chunk index)
    let error = decode_change(&sample_manifest(), |value| {
        *field_mut(value, "size") = Value::Float(123.0);
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");

    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        *field_mut(chunk, "size") = Value::Float(f64::NAN);
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");

    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        *field_mut(chunk, "index") = Value::Float(0.0);
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");

    // duplicate key in the manifest map: a duplicate `format`
    let mut value = manifest_value(&sample_manifest());
    let Value::Map(entries) = &mut value else {
        panic!("map");
    };
    let format_entry = entries
        .iter()
        .find(|(key, _)| key.as_text() == Some("format"))
        .cloned()
        .unwrap();
    entries.push(format_entry);
    let bytes = encode_value(&value);
    let err = Manifest::decode(&bytes, 1 << 20).unwrap_err();
    assert!(matches!(err, ManifestError::Malformed(_)), "{err:?}");

    // duplicate unknown key (two "extra" entries)
    let mut value = manifest_value(&sample_manifest());
    let Value::Map(entries) = &mut value else {
        panic!("map");
    };
    entries.push((Value::Text("extra".into()), Value::Integer(1.into())));
    entries.push((Value::Text("extra".into()), Value::Integer(2.into())));
    let bytes = encode_value(&value);
    let err = Manifest::decode(&bytes, 1 << 20).unwrap_err();
    assert!(matches!(err, ManifestError::Malformed(_)), "{err:?}");
}

#[test]
fn extra_or_missing_chunk_fields_are_refused() {
    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        let Value::Map(entries) = chunk else {
            panic!("chunk map");
        };
        entries.push((Value::Text("locations".into()), Value::Array(Vec::new())));
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");

    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        let Value::Map(entries) = chunk else {
            panic!("chunk map");
        };
        entries.retain(|(key, _)| key.as_text() != Some("blocks_digest"));
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");

    let error = decode_change(&sample_manifest(), |value| {
        let Value::Map(entries) = value else {
            panic!("manifest map");
        };
        entries.retain(|(key, _)| key.as_text() != Some("file_ref"));
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");
}

// --- canon: order, shortest ints, indefinite lengths ----------------------

#[test]
fn non_canonical_encodings_are_refused_as_non_canonical() {
    let bytes = sample_manifest().encode(1 << 20).unwrap();

    // swap two adjacent map keys in the manifest: still valid CBOR, wrong order
    let mut value = manifest_value(&sample_manifest());
    let Value::Map(entries) = &mut value else {
        panic!("map");
    };
    entries.swap(0, 1);
    let reordered = encode_value(&value);
    assert_ne!(reordered, bytes);
    assert!(matches!(
        Manifest::decode(&reordered, 1 << 20).unwrap_err(),
        ManifestError::NonCanonical
    ));

    // reorder keys inside one chunk map
    let error = decode_change(&sample_manifest(), |value| {
        let chunk = first_chunk_mut(value);
        let Value::Map(entries) = chunk else {
            panic!("chunk map");
        };
        entries.swap(0, 1);
    })
    .unwrap_err();
    assert!(matches!(error, ManifestError::NonCanonical), "{error:?}");

    // non-shortest integer for format: 0x19 0x00 0x01 instead of 0x01
    let needle = [0x66, b'f', b'o', b'r', b'm', b'a', b't', 0x01];
    let mut replacement = needle.to_vec();
    replacement.truncate(7);
    replacement.extend_from_slice(&[0x19, 0x00, 0x01]);
    let hostile = decode_spliced(&bytes, &needle, &replacement);
    assert!(matches!(
        Manifest::decode(&hostile, 1 << 20).unwrap_err(),
        ManifestError::NonCanonical
    ));

    // non-shortest integer for generation (shortest form depends on value;
    // rewrite the value 3 as uint16 0x0003 instead of 0x03)
    let needle = [
        0x6a, b'g', b'e', b'n', b'e', b'r', b'a', b't', b'i', b'o', b'n', 0x03,
    ];
    let mut replacement = needle[..11].to_vec();
    replacement.extend_from_slice(&[0x19, 0x00, 0x03]);
    let hostile = decode_spliced(&bytes, &needle, &replacement);
    assert!(matches!(
        Manifest::decode(&hostile, 1 << 20).unwrap_err(),
        ManifestError::NonCanonical
    ));

    // non-shortest length on the empty chunks array: 0x98 0x00
    let empty = empty_manifest().encode(1 << 20).unwrap();
    let empty_chunks = [0x66, b'c', b'h', b'u', b'n', b'k', b's', 0x80];
    let long_empty_chunks = [0x66, b'c', b'h', b'u', b'n', b'k', b's', 0x98, 0x00];
    let hostile = decode_spliced(&empty, &empty_chunks, &long_empty_chunks);
    assert!(matches!(
        Manifest::decode(&hostile, 1 << 20).unwrap_err(),
        ManifestError::NonCanonical
    ));

    // indefinite-length array for chunks
    let indefinite = [0x66, b'c', b'h', b'u', b'n', b'k', b's', 0x9f, 0xff];
    let hostile = decode_spliced(&empty, &empty_chunks, &indefinite);
    let err = Manifest::decode(&hostile, 1 << 20).unwrap_err();
    assert!(
        matches!(
            err,
            ManifestError::NonCanonical | ManifestError::Malformed(_)
        ),
        "{err:?}"
    );

    // indefinite-length map for the whole manifest
    let header = bytes[0];
    assert_eq!(header & 0xf0, 0xa0, "manifest must encode as a CBOR map");
    assert_eq!(header, 0xaa, "ten manifest fields fit one map header byte");
    let mut reencoded = vec![0xbf_u8];
    reencoded.extend_from_slice(&bytes[1..]);
    reencoded.push(0xff);
    let err = Manifest::decode(&reencoded, 1 << 20).unwrap_err();
    assert!(
        matches!(
            err,
            ManifestError::NonCanonical | ManifestError::Malformed(_)
        ),
        "{err:?}"
    );

    // undefined where null is expected (enc: undefined)
    let enc_null = [0x63, b'e', b'n', b'c', 0xf6];
    let enc_undefined = [0x63, b'e', b'n', b'c', 0xf7];
    let hostile = decode_spliced(&bytes, &enc_null, &enc_undefined);
    let err = Manifest::decode(&hostile, 1 << 20).unwrap_err();
    assert!(
        matches!(
            err,
            ManifestError::NonCanonical | ManifestError::Malformed(_)
        ),
        "{err:?}"
    );
}

#[test]
fn trailing_bytes_and_shortened_cbor_are_refused() {
    let bytes = sample_manifest().encode(1 << 20).unwrap();
    let mut trailing = bytes.clone();
    trailing.push(0x00);
    assert!(matches!(
        Manifest::decode(&trailing, 1 << 20).unwrap_err(),
        ManifestError::NonCanonical | ManifestError::Malformed(_)
    ));
    for cut in [0, 1, 2, bytes.len() / 2, bytes.len() - 1] {
        let err = Manifest::decode(&bytes[..cut], 1 << 20).unwrap_err();
        assert!(
            matches!(err, ManifestError::Malformed(_)),
            "cut {cut}: {err:?}"
        );
    }
}

// --- version gate ----------------------------------------------------------

#[test]
fn format_too_new_wins_over_future_fields_and_bad_shapes() {
    // v2 manifest with future fields, reordered keys and a chunks field of a
    // shape v1 could never read: the version must be refused by number first.
    let mut value = manifest_value(&sample_manifest());
    let Value::Map(entries) = &mut value else {
        panic!("map");
    };
    for (key, item) in entries.iter_mut() {
        if key.as_text() == Some("format") {
            *item = Value::Integer(2.into());
        }
    }
    entries.reverse();
    *field_mut(&mut value, "chunks") = Value::Text("future-chunk-layout".into());
    entries_push(&mut value, "locations", Value::Array(Vec::new()));
    entries_push(&mut value, "enc", Value::Map(Vec::new()));
    let bytes = encode_value(&value);
    let err = Manifest::decode(&bytes, 1 << 20).unwrap_err();
    assert!(
        matches!(
            err,
            ManifestError::FormatTooNew {
                found: 2,
                supported: 1
            }
        ),
        "{err:?}"
    );

    // format 0 is an old/unknown format, not "newer"
    let zero = decode_change(&sample_manifest(), |value| {
        *field_mut(value, "format") = Value::Integer(0.into());
    })
    .unwrap_err();
    assert!(matches!(zero, ManifestError::Malformed(_)), "{zero:?}");

    // a gigantic future version number is still just a number
    let huge = decode_change(&sample_manifest(), |value| {
        *field_mut(value, "format") = Value::Integer(u64::from(u32::MAX).into());
    })
    .unwrap_err();
    assert!(
        matches!(
            huge,
            ManifestError::FormatTooNew {
                found,
                supported: 1
            } if found == u32::MAX
        ),
        "{huge:?}"
    );
}

fn entries_push(value: &mut Value, key: &str, item: Value) {
    let Value::Map(entries) = value else {
        panic!("map");
    };
    entries.push((Value::Text(key.to_owned()), item));
}

// --- validation: sizes, ids, digests, encryption ---------------------------

#[test]
fn size_chunk_and_anchor_rules_are_enforced() {
    let mut manifest = sample_manifest();
    manifest.size += 1;
    assert!(matches!(
        manifest.validate().unwrap_err(),
        ManifestError::SizeMismatch { declared, summed }
            if declared == sample_manifest().size + 1 && summed == sample_manifest().size
    ));

    let mut zero_with_chunk = single_short_manifest();
    zero_with_chunk.size = 0;
    assert!(matches!(
        zero_with_chunk.validate().unwrap_err(),
        ManifestError::SizeMismatch {
            declared: 0,
            summed: 123
        }
    ));

    let mut zero_chunk = single_short_manifest();
    zero_chunk.chunks[0].size = 0;
    assert!(matches!(
        zero_chunk.validate().unwrap_err(),
        ManifestError::Malformed(_)
    ));

    let mut non_contiguous = sample_manifest();
    non_contiguous.chunks[1].index = 2;
    assert!(matches!(
        non_contiguous.validate().unwrap_err(),
        ManifestError::ChunksNotContiguous {
            expected: 1,
            found: 2
        }
    ));

    let mut duplicate = sample_manifest();
    duplicate.chunks[1].id = duplicate.chunks[0].id.clone();
    let dup_id = duplicate.chunks[0].id.clone();
    assert!(matches!(
        duplicate.validate().unwrap_err(),
        ManifestError::DuplicateChunk(id) if id == dup_id
    ));

    let mut non_last_short = sample_manifest();
    non_last_short.chunks[0].size = 1234;
    non_last_short.size = 2468;
    assert!(matches!(
        non_last_short.validate().unwrap_err(),
        ManifestError::Malformed(_)
    ));

    let mut last_too_long = single_short_manifest();
    last_too_long.chunk_size = 4 * MIB;
    last_too_long.chunks[0].size = (4 * MIB + 1) as u32;
    last_too_long.size = u64::from(last_too_long.chunks[0].size);
    assert!(matches!(
        last_too_long.validate().unwrap_err(),
        ManifestError::Malformed(_)
    ));

    let mut bad_block_size = sample_manifest();
    bad_block_size.block_size = BLOCK_SIZE / 2;
    assert!(matches!(
        bad_block_size.validate().unwrap_err(),
        ManifestError::Malformed(_)
    ));

    let mut zero_generation = sample_manifest();
    zero_generation.generation = 0;
    zero_generation.parent_generation = None;
    assert!(matches!(
        zero_generation.validate().unwrap_err(),
        ManifestError::Malformed(_)
    ));

    let mut bad_parent = sample_manifest();
    bad_parent.parent_generation = Some(bad_parent.generation);
    assert!(matches!(
        bad_parent.validate().unwrap_err(),
        ManifestError::Malformed(_)
    ));

    // digest algorithm tags: only SHA-256 is legal for checksum and anchor
    let mut bad_checksum = sample_manifest();
    bad_checksum.chunks[0].checksum.alg = 2;
    assert!(matches!(
        bad_checksum.validate().unwrap_err(),
        ManifestError::BadChecksumShape { chunk_index: 0, .. }
    ));
    let mut bad_anchor = sample_manifest();
    bad_anchor.chunks[1].blocks_digest.alg = 0;
    assert!(matches!(
        bad_anchor.validate().unwrap_err(),
        ManifestError::BadBlockDigest { chunk_index: 1, .. }
    ));

    // anchor and matches_block_digests
    let block = [0x5a_u8; 32];
    let anchor = blocks_digest_anchor(&[block, block]);
    let mut expected = Sha256::new();
    expected.update(block);
    expected.update(block);
    let expected_bytes: [u8; 32] = expected.finalize().into();
    assert_eq!(anchor, Digest32::sha256(expected_bytes));
    let mut chunk_item = chunk(0, 2 * BLOCK_SIZE);
    chunk_item.blocks_digest = anchor;
    assert!(chunk_item.matches_block_digests(&[block, block]));
    assert!(!chunk_item.matches_block_digests(&[block]));
    assert!(!chunk_item.matches_block_digests(&[block, block, block]));
    assert!(!chunk_item.matches_block_digests(&[[0x5b_u8; 32], block]));
    // the hex spelling is 64 lowercase hex characters
    assert_eq!(anchor.to_hex().len(), 64);
    assert!(
        anchor
            .to_hex()
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    );
}

#[test]
fn encryption_fields_are_refused_both_on_validate_and_on_decode() {
    let mut manifest = sample_manifest();
    manifest.enc = Some(s3drive_manifest::EncFields {
        alg: 1,
        nonce: vec![0; 12],
        key_id: b"key".to_vec(),
    });
    assert!(matches!(
        manifest.validate().unwrap_err(),
        ManifestError::UnsupportedEncryption
    ));
    assert!(matches!(
        manifest.encode(1 << 20).unwrap_err(),
        ManifestError::UnsupportedEncryption
    ));

    let error = decode_change(&sample_manifest(), |value| {
        *field_mut(value, "enc") =
            Value::Map(vec![(Value::Text("alg".into()), Value::Integer(1.into()))]);
    })
    .unwrap_err();
    assert!(
        matches!(error, ManifestError::UnsupportedEncryption),
        "{error:?}"
    );

    let error = decode_change(&sample_manifest(), |value| {
        *field_mut(value, "enc") = Value::Array(Vec::new());
    })
    .unwrap_err();
    assert!(
        matches!(error, ManifestError::UnsupportedEncryption),
        "{error:?}"
    );
}

// --- encode refuses invalid and oversized ----------------------------------

#[test]
fn encode_refuses_invalid_manifests_and_oversized_output() {
    let valid = sample_manifest();
    valid.validate().unwrap();
    let canonical = valid.encode(1 << 20).unwrap();
    assert!(matches!(
        valid.encode(canonical.len() - 1).unwrap_err(),
        ManifestError::TooLarge { .. }
    ));
    assert_eq!(valid.encode(canonical.len()).unwrap(), canonical);

    let mut invalid = sample_manifest();
    invalid.chunks.clear();
    assert!(invalid.encode(1 << 20).is_err());
    assert!(invalid.sha256_hex().is_err());

    let mut future = sample_manifest();
    future.format = 2;
    assert!(matches!(
        future.encode(1 << 20).unwrap_err(),
        ManifestError::FormatTooNew { .. }
    ));

    // sha256_hex is the sha256 of the canonical bytes, 64 lowercase hex
    let sha = valid.sha256_hex().unwrap();
    let digest: [u8; 32] = Sha256::digest(&canonical).into();
    assert_eq!(sha, to_hex(&digest));
    assert_eq!(sha.len(), 64);

    // zero-byte manifests are valid and encode to a non-empty canonical record
    let empty = empty_manifest();
    empty.validate().unwrap();
    let empty_bytes = empty.encode(1 << 20).unwrap();
    assert!(!empty_bytes.is_empty());
    assert_eq!(Manifest::decode(&empty_bytes, 1 << 20).unwrap(), empty);
    assert!(empty_bytes.len() < 256);
}

// --- golden bytes stable ---------------------------------------------------

#[test]
fn golden_bytes_decode_and_reencode_identically() {
    let sample_bytes = from_hex(GOLDEN_SAMPLE);
    let empty_bytes = from_hex(GOLDEN_EMPTY);

    let manifest = sample_manifest();
    assert_eq!(manifest.encode(1 << 20).unwrap(), sample_bytes);
    assert_eq!(Manifest::decode(&sample_bytes, 1 << 20).unwrap(), manifest);
    assert_eq!(
        Manifest::decode(&sample_bytes, 1 << 20)
            .unwrap()
            .encode(1 << 20)
            .unwrap(),
        sample_bytes
    );

    let empty = empty_manifest();
    assert_eq!(empty.encode(1 << 20).unwrap(), empty_bytes);
    assert_eq!(Manifest::decode(&empty_bytes, 1 << 20).unwrap(), empty);
    assert_eq!(
        Manifest::decode(&empty_bytes, 1 << 20)
            .unwrap()
            .encode(1 << 20)
            .unwrap(),
        empty_bytes
    );

    // every single-byte mutation of the pinned sample is refused or still
    // re-encodes to exactly the mutated bytes
    for offset in 0..sample_bytes.len() {
        for xor in [0x01_u8, 0x80, 0xff] {
            let mut mutated = sample_bytes.clone();
            mutated[offset] ^= xor;
            if let Ok(decoded) = Manifest::decode(&mutated, 1 << 20) {
                decoded.validate().unwrap();
                assert_eq!(decoded.encode(1 << 20).unwrap(), mutated, "offset {offset}");
            }
        }
    }
}

// --- head record strict JSON + limits --------------------------------------

#[test]
fn head_json_golden_bytes_are_stable_and_roundtrip() {
    let record = sample_head();
    let json = record.to_json().unwrap();
    let expected = format!(
        "{{\"format\":1,\"epoch\":\"{}\",\"file_ref\":\"{}\",\"generation\":3,\"manifest_key\":\"{}\",\"manifest_sha256\":\"{}\",\"size\":{},\"chunk_size\":{},\"deleted\":false,\"committed_at_ms\":1765000000000}}",
        record.epoch,
        record.file_ref.as_str(),
        record.manifest_key,
        record.manifest_sha256,
        record.size,
        record.chunk_size
    );
    assert_eq!(String::from_utf8(json.clone()).unwrap(), expected);
    assert_eq!(HeadRecord::from_json(&json).unwrap(), record);
    assert_eq!(
        HeadRecord::from_json(&json).unwrap().to_json().unwrap(),
        json
    );
}

#[test]
fn head_rejects_extra_missing_duplicate_and_bad_version_fields() {
    let base = String::from_utf8(sample_head().to_json().unwrap()).unwrap();
    let with_extra = format!("{},\"extra\":1}}", &base[..base.len() - 1]);
    assert!(matches!(
        HeadRecord::from_json(with_extra.as_bytes()).unwrap_err(),
        ManifestError::Malformed(_)
    ));

    // future version with unknown fields is refused by number, not by field
    let future_base = base.replace("\"format\":1", "\"format\":7");
    let future = format!(
        "{},\"future\":{{\"nested\":true}}}}",
        &future_base[..future_base.len() - 1]
    );
    assert!(matches!(
        HeadRecord::from_json(future.as_bytes()).unwrap_err(),
        ManifestError::FormatTooNew {
            found: 7,
            supported: 1
        }
    ));

    assert!(matches!(
        HeadRecord::from_json(base.replace("\"format\":1", "\"format\":0").as_bytes()).unwrap_err(),
        ManifestError::Malformed(_)
    ));

    // missing field
    let drop_epoch = base.replace(&format!(",\"epoch\":\"{}\"", sample_head().epoch), "");
    assert_ne!(drop_epoch, base);
    assert!(matches!(
        HeadRecord::from_json(drop_epoch.as_bytes()).unwrap_err(),
        ManifestError::Malformed(_)
    ));

    // duplicate field
    let dup = base.replace("\"format\":1", "\"format\":1,\"format\":1");
    assert_ne!(dup, base);
    assert!(matches!(
        HeadRecord::from_json(dup.as_bytes()).unwrap_err(),
        ManifestError::Malformed(_)
    ));

    // trailing non-whitespace data after the object is refused
    let mut trailing = base.clone().into_bytes();
    trailing.push(b'x');
    assert!(matches!(
        HeadRecord::from_json(&trailing).unwrap_err(),
        ManifestError::Malformed(_)
    ));
    let mut two = base.clone().into_bytes();
    two.extend_from_slice(&base.clone().into_bytes());
    assert!(matches!(
        HeadRecord::from_json(&two).unwrap_err(),
        ManifestError::Malformed(_)
    ));

    // empty and non-UTF8 input
    assert!(HeadRecord::from_json(b"").is_err());
    assert!(HeadRecord::from_json(&[0xff, 0xfe, 0x00]).is_err());
}

#[test]
fn head_size_cap_fires_before_json_parsing() {
    let base = String::from_utf8(sample_head().to_json().unwrap()).unwrap();
    // huge but structurally broken: cap must win and return quickly
    let mut huge = base.clone().into_bytes();
    huge.resize(64 * 1024 + 1, b' ');
    let started = Instant::now();
    let err = HeadRecord::from_json(&huge).unwrap_err();
    assert!(
        matches!(err, ManifestError::TooLarge { bytes, limit }
            if bytes == huge.len() && limit == 64 * 1024),
        "{err:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(1));

    // exactly at cap with non-whitespace trailing data is still refused as malformed
    let mut over = base.clone().into_bytes();
    over.resize(64 * 1024, b'x');
    let err = HeadRecord::from_json(&over).unwrap_err();
    assert!(matches!(err, ManifestError::Malformed(_)), "{err:?}");

    // a giant single number in a field does not panic or allocate forever
    let big_number = base.replace(
        &format!("\"size\":{}", sample_head().size),
        &format!("\"size\":{}", "9".repeat(30_000)),
    );
    let err = HeadRecord::from_json(big_number.as_bytes()).unwrap_err();
    assert!(matches!(err, ManifestError::Malformed(_)), "{err:?}");
}

#[test]
fn head_field_rules_epoch_key_sha_generation_deleted() {
    let base = String::from_utf8(sample_head().to_json().unwrap()).unwrap();

    // epoch: empty, whitespace, control, >128
    for (from, to) in [
        (sample_head().epoch.clone(), String::new()),
        (sample_head().epoch.clone(), "has space".to_owned()),
        (sample_head().epoch.clone(), "zero\\u0000byte".to_owned()),
        (sample_head().epoch.clone(), "x".repeat(129)),
    ] {
        let json = base.replace(
            &format!("\"epoch\":\"{from}\""),
            &format!("\"epoch\":\"{to}\""),
        );
        if json == base {
            continue;
        }
        let err = HeadRecord::from_json(json.as_bytes()).unwrap_err();
        assert!(
            matches!(err, ManifestError::InvalidId { what: "epoch", .. }),
            "{to:?}: {err:?}"
        );
    }

    // manifest_key: empty for a live head, control char, >1024
    let live_key = sample_head().manifest_key;
    for to in [String::new(), "a\u{0001}b".to_owned(), "k".repeat(1025)] {
        let json = base.replace(
            &format!("\"manifest_key\":\"{live_key}\""),
            &format!("\"manifest_key\":\"{}\"", to.replace('\u{0001}', "\\u0001")),
        );
        let err = HeadRecord::from_json(json.as_bytes()).unwrap_err();
        assert!(
            matches!(
                err,
                ManifestError::InvalidId {
                    what: "manifest_key",
                    ..
                }
            ),
            "key len {}: {err:?}",
            to.len()
        );
    }

    // manifest_sha256: must be 64 lowercase hex
    let sha = "a".repeat(64);
    for bad in [
        "A".repeat(64),
        "g".repeat(64),
        "a".repeat(63),
        "a".repeat(65),
        "../".repeat(32),
        String::new(),
    ] {
        let json = base.replace(
            &format!("\"manifest_sha256\":\"{sha}\""),
            &format!("\"manifest_sha256\":\"{bad}\""),
        );
        let err = HeadRecord::from_json(json.as_bytes()).unwrap_err();
        assert!(
            matches!(
                err,
                ManifestError::InvalidId {
                    what: "manifest_sha256",
                    ..
                }
            ),
            "sha len {}: {err:?}",
            bad.len()
        );
    }

    // file_ref must be 64 lowercase hex
    let good_ref = sample_head().file_ref.as_str().to_owned();
    for bad in [
        good_ref.to_uppercase(),
        format!("{good_ref}0"),
        "g".repeat(64),
        "../".repeat(32),
        String::new(),
    ] {
        let json = base.replace(
            &format!("\"file_ref\":\"{good_ref}\""),
            &format!("\"file_ref\":\"{bad}\""),
        );
        assert!(HeadRecord::from_json(json.as_bytes()).is_err(), "{bad:?}");
    }

    // chunk_size must be one of the profiles for a live head
    for bad in [0_u64, 1, 3 * MIB, MAX_CHUNK_SIZE + 1] {
        let json = base.replace(
            &format!("\"chunk_size\":{}", sample_head().chunk_size),
            &format!("\"chunk_size\":{bad}"),
        );
        assert!(HeadRecord::from_json(json.as_bytes()).is_err(), "{bad}");
    }

    // generation 0 is refused
    let json = base.replace("\"generation\":3", "\"generation\":0");
    assert!(matches!(
        HeadRecord::from_json(json.as_bytes()).unwrap_err(),
        ManifestError::Malformed(_)
    ));

    // negative and float numbers are refused
    for (from, to) in [
        (
            "\"size\":".to_owned() + &sample_head().size.to_string(),
            "\"size\":-1".to_owned(),
        ),
        (
            "\"size\":".to_owned() + &sample_head().size.to_string(),
            "\"size\":1234.5".to_owned(),
        ),
        (
            "\"generation\":3".to_owned(),
            "\"generation\":-3".to_owned(),
        ),
    ] {
        let json = base.replace(&from, &to);
        assert_ne!(json, base);
        assert!(HeadRecord::from_json(json.as_bytes()).is_err(), "{to}");
    }

    // deleted rules: a tombstone may carry empty manifest fields / zero chunk
    // size, but non-empty values must still be well shaped
    let mut bare = sample_head();
    bare.deleted = true;
    bare.manifest_key.clear();
    bare.manifest_sha256.clear();
    bare.chunk_size = 0;
    assert_eq!(
        HeadRecord::from_json(&bare.to_json().unwrap()).unwrap(),
        bare
    );

    let mut bad_deleted = bare.clone();
    bad_deleted.manifest_sha256 = "not-hex".to_owned();
    assert!(matches!(
        bad_deleted.to_json().unwrap_err(),
        ManifestError::InvalidId { .. }
    ));

    let mut bad_deleted_key = bare.clone();
    bad_deleted_key.manifest_key = "k".repeat(1025);
    assert!(matches!(
        bad_deleted_key.to_json().unwrap_err(),
        ManifestError::InvalidId { .. }
    ));

    let mut bad_deleted_chunk = bare.clone();
    bad_deleted_chunk.chunk_size = 1234;
    assert!(matches!(
        bad_deleted_chunk.to_json().unwrap_err(),
        ManifestError::Malformed(_)
    ));

    let mut deleted_json = String::from_utf8(bare.to_json().unwrap()).unwrap();
    deleted_json = deleted_json.replace("\"deleted\":true", "\"deleted\":false");
    assert!(HeadRecord::from_json(deleted_json.as_bytes()).is_err());
}

// --- closed ids ------------------------------------------------------------

#[test]
fn chunk_id_and_file_ref_refuse_every_non_canonical_shape() {
    let good = "ab".repeat(32);
    assert_eq!(ChunkId::parse(&good).unwrap().to_hex(), good);
    assert_eq!(FileRef::parse(&good).unwrap().as_str(), good);
    assert_eq!(ChunkId::parse(&good).unwrap().to_string(), good);

    let bad_shapes: Vec<String> = vec![
        String::new(),
        " ".to_owned(),
        good.to_uppercase(),
        format!("{}G", &good[..63]),
        good[..63].to_owned(),
        format!("{good}0"),
        format!("0x{good}"),
        "../../../../etc/passwd".to_owned(),
        "..".to_owned(),
        ".".to_owned(),
        "a/b".to_owned(),
        "a\\b".to_owned(),
        format!("{good}\u{0000}"),
        format!("{}\u{0001}", &good[..63]),
        format!("{}é", &good[..62]),
        format!("{}🚀", &good[..60]),
        "к".repeat(64),
        "CON".to_owned(),
        "NUL".to_owned(),
        format!(".s3drive/{}", &good[..54]),
        "a".repeat(1024),
        "a".repeat(16 * 1024),
    ];
    for bad in &bad_shapes {
        let err = ChunkId::parse(bad).unwrap_err();
        assert!(
            matches!(
                err,
                ManifestError::InvalidId {
                    what: "chunk id",
                    ..
                }
            ),
            "chunk id {bad:?} -> {err:?}"
        );
        let err = FileRef::parse(bad).unwrap_err();
        assert!(
            matches!(
                err,
                ManifestError::InvalidId {
                    what: "file_ref",
                    ..
                }
            ),
            "file_ref {bad:?} -> {err:?}"
        );
    }

    // the error preview never copies a huge hostile value back
    let huge = "z".repeat(100_000);
    let rendered = ChunkId::parse(&huge).unwrap_err().to_string();
    assert!(rendered.len() < 200, "long error: {} bytes", rendered.len());
    assert!(rendered.contains("..."), "{rendered}");
}

// --- fuzz loops ------------------------------------------------------------

fn lcg_bytes(seed: &mut u64, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        *seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        out.push((*seed >> 33) as u8);
    }
    out
}

#[test]
fn deterministic_mutations_never_panic_and_never_accept_non_canonical_bytes() {
    let sample = sample_manifest().encode(1 << 20).unwrap();
    let empty = empty_manifest().encode(1 << 20).unwrap();
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;

    let check = |bytes: Vec<u8>, max_bytes: usize| {
        let result = std::panic::catch_unwind(|| Manifest::decode(&bytes, max_bytes));
        let result = result.unwrap_or_else(|_| panic!("decode panicked on {} bytes", bytes.len()));
        if let Ok(manifest) = result {
            assert!(bytes.len() <= max_bytes);
            manifest.validate().unwrap();
            assert_eq!(manifest.encode(usize::MAX).unwrap(), bytes);
        }
    };

    // random garbage across lengths, both under and over the cap
    for iteration in 0..600 {
        let len = (iteration * 37) % 600;
        let bytes = lcg_bytes(&mut seed, len);
        let max_bytes = match iteration % 3 {
            0 => 1 << 20,
            1 => len,
            _ => len / 2,
        };
        check(bytes, max_bytes);
    }

    // truncation and bit flips of valid manifests
    for base in [&sample, &empty] {
        for cut in 0..base.len() {
            check(base[..cut].to_vec(), 1 << 20);
        }
        for offset in 0..base.len() {
            let mut mutated = base.clone();
            mutated[offset] ^= 0xa5;
            check(mutated, 1 << 20);
        }
        // splice a hostile huge array/bytes claim into every position
        let claims: [[u8; 5]; 2] = [
            [0x9a, 0xff, 0xff, 0xff, 0xfe],
            [0x5a, 0xff, 0xff, 0xff, 0xff],
        ];
        for (index, claim) in claims.iter().enumerate() {
            let position = (index * 17 + 1) % base.len();
            let mut mutated = base[..position].to_vec();
            mutated.extend_from_slice(claim);
            mutated.extend_from_slice(&base[position..]);
            check(mutated, 1 << 20);
        }
        // nested arrays and indefinite markers injected in the middle
        let nested = vec![0x81_u8; 1_000];
        let mut mutated = base[..1].to_vec();
        mutated.extend_from_slice(&nested);
        mutated.extend_from_slice(&base[1..]);
        check(mutated, 1 << 20);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn arbitrary_bytes_and_caps_never_panic(
        raw in prop::collection::vec(any::<u8>(), 0..1024),
        max_bytes in 0_usize..4096,
    ) {
        let result = std::panic::catch_unwind(|| Manifest::decode(&raw, max_bytes));
        prop_assert!(result.is_ok(), "decode panicked on {:?}", raw);
        if let Ok(manifest) = result.unwrap() {
            prop_assert!(raw.len() <= max_bytes);
            manifest.validate().unwrap();
            let again = manifest.encode(usize::MAX).unwrap();
            prop_assert_eq!(again, raw);
        }
    }

    #[test]
    fn arbitrary_head_json_never_panics(raw in prop::collection::vec(any::<u8>(), 0..1024)) {
        let result = std::panic::catch_unwind(|| HeadRecord::from_json(&raw));
        prop_assert!(result.is_ok(), "head parse panicked on {:?}", raw);
        if let Ok(record) = result.unwrap() {
            let again = record.to_json().unwrap();
            let back = HeadRecord::from_json(&again).unwrap();
            prop_assert_eq!(back, record);
        }
    }

    #[test]
    fn arbitrary_ids_never_panic_and_accept_only_canonical_hex(
        raw in "[ -~]{0,200}",
    ) {
        let result = std::panic::catch_unwind(|| ChunkId::parse(&raw));
        prop_assert!(result.is_ok(), "chunk id parse panicked");
        let is_canonical = raw.len() == 64
            && raw.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        prop_assert_eq!(result.unwrap().is_ok(), is_canonical);
        if is_canonical {
            let id = ChunkId::parse(&raw).unwrap();
            prop_assert_eq!(id.to_hex(), raw.clone());
            prop_assert_eq!(id.to_string(), raw);
        }
    }

    #[test]
    fn encoded_then_decoded_manifests_are_canonical_and_idempotent(
        profile in prop::sample::select(ALLOWED_CHUNK_SIZES.to_vec()),
        size in 0_u64..5_000_000,
        generation in 1_u64..1_000_000,
    ) {
        let mut manifest = sample_manifest();
        manifest.chunk_size = profile;
        manifest.generation = generation;
        manifest.parent_generation = if generation > 1 { Some(generation - 1) } else { None };
        if size == 0 {
            manifest.chunks.clear();
            manifest.size = 0;
        } else if size <= profile {
            manifest.chunks.truncate(1);
            manifest.chunks[0].index = 0;
            manifest.chunks[0].size = size as u32;
            manifest.size = size;
        } else {
            // two chunks: one full profile, one short tail
            let tail = (size - profile) as u32;
            let mut first = chunk(0, profile as u32);
            let mut second = chunk(1, tail);
            first.blocks_digest = digest(0x31);
            second.blocks_digest = digest(0x32);
            manifest.chunks = vec![first, second];
            manifest.size = size;
        }
        manifest.validate().unwrap();
        let bytes = manifest.encode(1 << 20).unwrap();
        let decoded = Manifest::decode(&bytes, 1 << 20).unwrap();
        prop_assert_eq!(&decoded, &manifest);
        prop_assert_eq!(decoded.encode(1 << 20).unwrap(), bytes);
        prop_assert_eq!(decoded.sha256_hex().unwrap(), manifest.sha256_hex().unwrap());
    }
}
