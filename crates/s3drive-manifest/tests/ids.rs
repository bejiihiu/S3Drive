//! Identifier shapes: closed `ChunkId`, `FileRef`, digest helpers.
//!
//! A chunk id is the only way to address a chunk, so parsing is the one gate:
//! anything that is not exactly 64 lowercase hex characters is refused and the
//! id never reaches a key builder by accident.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashSet;

use s3drive_manifest::{ChunkId, Digest32, FileRef, ManifestError, blocks_digest_anchor};

const EMPTY_BLAKE3: &str = "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262";
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

#[test]
fn chunk_id_parses_its_own_hex_back() {
    let id = ChunkId::content_keyed(&[7; 32], b"payload");
    let hex = id.to_hex();
    assert_eq!(hex.len(), 64);
    assert!(
        hex.chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    );
    assert_eq!(ChunkId::parse(&hex).unwrap(), id);
    assert_eq!(id.to_string(), hex);
}

#[test]
fn chunk_id_refuses_anything_but_64_lowercase_hex() {
    let good = "ab".repeat(32);
    assert!(ChunkId::parse(&good).is_ok());
    for bad in [
        "ab".repeat(31).as_str(),
        "ab".repeat(33).as_str(),
        "AB".repeat(32).as_str(),
        format!("{}g", "ab".repeat(31)).as_str(),
        "",
        "..",
        "../etc/passwd",
        "a/b",
        "a\\b",
        "NUL",
        ".s3drive/chunks",
        "CON",
        "ab\0cd",
    ] {
        let error = ChunkId::parse(bad).unwrap_err();
        assert!(
            matches!(error, ManifestError::InvalidId { .. }),
            "{bad:?} gave {error:?}"
        );
    }
}

#[test]
fn chunk_id_parse_error_does_not_echo_a_huge_value() {
    let huge = "z".repeat(10_000);
    let error = ChunkId::parse(&huge).unwrap_err();
    let message = error.to_string();
    assert!(
        message.len() < 300,
        "error message grew to {} bytes",
        message.len()
    );
    assert!(matches!(error, ManifestError::InvalidId { .. }));
}

#[test]
fn random_chunk_ids_are_unique_and_well_formed() {
    let mut seen = HashSet::new();
    for _ in 0..64 {
        let id = ChunkId::random().unwrap();
        assert_ne!(id.to_hex(), "0".repeat(64));
        assert!(
            seen.insert(id.clone()),
            "the random source repeated a chunk id"
        );
        assert_eq!(ChunkId::parse(&id.to_hex()).unwrap(), id);
    }
}

#[test]
fn content_keyed_id_is_keyed_blake3() {
    let key = [0x24; 32];
    let other_key = [0x25; 32];
    let content = b"same bytes";
    let expected = blake3::keyed_hash(&key, content);
    let id = ChunkId::content_keyed(&key, content);
    assert_eq!(id.to_hex(), expected.to_hex().to_string());
    assert_eq!(id, ChunkId::content_keyed(&key, content));
    assert_ne!(id, ChunkId::content_keyed(&other_key, content));
    assert_ne!(id, ChunkId::content_keyed(&key, b"other bytes"));
}

#[test]
fn file_ref_is_blake3_of_the_file_key() {
    let empty = FileRef::of_key("");
    assert_eq!(empty.as_str(), EMPTY_BLAKE3);
    assert_eq!(empty.to_string(), EMPTY_BLAKE3);
    assert_eq!(FileRef::parse(EMPTY_BLAKE3).unwrap(), empty);

    let a = FileRef::of_key("s3drive/data/a");
    let b = FileRef::of_key("s3drive/data/b");
    assert_ne!(a, b);
    assert_eq!(a.as_str().len(), 64);
    assert_eq!(FileRef::parse(a.as_str()).unwrap(), a);
    assert_eq!(a, FileRef::of_key("s3drive/data/a"));
}

#[test]
fn file_ref_refuses_non_lowercase_hex() {
    for bad in [
        EMPTY_BLAKE3.to_ascii_uppercase().as_str(),
        &EMPTY_BLAKE3[..63],
        "not a hash",
        "",
        "../file",
    ] {
        let error = FileRef::parse(bad).unwrap_err();
        assert!(matches!(error, ManifestError::InvalidId { .. }), "{bad:?}");
    }
}

#[test]
fn digest32_sha256_uses_algorithm_tag_one() {
    let digest = Digest32::sha256([0xcd; 32]);
    assert_eq!(digest.alg, 1);
    assert_eq!(digest.bytes, [0xcd; 32]);
    assert_eq!(digest.to_hex(), "cd".repeat(32));
}

#[test]
fn block_anchor_is_sha256_of_concatenated_block_digests() {
    use sha2::{Digest as _, Sha256};

    assert_eq!(blocks_digest_anchor(&[]).to_hex(), EMPTY_SHA256);
    let one: [u8; 32] = Sha256::digest(b"abc").into();
    let two: [u8; 32] = Sha256::digest(b"def").into();

    let mut expected = Sha256::new();
    expected.update(one);
    expected.update(two);
    let expected: [u8; 32] = expected.finalize().into();

    let anchor = blocks_digest_anchor(&[one, two]);
    assert_eq!(anchor.alg, 1);
    assert_eq!(anchor.bytes, expected);
    assert_ne!(anchor.bytes, one);
}
