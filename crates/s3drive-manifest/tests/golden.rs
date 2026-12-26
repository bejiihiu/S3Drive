//! Golden bytes: one manifest hex is pinned, so any accidental change to the
//! wire shape is a test failure and a format version bump.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{empty_manifest, sample_manifest, to_hex};
use s3drive_manifest::Manifest;

#[test]
fn golden_sample_manifest_bytes_match_pinned_hex() {
    let manifest = sample_manifest();
    let bytes = manifest.encode(1 << 20).unwrap();
    assert_eq!(to_hex(&bytes), include_str!("golden_sample.hex").trim());
    assert_eq!(Manifest::decode(&bytes, 1 << 20).unwrap(), manifest);
}

#[test]
fn golden_empty_manifest_bytes_match_pinned_hex() {
    let manifest = empty_manifest();
    let bytes = manifest.encode(1 << 20).unwrap();
    assert_eq!(to_hex(&bytes), include_str!("golden_empty.hex").trim());
    assert_eq!(Manifest::decode(&bytes, 1 << 20).unwrap(), manifest);
}

#[test]
fn sha256_hex_hashes_the_canonical_bytes() {
    use sha2::{Digest as _, Sha256};

    let manifest = sample_manifest();
    let bytes = manifest.encode(1 << 20).unwrap();
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    assert_eq!(manifest.sha256_hex().unwrap(), to_hex(&digest));
    assert_eq!(manifest.sha256_hex().unwrap().len(), 64);
    assert!(
        manifest
            .sha256_hex()
            .unwrap()
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    );
}
