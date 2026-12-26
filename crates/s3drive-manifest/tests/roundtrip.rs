//! Property tests: valid manifests roundtrip byte-for-byte, and arbitrary or
//! mutated bytes never panic and never sneak past the canonical check.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{digest, sample_manifest};
use proptest::prelude::*;
use s3drive_manifest::{
    ALLOWED_CHUNK_SIZES, BLOCK_SIZE, ChunkEncoding, ChunkId, FileRef, Manifest, ManifestChunk,
};

#[allow(clippy::too_many_arguments)]
fn random_manifest(
    file_key: &str,
    generation: u64,
    parent_choice: bool,
    parent_offset: u64,
    chunk_size: u64,
    chunk_count: usize,
    tail_size: u32,
    created_at_ms: i64,
) -> Manifest {
    let mut chunks = Vec::with_capacity(chunk_count);
    let mut size = 0_u64;
    for index in 0..chunk_count {
        let is_last = index + 1 == chunk_count;
        let chunk_bytes = if is_last {
            tail_size.min(chunk_size as u32).max(1)
        } else {
            chunk_size as u32
        };
        let id = ChunkId::content_keyed(&[0x5a; 32], &(index as u64).to_le_bytes());
        chunks.push(ManifestChunk {
            index: index as u64,
            id,
            size: chunk_bytes,
            checksum: digest(0x40 ^ index as u8),
            encoding: if index % 2 == 0 {
                ChunkEncoding::Raw
            } else {
                ChunkEncoding::Ec42
            },
            blocks_digest: digest(0x80 ^ index as u8),
        });
        size += u64::from(chunk_bytes);
    }
    let parent_generation = if generation > 1 && parent_choice {
        Some(parent_offset % generation)
    } else {
        None
    };
    Manifest {
        format: 1,
        file_ref: FileRef::of_key(file_key),
        generation,
        parent_generation,
        size,
        chunk_size,
        block_size: BLOCK_SIZE,
        chunks,
        created_at_ms,
        enc: None,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn any_valid_manifest_roundtrips_canonically(
        file_key in "[ -~]{0,64}",
        generation in 1_u64..1_000_000,
        parent_choice in any::<bool>(),
        parent_offset in 0_u64..1_000_000,
        profile in prop::sample::select(ALLOWED_CHUNK_SIZES.to_vec()),
        chunk_count in 0_usize..8,
        tail_size in 1_u32..1_000_000,
        created_at_ms in any::<i64>(),
    ) {
        let manifest = random_manifest(
            &file_key,
            generation,
            parent_choice,
            parent_offset,
            profile,
            chunk_count,
            tail_size,
            created_at_ms,
        );
        manifest.validate().unwrap();
        let bytes = manifest.encode(64 * 1024 * 1024).unwrap();
        let decoded = Manifest::decode(&bytes, 64 * 1024 * 1024).unwrap();
        prop_assert_eq!(&decoded, &manifest);
        prop_assert_eq!(decoded.encode(64 * 1024 * 1024).unwrap(), bytes.clone());
        // The encoded bytes decode to themselves again: an idempotent canonical form.
        prop_assert_eq!(manifest.sha256_hex().unwrap().len(), 64);
    }

    #[test]
    fn arbitrary_bytes_never_panic(
        raw in prop::collection::vec(any::<u8>(), 0..512),
        max_bytes in 0_usize..2048,
    ) {
        let result = std::panic::catch_unwind(|| Manifest::decode(&raw, max_bytes));
        prop_assert!(result.is_ok(), "decode panicked on {:?}", raw);
        let decoded = result.unwrap();
        if let Ok(manifest) = decoded {
            prop_assert!(raw.len() <= max_bytes);
            manifest.validate().unwrap();
            let again = manifest.encode(usize::MAX).unwrap();
            prop_assert_eq!(again, raw);
        }
    }

    #[test]
    fn mutating_one_byte_never_produces_a_non_canonical_manifest(
        index in 0_usize..2048,
        xor in 1_u8..=255,
    ) {
        let bytes = sample_manifest().encode(1 << 20).unwrap();
        let position = index % bytes.len();
        let mut mutated = bytes.clone();
        mutated[position] ^= xor;
        if let Ok(manifest) = Manifest::decode(&mutated, 1 << 20) {
            prop_assert_eq!(manifest.encode(usize::MAX).unwrap(), mutated);
        }
    }
}

#[test]
fn valid_zero_chunk_property_shape() {
    let manifest = random_manifest("k", 1, false, 0, 4 << 20, 0, 1, 0);
    assert_eq!(manifest.size, 0);
    assert!(manifest.chunks.is_empty());
    manifest.validate().unwrap();
}
