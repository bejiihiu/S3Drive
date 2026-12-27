//! Manifest validation: geometry, sizes, ids, checksums and the shape a valid
//! file generation must have.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{MIB, chunk, empty_manifest, sample_manifest, single_short_manifest};
use s3drive_manifest::{
    ALLOWED_CHUNK_SIZES, BLOCK_SIZE, ChunkEncoding, ChunkId, Digest32, FileRef,
    MANIFEST_FORMAT_VERSION, MAX_CHUNK_SIZE, MAX_CHUNKS_PER_FILE, Manifest, ManifestChunk,
    ManifestError, blocks_digest_anchor,
};

// --- happy shapes -----------------------------------------------------------

#[test]
fn constants_match_the_contract() {
    assert_eq!(MANIFEST_FORMAT_VERSION, 1);
    assert_eq!(BLOCK_SIZE, 1 << 20);
    assert_eq!(MAX_CHUNKS_PER_FILE, 1_048_576);
    assert_eq!(MAX_CHUNK_SIZE, 64 * MIB);
    assert_eq!(
        ALLOWED_CHUNK_SIZES,
        [4 * MIB, 8 * MIB, 16 * MIB, 32 * MIB, 64 * MIB]
    );
}

#[test]
fn zero_byte_file_roundtrips_exactly() {
    let manifest = empty_manifest();
    manifest.validate().unwrap();
    let bytes = manifest.encode(1 << 20).unwrap();
    let decoded = Manifest::decode(&bytes, 1 << 20).unwrap();
    assert_eq!(decoded, manifest);
    assert_eq!(decoded.size, 0);
    assert!(decoded.chunks.is_empty());
}

#[test]
fn single_short_chunk_manifest_roundtrips() {
    let manifest = single_short_manifest();
    let bytes = manifest.encode(1 << 20).unwrap();
    assert_eq!(Manifest::decode(&bytes, 1 << 20).unwrap(), manifest);
}

#[test]
fn sample_manifest_roundtrips_for_every_profile() {
    for profile in ALLOWED_CHUNK_SIZES {
        let mut manifest = sample_manifest();
        manifest.chunk_size = profile;
        manifest.chunks[0].size = profile as u32;
        manifest.size = profile + 1234;
        let bytes = manifest.encode(1 << 20).unwrap();
        assert_eq!(Manifest::decode(&bytes, 1 << 20).unwrap(), manifest);
    }
}

#[test]
fn chunk_encoding_tags_roundtrip() {
    for encoding in [ChunkEncoding::Raw, ChunkEncoding::Ec42] {
        let mut manifest = single_short_manifest();
        manifest.chunks[0].encoding = encoding;
        let bytes = manifest.encode(1 << 20).unwrap();
        let decoded = Manifest::decode(&bytes, 1 << 20).unwrap();
        assert_eq!(decoded.chunks[0].encoding, encoding);
    }
}

#[test]
fn chunk_id_type_is_private_and_roundtrips_through_manifest() {
    let id = ChunkId::parse(&"ab".repeat(32)).unwrap();
    let mut manifest = single_short_manifest();
    manifest.chunks[0].id = id.clone();
    let decoded = Manifest::decode(&manifest.encode(1 << 20).unwrap(), 1 << 20).unwrap();
    assert_eq!(decoded.chunks[0].id, id);
}

#[test]
fn manifest_chunk_struct_has_the_contract_fields() {
    let item = ManifestChunk {
        index: 0,
        id: ChunkId::parse(&"cd".repeat(32)).unwrap(),
        size: 5,
        checksum: Digest32::sha256([1; 32]),
        encoding: ChunkEncoding::Raw,
        blocks_digest: Digest32::sha256([2; 32]),
    };
    assert_eq!(item.index, 0);
    assert_eq!(item.size, 5);
}

// --- size and geometry ------------------------------------------------------

#[test]
fn declared_size_must_equal_the_sum_of_chunk_sizes() {
    let mut manifest = sample_manifest();
    manifest.size += 1;
    let error = manifest.validate().unwrap_err();
    assert!(
        matches!(error, ManifestError::SizeMismatch { declared, summed } if declared == manifest.size && summed == manifest.size - 1),
        "{error:?}"
    );

    let mut manifest = sample_manifest();
    manifest.size -= 1;
    assert!(matches!(
        manifest.validate().unwrap_err(),
        ManifestError::SizeMismatch { .. }
    ));
    assert!(matches!(
        manifest.encode(1 << 20).unwrap_err(),
        ManifestError::SizeMismatch { .. }
    ));
}

#[test]
fn zero_chunk_manifest_must_declare_zero_size() {
    let mut manifest = empty_manifest();
    manifest.size = 1;
    assert!(matches!(
        manifest.validate().unwrap_err(),
        ManifestError::SizeMismatch {
            declared: 1,
            summed: 0
        }
    ));
}

#[test]
fn zero_size_chunk_is_refused() {
    let manifest = Manifest {
        format: 1,
        file_ref: FileRef::of_key("k"),
        generation: 1,
        parent_generation: None,
        size: 0,
        chunk_size: 4 * MIB,
        block_size: BLOCK_SIZE,
        chunks: vec![chunk(0, 0)],
        created_at_ms: 0,
        enc: None,
    };
    let error = manifest.validate().unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");
}

#[test]
fn chunk_indices_must_start_at_zero_and_be_contiguous() {
    let mut manifest = sample_manifest();
    manifest.chunks[0].index = 1;
    manifest.chunks[1].index = 2;
    let error = manifest.validate().unwrap_err();
    assert!(
        matches!(
            error,
            ManifestError::ChunksNotContiguous {
                expected: 0,
                found: 1
            }
        ),
        "{error:?}"
    );

    let mut manifest = Manifest {
        format: 1,
        file_ref: FileRef::of_key("k"),
        generation: 1,
        parent_generation: None,
        size: 4 * MIB + 10,
        chunk_size: 4 * MIB,
        block_size: BLOCK_SIZE,
        chunks: vec![chunk(0, 4 * MIB as u32), chunk(1, 10)],
        created_at_ms: 0,
        enc: None,
    };
    manifest.chunks[1].index = 5;
    let error = manifest.validate().unwrap_err();
    assert!(
        matches!(
            error,
            ManifestError::ChunksNotContiguous {
                expected: 1,
                found: 5
            }
        ),
        "{error:?}"
    );
}

#[test]
fn non_last_chunks_must_be_full_chunk_size() {
    let mut manifest = sample_manifest();
    manifest.chunks[0].size = 4 * MIB as u32 - 1;
    manifest.size -= 1;
    let error = manifest.validate().unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");
}

#[test]
fn last_chunk_may_not_exceed_chunk_size() {
    let mut manifest = single_short_manifest();
    manifest.chunks[0].size = 16 * MIB as u32 + 1;
    manifest.size = u64::from(manifest.chunks[0].size);
    let error = manifest.validate().unwrap_err();
    assert!(matches!(error, ManifestError::Malformed(_)), "{error:?}");
}

#[test]
fn chunk_over_the_absolute_ceiling_is_a_limit_error() {
    let manifest = Manifest {
        format: 1,
        file_ref: FileRef::of_key("k"),
        generation: 1,
        parent_generation: None,
        size: MAX_CHUNK_SIZE + 1,
        chunk_size: MAX_CHUNK_SIZE,
        block_size: BLOCK_SIZE,
        chunks: vec![chunk(0, (MAX_CHUNK_SIZE + 1) as u32)],
        created_at_ms: 0,
        enc: None,
    };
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
}

#[test]
fn more_chunks_than_the_ceiling_is_a_limit_error() {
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

#[test]
fn chunk_size_must_be_one_of_the_profiles() {
    let mut manifest = sample_manifest();
    manifest.chunk_size = 3 * MIB;
    assert!(matches!(
        manifest.validate().unwrap_err(),
        ManifestError::Malformed(_)
    ));
    manifest.chunk_size = 0;
    assert!(manifest.validate().is_err());
}

#[test]
fn block_size_must_be_one_mib() {
    let mut manifest = sample_manifest();
    manifest.block_size = 512 * 1024;
    assert!(matches!(
        manifest.validate().unwrap_err(),
        ManifestError::Malformed(_)
    ));
}

#[test]
fn generation_must_start_at_one_and_parent_must_be_older() {
    let mut manifest = sample_manifest();
    manifest.generation = 0;
    manifest.parent_generation = None;
    assert!(matches!(
        manifest.validate().unwrap_err(),
        ManifestError::Malformed(_)
    ));

    let mut manifest = sample_manifest();
    manifest.parent_generation = Some(manifest.generation);
    assert!(matches!(
        manifest.validate().unwrap_err(),
        ManifestError::Malformed(_)
    ));

    let mut manifest = sample_manifest();
    manifest.parent_generation = Some(manifest.generation + 1);
    assert!(matches!(
        manifest.validate().unwrap_err(),
        ManifestError::Malformed(_)
    ));

    let mut manifest = sample_manifest();
    manifest.generation = 1;
    manifest.parent_generation = None;
    manifest.validate().unwrap();
}

// --- ids, checksums, anchor ------------------------------------------------

#[test]
fn duplicate_chunk_ids_are_refused() {
    let mut manifest = sample_manifest();
    manifest.chunks[1].id = manifest.chunks[0].id.clone();
    let id = manifest.chunks[0].id.clone();
    let error = manifest.validate().unwrap_err();
    assert!(
        matches!(&error, ManifestError::DuplicateChunk(found) if found == &id),
        "{error:?}"
    );
}

#[test]
fn bad_checksum_algorithm_is_refused() {
    let mut manifest = sample_manifest();
    manifest.chunks[0].checksum.alg = 2;
    let error = manifest.validate().unwrap_err();
    assert!(
        matches!(
            error,
            ManifestError::BadChecksumShape { chunk_index: 0, .. }
        ),
        "{error:?}"
    );
    manifest.chunks[0].checksum.alg = 0;
    assert!(matches!(
        manifest.validate().unwrap_err(),
        ManifestError::BadChecksumShape { chunk_index: 0, .. }
    ));
}

#[test]
fn bad_block_anchor_algorithm_is_refused() {
    let mut manifest = sample_manifest();
    manifest.chunks[1].blocks_digest.alg = 7;
    let error = manifest.validate().unwrap_err();
    assert!(
        matches!(error, ManifestError::BadBlockDigest { chunk_index: 1, .. }),
        "{error:?}"
    );
}

#[test]
fn block_digests_match_the_anchor_and_count() {
    let blocks = [[0x01; 32], [0x02; 32], [0x03; 32], [0x04; 32]];
    let anchor = blocks_digest_anchor(&blocks);
    let mut item = chunk(0, 4 * MIB as u32);
    item.blocks_digest = anchor;
    assert!(item.matches_block_digests(&blocks));
    assert!(
        !item.matches_block_digests(&blocks[..3]),
        "count must be ceil(size / 1 MiB)"
    );
    let mut wrong = blocks;
    wrong[2][0] ^= 0xff;
    assert!(
        !item.matches_block_digests(&wrong),
        "anchor must cover every block digest"
    );

    // A short last chunk still needs the full ceil(size / 1 MiB) entries.
    let mut tail = chunk(0, 123);
    let one = [[0x09; 32]];
    tail.blocks_digest = blocks_digest_anchor(&one);
    assert!(tail.matches_block_digests(&one));
    assert!(!tail.matches_block_digests(&[]));
}
