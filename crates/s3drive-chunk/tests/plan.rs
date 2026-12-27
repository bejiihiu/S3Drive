//! Copy-on-write planning: base reuse, chunk-size transitions and refusals.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{CHUNK, MIB, as_new, content, file_ref, manifest_of, policy};
use s3drive_chunk::{
    ChunkDisposition, ChunkEncoding, ChunkError, MAX_CHUNKS_PER_FILE, ManifestError, NewChunk,
    Protection, compute_chunk_digests, plan_generation,
};

#[test]
fn first_generation_is_all_new_and_builds_a_valid_manifest() {
    let a = content(0x11, CHUNK as usize);
    let b = content(0x22, CHUNK as usize);
    let c = content(0x33, 1234);
    let chunks = as_new(&[&a, &b, &c]);
    let plan = plan_generation(
        None,
        &chunks,
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap();

    assert_eq!(plan.generation, 1);
    assert_eq!(plan.parent_generation, None);
    assert_eq!(plan.size, 2 * CHUNK + 1234);
    assert_eq!(plan.chunk_size, CHUNK);
    assert_eq!(plan.protection, Protection::Single);
    assert_eq!(plan.chunk_count(), 3);
    assert_eq!(plan.reused, 0);
    assert_eq!(plan.new_chunks, 3);

    let mut ids = std::collections::HashSet::new();
    for (index, chunk) in plan.chunks.iter().enumerate() {
        assert_eq!(chunk.index, index as u64);
        assert_eq!(chunk.disposition, ChunkDisposition::New);
        assert!(!chunk.is_reused());
        assert_eq!(chunk.encoding, ChunkEncoding::Raw);
        assert!(ids.insert(chunk.id.clone()), "ids must be unique");
        let digests = compute_chunk_digests(chunks[index].content).unwrap();
        assert_eq!(chunk.size, digests.size);
        assert_eq!(chunk.checksum, digests.checksum);
        assert_eq!(chunk.block_digests, digests.block_digests);
        assert_eq!(chunk.blocks_digest, digests.blocks_digest);
        assert_eq!(chunk.digests().unwrap(), digests);
        assert_eq!(
            chunk.manifest_chunk(),
            digests.manifest_chunk(index as u64, chunk.id.clone(), ChunkEncoding::Raw)
        );
    }
    assert_eq!(plan.chunks[0].size, CHUNK as u32);
    assert_eq!(plan.chunks[1].size, CHUNK as u32);
    assert_eq!(plan.chunks[2].size, 1234);

    let manifest = manifest_of(&plan);
    assert_eq!(manifest.format, 1);
    assert_eq!(manifest.generation, 1);
    assert_eq!(manifest.parent_generation, None);
    assert_eq!(manifest.size, plan.size);
    assert_eq!(manifest.chunk_size, CHUNK);
    assert_eq!(manifest.block_size, 1 << 20);
    assert_eq!(manifest.file_ref, file_ref());
    assert!(manifest.enc.is_none());
    manifest.validate().unwrap();
    assert_eq!(manifest.sha256_hex().unwrap().len(), 64);
}

#[test]
fn zero_byte_file_plans_no_chunks_and_a_valid_manifest() {
    let plan = plan_generation(None, &[], &policy(CHUNK), Protection::Single, None, None).unwrap();
    assert_eq!(plan.generation, 1);
    assert_eq!(plan.size, 0);
    assert_eq!(plan.chunk_count(), 0);
    assert_eq!(plan.reused, 0);
    assert_eq!(plan.new_chunks, 0);
    let manifest = manifest_of(&plan);
    assert!(manifest.chunks.is_empty());
    assert_eq!(manifest.size, 0);
    manifest.validate().unwrap();

    // shrinking an existing file to zero keeps the generation chain
    let old = manifest_of(&plan);
    let shrink = plan_generation(
        Some(&old),
        &[],
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap();
    assert_eq!(shrink.generation, 2);
    assert_eq!(shrink.parent_generation, Some(1));
    assert_eq!(shrink.chunk_count(), 0);
    let manifest = manifest_of(&shrink);
    manifest.validate().unwrap();
}

#[test]
fn small_file_is_one_raw_chunk() {
    let small = content(0x44, 777);
    let chunks = as_new(&[&small]);
    let plan = plan_generation(
        None,
        &chunks,
        &policy(CHUNK),
        Protection::Mirror2,
        None,
        None,
    )
    .unwrap();
    assert_eq!(plan.chunk_count(), 1);
    assert_eq!(plan.chunks[0].size, 777);
    // mirror-2 is still one raw chunk (two raw pieces live in the catalog)
    assert_eq!(plan.chunks[0].encoding, ChunkEncoding::Raw);
    manifest_of(&plan).validate().unwrap();
}

#[test]
fn cow_reuses_unchanged_chunks_and_creates_one_new_chunk() {
    let a = content(0xA1, CHUNK as usize);
    let b = content(0xB2, CHUNK as usize);
    let c = content(0xC3, CHUNK as usize);
    let d = content(0xD4, CHUNK as usize);
    let base_chunks = as_new(&[&a, &b, &c, &d]);
    let base_plan = plan_generation(
        None,
        &base_chunks,
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap();
    let base = manifest_of(&base_plan);
    base.validate().unwrap();

    // A, B, C', D: only the third chunk changed (same chunk_size boundaries)
    let c_prime = content(0xEE, CHUNK as usize);
    let new_chunks = as_new(&[&a, &b, &c_prime, &d]);
    let plan = plan_generation(
        Some(&base),
        &new_chunks,
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap();

    assert_eq!(plan.generation, 2);
    assert_eq!(plan.parent_generation, Some(1));
    assert_eq!(plan.size, 4 * CHUNK);
    assert_eq!(plan.reused, 3);
    assert_eq!(plan.new_chunks, 1);
    for index in [0_usize, 1, 3] {
        let chunk = &plan.chunks[index];
        assert_eq!(
            chunk.disposition,
            ChunkDisposition::ReusedBase { generation: 1 }
        );
        assert!(chunk.is_reused());
        assert_eq!(chunk.id, base.chunks[index].id);
    }
    let changed = &plan.chunks[2];
    assert_eq!(changed.disposition, ChunkDisposition::New);
    assert_ne!(changed.id, base.chunks[2].id);
    assert_ne!(changed.checksum, base.chunks[2].checksum);

    let manifest = manifest_of(&plan);
    manifest.validate().unwrap();
    assert_eq!(manifest.chunks[0].id, base.chunks[0].id);
    assert_eq!(manifest.chunks[1].id, base.chunks[1].id);
    assert_eq!(manifest.chunks[2].id, changed.id);
    assert_eq!(manifest.chunks[3].id, base.chunks[3].id);
    assert_eq!(manifest.parent_generation, Some(1));
}

#[test]
fn identical_content_reuses_everything_and_still_bumps_generation() {
    let a = content(0x01, CHUNK as usize);
    let b = content(0x02, 50);
    let base_chunks = as_new(&[&a, &b]);
    let base_plan = plan_generation(
        None,
        &base_chunks,
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap();
    let base = manifest_of(&base_plan);

    // writing the same bytes again is a new generation with all chunks reused
    let plan = plan_generation(
        Some(&base),
        &base_chunks,
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap();
    assert_eq!(plan.generation, 2);
    assert_eq!(plan.reused, 2);
    assert_eq!(plan.new_chunks, 0);
    assert!(
        plan.chunks
            .iter()
            .all(|chunk| chunk.disposition == ChunkDisposition::ReusedBase { generation: 1 })
    );
    manifest_of(&plan).validate().unwrap();
}

#[test]
fn chunk_size_change_makes_every_chunk_new() {
    let data = content(0x77, 4 * CHUNK as usize);
    // base: 4 MiB profile, four chunks
    let parts: Vec<&[u8]> = data.chunks(CHUNK as usize).collect();
    assert_eq!(parts.len(), 4);
    let base_chunks = as_new(&parts);
    let base_plan = plan_generation(
        None,
        &base_chunks,
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap();
    let base = manifest_of(&base_plan);
    base.validate().unwrap();

    // new: 8 MiB profile, two chunks over the same bytes
    let bigger: Vec<&[u8]> = data.chunks(2 * CHUNK as usize).collect();
    assert_eq!(bigger.len(), 2);
    let plan = plan_generation(
        Some(&base),
        &as_new(&bigger),
        &policy(8 * MIB as u64),
        Protection::Single,
        None,
        None,
    )
    .unwrap();
    assert_eq!(plan.reused, 0);
    assert_eq!(plan.new_chunks, 2);
    assert!(
        plan.chunks
            .iter()
            .all(|chunk| chunk.disposition == ChunkDisposition::New)
    );
    for chunk in &plan.chunks {
        let base_ids: Vec<_> = base.chunks.iter().map(|c| c.id.clone()).collect();
        assert!(
            !base_ids.contains(&chunk.id),
            "no id may leak across profiles"
        );
    }
    assert_eq!(plan.chunk_size, 8 * MIB as u64);
    let manifest = manifest_of(&plan);
    manifest.validate().unwrap();
    assert_eq!(manifest.size, base.size);
    assert_eq!(manifest.parent_generation, Some(1));
}

#[test]
fn protection_encoding_change_breaks_reuse_of_a_raw_chunk() {
    let a = content(0x31, CHUNK as usize);
    let base_chunks = as_new(&[&a]);
    let base = manifest_of(
        &plan_generation(
            None,
            &base_chunks,
            &policy(CHUNK),
            Protection::Single,
            None,
            None,
        )
        .unwrap(),
    );

    // single -> mirror-2 keeps the encoding raw: reuse still applies
    let mirror = plan_generation(
        Some(&base),
        &base_chunks,
        &policy(CHUNK),
        Protection::Mirror2,
        None,
        None,
    )
    .unwrap();
    assert_eq!(
        mirror.chunks[0].disposition,
        ChunkDisposition::ReusedBase { generation: 1 }
    );
    assert_eq!(mirror.chunks[0].encoding, ChunkEncoding::Raw);

    // single -> ec-4-2 changes the encoding: the chunk is new and EC-encoded
    let ec = plan_generation(
        Some(&base),
        &base_chunks,
        &policy(CHUNK),
        Protection::Ec42,
        None,
        None,
    )
    .unwrap();
    assert_eq!(ec.chunks[0].disposition, ChunkDisposition::New);
    assert_eq!(ec.chunks[0].encoding, ChunkEncoding::Ec42);
    assert_ne!(ec.chunks[0].id, base.chunks[0].id);
}

#[test]
fn base_manifest_is_validated_before_reuse() {
    let a = content(0x81, CHUNK as usize);
    let chunks = as_new(&[&a]);
    let mut base = manifest_of(
        &plan_generation(
            None,
            &chunks,
            &policy(CHUNK),
            Protection::Single,
            None,
            None,
        )
        .unwrap(),
    );
    base.chunks[0].index = 5;
    let error = plan_generation(
        Some(&base),
        &chunks,
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap_err();
    assert!(
        matches!(
            error,
            ChunkError::Manifest(ManifestError::ChunksNotContiguous {
                expected: 0,
                found: 5
            })
        ),
        "{error:?}"
    );
}

#[test]
fn reuse_detects_a_corrupt_base_anchor() {
    let a = content(0x91, CHUNK as usize);
    let chunks = as_new(&[&a]);
    let mut base = manifest_of(
        &plan_generation(
            None,
            &chunks,
            &policy(CHUNK),
            Protection::Single,
            None,
            None,
        )
        .unwrap(),
    );
    base.chunks[0].blocks_digest.bytes[0] ^= 0x01;
    base.validate().unwrap(); // anchor shape is fine, only the value lies
    let error = plan_generation(
        Some(&base),
        &chunks,
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap_err();
    match error {
        ChunkError::Integrity { what, .. } => {
            assert_eq!(what, "base chunk 0 blocks_digest anchor");
        }
        other => panic!("expected Integrity, got {other:?}"),
    }
}

#[test]
fn bad_layout_and_bounds_are_refused_before_planning() {
    let small = content(0x12, 10);
    let full = content(0x34, CHUNK as usize);

    // empty chunk inside a non-empty file
    let chunks = as_new(&[&full, &[]]);
    let error = plan_generation(
        None,
        &chunks,
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap_err();
    assert!(matches!(error, ChunkError::Chunking(_)), "{error:?}");
    assert!(error.to_string().contains("empty"), "{error}");

    // only the last chunk may be short
    let chunks = as_new(&[&small, &full]);
    let error = plan_generation(
        None,
        &chunks,
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap_err();
    assert!(matches!(error, ChunkError::Chunking(_)), "{error:?}");
    assert!(error.to_string().contains("only the last chunk"), "{error}");

    // a chunk larger than the profile
    let big = content(0x56, CHUNK as usize + 1);
    let chunks = as_new(&[&big]);
    let error = plan_generation(
        None,
        &chunks,
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap_err();
    assert!(matches!(error, ChunkError::Chunking(_)), "{error:?}");
    assert!(
        error.to_string().contains("larger than chunk_size"),
        "{error}"
    );

    // chunk size outside the five profiles
    let chunks = as_new(&[&full]);
    let error = plan_generation(
        None,
        &chunks,
        &policy(5 * MIB as u64),
        Protection::Single,
        None,
        None,
    )
    .unwrap_err();
    assert!(matches!(error, ChunkError::InvalidPolicy(_)), "{error:?}");
    assert!(error.to_string().contains("chunk_size"), "{error}");

    // chunk count over the manifest ceiling is checked before hashing content
    let empty: &[u8] = &[];
    let too_many = vec![NewChunk::new(empty); MAX_CHUNKS_PER_FILE as usize + 1];
    let error = plan_generation(
        None,
        &too_many,
        &policy(CHUNK),
        Protection::Single,
        None,
        None,
    )
    .unwrap_err();
    match error {
        ChunkError::Limit { what, limit, found } => {
            assert_eq!(what, "chunks per file");
            assert_eq!(limit, MAX_CHUNKS_PER_FILE as usize);
            assert_eq!(found, MAX_CHUNKS_PER_FILE as usize + 1);
        }
        other => panic!("expected Limit, got {other:?}"),
    }
}
