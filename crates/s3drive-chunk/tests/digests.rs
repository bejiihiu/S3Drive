//! Digests: content SHA-256, 1 MiB block digests, anchor, wire conversions,
//! streaming, EC shard digests and every verification refusal.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{Cursor, ErrorKind, Read};

use proptest::prelude::*;
use s3drive_chunk::{
    ChunkEncoding, ChunkError, ChunkId, Digest32, MAX_CHUNK_SIZE, block_count,
    blocks_digest_anchor, checksum_wire, compute_block_digests, compute_chunk_digests,
    compute_chunk_digests_stream, digest_of_wire, ec_shard_digests, piece_checksum, shard_digest,
    shard_digests_of, verify_anchor, verify_block, verify_block_digest, verify_manifest_chunk,
    verify_piece_checksum,
};
use s3drive_core::{Checksum, ChecksumAlgorithm};
use sha2::{Digest as _, Sha256};

const MIB: usize = 1 << 20;

fn pattern(len: usize) -> Vec<u8> {
    let mut bytes = vec![0x5a_u8; len];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte ^= (index % 251) as u8;
    }
    bytes
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn hex(bytes: &[u8; 32]) -> String {
    Digest32::sha256(*bytes).to_hex()
}

#[test]
fn known_sha256_vector_and_wire_form() {
    let digests = compute_chunk_digests(b"abc").unwrap();
    assert_eq!(digests.size, 3);
    assert_eq!(
        digests.checksum.to_hex(),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
        digests.checksum_wire.to_string(),
        "SHA256:ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0="
    );
    assert_eq!(
        digests.checksum_wire.clone().algorithm(),
        ChecksumAlgorithm::Sha256
    );
    assert_eq!(digests.block_digests.len(), 1);
    assert_eq!(digests.block_digests[0], digests.checksum.bytes);
    assert_eq!(
        digests.blocks_digest,
        blocks_digest_anchor(&digests.block_digests)
    );
    assert_eq!(digests.block_count(), 1);
    assert_eq!(digests.block_digest(0), Some(&digests.block_digests[0]));
    assert_eq!(digests.block_digest(1), None);

    let record = digests.manifest_chunk(
        7,
        ChunkId::content_keyed(&[1; 32], b"abc"),
        ChunkEncoding::Raw,
    );
    assert_eq!(record.index, 7);
    assert_eq!(record.size, 3);
    assert_eq!(record.checksum, digests.checksum);
    assert_eq!(record.blocks_digest, digests.blocks_digest);
    assert_eq!(record.encoding, ChunkEncoding::Raw);
    assert!(record.matches_block_digests(&digests.block_digests));
}

#[test]
fn zero_bytes_is_refused_everywhere_a_chunk_digest_is_asked_for() {
    assert!(matches!(
        compute_chunk_digests(&[]).unwrap_err(),
        ChunkError::Chunking(_)
    ));
    assert!(matches!(
        compute_block_digests(&[]).unwrap_err(),
        ChunkError::Chunking(_)
    ));
    assert!(matches!(
        compute_chunk_digests_stream(Cursor::new(Vec::<u8>::new())).unwrap_err(),
        ChunkError::Chunking(_)
    ));
    assert!(matches!(
        ec_shard_digests(&[]).unwrap_err(),
        ChunkError::Chunking(_)
    ));
    assert_eq!(block_count(0), 0);
}

#[test]
fn over_64_mib_is_refused_without_hashing() {
    let too_big = vec![0u8; MAX_CHUNK_SIZE as usize + 1];
    let error = compute_chunk_digests(&too_big).unwrap_err();
    match error {
        ChunkError::TooLarge { what, bytes, limit } => {
            assert_eq!(what, "chunk");
            assert_eq!(bytes, MAX_CHUNK_SIZE + 1);
            assert_eq!(limit, MAX_CHUNK_SIZE);
        }
        other => panic!("expected TooLarge, got {other:?}"),
    }
    assert!(matches!(
        ec_shard_digests(&too_big).unwrap_err(),
        ChunkError::TooLarge { .. }
    ));
    // the anchor helper still anchors any list, including empty
    assert_eq!(blocks_digest_anchor(&[]), Digest32::sha256(sha256(&[])));
}

#[test]
fn block_digests_cover_1_mib_boundaries() {
    let cases = [
        (1_usize, 1_usize),
        (MIB - 1, 1),
        (MIB, 1),
        (MIB + 1, 2),
        (2 * MIB - 1, 2),
        (2 * MIB, 2),
        (2 * MIB + 5, 3),
    ];
    for (len, expected_blocks) in cases {
        let content = pattern(len);
        let digests = compute_chunk_digests(&content).unwrap();
        assert_eq!(digests.size as usize, len);
        assert_eq!(digests.block_digests.len(), expected_blocks, "len {len}");
        assert_eq!(block_count(digests.size), expected_blocks);
        for (index, digest) in digests.block_digests.iter().enumerate() {
            let start = index * MIB;
            let end = (start + MIB).min(len);
            assert_eq!(
                *digest,
                sha256(&content[start..end]),
                "len {len} block {index}"
            );
        }
        assert_eq!(digests.checksum.bytes, sha256(&content), "len {len}");
        assert_eq!(
            digests.blocks_digest,
            blocks_digest_anchor(&digests.block_digests),
            "len {len}"
        );
        assert_eq!(
            digests.blocks_digest.bytes,
            sha256(&digests.block_digests.concat())
        );
    }
}

#[test]
fn block_digests_are_independent_of_each_other() {
    let content = pattern(MIB + 17);
    let digests = compute_chunk_digests(&content).unwrap();
    assert_eq!(digests.block_digests.len(), 2);
    assert_ne!(digests.block_digests[0], digests.block_digests[1]);
    assert_eq!(digests.block_digests[1], sha256(&content[MIB..]));
}

#[test]
fn verify_block_accepts_each_block_and_rejects_geometry_or_bytes() {
    let content = pattern(MIB + 123);
    let digests = compute_chunk_digests(&content).unwrap();
    let chunk_size = digests.size;
    let blocks = &digests.block_digests;

    verify_block(chunk_size, 0, &content[..MIB], blocks).unwrap();
    verify_block(chunk_size, 1, &content[MIB..], blocks).unwrap();

    // same length, wrong bytes
    let mut lying = content[..MIB].to_vec();
    lying[7] ^= 0x01;
    let error = verify_block(chunk_size, 0, &lying, blocks).unwrap_err();
    match error {
        ChunkError::Integrity { what, .. } => assert_eq!(what, "block 0 digest"),
        other => panic!("expected Integrity, got {other:?}"),
    }

    // short and long bodies
    for body in [&content[..MIB - 1], &content[..MIB + 1]] {
        let error = verify_block(chunk_size, 0, body, blocks).unwrap_err();
        match error {
            ChunkError::Integrity { what, .. } => assert_eq!(what, "block 0 length"),
            other => panic!("expected Integrity, got {other:?}"),
        }
    }
    // the last block may be shorter, not longer
    let overflowing = vec![0u8; 124];
    let error = verify_block(chunk_size, 1, &overflowing, blocks).unwrap_err();
    assert!(matches!(error, ChunkError::Integrity { .. }));

    // out-of-range index
    let error = verify_block(chunk_size, 2, &content[..MIB], blocks).unwrap_err();
    match error {
        ChunkError::Integrity { what, .. } => assert_eq!(what, "block index"),
        other => panic!("expected Integrity, got {other:?}"),
    }
    // wrong digest list length
    let error = verify_block(chunk_size, 0, &content[..MIB], &blocks[..1]).unwrap_err();
    match error {
        ChunkError::Integrity { what, .. } => assert_eq!(what, "block digest count"),
        other => panic!("expected Integrity, got {other:?}"),
    }
    // a zero or oversized chunk size is a geometry refusal, not Integrity
    for bad in [0_u32, MAX_CHUNK_SIZE as u32 + 1] {
        assert!(matches!(
            verify_block(bad, 0, &content, &[]).unwrap_err(),
            ChunkError::Chunking(_)
        ));
    }
}

#[test]
fn verify_block_digest_checks_one_block() {
    let block = pattern(MIB);
    let expected = sha256(&block);
    verify_block_digest(&block, &expected).unwrap();
    let mut wrong = expected;
    wrong[0] ^= 0x80;
    let error = verify_block_digest(&block, &wrong).unwrap_err();
    match error {
        ChunkError::Integrity {
            what,
            expected: e,
            actual: a,
        } => {
            assert_eq!(what, "block digest");
            assert_eq!(e, hex(&wrong));
            assert_eq!(a, hex(&expected));
        }
        other => panic!("expected Integrity, got {other:?}"),
    }
}

#[test]
fn verify_anchor_compares_the_anchor_and_its_tag() {
    let content = pattern(MIB + 99);
    let digests = compute_chunk_digests(&content).unwrap();
    verify_anchor(&digests.blocks_digest, &digests.block_digests).unwrap();

    let mut wrong = digests.block_digests.clone();
    wrong[0][0] ^= 0x01;
    let error = verify_anchor(&digests.blocks_digest, &wrong).unwrap_err();
    match error {
        ChunkError::Integrity { what, .. } => assert_eq!(what, "blocks_digest anchor"),
        other => panic!("expected Integrity, got {other:?}"),
    }
    // wrong anchor
    let mut anchor = digests.blocks_digest;
    anchor.bytes[3] ^= 0x10;
    assert!(matches!(
        verify_anchor(&anchor, &digests.block_digests).unwrap_err(),
        ChunkError::Integrity { .. }
    ));
    // wrong algorithm tag
    let bad_tag = Digest32 {
        alg: 2,
        bytes: digests.blocks_digest.bytes,
    };
    let error = verify_anchor(&bad_tag, &digests.block_digests).unwrap_err();
    match error {
        ChunkError::Integrity { what, .. } => assert_eq!(what, "blocks_digest algorithm"),
        other => panic!("expected Integrity, got {other:?}"),
    }
}

#[test]
fn verify_manifest_chunk_passes_and_names_each_mismatch() {
    let content = pattern(MIB + 321);
    let digests = compute_chunk_digests(&content).unwrap();
    let id = ChunkId::content_keyed(&[9; 32], &content);
    let chunk = digests.manifest_chunk(3, id, ChunkEncoding::Ec42);
    let blocks = digests.block_digests.clone();
    verify_manifest_chunk(&content, &chunk, &blocks).unwrap();

    // wrong content, same length
    let mut lying = content.clone();
    lying[42] ^= 0x02;
    let error = verify_manifest_chunk(&lying, &chunk, &blocks).unwrap_err();
    match error {
        ChunkError::Integrity { what, .. } => assert_eq!(what, "chunk 3 checksum"),
        other => panic!("expected Integrity, got {other:?}"),
    }

    // wrong size declared / content length
    let mut wrong_size = chunk.clone();
    wrong_size.size -= 1;
    let error = verify_manifest_chunk(&content, &wrong_size, &blocks).unwrap_err();
    match error {
        ChunkError::Integrity { what, .. } => assert_eq!(what, "chunk 3 size"),
        other => panic!("expected Integrity, got {other:?}"),
    }

    // tampered checksum
    let mut wrong_checksum = chunk.clone();
    wrong_checksum.checksum.bytes[0] ^= 0x01;
    assert!(matches!(
        verify_manifest_chunk(&content, &wrong_checksum, &blocks).unwrap_err(),
        ChunkError::Integrity { .. }
    ));

    // tampered block digest list
    let mut wrong_blocks = blocks.clone();
    wrong_blocks[0][5] ^= 0x01;
    let error = verify_manifest_chunk(&content, &chunk, &wrong_blocks).unwrap_err();
    match error {
        ChunkError::Integrity { what, .. } => assert_eq!(what, "chunk 3 block 0 digest"),
        other => panic!("expected Integrity, got {other:?}"),
    }
    // wrong block digest count
    let error = verify_manifest_chunk(&content, &chunk, &blocks[..1]).unwrap_err();
    match error {
        ChunkError::Integrity { what, .. } => assert_eq!(what, "chunk 3 block digest count"),
        other => panic!("expected Integrity, got {other:?}"),
    }
    // tampered anchor
    let mut wrong_anchor = chunk.clone();
    wrong_anchor.blocks_digest.bytes[1] ^= 0x01;
    let error = verify_manifest_chunk(&content, &wrong_anchor, &blocks).unwrap_err();
    match error {
        ChunkError::Integrity { what, .. } => {
            assert_eq!(what, "chunk 3 blocks_digest anchor");
        }
        other => panic!("expected Integrity, got {other:?}"),
    }
    // zero-size chunk record
    let mut zero = chunk.clone();
    zero.size = 0;
    assert!(matches!(
        verify_manifest_chunk(&[], &zero, &[]).unwrap_err(),
        ChunkError::Integrity { .. }
    ));
}

#[test]
fn digests_verify_their_own_content() {
    let content = pattern(MIB + 7);
    let digests = compute_chunk_digests(&content).unwrap();
    digests.verify_content(&content).unwrap();

    let mut lying = content.clone();
    lying[0] ^= 0x01;
    assert!(matches!(
        digests.verify_content(&lying).unwrap_err(),
        ChunkError::Integrity { .. }
    ));
    let mut wrong_checksum = digests.clone();
    wrong_checksum.checksum.bytes[0] ^= 0x01;
    assert!(matches!(
        wrong_checksum.verify_content(&content).unwrap_err(),
        ChunkError::Integrity { what, .. } if what == "chunk checksum"
    ));
    let mut wrong_blocks = digests.clone();
    wrong_blocks.block_digests[0][0] ^= 0x01;
    assert!(matches!(
        wrong_blocks.verify_content(&content).unwrap_err(),
        ChunkError::Integrity { what, .. } if what == "chunk block digests"
    ));
    assert!(matches!(
        digests.verify_content(&content[..1]).unwrap_err(),
        ChunkError::Integrity { what, .. } if what == "chunk size"
    ));
}

#[test]
fn wire_helpers_round_trip_and_refuse_other_algorithms() {
    let digest = Digest32::sha256([7; 32]);
    let wire = checksum_wire(&digest).unwrap();
    assert_eq!(wire.clone().algorithm(), ChecksumAlgorithm::Sha256);
    assert_eq!(wire.value().len(), 44);
    assert_eq!(digest_of_wire(&wire).unwrap(), digest);

    let md5 = Checksum::from_digest(ChecksumAlgorithm::Md5, &[0u8; 16]).unwrap();
    let error = digest_of_wire(&md5).unwrap_err();
    assert!(matches!(error, ChunkError::Unsupported(_)), "{error:?}");
    assert!(error.to_string().contains("MD5"), "{error}");

    let wrong_tag = Digest32 {
        alg: 9,
        bytes: [0; 32],
    };
    assert!(matches!(
        checksum_wire(&wrong_tag).unwrap_err(),
        ChunkError::Unsupported(_)
    ));
}

#[test]
fn piece_checksums_are_sha256_wire_and_verify() {
    let piece = b"one ec shard or one raw chunk";
    let checksum = piece_checksum(piece).unwrap();
    assert_eq!(checksum.clone().algorithm(), ChecksumAlgorithm::Sha256);
    assert_eq!(checksum.hex().unwrap(), hex(&sha256(piece)));
    verify_piece_checksum(piece, &checksum).unwrap();
    let error = verify_piece_checksum(b"other bytes", &checksum).unwrap_err();
    match error {
        ChunkError::Integrity {
            what,
            expected,
            actual,
        } => {
            assert_eq!(what, "piece checksum");
            assert_eq!(expected, checksum.to_string());
            assert!(actual.starts_with("SHA256:"), "{actual}");
        }
        other => panic!("expected Integrity, got {other:?}"),
    }
    // an empty piece still has a well-defined digest
    assert_eq!(
        piece_checksum(&[]).unwrap().hex().unwrap(),
        hex(&sha256(&[]))
    );
}

#[test]
fn ec_shard_digests_match_the_encoded_shards() {
    for len in [1_usize, 2, 3, 7, 1000, 1001] {
        let content = pattern(len);
        let set = s3drive_erasure::encode(&content).unwrap();
        let digests = ec_shard_digests(&content).unwrap();
        assert_eq!(digests, shard_digests_of(&set));
        for (index, shard) in set.shards.iter().enumerate() {
            assert_eq!(digests[index], shard_digest(shard));
            assert_eq!(
                digests[index].bytes,
                sha256(shard),
                "len {len} shard {index}"
            );
            // each shard digest can become its piece wire checksum
            verify_piece_checksum(shard, &checksum_wire(&digests[index]).unwrap()).unwrap();
        }
        // data shards differ from the parity shards and from each other
        assert_ne!(digests[0], digests[1]);
        assert_ne!(digests[4], digests[5]);
        // deterministic
        assert_eq!(digests, ec_shard_digests(&content).unwrap());
    }
}

#[test]
fn ec_shard_digests_refuse_over_64_mib() {
    let too_big = vec![0u8; MAX_CHUNK_SIZE as usize + 1];
    assert!(matches!(
        ec_shard_digests(&too_big).unwrap_err(),
        ChunkError::TooLarge { .. }
    ));
}

struct Choppy {
    source: Vec<u8>,
    position: usize,
    step: usize,
    interrupted: bool,
}

impl Read for Choppy {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if !self.interrupted {
            self.interrupted = true;
            return Err(std::io::Error::new(ErrorKind::Interrupted, "again"));
        }
        if self.position >= self.source.len() {
            return Ok(0);
        }
        let take = self
            .step
            .min(buf.len())
            .min(self.source.len() - self.position);
        buf[..take].copy_from_slice(&self.source[self.position..self.position + take]);
        self.position += take;
        Ok(take)
    }
}

struct Repeat {
    remaining: u64,
    byte: u8,
}

impl Read for Repeat {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.remaining == 0 {
            return Ok(0);
        }
        let take = (buf.len() as u64).min(self.remaining) as usize;
        buf[..take].fill(self.byte);
        self.remaining -= take as u64;
        Ok(take)
    }
}

#[test]
fn streaming_digests_match_the_slice_and_tolerate_short_reads() {
    let content = pattern(MIB + 4321);
    let expected = compute_chunk_digests(&content).unwrap();
    let reader = Choppy {
        source: content.clone(),
        position: 0,
        step: 1237,
        interrupted: false,
    };
    let streamed = compute_chunk_digests_stream(reader).unwrap();
    assert_eq!(streamed, expected);
    assert_eq!(
        compute_chunk_digests_stream(Cursor::new(content)).unwrap(),
        expected
    );
}

#[test]
fn streaming_digests_surface_reader_errors() {
    struct Failing;
    impl Read for Failing {
        fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("boom"))
        }
    }
    let error = compute_chunk_digests_stream(Failing).unwrap_err();
    assert!(matches!(error, ChunkError::Io(_)), "{error:?}");
    assert!(error.to_string().contains("boom"), "{error}");
}

#[test]
fn streaming_accepts_exactly_64_mib_and_refuses_one_byte_more() {
    let at_cap = compute_chunk_digests_stream(Repeat {
        remaining: MAX_CHUNK_SIZE,
        byte: 0xab,
    })
    .unwrap();
    assert_eq!(u64::from(at_cap.size), MAX_CHUNK_SIZE);
    assert_eq!(at_cap.block_digests.len(), 64);
    assert_eq!(at_cap.block_digests[63], sha256(&[0xab; MIB]));
    assert_eq!(
        at_cap.blocks_digest,
        blocks_digest_anchor(&at_cap.block_digests)
    );

    let error = compute_chunk_digests_stream(Repeat {
        remaining: MAX_CHUNK_SIZE + 1,
        byte: 0xab,
    })
    .unwrap_err();
    match error {
        ChunkError::TooLarge { what, limit, bytes } => {
            assert_eq!(what, "chunk");
            assert_eq!(limit, MAX_CHUNK_SIZE);
            assert!(bytes > MAX_CHUNK_SIZE);
        }
        other => panic!("expected TooLarge, got {other:?}"),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn digests_are_consistent_for_any_small_content(bytes in prop::collection::vec(any::<u8>(), 1..=5000)) {
        let digests = compute_chunk_digests(&bytes).unwrap();
        let expected_blocks = bytes.len().div_ceil(MIB);
        prop_assert_eq!(digests.block_digests.len(), expected_blocks);
        prop_assert_eq!(digests.checksum.bytes, sha256(&bytes));
        prop_assert_eq!(digests.blocks_digest, blocks_digest_anchor(&digests.block_digests));
        prop_assert_eq!(
            checksum_wire(&digests.checksum).unwrap(),
            digests.checksum_wire.clone()
        );
        prop_assert_eq!(
            digest_of_wire(&digests.checksum_wire).unwrap(),
            digests.checksum
        );
        digests.verify_content(&bytes).unwrap();
        verify_block(digests.size, 0, &bytes, &digests.block_digests).unwrap();
        verify_block(digests.size, 1, &bytes, &digests.block_digests).unwrap_err();
        prop_assert_eq!(
            compute_chunk_digests_stream(&bytes[..]).unwrap(),
            digests.clone()
        );
        prop_assert_eq!(
            piece_checksum(&bytes).unwrap(),
            checksum_wire(&digests.checksum).unwrap()
        );
    }
}
