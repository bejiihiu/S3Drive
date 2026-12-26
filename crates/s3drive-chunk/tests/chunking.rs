//! Chunking: geometry, zero-byte and small files, limits, zero-copy splits
//! and the streaming splitter.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{Cursor, ErrorKind, Read};

use bytes::Bytes;
use proptest::prelude::*;
use s3drive_chunk::{
    ALLOWED_CHUNK_SIZES, ChunkError, ChunkSplitter, MAX_CHUNKS_PER_FILE, plan_chunks, split_bytes,
    split_slice,
};

const MIB: u64 = 1 << 20;
const CHUNK: u64 = 4 * MIB;

fn data(len: usize) -> Vec<u8> {
    (0..len).map(|index| (index % 251) as u8).collect()
}

#[test]
fn zero_byte_file_has_no_chunks() {
    let plan = plan_chunks(0, CHUNK).unwrap();
    assert_eq!(plan.len(), 0);
    assert!(plan.is_empty());
    assert_eq!(plan.file_size(), 0);
    assert_eq!(plan.spans().count(), 0);
    assert!(plan.span(0).is_none());
    assert!(split_slice(&[], CHUNK).unwrap().is_empty());
    assert!(split_bytes(&Bytes::new(), CHUNK).unwrap().is_empty());
}

#[test]
fn small_file_is_one_chunk() {
    for size in [1_u64, 2, 17, 4096, CHUNK - 1, CHUNK] {
        let plan = plan_chunks(size, CHUNK).unwrap();
        assert_eq!(plan.len(), 1, "size {size}");
        let span = plan.span(0).unwrap();
        assert_eq!(span.index, 0);
        assert_eq!(span.offset, 0);
        assert_eq!(u64::from(span.size), size);
        assert!(plan.span(1).is_none());
    }
}

#[test]
fn last_chunk_is_shorter_and_everything_before_is_full() {
    let cases = [
        (CHUNK + 1, vec![CHUNK as u32, 1]),
        (2 * CHUNK, vec![CHUNK as u32, CHUNK as u32]),
        (2 * CHUNK + 1, vec![CHUNK as u32, CHUNK as u32, 1]),
        (
            3 * CHUNK + 12345,
            vec![CHUNK as u32, CHUNK as u32, CHUNK as u32, 12345],
        ),
    ];
    for (size, expected) in cases {
        let plan = plan_chunks(size, CHUNK).unwrap();
        let spans: Vec<_> = plan.spans().collect();
        assert_eq!(plan.len(), expected.len() as u64, "size {size}");
        assert_eq!(
            spans.iter().map(|span| span.size).collect::<Vec<_>>(),
            expected,
            "size {size}"
        );
        let mut offset = 0_u64;
        for (index, span) in spans.iter().enumerate() {
            assert_eq!(span.index, index as u64);
            assert_eq!(span.offset, offset);
            offset += u64::from(span.size);
        }
        assert_eq!(offset, size);
    }
}

#[test]
fn every_profile_splits_the_same_way() {
    for chunk_size in ALLOWED_CHUNK_SIZES {
        for size in [
            0_u64,
            1,
            chunk_size - 1,
            chunk_size,
            chunk_size + 1,
            3 * chunk_size + 7,
        ] {
            let plan = plan_chunks(size, chunk_size).unwrap();
            let expected_count = size.div_ceil(chunk_size);
            assert_eq!(plan.len(), expected_count, "{chunk_size}/{size}");
            let spans: Vec<_> = plan.spans().collect();
            assert_eq!(spans.len() as u64, expected_count);
            let mut total = 0_u64;
            for (index, span) in spans.iter().enumerate() {
                assert_eq!(span.index, index as u64);
                assert_eq!(span.offset, total);
                if index + 1 < spans.len() {
                    assert_eq!(u64::from(span.size), chunk_size);
                } else {
                    assert!(u64::from(span.size) <= chunk_size);
                    assert!(u64::from(span.size) > 0);
                    if size > 0 {
                        let rest = size - total;
                        assert_eq!(u64::from(span.size), rest);
                    }
                }
                total += u64::from(span.size);
            }
            assert_eq!(total, size);
            assert_eq!(plan.spans().len(), spans.len());
        }
    }
}

#[test]
fn bad_chunk_sizes_are_refused() {
    for bad in [
        0,
        1,
        MIB,
        2 * MIB,
        4 * MIB - 1,
        5 * MIB,
        64 * MIB + 1,
        u64::MAX,
    ] {
        let error = plan_chunks(100, bad).unwrap_err();
        assert!(
            matches!(error, ChunkError::InvalidPolicy(_)),
            "{bad}: {error:?}"
        );
        assert!(error.to_string().contains("chunk_size"), "{error}");
        assert!(split_slice(&[1, 2, 3], bad).is_err());
        assert!(ChunkSplitter::new(Cursor::new(vec![1, 2, 3]), bad).is_err());
    }
}

#[test]
fn chunk_count_limit_is_checked_without_overflow() {
    let max_file = CHUNK * u64::from(MAX_CHUNKS_PER_FILE);
    let plan = plan_chunks(max_file, CHUNK).unwrap();
    assert_eq!(plan.len(), u64::from(MAX_CHUNKS_PER_FILE));
    let last = plan.span(u64::from(MAX_CHUNKS_PER_FILE) - 1).unwrap();
    assert_eq!(u64::from(last.size), CHUNK);

    let error = plan_chunks(max_file + 1, CHUNK).unwrap_err();
    match error {
        ChunkError::Limit { what, limit, found } => {
            assert_eq!(what, "chunks per file");
            assert_eq!(limit, MAX_CHUNKS_PER_FILE as usize);
            assert_eq!(found, MAX_CHUNKS_PER_FILE as usize + 1);
        }
        other => panic!("expected Limit, got {other:?}"),
    }
    for huge in [max_file + CHUNK, u64::MAX] {
        assert!(matches!(
            plan_chunks(huge, CHUNK).unwrap_err(),
            ChunkError::Limit { .. }
        ));
    }
    for chunk_size in ALLOWED_CHUNK_SIZES {
        let max_file = chunk_size * u64::from(MAX_CHUNKS_PER_FILE);
        assert_eq!(
            plan_chunks(max_file, chunk_size).unwrap().len(),
            u64::from(MAX_CHUNKS_PER_FILE)
        );
        assert!(plan_chunks(max_file + 1, chunk_size).is_err());
    }
}

#[test]
fn split_slice_returns_zero_copy_views() {
    let bytes = data(CHUNK as usize + 123);
    let chunks = split_slice(&bytes, CHUNK).unwrap();
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].len(), CHUNK as usize);
    assert_eq!(chunks[1].len(), 123);
    assert_eq!(chunks[0].as_ptr(), bytes.as_ptr());
    assert_eq!(
        chunks[1].as_ptr(),
        bytes.as_ptr().wrapping_add(CHUNK as usize)
    );
    let joined: Vec<u8> = chunks
        .iter()
        .flat_map(|chunk| chunk.iter().copied())
        .collect();
    assert_eq!(joined, bytes);
    assert!(split_slice(&bytes, CHUNK).unwrap()[1] == &bytes[CHUNK as usize..]);
}

#[test]
fn split_bytes_is_zero_copy_and_joins_back() {
    let original = data(CHUNK as usize + 999);
    let shared = Bytes::from(original.clone());
    let chunks = split_bytes(&shared, CHUNK).unwrap();
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].len(), CHUNK as usize);
    assert_eq!(chunks[1].len(), 999);
    assert_eq!(chunks[0].as_ptr(), shared.as_ptr());
    assert_eq!(
        chunks[1].as_ptr(),
        shared.as_ptr().wrapping_add(CHUNK as usize)
    );
    let joined: Vec<u8> = chunks
        .iter()
        .flat_map(|chunk| chunk.iter().copied())
        .collect();
    assert_eq!(joined, original);
}

#[test]
fn split_bytes_on_zero_and_small_buffers() {
    assert!(split_bytes(&Bytes::new(), CHUNK).unwrap().is_empty());
    let small = Bytes::from_static(b"hello");
    let chunks = split_bytes(&small, CHUNK).unwrap();
    assert_eq!(chunks, vec![Bytes::from_static(b"hello")]);
}

/// A reader that hands out at most `step` bytes per call and interrupts once.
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
            return Err(std::io::Error::new(ErrorKind::Interrupted, "try again"));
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

#[test]
fn splitter_streams_chunks_with_short_reads() {
    let source = data(CHUNK as usize + 700);
    let reader = Choppy {
        source: source.clone(),
        position: 0,
        step: 7919, // prime, forces many short reads
        interrupted: false,
    };
    let mut splitter = ChunkSplitter::new(reader, CHUNK).unwrap();
    let first = splitter.next_chunk().unwrap().unwrap();
    assert_eq!(first.len(), CHUNK as usize);
    let second = splitter.next_chunk().unwrap().unwrap();
    assert_eq!(second.len(), 700);
    assert!(splitter.next_chunk().unwrap().is_none());
    assert!(splitter.next_chunk().unwrap().is_none());
    assert_eq!(splitter.produced(), 2);

    let mut joined = Vec::with_capacity(source.len());
    joined.extend_from_slice(&first);
    joined.extend_from_slice(&second);
    assert_eq!(joined, source);
}

#[test]
fn splitter_handles_exact_boundary_and_empty_stream() {
    let source = data(CHUNK as usize);
    let mut splitter = ChunkSplitter::new(Cursor::new(source.clone()), CHUNK).unwrap();
    let chunk = splitter.next_chunk().unwrap().unwrap();
    assert_eq!(chunk.len(), CHUNK as usize);
    assert!(splitter.next_chunk().unwrap().is_none());
    assert_eq!(splitter.produced(), 1);
    assert_eq!(chunk.as_ref(), source.as_slice());

    let mut empty = ChunkSplitter::new(Cursor::new(Vec::<u8>::new()), CHUNK).unwrap();
    assert!(empty.next_chunk().unwrap().is_none());
    assert_eq!(empty.produced(), 0);
}

#[test]
fn splitter_iterator_yields_the_same_chunks() {
    let source = data(CHUNK as usize + 5);
    let splitter = ChunkSplitter::new(Cursor::new(source.clone()), CHUNK).unwrap();
    let chunks: Vec<Bytes> = splitter.map(Result::unwrap).collect();
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].len(), CHUNK as usize);
    assert_eq!(chunks[1].len(), 5);
}

#[test]
fn splitter_reports_reader_errors_as_io() {
    struct Failing;
    impl Read for Failing {
        fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("disk exploded"))
        }
    }
    let mut splitter = ChunkSplitter::new(Failing, CHUNK).unwrap();
    let error = splitter.next_chunk().unwrap_err();
    assert!(matches!(error, ChunkError::Io(_)), "{error:?}");
    assert!(error.to_string().contains("disk exploded"), "{error}");
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn plan_always_tiles_the_file(size in any::<u64>(), profile in 0usize..5) {
        let chunk_size = ALLOWED_CHUNK_SIZES[profile];
        let count = if size == 0 { 0 } else { size.div_ceil(chunk_size) };
        match plan_chunks(size, chunk_size) {
            Ok(plan) => {
                prop_assert!(count <= u64::from(MAX_CHUNKS_PER_FILE));
                prop_assert_eq!(plan.len(), count);
                let spans: Vec<_> = plan.spans().collect();
                prop_assert_eq!(spans.len() as u64, count);
                let mut offset = 0_u64;
                for (index, span) in spans.iter().enumerate() {
                    prop_assert_eq!(span.index, index as u64);
                    prop_assert_eq!(span.offset, offset);
                    prop_assert!(u64::from(span.size) > 0);
                    prop_assert!(u64::from(span.size) <= chunk_size);
                    if index + 1 < spans.len() {
                        prop_assert_eq!(u64::from(span.size), chunk_size);
                    }
                    offset += u64::from(span.size);
                }
                prop_assert_eq!(offset, size);
                prop_assert_eq!(plan.span(count), None);
            }
            Err(ChunkError::Limit { .. }) => {
                prop_assert!(count > u64::from(MAX_CHUNKS_PER_FILE));
            }
            Err(other) => prop_assert!(false, "unexpected error: {other:?}"),
        }
    }

    #[test]
    fn split_slice_joins_back_to_the_input(
        len in prop_oneof![0usize..=8192, (4usize << 20)..=(4usize << 20) + 4096],
    ) {
        let mut bytes = vec![0x5a_u8; len];
        if len > 0 {
            bytes[len - 1] = 0x3c;
        }
        let chunks = split_slice(&bytes, CHUNK).unwrap();
        let joined: Vec<u8> = chunks.iter().flat_map(|chunk| chunk.iter().copied()).collect();
        prop_assert_eq!(joined, bytes);
    }
}
