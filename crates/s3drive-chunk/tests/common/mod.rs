//! Shared fixtures for the generation planning tests.

#![allow(dead_code)]

use s3drive_chunk::{ChunkPolicy, FileRef, Manifest, NewChunk, PlannedGeneration};

pub const MIB: usize = 1 << 20;
pub const CHUNK: u64 = 4 * MIB as u64;

pub fn policy(chunk_size: u64) -> ChunkPolicy {
    ChunkPolicy {
        chunk_size,
        ..ChunkPolicy::default()
    }
}

pub fn file_ref() -> FileRef {
    FileRef::of_key("s3drive/data/video.mkv")
}

/// Cheap distinct content per seed (same seed -> same bytes).
pub fn content(seed: u8, len: usize) -> Vec<u8> {
    let mut bytes = vec![0u8; len];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = seed.wrapping_add((index % 251) as u8);
    }
    bytes
}

pub fn as_new<'a>(chunks: &[&'a [u8]]) -> Vec<NewChunk<'a>> {
    chunks.iter().map(|chunk| NewChunk::new(chunk)).collect()
}

pub fn manifest_of(plan: &PlannedGeneration) -> Manifest {
    plan.manifest(file_ref(), 1_765_000_000_000)
}
