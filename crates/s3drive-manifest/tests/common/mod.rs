//! Shared fixtures for the manifest integration tests.

#![allow(dead_code)]

use ciborium::Value;
use s3drive_manifest::{
    ChunkEncoding, ChunkId, Digest32, FileRef, Manifest, ManifestChunk, ManifestError,
};

pub const MIB: u64 = 1 << 20;

/// One SHA-256 digest filled with `seed`; good enough as a stand-in digest.
pub fn digest(seed: u8) -> Digest32 {
    Digest32::sha256([seed; 32])
}

/// One chunk at `index`, sized `size`, with deterministic id/checksums.
pub fn chunk(index: u64, size: u32) -> ManifestChunk {
    let id_material = format!("chunk-{index}");
    ManifestChunk {
        index,
        id: ChunkId::content_keyed(&[0x42; 32], id_material.as_bytes()),
        size,
        checksum: digest(0x10 + index as u8),
        encoding: if index.is_multiple_of(2) {
            ChunkEncoding::Raw
        } else {
            ChunkEncoding::Ec42
        },
        blocks_digest: digest(0x20 + index as u8),
    }
}

/// A two-chunk manifest over a 4 MiB profile: one full chunk and one short
/// tail chunk, generation 3 with a parent, `enc: null`.
pub fn sample_manifest() -> Manifest {
    let first = 4 * MIB as u32;
    let last = 1234_u32;
    Manifest {
        format: 1,
        file_ref: FileRef::of_key("s3drive/data/hello.bin"),
        generation: 3,
        parent_generation: Some(2),
        size: u64::from(first) + u64::from(last),
        chunk_size: 4 * MIB,
        block_size: 1 << 20,
        chunks: vec![chunk(0, first), chunk(1, last)],
        created_at_ms: 1_765_000_000_000,
        enc: None,
    }
}

/// The zero-byte file shape: `size: 0` and no chunks.
pub fn empty_manifest() -> Manifest {
    Manifest {
        format: 1,
        file_ref: FileRef::of_key("s3drive/data/empty.bin"),
        generation: 1,
        parent_generation: None,
        size: 0,
        chunk_size: 16 * MIB,
        block_size: 1 << 20,
        chunks: Vec::new(),
        created_at_ms: 0,
        enc: None,
    }
}

/// A one-chunk manifest whose single (also last) chunk is shorter than the
/// profile, the shape every file `<= chunk_size` has.
pub fn single_short_manifest() -> Manifest {
    Manifest {
        format: 1,
        file_ref: FileRef::of_key("s3drive/data/note.txt"),
        generation: 1,
        parent_generation: None,
        size: 123,
        chunk_size: 16 * MIB,
        block_size: 1 << 20,
        chunks: vec![chunk(0, 123)],
        created_at_ms: 1_700_000_000_001,
        enc: None,
    }
}

/// Lowercase hex of arbitrary bytes, for assertions.
pub fn to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Canonical bytes of a manifest, decoded into a `Value` so a test can change
/// one field while keeping key order and minimal encodings (the way an attacker
/// would build a still-canonical hostile manifest).
pub fn manifest_value(manifest: &Manifest) -> Value {
    let bytes = manifest.encode(1 << 20).unwrap();
    let value: Value = ciborium::from_reader(bytes.as_slice()).unwrap();
    let again = encode_value(&value);
    assert_eq!(again, bytes, "Value roundtrip must keep canonical bytes");
    value
}

pub fn encode_value(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    ciborium::into_writer(value, &mut out).unwrap();
    out
}

pub fn field<'a>(value: &'a Value, key: &str) -> &'a Value {
    let Value::Map(entries) = value else {
        panic!("expected a CBOR map");
    };
    entries
        .iter()
        .find(|(k, _)| k.as_text() == Some(key))
        .map(|(_, v)| v)
        .unwrap_or_else(|| panic!("field {key} missing"))
}

pub fn field_mut<'a>(value: &'a mut Value, key: &str) -> &'a mut Value {
    let Value::Map(entries) = value else {
        panic!("expected a CBOR map");
    };
    entries
        .iter_mut()
        .find(|(k, _)| k.as_text() == Some(key))
        .map(|(_, v)| v)
        .unwrap_or_else(|| panic!("field {key} missing"))
}

pub fn chunks_mut(value: &mut Value) -> &mut Vec<Value> {
    let chunks = field_mut(value, "chunks");
    let Value::Array(items) = chunks else {
        panic!("chunks must be an array");
    };
    items
}

pub fn first_chunk_mut(value: &mut Value) -> &mut Value {
    &mut chunks_mut(value)[0]
}

pub fn decode_change(
    manifest: &Manifest,
    mutate: impl FnOnce(&mut Value),
) -> Result<Manifest, ManifestError> {
    let mut value = manifest_value(manifest);
    mutate(&mut value);
    Manifest::decode(&encode_value(&value), 1 << 20)
}

pub fn decode_spliced(bytes: &[u8], needle: &[u8], replacement: &[u8]) -> Vec<u8> {
    let position = bytes
        .windows(needle.len())
        .position(|window| window == needle)
        .unwrap_or_else(|| panic!("pattern {needle:?} not found"));
    let mut out = Vec::with_capacity(bytes.len() - needle.len() + replacement.len());
    out.extend_from_slice(&bytes[..position]);
    out.extend_from_slice(replacement);
    out.extend_from_slice(&bytes[position + needle.len()..]);
    out
}
