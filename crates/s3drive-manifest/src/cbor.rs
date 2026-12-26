//! Canonical CBOR codec for manifest format 1.
//!
//! Nothing here trusts its input: the byte cap is checked before parsing, the
//! format version is peeked first so a future manifest is refused by version
//! rather than by an unknown field, then the strict struct is parsed and
//! re-encoded, and any byte difference is [`ManifestError::NonCanonical`].
//!
//! Field order on the wire is RFC 8949 §4.2.1 map-key order (bytewise
//! lexicographic order of the encoded keys; all keys are short text strings, so
//! that is length first, then bytes). ciborium 0.2.2 writes shortest integers
//! and definite lengths, so with this order the encoding is deterministic
//! without needing (or having) a canonical map sorter.

use std::fmt;

use ciborium::tag::{Captured, Required};
use ciborium::value::Value;
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::ManifestError;
use crate::{
    ChunkEncoding, ChunkId, Digest32, FileRef, MANIFEST_FORMAT_VERSION, Manifest, ManifestChunk,
};

/// Peeked first: a future format may add, remove or reorder fields freely.
#[derive(Deserialize)]
struct FormatProbe {
    format: u32,
}

/// Raw bytes that must arrive as a CBOR byte string (never as a text string
/// or an array of small integers).
struct ByteString(Vec<u8>);

impl Serialize for ByteString {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for ByteString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ByteStringVisitor;

        impl Visitor<'_> for ByteStringVisitor {
            type Value = ByteString;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a CBOR byte string")
            }

            fn visit_bytes<E: de::Error>(self, bytes: &[u8]) -> Result<Self::Value, E> {
                Ok(ByteString(bytes.to_vec()))
            }

            fn visit_byte_buf<E: de::Error>(self, bytes: Vec<u8>) -> Result<Self::Value, E> {
                Ok(ByteString(bytes))
            }
        }

        deserializer.deserialize_byte_buf(ByteStringVisitor)
    }
}

/// `Digest32` on the wire: a two-element array `[alg, bstr(32)]` — the
/// algorithm tag next to the raw digest bytes.
#[derive(Serialize, Deserialize)]
struct DigestWire(u8, ByteString);

/// `ChunkEncoding` on the wire: CBOR tag 0 (raw) or 1 (`ec-4-2`) around null.
struct EncodingWire(ChunkEncoding);

impl Serialize for EncodingWire {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            ChunkEncoding::Raw => Required::<(), 0>(()).serialize(serializer),
            ChunkEncoding::Ec42 => Required::<(), 1>(()).serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for EncodingWire {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let Captured(tag, ()) = Captured::<()>::deserialize(deserializer)?;
        match tag {
            Some(0) => Ok(EncodingWire(ChunkEncoding::Raw)),
            Some(1) => Ok(EncodingWire(ChunkEncoding::Ec42)),
            Some(other) => Err(de::Error::custom(format!(
                "unknown chunk encoding tag {other}"
            ))),
            None => Err(de::Error::custom(
                "chunk encoding must carry a CBOR tag (0 = raw, 1 = ec-4-2)",
            )),
        }
    }
}

/// One chunk, fields in RFC 8949 map-key order: id, size, index, checksum,
/// encoding, blocks_digest.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ManifestChunkWire {
    id: ByteString,
    size: u32,
    index: u64,
    checksum: DigestWire,
    encoding: EncodingWire,
    blocks_digest: DigestWire,
}

/// Whole manifest, fields in RFC 8949 map-key order: enc, size, chunks,
/// format, file_ref, block_size, chunk_size, generation, created_at_ms,
/// parent_generation.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ManifestWire {
    enc: Option<Value>,
    size: u64,
    chunks: Vec<ManifestChunkWire>,
    format: u32,
    file_ref: String,
    block_size: u32,
    chunk_size: u64,
    generation: u64,
    created_at_ms: i64,
    parent_generation: Option<u64>,
}

impl ManifestChunkWire {
    fn from_chunk(chunk: &ManifestChunk) -> Self {
        Self {
            id: ByteString(chunk.id.as_bytes().to_vec()),
            size: chunk.size,
            index: chunk.index,
            checksum: DigestWire(
                chunk.checksum.alg,
                ByteString(chunk.checksum.bytes.to_vec()),
            ),
            encoding: EncodingWire(chunk.encoding),
            blocks_digest: DigestWire(
                chunk.blocks_digest.alg,
                ByteString(chunk.blocks_digest.bytes.to_vec()),
            ),
        }
    }

    fn into_chunk(self) -> Result<ManifestChunk, ManifestError> {
        let index = self.index;
        let id = chunk_id_from_bytes(self.id.0)?;
        let checksum = digest_from(self.checksum, index, DigestKind::Checksum)?;
        let blocks_digest = digest_from(self.blocks_digest, index, DigestKind::Block)?;
        Ok(ManifestChunk {
            index,
            id,
            size: self.size,
            checksum,
            encoding: self.encoding.0,
            blocks_digest,
        })
    }
}

impl ManifestWire {
    fn from_manifest(manifest: &Manifest) -> Self {
        Self {
            enc: None,
            size: manifest.size,
            chunks: manifest
                .chunks
                .iter()
                .map(ManifestChunkWire::from_chunk)
                .collect(),
            format: manifest.format,
            file_ref: manifest.file_ref.as_str().to_owned(),
            block_size: manifest.block_size,
            chunk_size: manifest.chunk_size,
            generation: manifest.generation,
            created_at_ms: manifest.created_at_ms,
            parent_generation: manifest.parent_generation,
        }
    }

    fn into_manifest(self) -> Result<Manifest, ManifestError> {
        check_format(self.format)?;
        if self.enc.is_some() {
            return Err(ManifestError::UnsupportedEncryption);
        }
        let file_ref = FileRef::parse(&self.file_ref)?;
        let mut chunks = Vec::with_capacity(self.chunks.len());
        for chunk in self.chunks {
            chunks.push(chunk.into_chunk()?);
        }
        Ok(Manifest {
            format: self.format,
            file_ref,
            generation: self.generation,
            parent_generation: self.parent_generation,
            size: self.size,
            chunk_size: self.chunk_size,
            block_size: self.block_size,
            chunks,
            created_at_ms: self.created_at_ms,
            enc: None,
        })
    }
}

enum DigestKind {
    Checksum,
    Block,
}

fn digest_from(
    wire: DigestWire,
    chunk_index: u64,
    kind: DigestKind,
) -> Result<Digest32, ManifestError> {
    let len = wire.1.0.len();
    let bytes: [u8; 32] = wire.1.0.try_into().map_err(|_| {
        let reason = format!("digest is {len} bytes, expected 32");
        match kind {
            DigestKind::Checksum => ManifestError::BadChecksumShape {
                chunk_index,
                reason,
            },
            DigestKind::Block => ManifestError::BadBlockDigest {
                chunk_index,
                reason,
            },
        }
    })?;
    Ok(Digest32 { alg: wire.0, bytes })
}

fn chunk_id_from_bytes(bytes: Vec<u8>) -> Result<ChunkId, ManifestError> {
    let len = bytes.len();
    let bytes: [u8; 32] = bytes.try_into().map_err(|_| ManifestError::InvalidId {
        what: "chunk id",
        value: format!("{len} bytes, expected 32"),
    })?;
    Ok(ChunkId::from_bytes(bytes))
}

pub(crate) fn check_format(found: u32) -> Result<(), ManifestError> {
    if found > MANIFEST_FORMAT_VERSION {
        return Err(ManifestError::FormatTooNew {
            found,
            supported: MANIFEST_FORMAT_VERSION,
        });
    }
    if found != MANIFEST_FORMAT_VERSION {
        return Err(ManifestError::Malformed(format!(
            "unsupported manifest format {found}: this build reads format {MANIFEST_FORMAT_VERSION}"
        )));
    }
    Ok(())
}

fn to_cbor<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, ManifestError> {
    let mut out = Vec::new();
    ciborium::into_writer(value, &mut out)
        .map_err(|error| ManifestError::Malformed(format!("cannot encode manifest: {error}")))?;
    Ok(out)
}

pub(crate) fn encode(manifest: &Manifest, max_bytes: usize) -> Result<Vec<u8>, ManifestError> {
    manifest.validate()?;
    let wire = ManifestWire::from_manifest(manifest);
    let bytes = to_cbor(&wire)?;
    if bytes.len() > max_bytes {
        return Err(ManifestError::TooLarge {
            bytes: bytes.len(),
            limit: max_bytes,
        });
    }
    Ok(bytes)
}

pub(crate) fn decode(bytes: &[u8], max_bytes: usize) -> Result<Manifest, ManifestError> {
    if bytes.len() > max_bytes {
        return Err(ManifestError::TooLarge {
            bytes: bytes.len(),
            limit: max_bytes,
        });
    }
    let probe: FormatProbe = ciborium::from_reader(bytes)
        .map_err(|error| ManifestError::Malformed(format!("cannot read manifest: {error}")))?;
    check_format(probe.format)?;
    let wire: ManifestWire = ciborium::from_reader(bytes)
        .map_err(|error| ManifestError::Malformed(format!("cannot read manifest: {error}")))?;
    let canonical = to_cbor(&wire)?;
    if canonical.as_slice() != bytes {
        return Err(ManifestError::NonCanonical);
    }
    let manifest = wire.into_manifest()?;
    manifest.validate()?;
    Ok(manifest)
}
