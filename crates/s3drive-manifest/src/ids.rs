//! Closed identifiers and the lowercase-hex codec they share.
//!
//! No identifier from the outside world ever becomes a key or a file name by
//! itself: it is parsed here first, and only exactly 64 lowercase hex
//! characters get through.

use std::fmt;
use std::str::FromStr;

use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize, Serializer};

use crate::error::ManifestError;

/// Characters in a 32-byte id in hex.
const HEX32_LEN: usize = 64;
/// How much of a bad value an error message repeats back.
const PREVIEW_MAX: usize = 72;

/// Lowercase hex of 32 bytes (64 characters, no allocation tricks).
pub(crate) fn hex32_to_string(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(HEX32_LEN);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Parse exactly 64 lowercase hex characters into 32 bytes.
pub(crate) fn parse_hex32(value: &str, what: &'static str) -> Result<[u8; 32], ManifestError> {
    let bytes = value.as_bytes();
    if bytes.len() != HEX32_LEN {
        return Err(invalid(what, value));
    }
    let mut out = [0u8; 32];
    let (pairs, _) = bytes.as_chunks::<2>();
    for (slot, pair) in out.iter_mut().zip(pairs) {
        let hi = lower_nibble(pair[0]).ok_or_else(|| invalid(what, value))?;
        let lo = lower_nibble(pair[1]).ok_or_else(|| invalid(what, value))?;
        *slot = (hi << 4) | lo;
    }
    Ok(out)
}

/// Check that a string is 64 lowercase hex characters.
pub(crate) fn validate_lower_hex64(value: &str, what: &'static str) -> Result<(), ManifestError> {
    parse_hex32(value, what).map(|_| ())
}

fn lower_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

fn invalid(what: &'static str, value: &str) -> ManifestError {
    ManifestError::InvalidId {
        what,
        value: preview(value),
    }
}

/// A short quoted preview of a bad value, so an error never copies a huge
/// hostile string back into memory or a log, and control characters arrive
/// escaped instead of as raw bytes.
pub(crate) fn preview(value: &str) -> String {
    if value.is_empty() {
        return "\"\"".to_owned();
    }
    let mut end = value.len().min(PREVIEW_MAX);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end + 8);
    out.push('"');
    for c in value[..end].chars() {
        if c.is_control() {
            out.extend(c.escape_debug());
        } else {
            out.push(c);
        }
    }
    if end < value.len() {
        out.push_str("...");
    }
    out.push('"');
    out
}

/// 256-bit chunk identity.
///
/// Spelled as 64 lowercase hex characters wherever it crosses a text boundary
/// (catalog rows, object keys) and as 32 raw bytes in CBOR. Serde and `FromStr`
/// go through [`ChunkId::parse`], so a string that is not 64 lowercase hex is
/// refused rather than landing in a row or a manifest.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChunkId {
    bytes: [u8; 32],
    hex: String,
}

impl ChunkId {
    /// A fresh random chunk id (32 bytes from the system random source).
    pub fn random() -> Result<Self, ManifestError> {
        let mut bytes = [0u8; 32];
        getrandom::fill(&mut bytes).map_err(|error| {
            ManifestError::Malformed(format!("system random source failed: {error}"))
        })?;
        Ok(Self::from_bytes(bytes))
    }

    /// Keyed BLAKE3 of the chunk content, for pool-scoped dedup. `key` is the
    /// pool's derived dedup key: the same bytes under another key get another id.
    pub fn content_keyed(key: &[u8; 32], content: &[u8]) -> Self {
        Self::from_bytes(*blake3::keyed_hash(key, content).as_bytes())
    }

    /// Parse exactly 64 lowercase hex characters. Anything else is refused.
    pub fn parse(value: &str) -> Result<Self, ManifestError> {
        let bytes = parse_hex32(value, "chunk id")?;
        Ok(Self {
            bytes,
            hex: value.to_owned(),
        })
    }

    /// The 64 lowercase hex characters.
    pub fn to_hex(&self) -> String {
        self.hex.clone()
    }

    /// The 64 lowercase hex characters as a borrowed string.
    pub fn as_str(&self) -> &str {
        &self.hex
    }

    pub(crate) fn as_bytes(&self) -> &[u8; 32] {
        &self.bytes
    }

    pub(crate) fn from_bytes(bytes: [u8; 32]) -> Self {
        let hex = hex32_to_string(&bytes);
        Self { bytes, hex }
    }
}

impl fmt::Display for ChunkId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.hex)
    }
}

impl FromStr for ChunkId {
    type Err = ManifestError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl TryFrom<String> for ChunkId {
    type Error = ManifestError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

impl From<ChunkId> for String {
    fn from(id: ChunkId) -> Self {
        id.hex
    }
}

impl Serialize for ChunkId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.hex)
    }
}

impl<'de> Deserialize<'de> for ChunkId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(|_| {
            de::Error::custom(format!(
                "chunk id {} is not usable: it must be 64 lowercase hex characters",
                preview(&raw)
            ))
        })
    }
}

/// Path-safe name of a logical file: `blake3(file_key)` in lowercase hex.
///
/// The control plane keys manifests and heads by this, never by the logical
/// key itself, so a user-chosen path never becomes a bucket key by accident.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileRef(String);

impl FileRef {
    /// `blake3(file_key)` as 64 lowercase hex characters.
    pub fn of_key(key: &str) -> Self {
        Self(blake3::hash(key.as_bytes()).to_hex().to_string())
    }

    /// Parse exactly 64 lowercase hex characters. Anything else is refused.
    pub fn parse(value: &str) -> Result<Self, ManifestError> {
        parse_hex32(value, "file_ref")?;
        Ok(Self(value.to_owned()))
    }

    /// The hex string itself.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for FileRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for FileRef {
    type Err = ManifestError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl TryFrom<String> for FileRef {
    type Error = ManifestError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

impl From<FileRef> for String {
    fn from(reference: FileRef) -> Self {
        reference.0
    }
}

impl Serialize for FileRef {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for FileRef {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(|_| {
            de::Error::custom(format!(
                "file ref {} is not usable: it must be 64 lowercase hex characters",
                preview(&raw)
            ))
        })
    }
}
