//! The closed chunk ids and the key/hex rules that guard them: `ChunkId`,
//! `FileRef`, the 64-lowercase-hex shape and the logical file-key refusal.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::federation::model::shown;
use crate::federation::{FederationError, Result};

use super::validate_key;

/// Refuse a value that is not 64 lowercase hex characters.
///
/// This is the shape of every `ChunkId` (32 raw bytes), of `FileRef` (blake3 of
/// the file key) and of the manifest/digest anchors. Upper case is refused on
/// purpose: one digest has one spelling.
///
/// # Errors
///
/// [`FederationError::InvalidKey`] naming the field and the escaped value.
pub fn validate_hex64(field: &'static str, value: &str) -> Result<()> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(FederationError::InvalidKey {
            field,
            value: shown(value),
            reason: "it must be 64 lowercase hex characters",
        });
    }
    Ok(())
}

/// Refuse a logical file key that names the control plane or the chunk data
/// plane: `.s3drive/...` is the reserved control prefix, `s3drive/chunks/...` is
/// where pieces live, and neither is a logical file (`chunk_files` never holds
/// one; the prefix rules are design §4.1/§5.9).
///
/// Applies the ordinary key rules first (non-empty, <= 1024 bytes, no control
/// characters), then the two prefix refusals.
///
/// # Errors
///
/// [`FederationError::InvalidKey`] naming `file key` and the escaped value.
pub fn validate_file_key(value: &str) -> Result<()> {
    validate_key("file key", value)?;
    if value == ".s3drive" || value.starts_with(".s3drive/") || value.starts_with(".s3drive\\") {
        return Err(FederationError::InvalidKey {
            field: "file key",
            value: shown(value),
            reason: "the reserved control prefix is not a logical file",
        });
    }
    if value.starts_with("s3drive/chunks/") {
        return Err(FederationError::InvalidKey {
            field: "file key",
            value: shown(value),
            reason: "the chunk data prefix is not a logical file",
        });
    }
    Ok(())
}

/// A chunk identity: 64 lowercase hex characters.
///
/// `parse` is the only door, and serde goes through it too: the derive uses
/// `try_from = "String"`, so a JSON/TOML string that is not 64 lowercase hex
/// (uppercase, `..`, a path, the wrong length) is refused rather than landing in
/// a row or a manifest.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ChunkId(String);

impl TryFrom<String> for ChunkId {
    type Error = FederationError;

    fn try_from(value: String) -> Result<Self> {
        Self::parse(&value)
    }
}

impl From<ChunkId> for String {
    fn from(id: ChunkId) -> Self {
        id.0
    }
}

impl ChunkId {
    /// Parse a chunk id, refusing anything that is not 64 lowercase hex.
    ///
    /// # Errors
    ///
    /// [`FederationError::InvalidKey`] naming `chunk id`.
    pub fn parse(value: &str) -> Result<Self> {
        validate_hex64("chunk id", value)?;
        Ok(Self(value.to_owned()))
    }

    /// The id as stored.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ChunkId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for ChunkId {
    type Err = FederationError;

    fn from_str(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}

/// A file reference: `blake3(file_key)` as 64 lowercase hex characters.
///
/// It is the path-safe name the control plane uses for a file's manifests and
/// head (`<chunks>/manifests/<file_ref>/<gen>.cbor`), derived from the logical
/// key rather than taken from user input. Serde runs `parse` like every other
/// door: a string that is not 64 lowercase hex is refused on deserialisation.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct FileRef(String);

impl TryFrom<String> for FileRef {
    type Error = FederationError;

    fn try_from(value: String) -> Result<Self> {
        Self::parse(&value)
    }
}

impl From<FileRef> for String {
    fn from(reference: FileRef) -> Self {
        reference.0
    }
}

impl FileRef {
    /// Parse a file reference, refusing anything that is not 64 lowercase hex.
    ///
    /// # Errors
    ///
    /// [`FederationError::InvalidKey`] naming `file ref`.
    pub fn parse(value: &str) -> Result<Self> {
        validate_hex64("file ref", value)?;
        Ok(Self(value.to_owned()))
    }

    /// The one file reference a logical key derives: `blake3(file_key)` as 64
    /// lowercase hex. The catalog never accepts a caller's spelling of this
    /// value; it re-derives it and compares (design §4.1/§5.9, security M5).
    #[must_use]
    pub fn of_key(file_key: &str) -> Self {
        let digest = blake3::hash(file_key.as_bytes());
        let mut hex = String::with_capacity(64);
        for byte in digest.as_bytes() {
            use std::fmt::Write as _;
            // writing into a String cannot fail
            let _ = write!(hex, "{byte:02x}");
        }
        Self(hex)
    }

    /// The reference as stored.
    #[must_use]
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
    type Err = FederationError;

    fn from_str(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}
