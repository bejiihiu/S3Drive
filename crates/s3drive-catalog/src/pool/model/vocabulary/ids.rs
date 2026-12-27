//! The closed chunk ids and the key/hex rules that guard them: `ChunkId`,
//! `FileRef`, the 64-lowercase-hex shape and the logical file-key refusal.

use crate::pool::model::shown;
use crate::pool::{CatalogError, Result};

use super::validate_key;

pub use s3drive_manifest::{ChunkId, FileRef};

/// Refuse a value that is not 64 lowercase hex characters.
///
/// This is the shape of every `ChunkId` (32 raw bytes), of `FileRef` (blake3 of
/// the file key) and of the manifest/digest anchors. Upper case is refused on
/// purpose: one digest has one spelling.
///
/// # Errors
///
/// [`CatalogError::InvalidKey`] naming the field and the escaped value.
pub fn validate_hex64(field: &'static str, value: &str) -> Result<()> {
    ChunkId::parse(value).map_err(|_| CatalogError::InvalidKey {
        field,
        value: shown(value),
        reason: "it must be 64 lowercase hex characters",
    })?;
    Ok(())
}

/// Refuse a logical file key that names the control plane or the chunk data
/// plane: `.s3drive/...` is the reserved control prefix, `s3drive/chunks/...` is
/// where pieces live, and neither is a logical file (`chunk_files` never holds
/// one).
///
/// Applies the ordinary key rules first (non-empty, <= 1024 bytes, no control
/// characters), then the two prefix refusals.
///
/// # Errors
///
/// [`CatalogError::InvalidKey`] naming `file key` and the escaped value.
pub fn validate_file_key(value: &str) -> Result<()> {
    validate_key("file key", value)?;
    if value == ".s3drive" || value.starts_with(".s3drive/") || value.starts_with(".s3drive\\") {
        return Err(CatalogError::InvalidKey {
            field: "file key",
            value: shown(value),
            reason: "the reserved control prefix is not a logical file",
        });
    }
    if value.starts_with("s3drive/chunks/") {
        return Err(CatalogError::InvalidKey {
            field: "file key",
            value: shown(value),
            reason: "the chunk data prefix is not a logical file",
        });
    }
    Ok(())
}
