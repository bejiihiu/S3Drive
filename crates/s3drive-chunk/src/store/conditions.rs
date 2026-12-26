//! Revisions, read/write conditions and the expected-checksum rule of the
//! chunk store (design §5.2 steps 2, 6 and `head`, §5.3.2).
//!
//! The store's revision is `"c<generation>-<sha16>"`: the catalog spells the
//! unquoted `c<gen>-<sha16>` ([`s3drive_catalog::pool::file_revision`]) and the
//! seam carries etags in the quoted HTTP form so the filesystem's
//! `storage_revision` round-trip (strip quotes, re-add quotes) is the identity.

use s3drive_catalog::pool::FileRow;
use s3drive_core::{
    ByteRange, Checksum, ChecksumAlgorithm, Etag, ReadCondition, Revision, WriteCondition,
};
use s3drive_storage::StorageError;
use s3drive_transaction::{CurrentRevision, check_condition};
use sha2::{Digest as _, Sha256};

use crate::errors::ChunkError;

/// The unquoted revision text of a committed file row: `c<gen>-<sha16>`, or
/// `None` for a row that never had a manifest.
pub(crate) fn revision_text(row: &FileRow) -> Result<Option<String>, ChunkError> {
    match (row.generation, row.manifest_sha256.as_deref()) {
        (0, _) | (_, None) => Ok(None),
        (generation, Some(sha)) => Ok(Some(s3drive_catalog::pool::file_revision(generation, sha)?)),
    }
}

/// The seam revision (quoted etag) of a committed file row.
pub(crate) fn revision_of(row: &FileRow) -> Result<Option<Revision>, ChunkError> {
    let Some(text) = revision_text(row)? else {
        return Ok(None);
    };
    let etag = Etag::new(format!("\"{text}\"")).map_err(ChunkError::Core)?;
    Ok(Some(Revision::from_etag(etag)))
}

/// Turn the catalog's unquoted revision into the seam's quoted etag.
pub(crate) fn quoted_etag(text: &str) -> Result<Etag, ChunkError> {
    Etag::new(format!("\"{text}\"")).map_err(ChunkError::Core)
}

/// Check a read condition against the current revision of a file.
///
/// An `if_match` that does not name the current revision and an `if_none_match`
/// that does both answer `PreconditionFailed`; a condition naming a provider
/// etag is simply not the current revision and fails the same way (the store
/// never forwards a provider etag).
pub(crate) fn check_read_condition(
    condition: &ReadCondition,
    revision: Option<&Revision>,
) -> Result<(), StorageError> {
    let current = revision.and_then(|revision| revision.etag.as_ref());
    if let Some(want) = &condition.if_match
        && current != Some(want)
    {
        return Err(StorageError::PreconditionFailed);
    }
    if let Some(want) = &condition.if_none_match
        && current == Some(want)
    {
        return Err(StorageError::PreconditionFailed);
    }
    Ok(())
}

/// A delete's read condition: `if-none-match` is not a statement about an
/// object leaving and is refused; `if-match` must name the current revision.
pub(crate) fn check_delete_condition(
    condition: &ReadCondition,
    revision: Option<&Revision>,
) -> Result<(), StorageError> {
    if condition.if_none_match.is_some() {
        return Err(StorageError::InvalidRequest(
            "a delete cannot be guarded by if-none-match".to_owned(),
        ));
    }
    check_read_condition(condition, revision)
}

/// Map the caller's write condition onto the catalog's current state.
///
/// Pools force unconditional commits off, so `Unconditional` is refused with
/// `InvalidRequest`; `CreateNew` needs no live file; `MatchEtag` /
/// `MatchRevision` must equal the current revision etag.
pub(crate) fn check_write_condition(
    condition: &WriteCondition,
    row: Option<&FileRow>,
) -> Result<(), StorageError> {
    if matches!(condition, WriteCondition::Unconditional) {
        return Err(StorageError::InvalidRequest(
            "pools refuse unconditional writes; pass CreateNew, MatchEtag or MatchRevision"
                .to_owned(),
        ));
    }
    let quoted = match row {
        Some(row) => revision_text(row)
            .map_err(storage_error)?
            .map(|text| format!("\"{text}\"")),
        None => None,
    };
    let current = row.map(|row| CurrentRevision {
        generation: row.generation,
        revision: quoted.as_deref().unwrap_or(""),
        live: !row.is_deleted(),
    });
    check_condition(condition, current.as_ref())
}

/// Does this range ask for the whole file? An open-ended range from zero does;
/// a closed one when it reaches at least the file's last byte.
pub(crate) fn covers_whole_object(size: u64, range: ByteRange) -> bool {
    range.start() == 0 && range.len().is_none_or(|len| len >= size)
}

/// Refuse an expected checksum the store cannot verify (only SHA-256): called
/// before any member bytes are fetched, so a bad algorithm is `InvalidRequest`
/// without a single network call.
pub(crate) fn validate_expected_checksum(expected: &Checksum) -> Result<(), StorageError> {
    if expected.clone().algorithm() != ChecksumAlgorithm::Sha256 {
        return Err(StorageError::InvalidRequest(format!(
            "the expected checksum algorithm {} is not supported by the chunk store (only SHA-256)",
            expected.clone().algorithm()
        )));
    }
    Ok(())
}

/// Verify the bytes against the caller's `expected_checksum` (design §5.2
/// step 6): only called when the range covers the whole file.
pub(crate) fn verify_expected_checksum(
    expected: &Checksum,
    data: &[u8],
) -> Result<(), StorageError> {
    validate_expected_checksum(expected)?;
    let digest: [u8; 32] = Sha256::digest(data).into();
    let actual = Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest)
        .map_err(|error| storage_error(ChunkError::Core(error)))?;
    if &actual != expected {
        return Err(StorageError::ChecksumMismatch {
            expected: expected.to_string(),
            actual: actual.to_string(),
        });
    }
    Ok(())
}

/// The storage error of a chunk refusal (also used by the checks above).
fn storage_error(error: ChunkError) -> StorageError {
    super::convert::storage_error(error)
}
