//! Value conversions between core types and aws-sdk-s3 types.
//!
//! Small and boring on purpose: etags/revisions/checksums round-trip through
//! the validating core constructors, condition mapping lives here so every
//! operation spells it the same way, and nothing in here talks to the
//! network.

use std::time::SystemTime;

use s3drive_core::{Checksum, ChecksumAlgorithm, Etag, ReadCondition, Revision, WriteCondition};
use s3drive_storage::StorageError;

pub(crate) fn invalid(message: impl Into<String>) -> StorageError {
    StorageError::InvalidRequest(message.into())
}

pub(crate) fn provider_unexpected(what: &str, source: impl std::fmt::Display) -> StorageError {
    StorageError::provider(
        None,
        format!("provider returned an unusable {what}: {source}"),
    )
}

/// Provider etag string -> core `Etag` (kept verbatim, quotes and all).
pub(crate) fn etag_from_provider(raw: &str) -> Result<Etag, StorageError> {
    Etag::new(raw).map_err(|e| provider_unexpected("etag", e))
}

/// Provider etag + version id -> core `Revision`.
pub(crate) fn revision_from_provider(
    etag: Option<&str>,
    version_id: Option<&str>,
) -> Result<Revision, StorageError> {
    let etag = etag.map(etag_from_provider).transpose()?;
    Revision::new(etag, version_id.map(str::to_owned))
        .map_err(|e| provider_unexpected("revision", e))
}

/// First reported checksum wins, in a fixed algorithm order so results are
/// deterministic. Callers pass every `checksum_*` getter they have.
pub(crate) fn first_checksum(
    reported: &[(ChecksumAlgorithm, Option<&str>)],
) -> Result<Option<Checksum>, StorageError> {
    for (algorithm, value) in reported {
        if let Some(value) = value {
            let checksum = Checksum::new(*algorithm, *value)
                .map_err(|e| provider_unexpected("checksum", e))?;
            return Ok(Some(checksum));
        }
    }
    Ok(None)
}

/// Core checksum algorithm -> SDK algorithm (same names, different crate).
pub(crate) fn sdk_checksum_algorithm(
    algorithm: ChecksumAlgorithm,
) -> aws_sdk_s3::types::ChecksumAlgorithm {
    match algorithm {
        ChecksumAlgorithm::Crc32 => aws_sdk_s3::types::ChecksumAlgorithm::Crc32,
        ChecksumAlgorithm::Crc32c => aws_sdk_s3::types::ChecksumAlgorithm::Crc32C,
        ChecksumAlgorithm::Crc64Nvme => aws_sdk_s3::types::ChecksumAlgorithm::Crc64Nvme,
        ChecksumAlgorithm::Md5 => aws_sdk_s3::types::ChecksumAlgorithm::Md5,
        ChecksumAlgorithm::Sha1 => aws_sdk_s3::types::ChecksumAlgorithm::Sha1,
        ChecksumAlgorithm::Sha256 => aws_sdk_s3::types::ChecksumAlgorithm::Sha256,
        ChecksumAlgorithm::Sha512 => aws_sdk_s3::types::ChecksumAlgorithm::Sha512,
        ChecksumAlgorithm::Xxhash3 => aws_sdk_s3::types::ChecksumAlgorithm::Xxhash3,
        ChecksumAlgorithm::Xxhash64 => aws_sdk_s3::types::ChecksumAlgorithm::Xxhash64,
        ChecksumAlgorithm::Xxhash128 => aws_sdk_s3::types::ChecksumAlgorithm::Xxhash128,
    }
}

/// Headers for a write condition: `(if_match, if_none_match)`.
/// `CreateNew` is the literal `*` the conditional-write APIs expect.
pub(crate) fn write_condition_headers(
    condition: &WriteCondition,
) -> Result<(Option<String>, Option<String>), StorageError> {
    match condition {
        WriteCondition::Unconditional => Ok((None, None)),
        WriteCondition::CreateNew => Ok((None, Some("*".to_owned()))),
        WriteCondition::MatchEtag(_) | WriteCondition::MatchRevision(_) => {
            let etag = condition
                .if_match_etag()
                .map_err(|e| invalid(format!("unusable write condition: {e}")))?;
            Ok((etag.map(|e| e.as_str().to_owned()), None))
        }
    }
}

/// Headers for a read condition: `(if_match, if_none_match)`, etags verbatim.
pub(crate) fn read_condition_headers(
    condition: &ReadCondition,
) -> (Option<String>, Option<String>) {
    (
        condition.if_match.as_ref().map(|e| e.as_str().to_owned()),
        condition
            .if_none_match
            .as_ref()
            .map(|e| e.as_str().to_owned()),
    )
}

/// Source locator for `CopyObject`: `bucket/key`, URL-encoded per AWS docs
/// (encode everything except unreserved chars and the `/` separators).
pub(crate) fn copy_source(bucket: &str, key: &str) -> String {
    // bucket names are DNS-ish; encoding them the same way is harmless and
    // keeps one code path (see url_encode).
    format!("{}/{}", url_encode(bucket, false), url_encode(key, true))
}

fn url_encode(raw: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        let unreserved = byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~');
        if unreserved || (keep_slash && byte == b'/') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// `u64` size -> SDK `i64` field, refusing values that cannot round-trip.
pub(crate) fn sdk_i64(value: u64, what: &str) -> Result<i64, StorageError> {
    i64::try_from(value).map_err(|_| {
        invalid(format!(
            "{what} {value} does not fit the provider's signed 64-bit field"
        ))
    })
}

/// SDK `i64` size -> core `u64`, refusing negatives (should never happen;
/// a negative size means a broken provider response, so say so).
pub(crate) fn core_u64(value: i64, what: &str) -> Result<u64, StorageError> {
    u64::try_from(value)
        .map_err(|_| provider_unexpected(what, format!("provider reported negative size {value}")))
}

/// The SDK's `LastModified` as a `SystemTime`.
///
/// A value the host clock cannot represent becomes `None` rather than an
/// error: the time is a nicety next to the size and the etag, and refusing a
/// whole `HEAD` over a timestamp nobody could have written is the wrong trade.
pub(crate) fn system_time_from(
    value: Option<aws_sdk_s3::primitives::DateTime>,
) -> Option<SystemTime> {
    value.and_then(|time| SystemTime::try_from(time).ok())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn write_condition_mapping() {
        let (m, none) = write_condition_headers(&WriteCondition::Unconditional).unwrap();
        assert!(m.is_none() && none.is_none());
        let (m, none) = write_condition_headers(&WriteCondition::CreateNew).unwrap();
        assert!(m.is_none() && none.as_deref() == Some("*"));
        let etag = Etag::new("\"v9\"").unwrap();
        let (m, none) = write_condition_headers(&WriteCondition::MatchEtag(etag)).unwrap();
        assert!(m.as_deref() == Some("\"v9\"") && none.is_none());
        // etag-less revision sneaking past the validating constructor:
        let bad = WriteCondition::MatchRevision(Revision::default());
        assert!(matches!(
            write_condition_headers(&bad),
            Err(StorageError::InvalidRequest(_))
        ));
    }

    #[test]
    fn read_condition_mapping_keeps_etags_verbatim() {
        let cond = ReadCondition::new(
            Some(Etag::new("\"a\"").unwrap()),
            Some(Etag::new("\"b\"").unwrap()),
        );
        let (m, none) = read_condition_headers(&cond);
        assert!(m.as_deref() == Some("\"a\"") && none.as_deref() == Some("\"b\""));
        let (m, none) = read_condition_headers(&ReadCondition::unconditional());
        assert!(m.is_none() && none.is_none());
    }

    #[test]
    fn copy_source_encodes_but_keeps_slashes() {
        assert_eq!(copy_source("bucket", "a/b c.txt"), "bucket/a/b%20c.txt");
        assert_eq!(copy_source("bucket", "plain.txt"), "bucket/plain.txt");
        assert_eq!(
            copy_source("bucket", "plus+and%pct"),
            "bucket/plus%2Band%25pct"
        );
    }

    #[test]
    fn checksum_maps_to_sdk_spelling() {
        // every core algorithm must land on the SDK variant whose wire
        // spelling is exactly the core Display name -- a wrong variant
        // here would ask the provider for a checksum it never computes.
        for algo in [
            ChecksumAlgorithm::Crc32,
            ChecksumAlgorithm::Crc32c,
            ChecksumAlgorithm::Crc64Nvme,
            ChecksumAlgorithm::Md5,
            ChecksumAlgorithm::Sha1,
            ChecksumAlgorithm::Sha256,
            ChecksumAlgorithm::Sha512,
            ChecksumAlgorithm::Xxhash3,
            ChecksumAlgorithm::Xxhash64,
            ChecksumAlgorithm::Xxhash128,
        ] {
            let sdk = sdk_checksum_algorithm(algo);
            assert_eq!(sdk.as_str(), algo.to_string(), "{algo}");
        }
    }

    #[test]
    fn size_conversions_refuse_overflow_and_negatives() {
        assert_eq!(sdk_i64(42, "size").unwrap(), 42);
        assert!(sdk_i64(u64::MAX, "size").is_err());
        assert_eq!(core_u64(42, "size").unwrap(), 42);
        assert!(core_u64(-1, "size").is_err());
    }

    /// The bucket's `LastModified` is what a reader adopts as the file's time,
    /// so the conversion has to be exact to the second, and an answer without
    /// the header stays `None` instead of inventing "now".
    #[test]
    fn last_modified_maps_to_a_system_time() {
        use std::time::{Duration, UNIX_EPOCH};

        let sdk = aws_sdk_s3::primitives::DateTime::from_secs(1_700_000_000);
        assert_eq!(
            system_time_from(Some(sdk)),
            Some(UNIX_EPOCH + Duration::from_secs(1_700_000_000))
        );
        assert_eq!(system_time_from(None), None);
    }

    #[test]
    fn first_checksum_picks_first_reported() {
        // a provider answers base64 ("d41d8cd9..." is the md5 of nothing); the first
        // algorithm with a value wins, and a value nobody can read is not a value
        let reported = [
            (ChecksumAlgorithm::Sha256, None),
            (ChecksumAlgorithm::Md5, Some("1B2M2Y8AsgTpgAmY7PhCfg==")),
        ];
        let picked = first_checksum(&reported).unwrap().unwrap();
        assert_eq!(picked.clone().algorithm(), ChecksumAlgorithm::Md5);
        assert_eq!(picked.value(), "1B2M2Y8AsgTpgAmY7PhCfg==");
        assert!(
            first_checksum(&[(ChecksumAlgorithm::Md5, Some("not base64 at all"))]).is_err(),
            "a value in a shape this build cannot read is refused loudly, not carried \
             into a comparison"
        );
        assert!(
            first_checksum(&[(ChecksumAlgorithm::Sha256, None)])
                .unwrap()
                .is_none()
        );
    }
}
