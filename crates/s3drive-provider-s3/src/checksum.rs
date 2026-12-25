//! Provider checksums: attach one to a request builder, read one back off a
//! response, and verify a requested checksum locally after a ranged read.

use s3drive_core::ChecksumAlgorithm;
use s3drive_storage::StorageError;

use crate::convert::invalid;

/// Attach a core checksum to a fluent builder, verbatim. All three builders
/// we use (put/upload-part/complete) expose the same `checksum_*` method
/// names in aws-sdk-s3 1.166.0, hence one macro instead of three copies of
/// the same match. The value goes out exactly as the caller spelled it:
/// S3 native checksums are base64, and re-encoding here would corrupt a
/// caller that already encoded.
macro_rules! apply_checksum {
    ($builder:ident, $cksum:expr) => {{
        // `algorithm()` takes self, so clone the (small) checksum once and
        // match on the clone's algorithm while reading the value off this one.
        let cksum = $cksum;
        match cksum.clone().algorithm() {
            s3drive_core::ChecksumAlgorithm::Crc32 => {
                $builder = $builder.checksum_crc32(cksum.value().to_owned());
            }
            s3drive_core::ChecksumAlgorithm::Crc32c => {
                $builder = $builder.checksum_crc32_c(cksum.value().to_owned());
            }
            s3drive_core::ChecksumAlgorithm::Crc64Nvme => {
                $builder = $builder.checksum_crc64_nvme(cksum.value().to_owned());
            }
            s3drive_core::ChecksumAlgorithm::Md5 => {
                $builder = $builder.checksum_md5(cksum.value().to_owned());
            }
            s3drive_core::ChecksumAlgorithm::Sha1 => {
                $builder = $builder.checksum_sha1(cksum.value().to_owned());
            }
            s3drive_core::ChecksumAlgorithm::Sha256 => {
                $builder = $builder.checksum_sha256(cksum.value().to_owned());
            }
            s3drive_core::ChecksumAlgorithm::Sha512 => {
                $builder = $builder.checksum_sha512(cksum.value().to_owned());
            }
            s3drive_core::ChecksumAlgorithm::Xxhash3 => {
                $builder = $builder.checksum_xxhash3(cksum.value().to_owned());
            }
            s3drive_core::ChecksumAlgorithm::Xxhash64 => {
                $builder = $builder.checksum_xxhash64(cksum.value().to_owned());
            }
            s3drive_core::ChecksumAlgorithm::Xxhash128 => {
                $builder = $builder.checksum_xxhash128(cksum.value().to_owned());
            }
        }
    }};
}
pub(crate) use apply_checksum;

/// First provider-reported checksum on an output struct, in a fixed
/// algorithm order (see `first_checksum`). Every output we use this on
/// (put/get/head/upload-part/complete/part) carries all `checksum_*`
/// fields in 1.166.0.
macro_rules! reported_checksum {
    ($resp:expr) => {
        $crate::convert::first_checksum(&[
            (
                s3drive_core::ChecksumAlgorithm::Crc32,
                $resp.checksum_crc32.as_deref(),
            ),
            (
                s3drive_core::ChecksumAlgorithm::Crc32c,
                $resp.checksum_crc32_c.as_deref(),
            ),
            (
                s3drive_core::ChecksumAlgorithm::Crc64Nvme,
                $resp.checksum_crc64_nvme.as_deref(),
            ),
            (
                s3drive_core::ChecksumAlgorithm::Md5,
                $resp.checksum_md5.as_deref(),
            ),
            (
                s3drive_core::ChecksumAlgorithm::Sha1,
                $resp.checksum_sha1.as_deref(),
            ),
            (
                s3drive_core::ChecksumAlgorithm::Sha256,
                $resp.checksum_sha256.as_deref(),
            ),
            (
                s3drive_core::ChecksumAlgorithm::Sha512,
                $resp.checksum_sha512.as_deref(),
            ),
            (
                s3drive_core::ChecksumAlgorithm::Xxhash3,
                $resp.checksum_xxhash3.as_deref(),
            ),
            (
                s3drive_core::ChecksumAlgorithm::Xxhash64,
                $resp.checksum_xxhash64.as_deref(),
            ),
            (
                s3drive_core::ChecksumAlgorithm::Xxhash128,
                $resp.checksum_xxhash128.as_deref(),
            ),
        ])
    };
}
pub(crate) use reported_checksum;

/// Verify `expected_checksum` against the actual bytes.
///
/// Only Sha256/Sha512 are computed locally (that is what `sha2` in the
/// workspace gives us; pulling crc/xxhash crates just for range-read
/// verification is not worth the dependency weight). Callers passing
/// any other algorithm get a pre-flight `InvalidRequest` from
/// `get_range` before a single byte moves, instead of a download that
/// was doomed at the end. The comparison is wire against wire: the expected
/// value is already the algorithm's base64 spelling (a `Checksum` cannot hold
/// anything else), and the digest computed here is spelled the same way, so two
/// encodings of one digest never meet.
pub(crate) fn verify_checksum(
    expected: &s3drive_core::Checksum,
    data: &[u8],
) -> Result<(), StorageError> {
    use sha2::Digest as _;

    let algorithm = expected.clone().algorithm();
    let digest = match algorithm {
        ChecksumAlgorithm::Sha256 => sha2::Sha256::digest(data).to_vec(),
        ChecksumAlgorithm::Sha512 => sha2::Sha512::digest(data).to_vec(),
        other => {
            return Err(invalid(format!(
                "expected_checksum verification not implemented for {other} \
                 (only SHA256/SHA512 are verified locally)"
            )));
        }
    };
    let actual = s3drive_core::Checksum::from_digest(algorithm, &digest)
        .map_err(|error| invalid(format!("a local digest is not a checksum: {error}")))?;
    if &actual != expected {
        return Err(StorageError::ChecksumMismatch {
            expected: expected.value().to_owned(),
            actual: format!(
                "{algorithm}:{}",
                actual.hex().unwrap_or_else(|| actual.value().to_owned())
            ),
        });
    }
    Ok(())
}

/// Is this algorithm one `verify_checksum` can actually compute?
pub(crate) fn locally_verifiable(algorithm: ChecksumAlgorithm) -> bool {
    matches!(
        algorithm,
        ChecksumAlgorithm::Sha256 | ChecksumAlgorithm::Sha512
    )
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_core::Checksum;

    /// A checksum in the one spelling the type allows: base64.
    fn wire(algorithm: ChecksumAlgorithm, data: &[u8]) -> Checksum {
        use sha2::Digest as _;

        let digest = match algorithm {
            ChecksumAlgorithm::Sha256 => sha2::Sha256::digest(data).to_vec(),
            ChecksumAlgorithm::Sha512 => sha2::Sha512::digest(data).to_vec(),
            other => panic!("no local digest for {other}"),
        };
        Checksum::from_digest(algorithm, &digest).unwrap()
    }

    #[test]
    fn verify_checksum_sha256_matches() {
        let expected = wire(ChecksumAlgorithm::Sha256, b"hello world");
        assert!(verify_checksum(&expected, b"hello world").is_ok());
    }

    #[test]
    fn verify_checksum_sha256_mismatch() {
        let other = wire(ChecksumAlgorithm::Sha256, b"some other object");
        let err = verify_checksum(&other, b"hello world").unwrap_err();
        assert!(matches!(err, StorageError::ChecksumMismatch { .. }));
    }

    #[test]
    fn verify_checksum_unsupported_algorithm() {
        let expected = Checksum::from_digest(ChecksumAlgorithm::Crc64Nvme, &[0; 8]).unwrap();
        let err = verify_checksum(&expected, b"data").unwrap_err();
        assert!(matches!(err, StorageError::InvalidRequest(_)));
    }

    #[test]
    fn verify_checksum_reads_the_provider_spelling() {
        // sha256("hello world") in base64 -- the provider spelling. a caller that took
        // the value off a header and one that hashed its own buffer agree, because it
        // is the same string in the same encoding.
        let expected = Checksum::new(
            ChecksumAlgorithm::Sha256,
            "uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek=",
        )
        .unwrap();
        assert!(verify_checksum(&expected, b"hello world").is_ok());
        assert_eq!(
            s3drive_utils::base64_encode(b"hello world"),
            "aGVsbG8gd29ybGQ="
        );
    }

    /// A hex digest never becomes a `Checksum`, so it never reaches the comparison as
    /// something the check could tolerate: it is refused at construction, naming both
    /// shapes.
    #[test]
    fn verify_checksum_has_no_hex_branch() {
        let hex = wire(ChecksumAlgorithm::Sha256, b"hello world")
            .hex()
            .unwrap();
        let refused = Checksum::new(ChecksumAlgorithm::Sha256, hex).unwrap_err();
        assert!(refused.to_string().contains("base64"), "{refused}");
    }
}
