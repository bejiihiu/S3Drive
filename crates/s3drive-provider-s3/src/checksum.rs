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
/// was doomed at the end. The expected value may be hex (what a caller
/// computed over its own buffer) or base64 (the provider spelling);
/// both match.
pub(crate) fn verify_checksum(
    expected: &s3drive_core::Checksum,
    data: &[u8],
) -> Result<(), StorageError> {
    use sha2::Digest as _;

    let algorithm = expected.clone().algorithm();
    let (digest, algorithm) = match algorithm {
        ChecksumAlgorithm::Sha256 => (sha2::Sha256::digest(data).to_vec(), algorithm),
        ChecksumAlgorithm::Sha512 => (sha2::Sha512::digest(data).to_vec(), algorithm),
        other => {
            return Err(invalid(format!(
                "expected_checksum verification not implemented for {other} \
                 (only SHA256/SHA512 are verified locally)"
            )));
        }
    };
    let hex = hex_encode(&digest);
    let b64 = base64_encode(&digest);
    let want = expected.value();
    if !want.eq_ignore_ascii_case(&hex) && want != b64 {
        return Err(StorageError::ChecksumMismatch {
            expected: want.to_owned(),
            actual: format!("{algorithm}:{hex}"),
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

/// Lowercase hex, no separators (the shape sha2 digests are usually kept in).
fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// Standard base64 with padding. Tiny on purpose: the workspace has no
/// base64 dep and this is only used to compare one digest per ranged read,
/// never on a hot path.
fn base64_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_core::Checksum;

    #[test]
    fn verify_checksum_sha256_matches() {
        use sha2::Digest as _;

        let data = b"hello world";
        let digest = sha2::Sha256::digest(data);
        let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        let expected = Checksum::new(ChecksumAlgorithm::Sha256, hex).unwrap();
        assert!(verify_checksum(&expected, data).is_ok());
    }

    #[test]
    fn verify_checksum_sha256_mismatch() {
        let data = b"hello world";
        let expected = Checksum::new(ChecksumAlgorithm::Sha256, "deadbeef").unwrap();
        let err = verify_checksum(&expected, data).unwrap_err();
        assert!(matches!(err, StorageError::ChecksumMismatch { .. }));
    }

    #[test]
    fn verify_checksum_unsupported_algorithm() {
        let expected = Checksum::new(ChecksumAlgorithm::Crc64Nvme, "abc").unwrap();
        let err = verify_checksum(&expected, b"data").unwrap_err();
        assert!(matches!(err, StorageError::InvalidRequest(_)));
    }

    #[test]
    fn verify_checksum_accepts_base64_spelling() {
        // sha256("hello world") in base64 -- the provider spelling. callers
        // that took the value from provider headers must match too, not
        // just callers that hashed their own buffer to hex.
        let expected = Checksum::new(
            ChecksumAlgorithm::Sha256,
            "uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek=",
        )
        .unwrap();
        assert!(verify_checksum(&expected, b"hello world").is_ok());
        assert_eq!(base64_encode(b"hello world"), "aGVsbG8gd29ybGQ=");
    }
}
