//! Provider checksum types. The algorithm list is exactly what S3-style
//! providers accept; there is no BLAKE3 here on purpose -- providers do not
//! take it as a native checksum, it stays an internal integrity tool.
//!
//! # One convention, stated here
//!
//! A [`Checksum`] is an algorithm plus a value **in that algorithm's wire form**:
//! the base64 spelling an S3 `x-amz-checksum-<algorithm>` header carries, decoding
//! to exactly [`ChecksumAlgorithm::digest_len`] bytes. Everything that stores,
//! compares or sends a digest uses that spelling:
//!
//! * a producer hashes the bytes and calls [`Checksum::from_digest`];
//! * a consumer that already holds the wire value calls [`Checksum::new`], which
//!   refuses anything else instead of accepting it;
//! * a human-readable line calls [`Checksum::hex`], at the edge where the string
//!   is printed and nowhere else.
//!
//! Hex is a *display* form. It is never stored, never compared with a wire value,
//! and never handed to a provider: two spellings of one digest compared as strings
//! is how a pool refuses to move its own bytes (see `pool rebalance` §6.4).

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use crate::encoding::{base64_decode, base64_encode};
use crate::error::CoreError;

/// Algorithms a provider can compute/check for object or part data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ChecksumAlgorithm {
    Crc32,
    Crc32c,
    Crc64Nvme,
    Md5,
    Sha1,
    Sha256,
    Sha512,
    Xxhash3,
    Xxhash64,
    Xxhash128,
}

impl ChecksumAlgorithm {
    /// How many bytes of digest this algorithm produces, which is also what its
    /// wire form decodes to. The widths are the S3 documented ones: `xxhash3` is
    /// the 64-bit variant, `xxhash64` names the same width for the providers that
    /// spell it that way, `xxhash128` is 128 bits.
    pub fn digest_len(self) -> usize {
        match self {
            Self::Crc32 | Self::Crc32c => 4,
            Self::Crc64Nvme | Self::Xxhash3 | Self::Xxhash64 => 8,
            Self::Md5 | Self::Xxhash128 => 16,
            Self::Sha1 => 20,
            Self::Sha256 => 32,
            Self::Sha512 => 64,
        }
    }

    /// What a value for this algorithm must look like, in the words a refusal uses.
    pub fn wire_form(self) -> String {
        format!("base64 of a {}-byte {self} digest", self.digest_len())
    }
}

impl fmt::Display for ChecksumAlgorithm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Crc32 => "CRC32",
            Self::Crc32c => "CRC32C",
            Self::Crc64Nvme => "CRC64NVME",
            Self::Md5 => "MD5",
            Self::Sha1 => "SHA1",
            Self::Sha256 => "SHA256",
            Self::Sha512 => "SHA512",
            Self::Xxhash3 => "XXHASH3",
            Self::Xxhash64 => "XXHASH64",
            Self::Xxhash128 => "XXHASH128",
        };
        f.write_str(name)
    }
}

/// The algorithm an S3 checksum tag names, in any case: `sha256`, `SHA256` and
/// `Sha256` are one answer.
///
/// One spelling of the list, so the deserializer below and a caller holding a
/// stored `algorithm:value` pair (the pool catalog stores exactly that) agree on
/// what a tag means. `None` is "not an algorithm this build knows", which a caller
/// must treat as *unverifiable* rather than as a match -- guessing at a digest
/// nobody can compute is how a checksum check turns into decoration.
pub fn algorithm_of_tag(tag: &str) -> Option<ChecksumAlgorithm> {
    Some(match tag.trim().to_ascii_uppercase().as_str() {
        "CRC32" => ChecksumAlgorithm::Crc32,
        "CRC32C" => ChecksumAlgorithm::Crc32c,
        "CRC64NVME" => ChecksumAlgorithm::Crc64Nvme,
        "MD5" => ChecksumAlgorithm::Md5,
        "SHA1" => ChecksumAlgorithm::Sha1,
        "SHA256" => ChecksumAlgorithm::Sha256,
        "SHA512" => ChecksumAlgorithm::Sha512,
        "XXHASH3" => ChecksumAlgorithm::Xxhash3,
        "XXHASH64" => ChecksumAlgorithm::Xxhash64,
        "XXHASH128" => ChecksumAlgorithm::Xxhash128,
        _ => return None,
    })
}

/// A checksum value together with the algorithm that produced it.
///
/// The value is always the algorithm's wire form; [`Checksum::new`] enforces it, so
/// a value built here can be compared with another one, stored, or handed to a
/// provider without anybody asking which spelling it is in.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Checksum {
    algorithm: ChecksumAlgorithm,
    value: String,
}

impl Checksum {
    /// Read a value that is already in `algorithm`'s wire form.
    ///
    /// # Errors
    ///
    /// [`CoreError::ChecksumShape`] when the value is empty, carries whitespace or a
    /// control character, is not base64, does not decode to
    /// [`ChecksumAlgorithm::digest_len`] bytes, or is not canonically padded -- a hex
    /// digest lands here, and the refusal names both the value and the shape it had
    /// to have.
    pub fn new(algorithm: ChecksumAlgorithm, value: impl Into<String>) -> Result<Self, CoreError> {
        let value = value.into();
        let trimmed = value.trim();
        let refuse = || CoreError::ChecksumShape {
            value: value.clone(),
            expected: algorithm.wire_form(),
        };
        if trimmed.is_empty() || trimmed.contains(|c: char| c.is_whitespace() || c.is_control()) {
            return Err(refuse());
        }
        let decoded = base64_decode(trimmed).map_err(|_| refuse())?;
        // the round trip is what makes "wire form" one thing: right width, right
        // alphabet, padding where the header puts it
        if decoded.len() != algorithm.digest_len() || base64_encode(&decoded) != trimmed {
            return Err(refuse());
        }
        Ok(Self {
            algorithm,
            value: trimmed.to_owned(),
        })
    }

    /// Encode raw digest bytes into `algorithm`'s wire form.
    ///
    /// # Errors
    ///
    /// [`CoreError::ChecksumShape`] when `digest` is not exactly
    /// [`ChecksumAlgorithm::digest_len`] bytes: a digest of the wrong width is a bug
    /// in the caller, not a checksum to store.
    pub fn from_digest(algorithm: ChecksumAlgorithm, digest: &[u8]) -> Result<Self, CoreError> {
        if digest.len() != algorithm.digest_len() {
            return Err(CoreError::ChecksumShape {
                value: format!("a {}-byte digest", digest.len()),
                expected: algorithm.wire_form(),
            });
        }
        Self::new(algorithm, base64_encode(digest))
    }

    pub fn algorithm(self) -> ChecksumAlgorithm {
        self.algorithm
    }

    /// The value exactly as it travels: base64, the spelling a provider header and
    /// the catalog both carry. This is what belongs in a stored row or a request.
    pub fn value(&self) -> &str {
        &self.value
    }

    /// The raw digest bytes the value spells, when it decodes to the width its
    /// algorithm declares. `None` cannot happen for a value this type built; it is
    /// here so a caller never has to unwrap to get at the bytes.
    pub fn digest(&self) -> Option<Vec<u8>> {
        base64_decode(&self.value)
            .ok()
            .filter(|bytes| bytes.len() == self.algorithm.digest_len())
    }

    /// The same digest in lower-case hex: a **display** form for a human reading a
    /// log, a `doctor` check or a `pool verify` line. Never store it or compare it
    /// with anything but another hex string.
    pub fn hex(&self) -> Option<String> {
        let digest = self.digest()?;
        let mut out = String::with_capacity(digest.len() * 2);
        for byte in digest {
            out.push_str(&format!("{byte:02x}"));
        }
        Some(out)
    }
}

impl fmt::Display for Checksum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.algorithm, self.value)
    }
}

impl Serialize for Checksum {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for Checksum {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        let (algo, value) = raw
            .split_once(':')
            .ok_or_else(|| de::Error::custom("checksum must look like ALGO:value"))?;
        let algorithm = algorithm_of_tag(algo).ok_or_else(|| {
            de::Error::custom(format!(
                "unknown checksum algorithm {:?}",
                algo.trim().to_ascii_uppercase()
            ))
        })?;
        Self::new(algorithm, value).map_err(de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    /// sha256("hello world"), the digest a provider actually answers with.
    const HELLO_B64: &str = "uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek=";
    const HELLO_HEX: &str = "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9";

    #[test]
    fn validates_and_prints() {
        let checksum = Checksum::new(ChecksumAlgorithm::Sha256, format!(" {HELLO_B64} ")).unwrap();
        assert_eq!(checksum.value(), HELLO_B64);
        assert_eq!(checksum.algorithm, ChecksumAlgorithm::Sha256);
        assert_eq!(checksum.to_string(), format!("SHA256:{HELLO_B64}"));
        assert!(Checksum::new(ChecksumAlgorithm::Md5, "").is_err());
        assert!(Checksum::new(ChecksumAlgorithm::Md5, "a b").is_err());
    }

    /// The bug this type exists to make impossible: one digest, two spellings, a
    /// string comparison that fails on a real pool.
    #[test]
    fn a_hex_digest_is_not_a_wire_value() {
        let error = Checksum::new(ChecksumAlgorithm::Sha256, HELLO_HEX).unwrap_err();
        assert!(
            matches!(error, CoreError::ChecksumShape { .. }),
            "{error:?}"
        );
        let message = error.to_string();
        assert!(message.contains(HELLO_HEX), "the value is named: {message}");
        assert!(
            message.contains("base64 of a 32-byte SHA256 digest"),
            "and so is the shape it had to have: {message}"
        );
    }

    #[test]
    fn a_digest_encodes_and_reads_back() {
        let digest = (0..32_u8).collect::<Vec<_>>();
        let checksum = Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest).unwrap();
        assert_eq!(checksum.digest().as_deref(), Some(&digest[..]));
        let hex = checksum.hex().unwrap();
        assert_eq!(hex.len(), 64);
        assert!(
            Checksum::new(ChecksumAlgorithm::Sha256, hex).is_err(),
            "hex stays a display form"
        );
        assert!(
            Checksum::from_digest(ChecksumAlgorithm::Sha256, &[0u8; 31]).is_err(),
            "a digest of the wrong width is refused, not stored"
        );
    }

    #[test]
    fn padding_is_part_of_the_wire_form() {
        assert!(Checksum::new(ChecksumAlgorithm::Sha256, HELLO_B64.trim_end_matches('=')).is_err());
        assert!(Checksum::new(ChecksumAlgorithm::Sha256, "Zg").is_err());
        assert_eq!(ChecksumAlgorithm::Sha256.digest_len(), 32);
        assert_eq!(ChecksumAlgorithm::Crc32.digest_len(), 4);
        assert_eq!(ChecksumAlgorithm::Sha512.digest_len(), 64);
    }

    #[test]
    fn roundtrip_through_display_form() {
        let checksum =
            Checksum::from_digest(ChecksumAlgorithm::Crc64Nvme, &[1, 2, 3, 4, 5, 6, 7, 8]).unwrap();
        let back: Checksum =
            serde_json::from_str(&serde_json::to_string(&checksum).unwrap()).unwrap();
        assert_eq!(back, checksum);
    }

    #[test]
    fn algorithm_names_match_provider_spelling() {
        assert_eq!(ChecksumAlgorithm::Crc32c.to_string(), "CRC32C");
        assert_eq!(ChecksumAlgorithm::Xxhash128.to_string(), "XXHASH128");
    }

    /// The tag parser is the one place that says what a stored algorithm means, so
    /// every name the enum prints must parse back, and a tag nobody can compute must
    /// not.
    #[test]
    fn every_algorithm_reads_its_tag_back() {
        for algorithm in [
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
            let tag = algorithm.to_string();
            assert_eq!(algorithm_of_tag(&tag), Some(algorithm), "{tag}");
            assert_eq!(
                algorithm_of_tag(&tag.to_ascii_lowercase()),
                Some(algorithm),
                "a catalog stores the tag in lower case"
            );
        }
        assert_eq!(algorithm_of_tag("sha256"), Some(ChecksumAlgorithm::Sha256));
        assert_eq!(
            algorithm_of_tag("  sha256  "),
            Some(ChecksumAlgorithm::Sha256)
        );
        assert_eq!(algorithm_of_tag("blake3"), None);
        assert_eq!(algorithm_of_tag(""), None);
    }
}
