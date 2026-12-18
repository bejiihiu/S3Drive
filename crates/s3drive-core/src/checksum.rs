//! Provider checksum types. The algorithm list is exactly what S3-style
//! providers accept; there is no BLAKE3 here on purpose -- providers do not
//! take it as a native checksum, it stays an internal integrity tool.

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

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

/// A checksum value together with the algorithm that produced it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Checksum {
    algorithm: ChecksumAlgorithm,
    value: String,
}

impl Checksum {
    pub fn new(algorithm: ChecksumAlgorithm, value: impl Into<String>) -> Result<Self, CoreError> {
        let value = value.into();
        let trimmed = value.trim();
        if trimmed.is_empty() || trimmed.contains(|c: char| c.is_whitespace() || c.is_control()) {
            return Err(CoreError::InvalidChecksum(value));
        }
        Ok(Self {
            algorithm,
            value: trimmed.to_owned(),
        })
    }

    pub fn algorithm(self) -> ChecksumAlgorithm {
        self.algorithm
    }

    pub fn value(&self) -> &str {
        &self.value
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
        let algorithm = match algo.trim().to_ascii_uppercase().as_str() {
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
            other => {
                return Err(de::Error::custom(format!(
                    "unknown checksum algorithm {other:?}"
                )));
            }
        };
        Self::new(algorithm, value).map_err(de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn validates_and_prints() {
        let checksum = Checksum::new(ChecksumAlgorithm::Sha256, " abc123 ").unwrap();
        assert_eq!(checksum.value(), "abc123");
        assert_eq!(checksum.algorithm, ChecksumAlgorithm::Sha256);
        assert_eq!(checksum.to_string(), "SHA256:abc123");
        assert!(Checksum::new(ChecksumAlgorithm::Md5, "").is_err());
        assert!(Checksum::new(ChecksumAlgorithm::Md5, "a b").is_err());
    }

    #[test]
    fn roundtrip_through_display_form() {
        let checksum = Checksum::new(ChecksumAlgorithm::Crc64Nvme, "xyz").unwrap();
        let back: Checksum =
            serde_json::from_str(&serde_json::to_string(&checksum).unwrap()).unwrap();
        assert_eq!(back, checksum);
    }

    #[test]
    fn algorithm_names_match_provider_spelling() {
        assert_eq!(ChecksumAlgorithm::Crc32c.to_string(), "CRC32C");
        assert_eq!(ChecksumAlgorithm::Xxhash128.to_string(), "XXHASH128");
    }
}
