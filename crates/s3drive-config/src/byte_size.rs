//! Byte sizes in config: human strings (`"32MiB"`, `"100GB"`) or plain
//! integers (bytes), stored as a plain `u64` underneath.
//!
//! Parsing goes through `s3drive-utils` -- see that crate for the exact
//! grammar. Serializing writes the plain `"12345B"` form so a config we emit
//! re-parses to the same value.

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use crate::error::ConfigError;

/// A byte count from the config file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteSize(pub u64);

impl ByteSize {
    pub const fn from_bytes(bytes: u64) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(self) -> u64 {
        self.0
    }
}

impl Serialize for ByteSize {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&format!("{}B", self.0))
    }
}

impl<'de> Deserialize<'de> for ByteSize {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;

        impl de::Visitor<'_> for Visitor {
            type Value = ByteSize;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a byte size like \"32MiB\" or a plain integer byte count")
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                s3drive_utils::parse_byte_size(value)
                    .map(ByteSize)
                    .map_err(|_| de::Error::custom(format!("invalid byte size {value:?}")))
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
                u64::try_from(value)
                    .map(ByteSize)
                    .map_err(|_| de::Error::custom(format!("byte size {value} is negative")))
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
                Ok(ByteSize(value))
            }
        }

        deserializer.deserialize_any(Visitor)
    }
}

/// Parse a byte size from an environment-style string.
pub(crate) fn parse_env(name: &str, value: &str) -> Result<ByteSize, ConfigError> {
    s3drive_utils::parse_byte_size(value)
        .map(ByteSize)
        .map_err(|source| ConfigError::InvalidEnv {
            name: name.to_owned(),
            value: value.to_owned(),
            message: source.to_string(),
        })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn parses_strings_and_numbers() {
        assert_eq!(
            serde_json::from_str::<ByteSize>("\"32MiB\"").unwrap().0,
            32 * 1024 * 1024
        );
        assert_eq!(serde_json::from_str::<ByteSize>("512").unwrap().0, 512);
        assert!(serde_json::from_str::<ByteSize>("\"nope\"").is_err());
        assert!(serde_json::from_str::<ByteSize>("-1").is_err());
    }

    #[test]
    fn serializes_back_to_parseable_form() {
        let size = ByteSize(1536);
        let text = serde_json::to_string(&size).unwrap();
        assert_eq!(text, "\"1536B\"");
        assert_eq!(serde_json::from_str::<ByteSize>(&text).unwrap(), size);
    }
}
