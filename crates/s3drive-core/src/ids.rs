//! Identifier and revision types: `FileId`, `Etag`, `Revision`, `UploadId`,
//! `PartNumber`.

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use crate::error::CoreError;

/// Maximum multipart part number (provider limit, same everywhere we care).
pub const MAX_PART_NUMBER: u32 = 10_000;

/// Local file identity. UUIDv7: time-ordered, so ids sort roughly like the
/// journal order they will be stored in, and 16 bytes in SQLite instead of
/// a 26/36 character text form.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FileId(uuid::Uuid);

impl FileId {
    pub fn new_v7() -> Self {
        Self(uuid::Uuid::now_v7())
    }

    pub fn from_uuid(uuid: uuid::Uuid) -> Self {
        Self(uuid)
    }

    pub fn as_uuid(self) -> uuid::Uuid {
        self.0
    }
}

impl fmt::Display for FileId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<uuid::Uuid> for FileId {
    fn from(uuid: uuid::Uuid) -> Self {
        Self(uuid)
    }
}

/// An entity tag as returned by the provider, kept verbatim (including any
/// surrounding quotes): conditional headers must send back exactly what the
/// provider handed out.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Etag(String);

impl Etag {
    pub fn new(raw: impl Into<String>) -> Result<Self, CoreError> {
        let raw = raw.into();
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.chars().any(char::is_control) || trimmed.contains(' ') {
            return Err(CoreError::InvalidEtag(raw));
        }
        Ok(Self(trimmed.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Etag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Serialize for Etag {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for Etag {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::new(raw).map_err(de::Error::custom)
    }
}

/// The revision of an object: provider etag plus, on versioned buckets, the
/// version id (the bucket decides; on unversioned ones this stays `None`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision {
    pub etag: Option<Etag>,
    pub version_id: Option<String>,
}

impl Revision {
    pub fn new(etag: Option<Etag>, version_id: Option<String>) -> Result<Self, CoreError> {
        if let Some(version_id) = &version_id
            && (version_id.is_empty() || version_id.chars().any(char::is_control))
        {
            return Err(CoreError::InvalidVersionId(version_id.clone()));
        }
        Ok(Self { etag, version_id })
    }

    pub fn from_etag(etag: Etag) -> Self {
        Self {
            etag: Some(etag),
            version_id: None,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.etag.is_none() && self.version_id.is_none()
    }

    pub fn matches_etag(&self, etag: &Etag) -> bool {
        self.etag.as_ref() == Some(etag)
    }
}

/// Opaque multipart upload identifier handed out by the provider.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UploadId(String);

impl UploadId {
    pub fn new(raw: impl Into<String>) -> Result<Self, CoreError> {
        let raw = raw.into();
        if raw.is_empty() || raw.chars().any(char::is_control) {
            return Err(CoreError::InvalidUploadId(raw));
        }
        Ok(Self(raw))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for UploadId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Serialize for UploadId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for UploadId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::new(raw).map_err(de::Error::custom)
    }
}

/// Multipart part number, 1..=10000.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartNumber(u32);

impl PartNumber {
    pub fn new(value: u32) -> Result<Self, CoreError> {
        if value == 0 || value > MAX_PART_NUMBER {
            return Err(CoreError::InvalidPartNumber(value));
        }
        Ok(Self(value))
    }

    pub fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for PartNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Serialize for PartNumber {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u32(self.0)
    }
}

impl<'de> Deserialize<'de> for PartNumber {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = u32::deserialize(deserializer)?;
        Self::new(value).map_err(de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn file_ids_are_unique_v7() {
        let a = FileId::new_v7();
        let b = FileId::new_v7();
        assert_ne!(a, b);
        assert_eq!(a.as_uuid().get_version_num(), 7);
        let roundtrip: FileId = serde_json::from_str(&serde_json::to_string(&a).unwrap()).unwrap();
        assert_eq!(roundtrip, a);
    }

    #[test]
    fn etag_trims_and_validates() {
        assert_eq!(Etag::new("  \"abc\"  ").unwrap().as_str(), "\"abc\"");
        assert!(Etag::new("").is_err());
        assert!(Etag::new("has space").is_err());
        assert!(Etag::new("a\0b").is_err());
    }

    #[test]
    fn revision_matching() {
        let etag = Etag::new("\"v1\"").unwrap();
        let revision = Revision::from_etag(etag.clone());
        assert!(revision.matches_etag(&etag));
        assert!(!revision.matches_etag(&Etag::new("\"v2\"").unwrap()));
        assert!(!revision.is_empty());
        assert!(Revision::default().is_empty());
        assert!(Revision::new(None, Some(String::new())).is_err());
    }

    #[test]
    fn upload_id_and_part_number_validate() {
        assert_eq!(UploadId::new("u-1").unwrap().as_str(), "u-1");
        assert!(UploadId::new("").is_err());
        assert!(UploadId::new("a\u{7}b").is_err());
        assert_eq!(PartNumber::new(1).unwrap().get(), 1);
        assert_eq!(PartNumber::new(10_000).unwrap().get(), 10_000);
        assert_eq!(PartNumber::new(0), Err(CoreError::InvalidPartNumber(0)));
        assert_eq!(
            PartNumber::new(10_001),
            Err(CoreError::InvalidPartNumber(10_001))
        );
    }
}
