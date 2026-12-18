//! `ObjectKey`: a relative, `/`-separated object key.
//!
//! Rules are deliberately narrow -- this is a storage key, not a Windows path:
//! empty keys, NUL bytes, absolute paths (`/x`, `\x`, `C:\x`, `C:x`) and
//! empty / `.` / `..` segments are rejected, as are backslashes and control
//! characters inside segments. Directory prefixes are handled by listing
//! code with a raw prefix string, so a key never ends in `/` either.

use std::fmt;
use std::ops::Deref;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use crate::error::CoreError;

/// A validated object key inside the single bucket.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectKey(String);

impl ObjectKey {
    pub fn new(raw: impl Into<String>) -> Result<Self, CoreError> {
        let raw = raw.into();
        validate(&raw)?;
        Ok(Self(raw))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Parent key without the last segment, if there is one.
    pub fn parent(&self) -> Option<ObjectKey> {
        let parent = self.0.rsplit_once('/')?.0;
        if parent.is_empty() {
            None
        } else {
            // parent came from a validated key, so it validates too; still
            // route through new() instead of trusting that blindly.
            ObjectKey::new(parent.to_owned()).ok()
        }
    }

    /// Last segment of the key.
    pub fn file_name(&self) -> &str {
        self.0.rsplit('/').next().unwrap_or(&self.0)
    }
}

fn validate(raw: &str) -> Result<(), CoreError> {
    if raw.is_empty() {
        return Err(CoreError::EmptyObjectKey);
    }
    if raw.contains('\0') {
        return Err(CoreError::ObjectKeyContainsNul);
    }
    let bytes = raw.as_bytes();
    let looks_like_drive = bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':';
    if raw.starts_with('/') || raw.starts_with('\\') || looks_like_drive {
        return Err(CoreError::AbsoluteObjectKey(raw.to_owned()));
    }
    for segment in raw.split('/') {
        if segment.is_empty()
            || segment == "."
            || segment == ".."
            || segment.contains('\\')
            || segment.chars().any(char::is_control)
        {
            return Err(CoreError::InvalidObjectKeySegment(raw.to_owned()));
        }
    }
    Ok(())
}

impl fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Deref for ObjectKey {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for ObjectKey {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for ObjectKey {
    type Err = CoreError;

    fn from_str(raw: &str) -> Result<Self, CoreError> {
        Self::new(raw.to_owned())
    }
}

impl TryFrom<&str> for ObjectKey {
    type Error = CoreError;

    fn try_from(raw: &str) -> Result<Self, CoreError> {
        Self::new(raw.to_owned())
    }
}

impl TryFrom<String> for ObjectKey {
    type Error = CoreError;

    fn try_from(raw: String) -> Result<Self, CoreError> {
        Self::new(raw)
    }
}

impl Serialize for ObjectKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for ObjectKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::new(raw).map_err(de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn accepts_normal_relative_keys() {
        let key = ObjectKey::new("projects/game/src/main.rs").unwrap();
        assert_eq!(key.as_str(), "projects/game/src/main.rs");
        assert_eq!(key.file_name(), "main.rs");
        assert_eq!(key.parent().unwrap().as_str(), "projects/game/src");
        assert!(ObjectKey::new("main.rs").unwrap().parent().is_none());
        assert_eq!(ObjectKey::new("a").unwrap().file_name(), "a");
    }

    #[test]
    fn rejects_empty_and_nul() {
        assert_eq!(ObjectKey::new(""), Err(CoreError::EmptyObjectKey));
        assert_eq!(ObjectKey::new("a\0b"), Err(CoreError::ObjectKeyContainsNul));
    }

    #[test]
    fn rejects_absolute_paths() {
        for raw in [
            "/etc/passwd",
            "\\windows\\x",
            "C:\\temp\\x",
            "C:/temp/x",
            "c:relative",
        ] {
            assert!(
                matches!(ObjectKey::new(raw), Err(CoreError::AbsoluteObjectKey(_))),
                "expected absolute rejection for {raw:?}, got {:?}",
                ObjectKey::new(raw)
            );
        }
    }

    #[test]
    fn rejects_bad_segments() {
        for raw in [
            "a//b", "a/./b", "a/../b", "..", ".", "a/", "/a", "a\\b", "a\u{1}b",
        ] {
            assert!(
                ObjectKey::new(raw).is_err(),
                "expected rejection for {raw:?}"
            );
        }
    }

    #[test]
    fn parses_and_prints() {
        let key: ObjectKey = "a/b.txt".parse().unwrap();
        assert_eq!(key.to_string(), "a/b.txt");
        assert_eq!(&*key, "a/b.txt");
    }
}
