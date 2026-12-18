//! Request/outcome types for the single-object operations.

use bytes::Bytes;
use s3drive_core::{ByteRange, Checksum, ObjectKey, ReadCondition, WriteCondition};

use crate::error::StorageError;

pub use s3drive_core::{CopyOutcome, ListPageOutcome, ObjectMetadata, PutOutcome};

/// Maximum keys per listing page (provider limit).
pub const MAX_LIST_KEYS: u32 = 1_000;

/// Ranged read of one object.
#[derive(Debug, Clone)]
pub struct GetRangeRequest {
    pub key: ObjectKey,
    pub range: ByteRange,
    pub condition: ReadCondition,
    /// When set, the returned bytes must match this checksum or the call
    /// fails with [`StorageError::ChecksumMismatch`].
    pub expected_checksum: Option<Checksum>,
}

impl GetRangeRequest {
    pub fn new(key: ObjectKey, range: ByteRange) -> Self {
        Self {
            key,
            range,
            condition: ReadCondition::unconditional(),
            expected_checksum: None,
        }
    }
}

/// Bytes of one range plus the revision they were read from.
#[derive(Debug, Clone)]
pub struct GetRangeOutcome {
    pub data: Bytes,
    pub revision: s3drive_core::Revision,
    /// Total object size when the provider reports it.
    pub total_size: Option<u64>,
    pub checksum: Option<Checksum>,
}

/// Metadata lookup for one object.
#[derive(Debug, Clone)]
pub struct HeadRequest {
    pub key: ObjectKey,
    pub condition: ReadCondition,
}

impl HeadRequest {
    pub fn new(key: ObjectKey) -> Self {
        Self {
            key,
            condition: ReadCondition::unconditional(),
        }
    }
}

/// Single-object conditional write. `data` is the whole object and must fit
/// the single-put ceiling of the endpoint; larger files go through the
/// multipart lifecycle instead of being buffered here.
#[derive(Debug, Clone)]
pub struct PutRequest {
    pub key: ObjectKey,
    pub data: Bytes,
    pub condition: WriteCondition,
    /// Checksum to send with the write; the provider verifies it.
    pub checksum: Option<Checksum>,
    pub content_type: Option<String>,
}

impl PutRequest {
    pub fn new(key: ObjectKey, data: Bytes) -> Self {
        Self {
            key,
            data,
            condition: WriteCondition::Unconditional,
            checksum: None,
            content_type: None,
        }
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
}

/// Delete one object, optionally guarded by a read condition (etags).
#[derive(Debug, Clone)]
pub struct DeleteRequest {
    pub key: ObjectKey,
    pub condition: ReadCondition,
}

impl DeleteRequest {
    pub fn new(key: ObjectKey) -> Self {
        Self {
            key,
            condition: ReadCondition::unconditional(),
        }
    }
}

/// Server-side copy. `source_condition` guards the source object,
/// `condition` guards the destination (create-new vs overwrite-known).
#[derive(Debug, Clone)]
pub struct CopyRequest {
    pub source: ObjectKey,
    pub destination: ObjectKey,
    pub source_condition: ReadCondition,
    pub condition: WriteCondition,
}

impl CopyRequest {
    pub fn new(source: ObjectKey, destination: ObjectKey) -> Self {
        Self {
            source,
            destination,
            source_condition: ReadCondition::unconditional(),
            condition: WriteCondition::Unconditional,
        }
    }
}

/// One page of a listing. `prefix` is a raw key prefix (not necessarily a
/// whole path), `delimiter` collapses everything past it into common
/// prefixes -- the usual directory-listing shape.
#[derive(Debug, Clone)]
pub struct ListRequest {
    pub prefix: String,
    pub delimiter: Option<String>,
    pub max_keys: u32,
    pub continuation_token: Option<String>,
}

impl Default for ListRequest {
    fn default() -> Self {
        Self {
            prefix: String::new(),
            delimiter: None,
            max_keys: MAX_LIST_KEYS,
            continuation_token: None,
        }
    }
}

impl ListRequest {
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
            ..Self::default()
        }
    }

    pub fn validate(&self) -> Result<(), StorageError> {
        if self.prefix.contains('\0') {
            return Err(StorageError::InvalidRequest(
                "listing prefix contains a NUL byte".to_owned(),
            ));
        }
        if self.prefix.starts_with('/') || self.prefix.starts_with('\\') {
            return Err(StorageError::InvalidRequest(format!(
                "listing prefix {:?} must be relative",
                self.prefix
            )));
        }
        if self.max_keys == 0 || self.max_keys > MAX_LIST_KEYS {
            return Err(StorageError::InvalidRequest(format!(
                "max_keys {} is outside 1..={MAX_LIST_KEYS}",
                self.max_keys
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_core::ObjectKey;

    fn key() -> ObjectKey {
        ObjectKey::new("a/b.txt").unwrap()
    }

    #[test]
    fn request_defaults_are_unconditional() {
        let get = GetRangeRequest::new(key(), ByteRange::open_ended(0));
        assert!(get.condition.is_unconditional() && get.expected_checksum.is_none());
        assert!(PutRequest::new(key(), Bytes::new()).condition == WriteCondition::Unconditional);
        assert!(DeleteRequest::new(key()).condition.is_unconditional());
    }

    #[test]
    fn list_request_validates() {
        assert!(ListRequest::new("a/").validate().is_ok());
        assert!(ListRequest::default().validate().is_ok());
        let mut bad = ListRequest::new("a");
        bad.max_keys = 0;
        assert!(bad.validate().is_err());
        bad.max_keys = MAX_LIST_KEYS + 1;
        assert!(bad.validate().is_err());
        let mut nul = ListRequest::new("a\0b");
        nul.max_keys = 10;
        assert!(matches!(
            nul.validate(),
            Err(StorageError::InvalidRequest(_))
        ));
    }

    #[test]
    fn copy_request_keeps_source_and_destination_apart() {
        let copy = CopyRequest::new(key(), ObjectKey::new("c.txt").unwrap());
        assert_eq!(copy.source.as_str(), "a/b.txt");
        assert_eq!(copy.destination.as_str(), "c.txt");
        assert!(copy.source_condition.is_unconditional());
    }
}
