//! Object metadata and the outcome types returned by head/put/list/copy.

use std::time::SystemTime;

use serde::{Deserialize, Serialize};

use crate::ids::Revision;
use crate::{Checksum, ObjectKey};

/// Metadata of one object, as reported by head and list operations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectMetadata {
    pub key: ObjectKey,
    pub size: u64,
    pub revision: Revision,
    pub checksum: Option<Checksum>,
    /// The bucket's own `LastModified` for the object. `HEAD` and `LIST` both
    /// carry it; the write path does not (a put answers with an etag, not a
    /// time). `None` means the answer did not say, or said something no host
    /// clock can represent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_modified: Option<SystemTime>,
}

impl ObjectMetadata {
    pub fn new(key: ObjectKey, size: u64, revision: Revision) -> Self {
        Self {
            key,
            size,
            revision,
            checksum: None,
            last_modified: None,
        }
    }

    /// Attach the time the bucket reported for the object.
    #[must_use]
    pub fn with_last_modified(mut self, at: SystemTime) -> Self {
        self.last_modified = Some(at);
        self
    }
}

/// Outcome of a successful put.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutOutcome {
    pub key: ObjectKey,
    pub revision: Revision,
    pub size: u64,
    pub checksum: Option<Checksum>,
}

/// Outcome of a successful copy: destination key and its new revision.
/// (Copy size equals source size; callers that need it use head.)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyOutcome {
    pub key: ObjectKey,
    pub revision: Revision,
}

/// One page of a listing. `next_continuation_token` is `None` on the last
/// page; `common_prefixes` holds the collapsed directory-like prefixes when
/// a delimiter was used.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListPageOutcome {
    pub entries: Vec<ObjectMetadata>,
    pub common_prefixes: Vec<String>,
    pub next_continuation_token: Option<String>,
    pub is_truncated: bool,
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::Etag;

    #[test]
    fn metadata_construction() {
        let key = ObjectKey::new("a/b.txt").unwrap();
        let metadata = ObjectMetadata::new(
            key.clone(),
            42,
            Revision::from_etag(Etag::new("\"e\"").unwrap()),
        );
        assert_eq!(metadata.key, key);
        assert_eq!(metadata.size, 42);
        assert!(metadata.checksum.is_none());
    }

    /// The bucket's time travels with the metadata: a reader that only has a
    /// head answer still knows when the object was last written, which is what
    /// lets the index adopt somebody else's timestamp instead of its own clock.
    #[test]
    fn metadata_carries_the_providers_last_modified() {
        use std::time::Duration;

        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let metadata = ObjectMetadata::new(
            ObjectKey::new("a/b.txt").unwrap(),
            7,
            Revision::from_etag(Etag::new("\"e\"").unwrap()),
        )
        .with_last_modified(at);
        assert_eq!(metadata.last_modified, Some(at));

        let json = serde_json::to_string(&metadata).unwrap();
        let back: ObjectMetadata = serde_json::from_str(&json).unwrap();
        assert_eq!(back, metadata, "the time round-trips");
    }

    /// A payload written before the field existed has no `last_modified` and
    /// must still deserialize — as "the answer did not say", not as an error.
    #[test]
    fn metadata_without_a_time_still_deserializes() {
        let old = r#"{"key":"a/b.txt","size":1,
            "revision":{"etag":null,"version_id":null},"checksum":null}"#;
        let back: ObjectMetadata = serde_json::from_str(old).unwrap();
        assert_eq!(back.last_modified, None);
        assert_eq!(back.revision, Revision::new(None, None).unwrap());
    }

    #[test]
    fn empty_list_page_defaults() {
        let page = ListPageOutcome::default();
        assert!(
            page.entries.is_empty() && !page.is_truncated && page.next_continuation_token.is_none()
        );
    }
}
