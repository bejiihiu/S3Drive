//! Object metadata and the outcome types returned by head/put/list/copy.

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
}

impl ObjectMetadata {
    pub fn new(key: ObjectKey, size: u64, revision: Revision) -> Self {
        Self {
            key,
            size,
            revision,
            checksum: None,
        }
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

    #[test]
    fn empty_list_page_defaults() {
        let page = ListPageOutcome::default();
        assert!(
            page.entries.is_empty() && !page.is_truncated && page.next_continuation_token.is_none()
        );
    }
}
