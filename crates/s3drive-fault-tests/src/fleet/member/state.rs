//! The bytes and bookkeeping one member holds.
//!
//! Kept apart from the member's behaviour so the object store impl and the
//! multipart impl share one state type without either owning it.

use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;

use bytes::Bytes;
use s3drive_core::WriteCondition;

use super::sanitize;

/// A stored object and the provider-side facts about it.
#[derive(Debug, Clone)]
pub(crate) struct StoredObject {
    pub(crate) data: Bytes,
    pub(crate) etag: String,
    pub(crate) modified_ms: u64,
    /// The digest this member holds for the bytes, which it answers on a read.
    pub(crate) checksum: Option<s3drive_core::Checksum>,
}

/// A deleted object that a stale `head` can still see, and how many `heads`
/// remain in its consistency window.
#[derive(Debug, Clone)]
pub(crate) struct Ghost {
    pub(crate) size: u64,
    pub(crate) etag: String,
    pub(crate) modified_ms: u64,
    pub(crate) heads_left: u32,
}

#[derive(Debug, Clone)]
pub(crate) struct StoredPart {
    pub(crate) data: Bytes,
    pub(crate) etag: String,
    /// The part's own digest, when the upload carried one.
    pub(crate) checksum: Option<s3drive_core::Checksum>,
}

#[derive(Debug, Clone)]
pub(crate) struct StoredUpload {
    pub(crate) key: String,
    pub(crate) parts: BTreeMap<u32, StoredPart>,
}

#[derive(Debug)]
pub(crate) struct State {
    pub(crate) objects: BTreeMap<String, StoredObject>,
    pub(crate) uploads: BTreeMap<String, StoredUpload>,
    pub(crate) ghosts: BTreeMap<String, Ghost>,
    next_etag: u64,
    pub(crate) next_upload: u64,
}

impl State {
    pub(crate) fn new() -> Self {
        Self {
            objects: BTreeMap::new(),
            uploads: BTreeMap::new(),
            ghosts: BTreeMap::new(),
            next_etag: 1,
            next_upload: 1,
        }
    }

    /// A fresh etag carrying the member's name, so the same bytes on two
    /// members are provably not the same revision: the tag never transfers.
    pub(crate) fn next_etag(&mut self, member_id: &str) -> String {
        let n = self.next_etag;
        self.next_etag += 1;
        format!("\"{}-e{n}\"", sanitize(member_id))
    }

    /// Every byte the member holds across objects: the ledger its configured
    /// capacity is measured against. Counted on demand, which is why a member
    /// with no capacity configured never pays for it.
    pub(crate) fn used_bytes(&self) -> u64 {
        self.objects
            .values()
            .map(|object| object.data.len() as u64)
            .sum()
    }

    /// Bytes the member holds under one key, `0` when it holds nothing there.
    pub(crate) fn held_at(&self, key: &str) -> u64 {
        self.objects
            .get(key)
            .map_or(0, |object| object.data.len() as u64)
    }

    pub(crate) fn condition_ok(&self, key: &str, condition: &WriteCondition) -> bool {
        let existing = self.objects.get(key);
        match condition {
            WriteCondition::Unconditional => true,
            WriteCondition::CreateNew => existing.is_none(),
            WriteCondition::MatchEtag(etag) => existing.is_some_and(|o| o.etag == etag.as_str()),
            WriteCondition::MatchRevision(revision) => match (&revision.etag, existing) {
                (Some(etag), Some(object)) => object.etag == etag.as_str(),
                _ => false,
            },
        }
    }
}

/// Per-member traffic counters. Fleet sums them; a test reads one.
#[derive(Debug, Default)]
pub(crate) struct Counters {
    pub(crate) requests: AtomicU64,
    pub(crate) bytes_in: AtomicU64,
    pub(crate) bytes_accepted: AtomicU64,
    pub(crate) bytes_out: AtomicU64,
}
