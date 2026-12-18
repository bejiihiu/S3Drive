//! The block identity: `(file, revision, block index)`.
//!
//! The revision is flattened into its etag + version-id parts because moka
//! keys need `Hash` and core's `Revision` does not derive it -- and because
//! the flattening makes the stale-revision story impossible to get wrong:
//! a block stored under revision A simply has a different key than the same
//! offset under revision B, so serving stale bytes as current would require
//! deliberately building the old key.

use std::fmt;

use s3drive_core::{Etag, FileId, Revision};

/// Identity of one cached block: which file, which revision of it, and the
/// block's index inside the file (byte offset = index * block size).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockKey {
    file_id: FileId,
    etag: Option<Etag>,
    version_id: Option<String>,
    block_index: u64,
}

impl BlockKey {
    pub fn new(file_id: FileId, revision: Revision, block_index: u64) -> Self {
        Self {
            file_id,
            etag: revision.etag,
            version_id: revision.version_id,
            block_index,
        }
    }

    pub fn file_id(&self) -> FileId {
        self.file_id
    }

    pub fn etag(&self) -> Option<&Etag> {
        self.etag.as_ref()
    }

    pub fn version_id(&self) -> Option<&str> {
        self.version_id.as_deref()
    }

    pub fn block_index(&self) -> u64 {
        self.block_index
    }

    /// Rebuild the revision this key was minted from.
    pub fn revision(&self) -> Revision {
        Revision {
            etag: self.etag.clone(),
            version_id: self.version_id.clone(),
        }
    }

    /// Whether this key belongs to `revision` -- the check done before bytes
    /// are handed out, so an entry keyed by an older revision can never be
    /// served as the current one even if it somehow shows up in a lookup.
    pub fn matches_revision(&self, revision: &Revision) -> bool {
        self.etag == revision.etag && self.version_id == revision.version_id
    }

    /// Canonical byte form fed into the disk-layout hash.
    pub fn canonical(&self) -> String {
        format!(
            "{}|{}|{}|{}",
            self.file_id,
            self.etag.as_ref().map_or("", |e| e.as_str()),
            self.version_id.as_deref().unwrap_or(""),
            self.block_index
        )
    }

    /// BLAKE3 hex of [`BlockKey::canonical`] -- the on-disk file stem. The
    /// first two hex chars double as the shard directory, so a flat blocks
    /// dir never grows to filesystem-hostile sizes.
    pub fn fingerprint(&self) -> String {
        blake3::hash(self.canonical().as_bytes())
            .to_hex()
            .to_string()
    }
}

impl fmt::Display for BlockKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}#{}@{}",
            self.file_id,
            self.etag.as_ref().map_or("-", |e| e.as_str()),
            self.block_index
        )
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn rev(n: u8) -> Revision {
        Revision::from_etag(Etag::new(format!("\"v{n}\"")).unwrap())
    }

    #[test]
    fn revision_is_part_of_identity() {
        let file = FileId::new_v7();
        let a = BlockKey::new(file, rev(1), 3);
        let b = BlockKey::new(file, rev(2), 3);
        let a2 = BlockKey::new(file, rev(1), 3);
        assert_ne!(a, b, "same offset, different revision must differ");
        assert_eq!(a, a2);
        assert!(a.matches_revision(&rev(1)));
        assert!(!a.matches_revision(&rev(2)));
        assert_eq!(a.revision(), rev(1));
        assert_ne!(a.fingerprint(), b.fingerprint());
        assert_eq!(a.fingerprint().len(), 64);
    }

    #[test]
    fn version_id_separates_keys_too() {
        let file = FileId::new_v7();
        let base = Revision::from_etag(Etag::new("\"v1\"").unwrap());
        let versioned = Revision::new(base.etag.clone(), Some("ver-9".into())).unwrap();
        assert_ne!(
            BlockKey::new(file, base, 0),
            BlockKey::new(file, versioned, 0)
        );
    }
}
