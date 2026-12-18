//! What a provider endpoint actually supports, as probed by a conformance
//! run -- not as hoped. `Unknown` is the safe default: anything unconfirmed
//! is treated as unavailable until probed, because silently assuming
//! conditional writes on a provider that ignores them loses other clients'
//! data.

use s3drive_core::ChecksumAlgorithm;

/// Conditional-write support (`If-Match` / `If-None-Match`) on this endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConditionalWriteSupport {
    /// Confirmed by probing: exactly one of two concurrent conditional
    /// creates wins, the loser gets a precondition failure.
    Confirmed,
    /// Confirmed absent / ignored by the provider.
    Unavailable,
    /// Not probed yet. Treated as unavailable for commit safety.
    Unknown,
}

impl ConditionalWriteSupport {
    pub fn is_confirmed(self) -> bool {
        matches!(self, Self::Confirmed)
    }
}

/// Provider capabilities for one endpoint/bucket pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Capabilities {
    pub conditional_writes: ConditionalWriteSupport,
    /// Multipart upload lifecycle is supported at all.
    pub multipart: bool,
    /// Checksum algorithms the provider accepts on put/upload-part/complete.
    pub checksums: Vec<ChecksumAlgorithm>,
    /// Requests must use path-style addressing (`endpoint/bucket/key`).
    pub path_style: bool,
    /// Bucket has versioning enabled (revision carries a version id).
    pub versioning: bool,
    /// Server-side copy is supported.
    pub copy: bool,
    /// Ranged reads are supported.
    pub range_reads: bool,
}

impl Default for Capabilities {
    fn default() -> Self {
        Self {
            conditional_writes: ConditionalWriteSupport::Unknown,
            multipart: false,
            checksums: Vec::new(),
            path_style: false,
            versioning: false,
            copy: false,
            range_reads: false,
        }
    }
}

impl Capabilities {
    /// A write condition may only be sent when the endpoint confirmed it;
    /// sending one to a provider that silently ignores it is worse than not
    /// sending it at all.
    pub fn supports_condition(&self, condition: &s3drive_core::WriteCondition) -> bool {
        if matches!(condition, s3drive_core::WriteCondition::Unconditional) {
            return true;
        }
        self.conditional_writes.is_confirmed()
    }

    pub fn supports_checksum(&self, algorithm: ChecksumAlgorithm) -> bool {
        self.checksums.contains(&algorithm)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use s3drive_core::WriteCondition;

    #[test]
    fn unknown_is_not_confirmed() {
        assert!(!Capabilities::default().conditional_writes.is_confirmed());
        assert!(!Capabilities::default().supports_condition(&WriteCondition::CreateNew));
        assert!(Capabilities::default().supports_condition(&WriteCondition::Unconditional));
    }

    #[test]
    fn confirmed_supports_conditions_and_checksums() {
        let caps = Capabilities {
            conditional_writes: ConditionalWriteSupport::Confirmed,
            checksums: vec![ChecksumAlgorithm::Sha256],
            ..Capabilities::default()
        };
        assert!(caps.supports_condition(&WriteCondition::CreateNew));
        assert!(caps.supports_checksum(ChecksumAlgorithm::Sha256));
        assert!(!caps.supports_checksum(ChecksumAlgorithm::Md5));
    }
}
