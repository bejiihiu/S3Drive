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
    /// Conditional-write support (`If-Match` / `If-None-Match`) on
    /// `PutObject` / `CompleteMultipartUpload`.
    ///
    /// This says nothing about guarded deletes: `DeleteObject` with
    /// `If-Match` is a separate axis, answered by
    /// [`ObjectStore::conditional_delete`](crate::ObjectStore::conditional_delete)
    /// (default `Unknown`). Treating the write answer as a delete answer
    /// would send a looking-guarded delete to an endpoint that may ignore it.
    pub conditional_writes: ConditionalWriteSupport,
    /// Whether `CompleteMultipartUpload` honours the same condition headers a
    /// plain put does. Some endpoints accept `If-None-Match` on `PutObject`
    /// and quietly ignore it on complete -- that combination is worse than no
    /// condition at all, because the commit looks guarded and is not.
    ///
    /// `Unknown` inherits [`Self::conditional_writes`]: an endpoint that was
    /// not probed for this separately is assumed to behave like its puts, so a
    /// profile that only states conditional writes keeps working. Only an
    /// explicit `Unavailable` takes the condition away from multipart.
    pub conditional_complete: ConditionalWriteSupport,
    /// Multipart upload lifecycle is supported at all. A commit larger than
    /// the engine's single-put threshold cannot land without it, and the
    /// engine refuses that commit before it asks for an upload.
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
            conditional_complete: ConditionalWriteSupport::Unknown,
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

    /// The same question for a multipart complete, which has its own answer:
    /// see [`Self::conditional_complete`] for the inheritance rule.
    pub fn supports_complete_condition(&self, condition: &s3drive_core::WriteCondition) -> bool {
        if matches!(condition, s3drive_core::WriteCondition::Unconditional) {
            return true;
        }
        match self.conditional_complete {
            ConditionalWriteSupport::Confirmed => true,
            ConditionalWriteSupport::Unavailable => false,
            ConditionalWriteSupport::Unknown => self.conditional_writes.is_confirmed(),
        }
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
    fn an_unstated_complete_inherits_the_put_answer() {
        // the common profile: writes confirmed, complete never probed apart
        let inherited = Capabilities {
            conditional_writes: ConditionalWriteSupport::Confirmed,
            ..Capabilities::default()
        };
        assert!(
            inherited.supports_complete_condition(&WriteCondition::CreateNew),
            "an unprobed complete follows the put"
        );
        // and the same inheritance works the other way round
        assert!(!Capabilities::default().supports_complete_condition(&WriteCondition::CreateNew));
    }

    #[test]
    fn an_explicit_complete_answer_beats_the_put() {
        let ignored_on_complete = Capabilities {
            conditional_writes: ConditionalWriteSupport::Confirmed,
            conditional_complete: ConditionalWriteSupport::Unavailable,
            ..Capabilities::default()
        };
        assert!(
            ignored_on_complete.supports_condition(&WriteCondition::CreateNew),
            "a plain put still carries the condition"
        );
        assert!(
            !ignored_on_complete.supports_complete_condition(&WriteCondition::CreateNew),
            "the complete is not allowed to pretend"
        );
        // unconditional is always fine, whatever the endpoint says
        assert!(ignored_on_complete.supports_complete_condition(&WriteCondition::Unconditional));

        let complete_only = Capabilities {
            conditional_writes: ConditionalWriteSupport::Unavailable,
            conditional_complete: ConditionalWriteSupport::Confirmed,
            ..Capabilities::default()
        };
        assert!(complete_only.supports_complete_condition(&WriteCondition::CreateNew));
        assert!(!complete_only.supports_condition(&WriteCondition::CreateNew));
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
