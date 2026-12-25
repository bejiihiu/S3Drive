use s3drive_core::ObjectKey;
use thiserror::Error;

/// Failures of a storage operation, classified the way the filesystem layer
/// above needs them -- not the way a provider happens to spell them.
///
/// Conditional-write failures arrive from providers as untyped error codes,
/// so adapters must classify by code/status into the variants below
/// (`PreconditionFailed` for 412, `ConditionalConflict` for 409) instead of
/// matching provider enum variants, several of which do not even exist for
/// these codes. Anything unclassified lands in `Provider` with its code kept.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("operation cancelled")]
    Cancelled,
    #[error("object not found: {key}")]
    NotFound { key: ObjectKey },
    #[error("precondition failed: the object changed underneath the write")]
    PreconditionFailed,
    #[error("conditional request conflict")]
    ConditionalConflict,
    #[error("checksum mismatch: expected {expected}, got {actual}")]
    ChecksumMismatch { expected: String, actual: String },
    #[error("invalid storage request: {0}")]
    InvalidRequest(String),
    #[error("multipart upload not found: {0}")]
    NoSuchUpload(String),
    /// The member this write targets has no room for it: `needed` bytes asked
    /// for, `free` reported by the capacity ledger.
    ///
    /// A full disk is not a transient condition, so this is **not** retryable by
    /// re-issuing the same call: the caller has to place the bytes elsewhere or
    /// refuse the write.
    #[error("member {member} has no room: needed {needed} bytes, {free} free")]
    InsufficientCapacity {
        /// Member the write was placed on.
        member: String,
        /// Bytes the caller asked to write.
        needed: u64,
        /// Bytes the member (or pool ledger) reported free.
        free: u64,
    },
    /// A member could not be reached at all.
    ///
    /// like a full member, this is **not** retryable in place: the caller
    /// retries against a different copy or a different member, never by
    /// re-issuing the same call, so `is_retryable()` is false and the retry
    /// policy above does not loop on it.
    #[error("member {member} unavailable: {reason}")]
    Unavailable {
        /// Member that could not be reached.
        member: String,
        /// Why it was unreachable, for the trace.
        reason: String,
    },
    #[error("provider error{code:?}: {message}")]
    Provider {
        /// Provider error code (e.g. `SlowDown`, `InvalidPart`) when known.
        code: Option<String>,
        message: String,
    },
}

impl StorageError {
    pub fn provider(code: Option<String>, message: impl Into<String>) -> Self {
        Self::Provider {
            code,
            message: message.into(),
        }
    }

    /// Whether retrying the same operation could plausibly succeed.
    /// Precondition failures, not-found, checksum and invalid-request errors
    /// are permanent by definition; a conditional conflict is retryable for a
    /// single put (the caller re-checks the revision first) -- multipart
    /// callers must restart the whole upload instead, see the store docs.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Cancelled
            | Self::NotFound { .. }
            | Self::PreconditionFailed
            | Self::ChecksumMismatch { .. }
            | Self::InvalidRequest(_)
            | Self::NoSuchUpload(_)
            | Self::InsufficientCapacity { .. }
            | Self::Unavailable { .. } => false,
            Self::ConditionalConflict => true,
            Self::Provider { code, .. } => code.as_deref().is_some_and(is_retryable_code),
        }
    }
}

fn is_retryable_code(code: &str) -> bool {
    // provider codes that mean "slow down / try again later" rather than
    // "you asked for something wrong".
    matches!(
        code,
        "SlowDown"
            | "RequestTimeout"
            | "RequestThrottled"
            | "Throttling"
            | "ThrottlingException"
            | "ServiceUnavailable"
            | "InternalError"
            | "503"
            | "500"
            | "429"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable_classification() {
        assert!(!StorageError::Cancelled.is_retryable());
        assert!(!StorageError::PreconditionFailed.is_retryable());
        assert!(StorageError::ConditionalConflict.is_retryable());
        assert!(StorageError::provider(Some("SlowDown".into()), "slow").is_retryable());
        assert!(StorageError::provider(Some("503".into()), "down").is_retryable());
        assert!(!StorageError::provider(Some("InvalidPart".into()), "bad").is_retryable());
        assert!(!StorageError::provider(None, "mystery").is_retryable());
        assert!(
            !StorageError::ChecksumMismatch {
                expected: "a".into(),
                actual: "b".into(),
            }
            .is_retryable()
        );
        assert!(!StorageError::InvalidRequest("x".into()).is_retryable());
    }

    /// A full member and an unreachable member are the two failures a pool
    /// meets that a single bucket never did. Neither is fixed by trying the same
    /// call again: the first needs the bytes placed elsewhere, the second needs
    /// another copy or another member. So both are permanent for this call, and
    /// the retry policy above must not loop on them.
    #[test]
    fn capacity_and_availability_failures_are_not_retryable_in_place() {
        let full = StorageError::InsufficientCapacity {
            member: "r2-eu".into(),
            needed: 10,
            free: 4,
        };
        assert!(!full.is_retryable());

        let offline = StorageError::Unavailable {
            member: "b2-us".into(),
            reason: "connect timeout".into(),
        };
        assert!(!offline.is_retryable());
    }
}
