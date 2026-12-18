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
            | Self::NoSuchUpload(_) => false,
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
}
