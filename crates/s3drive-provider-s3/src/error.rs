//! Error classification: provider codes -> our `StorageError` variants.
//!
//! The ugly fact this module exists for: in aws-sdk-s3 1.166.0 the codes we
//! care most about (`PreconditionFailed` 412, `ConditionalRequestConflict`
//! 409, `InvalidPart`) are NOT typed enum variants on any operation error --
//! they arrive as `Unhandled` with a code string. Variant matching would
//! silently miss every conditional-write failure, so classification is by
//! `code()` (plus a few status-shaped codes some providers use), with typed
//! variants covered because their `code()` reports the variant name.

use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_types::error::metadata::ProvideErrorMetadata;
use s3drive_core::ObjectKey;
use s3drive_storage::StorageError;

/// Synthetic codes for failures that never reached the provider (transport,
/// timeout, broken stream). They are deliberately not provider spellings:
/// nobody downstream should mistake them for wire codes.
pub(crate) const CODE_SDK_TIMEOUT: &str = "SdkTimeout";
pub(crate) const CODE_SDK_DISPATCH: &str = "SdkDispatchFailure";
pub(crate) const CODE_SDK_RESPONSE: &str = "SdkResponseError";
pub(crate) const CODE_SDK_STREAM: &str = "SdkStreamError";

/// Classify one provider error code (+ message) into our error taxonomy.
/// Pure function of the strings, so the verbatim-fixture unit tests below
/// exercise exactly the table the live path uses.
pub(crate) fn classify_code(
    code: Option<&str>,
    message: &str,
    key: Option<&ObjectKey>,
    upload_id: Option<&str>,
) -> StorageError {
    match code {
        // 412: terminal, never retry (trait is_retryable agrees).
        Some("PreconditionFailed") | Some("412") => StorageError::PreconditionFailed,
        // 409: retryable for a single put; multipart complete surfaces it
        // immediately instead (see store docs -- the upload must restart).
        Some("ConditionalRequestConflict") | Some("409") => StorageError::ConditionalConflict,
        Some("NoSuchKey") | Some("NotFound") | Some("404") => match key {
            Some(key) => StorageError::NotFound { key: key.clone() },
            None => StorageError::provider(code.map(str::to_owned), message),
        },
        Some("NoSuchUpload") => StorageError::NoSuchUpload(upload_id.unwrap_or(message).to_owned()),
        // everything else keeps its provider code verbatim: InvalidPart,
        // BadDigest, InvalidRequest, SlowDown, throttling, 5xx, ...
        Some(other) => StorageError::provider(Some(other.to_owned()), message),
        None => StorageError::provider(None, message),
    }
}

/// Classify a full `SdkError<E, R>` from a fluent builder `send()`.
/// `R` is the raw response type carried by `SdkError` variants we don't
/// inspect; it needs no bounds since we only look at `E` and the variants.
pub(crate) fn classify_sdk<E, R>(
    error: SdkError<E, R>,
    key: Option<&ObjectKey>,
    upload_id: Option<&str>,
) -> StorageError
where
    E: ProvideErrorMetadata + std::fmt::Display,
{
    match error {
        SdkError::ServiceError(service_err) => {
            let inner = service_err.err();
            let message = inner
                .message()
                .map_or_else(|| inner.to_string(), str::to_owned);
            classify_code(inner.code(), &message, key, upload_id)
        }
        SdkError::TimeoutError(_) => StorageError::provider(
            Some(CODE_SDK_TIMEOUT.to_owned()),
            "s3 request timed out before a response arrived",
        ),
        SdkError::DispatchFailure(_) => StorageError::provider(
            Some(CODE_SDK_DISPATCH.to_owned()),
            "s3 request could not be dispatched (connection/DNS/TLS failure)",
        ),
        SdkError::ResponseError(_) => StorageError::provider(
            Some(CODE_SDK_RESPONSE.to_owned()),
            "s3 response was not a well-formed protocol response",
        ),
        other => StorageError::provider(None, other.to_string()),
    }
}

/// Whether the adapter's internal retry loop may retry this error.
///
/// Trait-level `is_retryable` first (412/not-found/checksum/... stay
/// terminal), then our synthetic transport codes: a dispatch failure means
/// the request probably never landed, so one bounded retry is honest. The
/// trait cannot know about those codes; they stay adapter-local (a future
/// trait-level `Transient` variant could absorb them, not needed today).
pub(crate) fn should_retry(error: &StorageError, retry_conflict: bool) -> bool {
    if matches!(error, StorageError::ConditionalConflict) && !retry_conflict {
        return false;
    }
    if error.is_retryable() {
        return true;
    }
    matches!(error, StorageError::Provider { code: Some(code), .. }
        if matches!(code.as_str(), CODE_SDK_TIMEOUT | CODE_SDK_DISPATCH | CODE_SDK_RESPONSE | CODE_SDK_STREAM))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_core::ObjectKey;

    fn key() -> ObjectKey {
        ObjectKey::new("dir/file.txt").unwrap()
    }

    // Fixture codes are the verbatim wire spellings seen in provider XML
    // error bodies (AWS docs error-code list + research wave findings).
    // 412/409 as bare numbers cover providers that only surface the HTTP
    // status as the code.
    #[test]
    fn precondition_codes_are_terminal() {
        for code in ["PreconditionFailed", "412"] {
            let err = classify_code(Some(code), "etag mismatch", Some(&key()), None);
            assert!(matches!(err, StorageError::PreconditionFailed), "{code}");
            assert!(!should_retry(&err, true), "412 must never retry: {code}");
        }
    }

    #[test]
    fn conflict_code_is_retryable_except_where_told_not_to() {
        let err = classify_code(
            Some("ConditionalRequestConflict"),
            "race",
            Some(&key()),
            None,
        );
        assert!(matches!(err, StorageError::ConditionalConflict));
        assert!(should_retry(&err, true));
        // multipart complete: surface immediately, caller restarts upload.
        assert!(!should_retry(&err, false));
    }

    #[test]
    fn notfound_codes_carry_the_key() {
        for code in ["NoSuchKey", "NotFound", "404"] {
            let err = classify_code(Some(code), "gone", Some(&key()), None);
            assert_eq!(err.to_string(), "object not found: dir/file.txt", "{code}");
            assert!(!err.is_retryable(), "{code}");
        }
        // no key context (list-style ops): keep provider code, no fake key.
        let err = classify_code(Some("NoSuchKey"), "gone", None, None);
        assert!(matches!(err, StorageError::Provider { .. }));
    }

    #[test]
    fn nosuchupload_carries_upload_id() {
        let err = classify_code(Some("NoSuchUpload"), "nope", None, Some("up-7"));
        assert!(matches!(err, StorageError::NoSuchUpload(id) if id == "up-7"));
        let err = classify_code(Some("NoSuchUpload"), "nope", None, None);
        assert!(matches!(err, StorageError::NoSuchUpload(id) if id == "nope"));
    }

    #[test]
    fn other_codes_survive_verbatim_and_retryability_follows_trait() {
        // InvalidPart/BadDigest: permanent, code preserved (trait has no
        // dedicated variant for them -- that is by design, see crate docs).
        for code in [
            "InvalidPart",
            "InvalidPartOrder",
            "BadDigest",
            "InvalidRequest",
        ] {
            let err = classify_code(Some(code), "bad", Some(&key()), None);
            assert!(
                matches!(err, StorageError::Provider { code: Some(ref c), .. } if c == code),
                "{code}: {err:?}"
            );
            assert!(!err.is_retryable(), "{code} must be permanent");
            assert!(!should_retry(&err, true), "{code}");
        }
        // throttling/transient provider codes stay retryable via the trait.
        for code in [
            "SlowDown",
            "Throttling",
            "ServiceUnavailable",
            "503",
            "InternalError",
        ] {
            let err = classify_code(Some(code), "busy", Some(&key()), None);
            assert!(err.is_retryable(), "{code}");
            assert!(should_retry(&err, true), "{code}");
        }
    }

    #[test]
    fn codeless_errors_stay_codeless() {
        let err = classify_code(None, "mystery", Some(&key()), None);
        assert!(matches!(err, StorageError::Provider { code: None, .. }));
    }
}
