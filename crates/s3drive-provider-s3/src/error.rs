//! Error classification: provider codes -> our `StorageError` variants.
//!
//! The ugly fact this module exists for: in aws-sdk-s3 1.166.0 the codes we
//! care most about (`PreconditionFailed` 412, `ConditionalRequestConflict`
//! 409, `InvalidPart`) are NOT typed enum variants on any operation error --
//! they arrive as `Unhandled` with a code string. Variant matching would
//! silently miss every conditional-write failure, so classification is by
//! `code()` (plus a few status-shaped codes some providers use), with typed
//! variants covered because their `code()` reports the variant name.

use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_runtime_api::client::result::{ConnectorError, SdkError};
use aws_smithy_types::error::metadata::ProvideErrorMetadata;
use s3drive_core::ObjectKey;
use s3drive_storage::StorageError;

/// Synthetic codes for failures that never reached the provider (transport,
/// timeout, broken stream, unusable credentials). They are deliberately not
/// provider spellings: nobody downstream should mistake them for wire codes.
pub(crate) const CODE_SDK_TIMEOUT: &str = "SdkTimeout";
pub(crate) const CODE_SDK_DISPATCH: &str = "SdkDispatchFailure";
pub(crate) const CODE_SDK_RESPONSE: &str = "SdkResponseError";
pub(crate) const CODE_SDK_STREAM: &str = "SdkStreamError";
pub(crate) const CODE_SDK_CREDENTIALS: &str = "SdkCredentialsNotLoaded";

/// One spelling for every 3xx answer from an endpoint: the adapter never
/// follows a redirect (`Location` is not read or requested), so any 3xx is a
/// permanent refusal rather than a second request to somewhere else.
pub(crate) const CODE_REDIRECT: &str = "Redirect";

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
        // 3xx: a redirect is never followed; classify it by its own code even
        // when the SDK hands it over as a service error without the raw status
        Some(
            code @ ("PermanentRedirect" | "Redirect" | "TemporaryRedirect" | "301" | "302" | "303"
            | "307" | "308"),
        ) => StorageError::provider(
            Some(CODE_REDIRECT.to_owned()),
            format!("provider answered a redirect ({code}); redirects are never followed"),
        ),
        // everything else keeps its provider code verbatim: InvalidPart,
        // BadDigest, InvalidRequest, SlowDown, throttling, 5xx, ...
        Some(other) => StorageError::provider(Some(other.to_owned()), message),
        None => StorageError::provider(None, message),
    }
}

/// Classify a full `SdkError<E, HttpResponse>` from a fluent builder `send()`.
pub(crate) fn classify_sdk<E>(
    error: SdkError<E, HttpResponse>,
    key: Option<&ObjectKey>,
    upload_id: Option<&str>,
) -> StorageError
where
    E: ProvideErrorMetadata + std::fmt::Display,
{
    // Any 3xx is refused by status before anything else: the HTTP client
    // does not follow redirects and the adapter must never ask for the
    // Location either. Handle it ahead of the variant match so both
    // ServiceError and ResponseError shapes land on the same typed refusal.
    if let Some(raw) = error.raw_response() {
        let status = raw.status().as_u16();
        if (300..=399).contains(&status) {
            return StorageError::provider(
                Some(CODE_REDIRECT.to_owned()),
                format!("provider answered HTTP {status} redirect; redirects are never followed"),
            );
        }
    }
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
        SdkError::DispatchFailure(err) => {
            // the connector error carries the only detail there is: a DNS
            // or TLS failure, a refused connection, or the credential chain
            // refusing to hand out a signable identity. the connector's own
            // Display is just the kind ("other"), so the source chain is
            // where the actionable line lives.
            let Some(connector) = err.as_connector_error() else {
                return StorageError::provider(
                    Some(CODE_SDK_DISPATCH.to_owned()),
                    "s3 request could not be dispatched (connection/DNS/TLS failure)",
                );
            };
            // "no credentials" wrapped in a dispatch failure is not a
            // transport problem: retrying it just repeats the same empty
            // chain, so it gets its own code and the retry loop skips it.
            let code = if is_credentials_failure(connector) {
                CODE_SDK_CREDENTIALS
            } else {
                CODE_SDK_DISPATCH
            };
            StorageError::provider(
                Some(code.to_owned()),
                format!(
                    "s3 request could not be dispatched: {}",
                    describe_causes(connector)
                ),
            )
        }
        SdkError::ResponseError(_) => StorageError::provider(
            Some(CODE_SDK_RESPONSE.to_owned()),
            "s3 response was not a well-formed protocol response",
        ),
        other => StorageError::provider(None, other.to_string()),
    }
}

/// One-line rendering of a connector failure: the connector's own message
/// followed by its causes, which is where the actionable line lives
/// ("no providers in chain provided credentials", "connection refused").
fn describe_causes(error: &ConnectorError) -> String {
    let mut rendered = error.to_string();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        let text = cause.to_string();
        if !text.is_empty() && !rendered.contains(&text) {
            rendered.push_str(": ");
            rendered.push_str(&text);
        }
        source = cause.source();
    }
    rendered
}

/// Whether the cause chain under a dispatch failure is the credential
/// provider refusing. Typed on purpose: the SDK wraps `CredentialsError`
/// inside an opaque connector error, and a message match would break the
/// day the SDK rewords it.
fn is_credentials_failure(error: &ConnectorError) -> bool {
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        if cause
            .downcast_ref::<aws_credential_types::provider::error::CredentialsError>()
            .is_some()
        {
            return true;
        }
        source = cause.source();
    }
    false
}

/// Whether the adapter's internal retry loop may retry this error.
///
/// Trait-level `is_retryable` first (412/not-found/checksum/... stay
/// terminal), then our synthetic transport codes: a dispatch failure means
/// the request probably never landed, so one bounded retry is honest. An
/// empty credential chain is the exception -- retrying cannot conjure
/// credentials and only delays the honest failure. The trait cannot know
/// about those codes; they stay adapter-local (a future trait-level
/// `Transient` variant could absorb them, not needed today).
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

    #[test]
    fn an_unsatisfiable_range_stays_a_permanent_error() {
        // a strict endpoint answers 416 InvalidRange when a range cannot be
        // satisfied (e.g. a non-empty span asked of a zero-byte object).
        // nothing here may turn that into "the object is empty": only a
        // whole-object GET is allowed to claim zero bytes.
        let err = classify_code(
            Some("InvalidRange"),
            "The requested range is not satisfiable",
            Some(&key()),
            None,
        );
        assert!(
            matches!(err, StorageError::Provider { code: Some(ref c), .. } if c == "InvalidRange"),
            "{err:?}"
        );
        assert!(!err.is_retryable());
        assert!(!should_retry(&err, true));
    }

    #[test]
    fn redirect_codes_are_classified_as_one_permanent_refusal() {
        for code in [
            "PermanentRedirect",
            "Redirect",
            "TemporaryRedirect",
            "301",
            "302",
            "303",
            "307",
            "308",
        ] {
            let err = classify_code(Some(code), "moved elsewhere", Some(&key()), None);
            assert!(
                matches!(err, StorageError::Provider { code: Some(ref c), .. } if c == CODE_REDIRECT),
                "{code}: {err:?}"
            );
            assert!(!err.is_retryable(), "{code}");
            assert!(!should_retry(&err, true), "{code}");
        }
    }

    #[test]
    fn credential_failure_is_terminal() {
        // an empty chain is not a transport blip: retrying repeats the same
        // resolution and delays the honest failure.
        let err = StorageError::provider(
            Some(CODE_SDK_CREDENTIALS.to_owned()),
            "s3 request could not be dispatched: no providers in chain provided credentials",
        );
        assert!(!should_retry(&err, true));
        assert!(!err.is_retryable());
    }
}
