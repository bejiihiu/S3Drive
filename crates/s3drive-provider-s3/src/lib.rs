//! ObjectStore adapter over aws-sdk-s3 1.166.0.
//!
//! One [`S3Store`] per bucket/endpoint: a single SDK client (connection pool
//! built once at [`S3StoreConfig::build`] time, never per request), a
//! `tokio::sync::Semaphore` bounding in-flight requests, and one retry
//! budget owned by this adapter.
//!
//! # Retry: one budget, SDK retries off
//!
//! `build` pins `BehaviorVersion::v2026_12_14()` (so an SDK minor cannot
//! silently change retry/timeout semantics under us) and sets
//! `RetryConfig::disabled()`. Every logical operation then runs through
//! `s3drive_utils::retry` with the configured [`RetryPolicy`]
//! (exponential backoff, equal jitter, capped; total attempts capped at 5
//! by config validation). Leaving the SDK layer on would multiply the
//! budgets (SDK attempts x adapter attempts), which is exactly the dense
//! retry storm the budget exists to prevent. 412 `PreconditionFailed` is
//! never retried at any layer; 409 `ConditionalRequestConflict` is retried
//! for single puts but surfaced immediately on multipart complete, where
//! the correct recovery is a fresh upload, not a re-complete.
//!
//! # Errors by code, not by variant
//!
//! In aws-sdk-s3 1.166.0, `PreconditionFailed` (412),
//! `ConditionalRequestConflict` (409) and `InvalidPart` are *not* typed
//! enum variants on any operation error -- they arrive as `Unhandled` with
//! a code string. Classification therefore goes through `code()` /
//! `ProvideErrorMetadata` (see `error` module): 412 ->
//! `StorageError::PreconditionFailed`, 409 ->
//! `StorageError::ConditionalConflict`, `NoSuchKey`/`NotFound` ->
//! `StorageError::NotFound`, `NoSuchUpload` -> `StorageError::NoSuchUpload`.
//! Everything else keeps its provider code verbatim in
//! `StorageError::Provider` (including `InvalidPart`, `BadDigest`,
//! throttling and 5xx codes, which the trait's retryability table then
//! treats as permanent or transient respectively).
//!
//! # Conditional writes are gated on confirmation
//!
//! A write/read/copy condition is only *sent* when the endpoint profile
//! says `ConditionalWriteSupport::Confirmed`. On `Unknown`/`Unavailable`
//! endpoints the operation is refused with `InvalidRequest` before any
//! request is issued: a header the provider silently ignores would look
//! conditional while overwriting somebody else's version. `Unknown`
//! therefore behaves as unavailable for commit safety, by design.
//!
//! Conditional deletes (`DeleteObject` with `If-Match`) are a separate axis
//! (`ObjectStore::conditional_delete`): a provider that honours conditions
//! on `PutObject` may not honour them on a delete. With no explicit probe
//! answer, only an Amazon S3 endpoint is `Confirmed`; custom endpoints are
//! `Unknown` and a guarded delete is refused with `InvalidRequest` rather
//! than sent unconditionally. `S3StoreConfig::with_conditional_delete`
//! carries a measured answer.
//!
//! Known SDK surface limits, handled loudly rather than silently:
//!
//! - `DeleteObject` in 1.166.0 has `if_match` but no `if_none_match`
//!   builder field. A delete carrying `if_none_match` is refused with
//!   `InvalidRequest` instead of deleting unconditionally.
//! - Multipart conditions live on complete only. `CreateMultipartUpload`
//!   has no condition fields in 1.166.0 (and a condition sent only at
//!   create would provide no create-only semantics anyway), so
//!   `create_multipart` carries no condition by trait design and
//!   `complete_multipart` enforces it.
//! - `CompleteMultipartUpload` can return HTTP 200 with an embedded error
//!   document on some providers. aws-sdk-s3 1.166.0 detects that shape and
//!   forces the error parse, so it surfaces here as a normal classified
//!   error; a missing etag in an otherwise successful response is also
//!   treated as a provider error, never as success.
//!
//! # Ranges, checksums, cancellation
//!
//! - `get_range` sends a `Range` header only for a non-empty span and
//!   streams the wire body into a buffer bounded by the requested range; a
//!   closed range never pulls the whole object. A whole-object read (offset
//!   0, open-ended) goes out as a plain `GET`: `bytes=0-` is still a range
//!   claim, and a strict endpoint answers 416 `InvalidRange` when the object
//!   is zero bytes, which would make an empty file unreadable. (The trait
//!   outcome is `Bytes`, so the range itself is materialised -- that bound
//!   comes from the caller's range, and an open-ended range from 0 is the
//!   whole object by definition of the request.) The response is
//!   cross-checked against the request (`Content-Range` start/span, byte
//!   count; `Content-Length` for a whole-object read) in the `response`
//!   module: a provider that ignores `Range`, claims an inverted span or one
//!   past the object it reports, or announces more bytes than it sends gets a
//!   typed refusal instead of wrong bytes or an arithmetic panic.
//! - Checksums are sent verbatim (provider encoding, i.e. base64 for S3
//!   native algorithms) on put/upload-part/complete for every algorithm
//!   the SDK builders expose. Requested checksums are *not* gated on the
//!   capability profile: a mismatch surfaces honestly as `BadDigest`.
//!   `expected_checksum` verification on reads is computed locally for
//!   SHA256/SHA512 (hex or base64 expected values); other algorithms are
//!   refused pre-flight rather than after a doomed download. Only a
//!   checksum verified over the returned bytes is reported in
//!   `GetRangeOutcome::checksum` -- provider checksum headers describe
//!   the whole object, not a ranged slice, so they are not echoed there.
//! - Cancellation is checked before a permit is taken, raced against the
//!   permit wait, and raced against the in-flight request in `run`:
//!   cancelling drops the SDK send future, which is the only prompt stop
//!   available above the transport. Note the inherent ambiguity for
//!   writes: a cancelled put/complete may already have landed server-side,
//!   so callers reconcile with `head` after a cancellation instead of
//!   assuming it did not happen.
//! - Every attempt also runs under `request_timeout` (default
//!   [`DEFAULT_REQUEST_TIMEOUT`], configurable through
//!   [`S3StoreConfig::with_request_timeout`]): the deadline covers sending
//!   the request and streaming the response body, and a slow member that
//!   accepts the connection and stalls is cut with the typed
//!   `SdkTimeout` provider code, releasing its semaphore permit.
//!
//! # Capabilities and the boolean flags
//!
//! `Capabilities::default()` is honest-unknown: conditional writes
//! `Unknown`, every boolean false, no checksums. The boolean flags
//! (`multipart`, `copy`, `range_reads`) are reported profile facts, not
//! gates -- unlike a silently ignored conditional header, an unsupported
//! multipart/copy/range operation fails loudly at the provider, and
//! ranged reads are additionally guarded by the response cross-check
//! above. `path_style` in the reported capabilities always mirrors the
//! configured `force_path_style`, because that one is a config fact, not
//! a probe result.
//!
//! # `list_uploads`: a minimal trait expansion
//!
//! The frozen trait had no way to rediscover in-progress uploads (needed
//! to clean up after a crashed writer). `list_uploads` was therefore added
//! to `ObjectStore` with a default impl that reports `InvalidRequest`, so
//! existing implementors keep compiling and fail loudly instead of
//! returning an empty page. This crate overrides it for real. Nothing else
//! about the trait changed.
//!
//! [`RetryPolicy`]: s3drive_utils::RetryPolicy

mod checksum;
mod conditions;
mod config;
mod convert;
mod credentials;
mod error;
mod listing;
mod multipart;
mod objects;
pub mod probe;
mod response;
mod store;

pub use config::{DEFAULT_REQUEST_TIMEOUT, S3StoreConfig};
pub use objects::MAX_RANGE_BYTES;
pub use probe::{ProbeCheck, ProbeCredentials, ProbeReport, ProbeRequest, ProbeState};
pub use store::S3Store;
