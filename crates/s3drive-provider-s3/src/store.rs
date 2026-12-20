//! The `S3Store` itself: one client, one bucket, one semaphore, one retry
//! budget. Every [`ObjectStore`] method goes through [`S3Store::run`] which
//! acquires a semaphore permit, runs the operation through the centralized
//! retry budget (`s3drive-utils::retry`), checks cancellation, and classifies
//! provider errors by code.
//!
//! Cancellation is checked before issuing a request and the tokio
//! `CancellationToken` is raced against the semaphore acquire so a shutdown
//! never blocks waiting for a permit.

use std::sync::Arc;

use aws_sdk_s3::primitives::ByteStream;
use bytes::BytesMut;
use s3drive_core::{ChecksumAlgorithm, PartNumber};
use s3drive_storage::{
    BoxFuture, ObjectStore, StorageError,
    capabilities::Capabilities,
    multipart::{
        AbortMultipartRequest, CompleteMultipartOutcome, CompleteMultipartRequest,
        CreateMultipartOutcome, CreateMultipartRequest, ListPartsOutcome, ListPartsRequest,
        ListUploadsOutcome, ListUploadsRequest, UploadPartOutcome, UploadPartRequest,
    },
    objects::{
        CopyOutcome, CopyRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
        ListPageOutcome, ListRequest, PutOutcome, PutRequest,
    },
};
use s3drive_utils::retry::{RetryError, retry};
use tokio_util::sync::CancellationToken;

use crate::convert::{
    copy_source, core_u64, etag_from_provider, first_checksum, invalid, provider_unexpected,
    read_condition_headers, revision_from_provider, sdk_checksum_algorithm, sdk_i64,
    write_condition_headers,
};
use crate::error::CODE_SDK_STREAM;
use crate::error::classify_sdk;
use crate::error::should_retry;

/// Attach a core checksum to a fluent builder, verbatim. All three builders
/// we use (put/upload-part/complete) expose the same `checksum_*` method
/// names in aws-sdk-s3 1.166.0, hence one macro instead of three copies of
/// the same match. The value goes out exactly as the caller spelled it:
/// S3 native checksums are base64, and re-encoding here would corrupt a
/// caller that already encoded.
macro_rules! apply_checksum {
    ($builder:ident, $cksum:expr) => {{
        // `algorithm()` takes self, so clone the (small) checksum once and
        // match on the clone's algorithm while reading the value off this one.
        let cksum = $cksum;
        match cksum.clone().algorithm() {
            ChecksumAlgorithm::Crc32 => {
                $builder = $builder.checksum_crc32(cksum.value().to_owned());
            }
            ChecksumAlgorithm::Crc32c => {
                $builder = $builder.checksum_crc32_c(cksum.value().to_owned());
            }
            ChecksumAlgorithm::Crc64Nvme => {
                $builder = $builder.checksum_crc64_nvme(cksum.value().to_owned());
            }
            ChecksumAlgorithm::Md5 => {
                $builder = $builder.checksum_md5(cksum.value().to_owned());
            }
            ChecksumAlgorithm::Sha1 => {
                $builder = $builder.checksum_sha1(cksum.value().to_owned());
            }
            ChecksumAlgorithm::Sha256 => {
                $builder = $builder.checksum_sha256(cksum.value().to_owned());
            }
            ChecksumAlgorithm::Sha512 => {
                $builder = $builder.checksum_sha512(cksum.value().to_owned());
            }
            ChecksumAlgorithm::Xxhash3 => {
                $builder = $builder.checksum_xxhash3(cksum.value().to_owned());
            }
            ChecksumAlgorithm::Xxhash64 => {
                $builder = $builder.checksum_xxhash64(cksum.value().to_owned());
            }
            ChecksumAlgorithm::Xxhash128 => {
                $builder = $builder.checksum_xxhash128(cksum.value().to_owned());
            }
        }
    }};
}

/// First provider-reported checksum on an output struct, in a fixed
/// algorithm order (see `first_checksum`). Every output we use this on
/// (put/get/head/upload-part/complete/part) carries all `checksum_*`
/// fields in 1.166.0.
macro_rules! reported_checksum {
    ($resp:expr) => {
        first_checksum(&[
            (ChecksumAlgorithm::Crc32, $resp.checksum_crc32.as_deref()),
            (ChecksumAlgorithm::Crc32c, $resp.checksum_crc32_c.as_deref()),
            (
                ChecksumAlgorithm::Crc64Nvme,
                $resp.checksum_crc64_nvme.as_deref(),
            ),
            (ChecksumAlgorithm::Md5, $resp.checksum_md5.as_deref()),
            (ChecksumAlgorithm::Sha1, $resp.checksum_sha1.as_deref()),
            (ChecksumAlgorithm::Sha256, $resp.checksum_sha256.as_deref()),
            (ChecksumAlgorithm::Sha512, $resp.checksum_sha512.as_deref()),
            (
                ChecksumAlgorithm::Xxhash3,
                $resp.checksum_xxhash3.as_deref(),
            ),
            (
                ChecksumAlgorithm::Xxhash64,
                $resp.checksum_xxhash64.as_deref(),
            ),
            (
                ChecksumAlgorithm::Xxhash128,
                $resp.checksum_xxhash128.as_deref(),
            ),
        ])
    };
}

/// [`ObjectStore`] over a single S3-compatible bucket.
///
/// Holds exactly one [`aws_sdk_s3::Client`] (built once in
/// [`S3StoreConfig::build`]), one semaphore, one retry policy. `Clone` is
/// cheap — all handles are `Arc` or `Clone`-cheap, and clones share the same
/// connection pool and semaphore.
pub struct S3Store {
    client: aws_sdk_s3::Client,
    bucket: String,
    capabilities: Capabilities,
    semaphore: Arc<tokio::sync::Semaphore>,
    max_concurrent_requests: usize,
    retry_policy: s3drive_utils::RetryPolicy,
}

impl Clone for S3Store {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            bucket: self.bucket.clone(),
            capabilities: self.capabilities.clone(),
            semaphore: Arc::clone(&self.semaphore),
            max_concurrent_requests: self.max_concurrent_requests,
            retry_policy: self.retry_policy.clone(),
        }
    }
}

impl S3Store {
    /// Assemble from parts constructed by [`S3StoreConfig::build`].
    pub(crate) fn from_parts(
        client: aws_sdk_s3::Client,
        bucket: String,
        capabilities: Capabilities,
        max_concurrent_requests: usize,
        retry_policy: s3drive_utils::RetryPolicy,
    ) -> Self {
        Self {
            client,
            bucket,
            capabilities,
            semaphore: Arc::new(tokio::sync::Semaphore::new(max_concurrent_requests)),
            max_concurrent_requests,
            retry_policy,
        }
    }

    /// Bucket name this store talks to.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Configured cap on simultaneous in-flight provider requests.
    pub fn max_concurrent_requests(&self) -> usize {
        self.max_concurrent_requests
    }

    /// The one retry budget every operation on this store runs under.
    pub fn retry_policy(&self) -> &s3drive_utils::RetryPolicy {
        &self.retry_policy
    }

    /// Run one logical operation: acquire a semaphore permit, then run
    /// `op` through the centralized retry budget. Cancellation is checked
    /// before the permit and raced against the acquire.
    ///
    /// `op` must clone any captured values it needs inside its body, since
    /// `retry` may call it more than once.
    async fn run<T, F, Fut>(
        &self,
        cancel: &CancellationToken,
        is_retryable: impl FnMut(&StorageError) -> bool,
        mut op: F,
    ) -> Result<T, StorageError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T, StorageError>>,
    {
        let semaphore = Arc::clone(&self.semaphore);
        let result = retry(&self.retry_policy, cancel, is_retryable, || {
            // Build the operation future *before* the async block: an
            // async block is lazy, so nothing runs until we await it
            // under the permit below -- but calling `op()` here is what
            // lets the closure stay `FnMut` (each call mints a fresh
            // future) instead of moving `op` into the first attempt.
            let op_fut = op();
            let semaphore = Arc::clone(&semaphore);
            let cancel = cancel.clone();
            async move {
                if cancel.is_cancelled() {
                    return Err(StorageError::Cancelled);
                }
                let permit = match tokio::select! {
                    res = semaphore.acquire() => res,
                    _ = cancel.cancelled() => return Err(StorageError::Cancelled),
                } {
                    Ok(p) => p,
                    Err(_) => return Err(StorageError::Cancelled),
                };
                // race the in-flight request against cancellation too:
                // dropping `op_fut` aborts the SDK send / body stream,
                // which is the only prompt stop available above the
                // transport. note the ambiguity this creates for writes
                // (the request may have landed) -- see crate docs.
                let result = tokio::select! {
                    biased;
                    res = op_fut => res,
                    _ = cancel.cancelled() => Err(StorageError::Cancelled),
                };
                drop(permit);
                result
            }
        })
        .await;
        match result {
            Ok(v) => Ok(v),
            Err(RetryError::Cancelled) => Err(StorageError::Cancelled),
            Err(RetryError::Failed(e)) => Err(e),
        }
    }

    /// Verify `expected_checksum` against the actual bytes.
    ///
    /// Only Sha256/Sha512 are computed locally (that is what `sha2` in the
    /// workspace gives us; pulling crc/xxhash crates just for range-read
    /// verification is not worth the dependency weight). Callers passing
    /// any other algorithm get a pre-flight `InvalidRequest` from
    /// `get_range` before a single byte moves, instead of a download that
    /// was doomed at the end. The expected value may be hex (what a caller
    /// computed over its own buffer) or base64 (the provider spelling);
    /// both match.
    fn verify_checksum(expected: &s3drive_core::Checksum, data: &[u8]) -> Result<(), StorageError> {
        use sha2::Digest as _;

        let algorithm = expected.clone().algorithm();
        let (digest, algorithm) = match algorithm {
            ChecksumAlgorithm::Sha256 => (sha2::Sha256::digest(data).to_vec(), algorithm),
            ChecksumAlgorithm::Sha512 => (sha2::Sha512::digest(data).to_vec(), algorithm),
            other => {
                return Err(invalid(format!(
                    "expected_checksum verification not implemented for {other} \
                     (only SHA256/SHA512 are verified locally)"
                )));
            }
        };
        let hex = hex_encode(&digest);
        let b64 = base64_encode(&digest);
        let want = expected.value();
        if !want.eq_ignore_ascii_case(&hex) && want != b64 {
            return Err(StorageError::ChecksumMismatch {
                expected: want.to_owned(),
                actual: format!("{algorithm}:{hex}"),
            });
        }
        Ok(())
    }
}

/// Is this algorithm one `verify_checksum` can actually compute?
fn locally_verifiable(algorithm: ChecksumAlgorithm) -> bool {
    matches!(
        algorithm,
        ChecksumAlgorithm::Sha256 | ChecksumAlgorithm::Sha512
    )
}

/// Lowercase hex, no separators (the shape sha2 digests are usually kept in).
fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// Standard base64 with padding. Tiny on purpose: the workspace has no
/// base64 dep and this is only used to compare one digest per ranged read,
/// never on a hot path.
fn base64_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

/// Parsed `Content-Range: bytes <start>-<end>/<total-or-*>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ContentRange {
    start: u64,
    end: u64,
    total: Option<u64>,
}

fn parse_content_range(raw: &str) -> Option<ContentRange> {
    let rest = raw.trim().strip_prefix("bytes ")?;
    let (span, total) = rest.split_once('/')?;
    let (start, end) = span.split_once('-')?;
    Some(ContentRange {
        start: start.parse().ok()?,
        end: end.parse().ok()?,
        total: if total == "*" {
            None
        } else {
            Some(total.parse().ok()?)
        },
    })
}

/// Cross-check a ranged response against what was asked for. A provider
/// that silently ignores `Range` and ships the whole object must not pass
/// as "here is your slice" -- that is wrong data with no error attached.
/// Returns the total object size when the provider reported one.
fn check_range_response(
    requested_start: u64,
    requested_len: Option<u64>,
    data_len: u64,
    content_range: Option<ContentRange>,
) -> Result<Option<u64>, StorageError> {
    if let Some(cr) = content_range {
        if cr.start != requested_start {
            return Err(StorageError::provider(
                Some("RangeHeaderMismatch".to_owned()),
                format!(
                    "provider returned a range starting at {} but {} was requested",
                    cr.start, requested_start
                ),
            ));
        }
        // providers may clamp to EOF, but the bytes for the span they claim
        // to have sent must actually be here.
        let span_len = cr.end - cr.start + 1;
        if data_len != span_len {
            return Err(StorageError::provider(
                Some("RangeHeaderMismatch".to_owned()),
                format!(
                    "provider content-range claims {span_len} bytes but the body carried {data_len}"
                ),
            ));
        }
        return Ok(cr.total);
    }
    if let Some(want) = requested_len
        && data_len > want
    {
        return Err(StorageError::provider(
            Some("RangeHeaderMismatch".to_owned()),
            format!(
                "provider returned {data_len} bytes for a {want}-byte range (Range header ignored?)"
            ),
        ));
    }
    Ok(None)
}

/// Conditions are only ever *sent* when the endpoint profile confirms
/// conditional writes. `Unknown`/`Unavailable` means the provider may
/// ignore the headers, and a write that looks conditional but is not loses
/// other clients' data silently -- so we refuse loudly instead.
fn require_write_condition(
    caps: &Capabilities,
    condition: &s3drive_core::WriteCondition,
    what: &str,
) -> Result<(), StorageError> {
    if caps.supports_condition(condition) {
        Ok(())
    } else {
        Err(invalid(format!(
            "{what} carries a write condition but conditional writes are not \
             confirmed for this endpoint (capabilities.conditional_writes is not Confirmed)"
        )))
    }
}

fn require_read_condition(
    caps: &Capabilities,
    condition: &s3drive_core::ReadCondition,
    what: &str,
) -> Result<(), StorageError> {
    if condition.is_unconditional() || caps.conditional_writes.is_confirmed() {
        Ok(())
    } else {
        Err(invalid(format!(
            "{what} carries a read condition but conditional writes are not \
             confirmed for this endpoint (capabilities.conditional_writes is not Confirmed)"
        )))
    }
}

// (digest hex/base64 encoding lives next to `verify_checksum` above)

// -- ObjectStore impl --

impl ObjectStore for S3Store {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        Box::pin(async move {
            // pre-flight, before any permit/network: a read condition on an
            // endpoint that never confirmed conditional reads must not be
            // sent blindly, and an unverifiable expected checksum must not
            // cost a download.
            require_read_condition(&self.capabilities, &request.condition, "get_range")?;
            if let Some(expected) = &request.expected_checksum
                && !locally_verifiable(expected.clone().algorithm())
            {
                return Err(invalid(format!(
                    "expected_checksum algorithm {} is not verified locally \
                     (only SHA256/SHA512 are)",
                    expected.clone().algorithm()
                )));
            }

            let key = request.key.clone();
            let range_header = request.range.to_header_value();
            let requested_start = request.range.start();
            let requested_len = request.range.len();
            let expected_checksum = request.expected_checksum.clone();
            let condition = request.condition.clone();

            let result = self
                .run(
                    &cancel,
                    |e| should_retry(e, true),
                    || {
                        // Clone captures so `retry` can invoke this more than once.
                        let range_header = range_header.clone();
                        let expected_checksum = expected_checksum.clone();
                        let condition = condition.clone();
                        let key = key.clone();
                        async move {
                            let (if_match, if_none_match) = read_condition_headers(&condition);

                            let mut builder = self
                                .client
                                .get_object()
                                .bucket(&self.bucket)
                                .key(key.as_str())
                                .range(&range_header);
                            if let Some(etag) = if_match {
                                builder = builder.if_match(etag);
                            }
                            if let Some(etag) = if_none_match {
                                builder = builder.if_none_match(etag);
                            }
                            if expected_checksum.is_some() {
                                // ask the provider to actually send checksum headers;
                                // we still verify locally, this just makes the
                                // provider's full-object checksum available to the
                                // caller through the outcome when it matches below.
                                builder =
                                    builder.checksum_mode(aws_sdk_s3::types::ChecksumMode::Enabled);
                            }

                            let resp = builder
                                .send()
                                .await
                                .map_err(|e| classify_sdk(e, Some(&key), None))?;

                            // pull every header-derived fact out before `body` moves
                            let revision = revision_from_provider(
                                resp.e_tag.as_deref(),
                                resp.version_id.as_deref(),
                            )?;
                            let content_range =
                                resp.content_range.as_deref().and_then(parse_content_range);

                            // The wire body is streamed chunk by chunk into a buffer
                            // sized by the *requested range* (the Range header above
                            // is what keeps a closed-range read from pulling the
                            // whole object). The trait outcome is `Bytes`, so the
                            // range itself is necessarily materialised -- but it is
                            // never more than the range asked for.
                            let mut stream = resp.body;
                            let mut buf = BytesMut::new();
                            while let Some(chunk) = stream.next().await {
                                let chunk = chunk.map_err(|e| {
                                    StorageError::provider(
                                        Some(CODE_SDK_STREAM.to_owned()),
                                        e.to_string(),
                                    )
                                })?;
                                buf.extend_from_slice(&chunk);
                            }
                            let data = buf.freeze();

                            let total_size = check_range_response(
                                requested_start,
                                requested_len,
                                data.len() as u64,
                                content_range,
                            )?;

                            // Only a checksum we verified over *these returned
                            // bytes* is reported. The provider's checksum headers
                            // describe the whole object, not this slice, so echoing
                            // them here would be a lie for partial ranges.
                            let checksum = if let Some(expected) = &expected_checksum {
                                Self::verify_checksum(expected, &data)?;
                                Some(expected.clone())
                            } else {
                                None
                            };

                            Ok(GetRangeOutcome {
                                data,
                                revision,
                                total_size,
                                checksum,
                            })
                        }
                    },
                )
                .await?;

            Ok(result)
        })
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        Box::pin(async move {
            require_write_condition(&self.capabilities, &request.condition, "put")?;

            let key = request.key.clone();
            let size = request.data.len() as u64;
            let data = request.data.clone();
            let condition = request.condition.clone();
            let checksum = request.checksum.clone();
            let content_type = request.content_type.clone();

            let result = self
                .run(
                    &cancel,
                    |e| should_retry(e, true),
                    || {
                        // Clone captures so `retry` can invoke this more than once.
                        let data = data.clone();
                        let condition = condition.clone();
                        let checksum = checksum.clone();
                        let content_type = content_type.clone();
                        let key = key.clone();
                        async move {
                            let (if_match, if_none_match) = write_condition_headers(&condition)?;
                            let content_length = sdk_i64(size, "put size")?;

                            let mut builder = self
                                .client
                                .put_object()
                                .bucket(&self.bucket)
                                .key(key.as_str())
                                .body(ByteStream::from(data))
                                .content_length(content_length);

                            if let Some(etag) = if_match {
                                builder = builder.if_match(etag);
                            }
                            if let Some(none_match) = if_none_match {
                                builder = builder.if_none_match(none_match);
                            }
                            if let Some(ct) = content_type {
                                builder = builder.content_type(ct);
                            }
                            if let Some(cksum) = &checksum {
                                apply_checksum!(builder, cksum.clone());
                            }

                            let resp = builder
                                .send()
                                .await
                                .map_err(|e| classify_sdk(e, Some(&key), None))?;

                            let e_tag = resp.e_tag.ok_or_else(|| {
                                provider_unexpected("etag", "put_object response had no etag")
                            })?;
                            let revision =
                                revision_from_provider(Some(&e_tag), resp.version_id.as_deref())?;
                            let reported = reported_checksum!(resp)?;
                            let size = resp
                                .size
                                .map(|v| core_u64(v, "put size"))
                                .transpose()?
                                .unwrap_or(size);

                            Ok(PutOutcome {
                                key: key.clone(),
                                revision,
                                size,
                                checksum: reported.or_else(|| checksum.clone()),
                            })
                        }
                    },
                )
                .await?;

            Ok(result)
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<s3drive_core::ObjectMetadata, StorageError>> {
        Box::pin(async move {
            require_read_condition(&self.capabilities, &request.condition, "head")?;

            let key = request.key.clone();
            let condition = request.condition.clone();

            let result = self
                .run(
                    &cancel,
                    |e| should_retry(e, true),
                    || {
                        let condition = condition.clone();
                        let key = key.clone();
                        async move {
                            let (if_match, if_none_match) = read_condition_headers(&condition);

                            let mut builder = self
                                .client
                                .head_object()
                                .bucket(&self.bucket)
                                .key(key.as_str());
                            if let Some(etag) = if_match {
                                builder = builder.if_match(etag);
                            }
                            if let Some(none_match) = if_none_match {
                                builder = builder.if_none_match(none_match);
                            }

                            let resp = builder
                                .send()
                                .await
                                .map_err(|e| classify_sdk(e, Some(&key), None))?;

                            let size = resp
                                .content_length
                                .map(|v| core_u64(v, "content_length"))
                                .transpose()?
                                .unwrap_or(0);
                            let revision = revision_from_provider(
                                resp.e_tag.as_deref(),
                                resp.version_id.as_deref(),
                            )?;
                            // head describes the whole object, so a provider checksum
                            // header here *does* describe the object -- surface it.
                            let checksum = reported_checksum!(resp)?;

                            let mut metadata =
                                s3drive_core::ObjectMetadata::new(key.clone(), size, revision);
                            metadata.checksum = checksum;
                            Ok(metadata)
                        }
                    },
                )
                .await?;

            Ok(result)
        })
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        Box::pin(async move {
            request.validate()?;

            let prefix = request.prefix;
            let delimiter = request.delimiter.clone();
            let max_keys = request.max_keys;
            let continuation_token = request.continuation_token.clone();

            let result = self
                .run(
                    &cancel,
                    |e| should_retry(e, true),
                    || {
                        let prefix = prefix.clone();
                        let delimiter = delimiter.clone();
                        let continuation_token = continuation_token.clone();
                        async move {
                            let mut builder = self.client.list_objects_v2().bucket(&self.bucket);
                            if !prefix.is_empty() {
                                builder = builder.prefix(&prefix);
                            }
                            if let Some(d) = &delimiter {
                                builder = builder.delimiter(d);
                            }
                            builder = builder.max_keys(max_keys as i32);
                            if let Some(t) = &continuation_token {
                                builder = builder.continuation_token(t);
                            }

                            // one page = one step of the SDK paginator. using the
                            // paginator (instead of a hand-rolled token loop) keeps
                            // the SDK's duplicate/empty-token guards in charge of
                            // iteration; the trait is page-based, so the caller
                            // drives further pages with our continuation token.
                            let mut stream = builder.into_paginator().send();
                            let resp = stream
                                .next()
                                .await
                                .ok_or_else(|| {
                                    provider_unexpected(
                                        "list page",
                                        "paginator ended without a page",
                                    )
                                })
                                .and_then(|r| r.map_err(|e| classify_sdk(e, None, None)))?;

                            let mut entries = Vec::new();
                            if let Some(objects) = resp.contents {
                                for obj in objects {
                                    let key_str = obj.key.ok_or_else(|| {
                                        provider_unexpected(
                                            "object key",
                                            "list_objects_v2 entry without key",
                                        )
                                    })?;
                                    let key = s3drive_core::ObjectKey::new(key_str)
                                        .map_err(|e| provider_unexpected("object key", e))?;
                                    let size = obj
                                        .size
                                        .map(|v| core_u64(v, "size"))
                                        .transpose()?
                                        .unwrap_or(0);
                                    let revision =
                                        revision_from_provider(obj.e_tag.as_deref(), None)?;
                                    // list entries carry a checksum *algorithm* name
                                    // but no value on this API, so checksum stays
                                    // None here (head can fill it in when needed).
                                    entries.push(s3drive_core::ObjectMetadata::new(
                                        key, size, revision,
                                    ));
                                }
                            }

                            let mut common_prefixes = Vec::new();
                            if let Some(prefixes) = resp.common_prefixes {
                                for p in prefixes {
                                    if let Some(prefix_str) = p.prefix {
                                        common_prefixes.push(prefix_str);
                                    }
                                }
                            }

                            Ok(ListPageOutcome {
                                entries,
                                common_prefixes,
                                next_continuation_token: resp.next_continuation_token,
                                is_truncated: resp.is_truncated.unwrap_or(false),
                            })
                        }
                    },
                )
                .await?;

            Ok(result)
        })
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            // DeleteObject in aws-sdk-s3 1.166.0 exposes `if_match` only --
            // there is no `if_none_match` builder method to send. Dropping
            // the condition silently would delete unconditionally under a
            // caller that asked for a guard, so refuse loudly instead. (a
            // delete-if-absent is also semantically odd; if_match covers
            // the "only delete the version I saw" case the trait means.)
            let (if_match, if_none_match) = read_condition_headers(&request.condition);
            if if_none_match.is_some() {
                return Err(invalid(
                    "delete with an if_none_match condition is not supported: \
                     DeleteObject in aws-sdk-s3 1.166.0 has no if_none_match \
                     field; use if_match for a guarded delete",
                ));
            }
            require_read_condition(&self.capabilities, &request.condition, "delete")?;

            let key = request.key.clone();
            let if_match = if_match.clone();

            self.run(
                &cancel,
                |e| should_retry(e, true),
                || {
                    let key = key.clone();
                    let if_match = if_match.clone();
                    async move {
                        let mut builder = self
                            .client
                            .delete_object()
                            .bucket(&self.bucket)
                            .key(key.as_str());
                        if let Some(etag) = if_match {
                            builder = builder.if_match(etag);
                        }

                        builder
                            .send()
                            .await
                            .map_err(|e| classify_sdk(e, Some(&key), None))?;

                        Ok(())
                    }
                },
            )
            .await?;

            Ok(())
        })
    }

    fn copy<'a>(
        &'a self,
        request: CopyRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        Box::pin(async move {
            require_write_condition(&self.capabilities, &request.condition, "copy destination")?;
            require_read_condition(&self.capabilities, &request.source_condition, "copy source")?;

            let source = request.source.clone();
            let destination = request.destination.clone();
            let source_condition = request.source_condition.clone();
            let condition = request.condition.clone();

            let result = self
                .run(
                    &cancel,
                    |e| should_retry(e, true),
                    || {
                        let source = source.clone();
                        let destination = destination.clone();
                        let source_condition = source_condition.clone();
                        let condition = condition.clone();
                        async move {
                            let (if_match, if_none_match) = write_condition_headers(&condition)?;
                            let (src_if_match, src_if_none_match) =
                                read_condition_headers(&source_condition);
                            let copy_src = copy_source(&self.bucket, source.as_str());

                            let mut builder = self
                                .client
                                .copy_object()
                                .bucket(&self.bucket)
                                .key(destination.as_str())
                                .copy_source(&copy_src);

                            // destination conditions (`if_match`/`if_none_match` on
                            // the builder guard the destination key) ...
                            if let Some(etag) = if_match {
                                builder = builder.if_match(etag);
                            }
                            if let Some(none_match) = if_none_match {
                                builder = builder.if_none_match(none_match);
                            }
                            // ... and source conditions go on the dedicated
                            // `copy_source_if_*` fields. both exist on the 1.166.0
                            // builder; mixing them up would guard the wrong object.
                            if let Some(etag) = src_if_match {
                                builder = builder.copy_source_if_match(etag);
                            }
                            if let Some(etag) = src_if_none_match {
                                builder = builder.copy_source_if_none_match(etag);
                            }

                            let resp = builder
                                .send()
                                .await
                                .map_err(|e| classify_sdk(e, Some(&destination), None))?;

                            let e_tag =
                                resp.copy_object_result
                                    .and_then(|r| r.e_tag)
                                    .ok_or_else(|| {
                                        provider_unexpected(
                                            "etag",
                                            "copy_object response had no etag",
                                        )
                                    })?;
                            let revision =
                                revision_from_provider(Some(&e_tag), resp.version_id.as_deref())?;

                            Ok(CopyOutcome {
                                key: destination.clone(),
                                revision,
                            })
                        }
                    },
                )
                .await?;

            Ok(result)
        })
    }

    fn create_multipart<'a>(
        &'a self,
        request: CreateMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        Box::pin(async move {
            let key = request.key.clone();
            let checksum_algorithm = request.checksum_algorithm;

            let result = self
                .run(
                    &cancel,
                    |e| should_retry(e, true),
                    || {
                        let key = key.clone();
                        async move {
                            let client = self.client.clone();
                            let bucket = self.bucket.clone();
                            let mut builder = client
                                .create_multipart_upload()
                                .bucket(&bucket)
                                .key(key.as_str());

                            if let Some(algo) = checksum_algorithm {
                                let sdk_algo = sdk_checksum_algorithm(algo);
                                builder = builder.checksum_algorithm(sdk_algo);
                            }

                            let resp = builder
                                .send()
                                .await
                                .map_err(|e| classify_sdk(e, Some(&key), None))?;

                            let upload_id = resp.upload_id.ok_or_else(|| {
                                crate::convert::provider_unexpected(
                                    "upload id",
                                    "create_multipart_upload response had no upload id",
                                )
                            })?;
                            let upload_id = s3drive_core::UploadId::new(upload_id)
                                .map_err(|e| crate::convert::provider_unexpected("upload id", e))?;

                            Ok(CreateMultipartOutcome { upload_id })
                        }
                    },
                )
                .await?;

            Ok(result)
        })
    }

    fn upload_part<'a>(
        &'a self,
        request: UploadPartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        Box::pin(async move {
            let key = request.key.clone();
            let upload_id = request.upload_id.clone();
            let part_number = request.part_number;
            let data = request.data.clone();
            let checksum = request.checksum.clone();

            let result = self
                .run(
                    &cancel,
                    |e| should_retry(e, true),
                    || {
                        let key = key.clone();
                        let upload_id = upload_id.clone();
                        let data = data.clone();
                        let checksum = checksum.clone();
                        async move {
                            let mut builder = self
                                .client
                                .upload_part()
                                .bucket(&self.bucket)
                                .key(key.as_str())
                                .part_number(part_number.get() as i32)
                                .upload_id(upload_id.as_str())
                                .body(ByteStream::from(data));

                            if let Some(cksum) = &checksum {
                                apply_checksum!(builder, cksum.clone());
                            }

                            let resp = builder.send().await.map_err(|e| {
                                classify_sdk(e, Some(&key), Some(upload_id.as_str()))
                            })?;

                            let e_tag = resp.e_tag.ok_or_else(|| {
                                provider_unexpected("etag", "upload_part response had no etag")
                            })?;
                            let etag = etag_from_provider(&e_tag)?;
                            let reported = reported_checksum!(resp)?;

                            Ok(UploadPartOutcome {
                                etag,
                                checksum: reported.or_else(|| checksum.clone()),
                            })
                        }
                    },
                )
                .await?;

            Ok(result)
        })
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        Box::pin(async move {
            // validate + gate before a permit is spent: unordered parts or
            // an unconfirmed condition are caller/config errors, not
            // provider round trips.
            request.validate()?;
            require_write_condition(&self.capabilities, &request.condition, "complete_multipart")?;

            let key = request.key.clone();
            let upload_id = request.upload_id.clone();
            let parts = request.parts.clone();
            let condition = request.condition.clone();
            let checksum = request.checksum.clone();

            // 409 on multipart complete is not a retry of the complete call
            // -- the whole upload must restart with a fresh create. Surface
            // it immediately (should_retry with retry_conflict=false).
            let result = self
                .run(
                    &cancel,
                    |e| should_retry(e, false),
                    || {
                        let key = key.clone();
                        let upload_id = upload_id.clone();
                        let parts = parts.clone();
                        let condition = condition.clone();
                        let checksum = checksum.clone();
                        async move {
                            let (if_match, if_none_match) = write_condition_headers(&condition)?;

                            let mut sdk_parts = Vec::with_capacity(parts.len());
                            for p in &parts {
                                sdk_parts.push(
                                    aws_sdk_s3::types::CompletedPart::builder()
                                        .part_number(p.part_number.get() as i32)
                                        .e_tag(p.etag.as_str())
                                        .build(),
                                );
                            }
                            let completed_upload =
                                aws_sdk_s3::types::CompletedMultipartUpload::builder()
                                    .set_parts(Some(sdk_parts))
                                    .build();

                            let mut builder = self
                                .client
                                .complete_multipart_upload()
                                .bucket(&self.bucket)
                                .key(key.as_str())
                                .upload_id(upload_id.as_str())
                                .multipart_upload(completed_upload);

                            if let Some(etag) = if_match {
                                builder = builder.if_match(etag);
                            }
                            if let Some(none_match) = if_none_match {
                                builder = builder.if_none_match(none_match);
                            }
                            if let Some(cksum) = &checksum {
                                apply_checksum!(builder, cksum.clone());
                            }

                            // note: aws-sdk-s3 1.166.0 already handles the
                            // nasty S3 case of HTTP 200 with an embedded <Error>
                            // document on complete (it forces the error parse),
                            // so a failed complete surfaces here as a normal
                            // classified error, not a hollow success. the
                            // missing-etag check below is belt-and-braces.
                            let resp = builder.send().await.map_err(|e| {
                                classify_sdk(e, Some(&key), Some(upload_id.as_str()))
                            })?;

                            let e_tag = resp.e_tag.ok_or_else(|| {
                                provider_unexpected(
                                    "etag",
                                    "complete_multipart_upload response had no etag",
                                )
                            })?;
                            let revision =
                                revision_from_provider(Some(&e_tag), resp.version_id.as_deref())?;
                            let reported = reported_checksum!(resp)?;

                            Ok(CompleteMultipartOutcome {
                                revision,
                                // the complete response in 1.166.0 carries no
                                // object size field; None is the honest answer.
                                size: None,
                                checksum: reported.or_else(|| checksum.clone()),
                            })
                        }
                    },
                )
                .await?;

            Ok(result)
        })
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            let key = request.key.clone();
            let upload_id = request.upload_id.clone();

            self.run(
                &cancel,
                |e| should_retry(e, true),
                || {
                    let key = key.clone();
                    let upload_id = upload_id.clone();
                    async move {
                        let client = self.client.clone();
                        let bucket = self.bucket.clone();
                        client
                            .abort_multipart_upload()
                            .bucket(&bucket)
                            .key(key.as_str())
                            .upload_id(upload_id.as_str())
                            .send()
                            .await
                            .map_err(|e| classify_sdk(e, Some(&key), Some(upload_id.as_str())))?;

                        Ok(())
                    }
                },
            )
            .await?;

            Ok(())
        })
    }

    fn list_parts<'a>(
        &'a self,
        request: ListPartsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        Box::pin(async move {
            request.validate()?;

            let key = request.key.clone();
            let upload_id = request.upload_id.clone();
            let max_parts = request.max_parts;
            let part_number_marker = request.part_number_marker;

            let result = self
                .run(
                    &cancel,
                    |e| should_retry(e, true),
                    || {
                        let key = key.clone();
                        let upload_id = upload_id.clone();
                        async move {
                            let client = self.client.clone();
                            let bucket = self.bucket.clone();
                            let mut builder = client
                                .list_parts()
                                .bucket(&bucket)
                                .key(key.as_str())
                                .upload_id(upload_id.as_str())
                                .max_parts(max_parts as i32);
                            if let Some(marker) = part_number_marker {
                                builder = builder.part_number_marker(marker.get().to_string());
                            }

                            let resp = builder.send().await.map_err(|e| {
                                classify_sdk(e, Some(&key), Some(upload_id.as_str()))
                            })?;

                            let mut parts = Vec::new();
                            if let Some(part_list) = resp.parts {
                                for p in part_list {
                                    let checksum = reported_checksum!(p)?;
                                    let raw_number = p.part_number.ok_or_else(|| {
                                        provider_unexpected(
                                            "part number",
                                            "list_parts entry without part number",
                                        )
                                    })?;
                                    let number_u32 = u32::try_from(raw_number).map_err(|_| {
                                        provider_unexpected(
                                            "part number",
                                            format!("part number {raw_number} is negative"),
                                        )
                                    })?;
                                    let part_number = PartNumber::new(number_u32)
                                        .map_err(|e| provider_unexpected("part number", e))?;
                                    let etag =
                                        p.e_tag.as_deref().map(etag_from_provider).transpose()?;
                                    let size = p
                                        .size
                                        .map(|v| core_u64(v, "size"))
                                        .transpose()?
                                        .unwrap_or(0);
                                    parts.push(s3drive_core::PartInfo {
                                        part_number,
                                        etag,
                                        size,
                                        checksum,
                                    });
                                }
                            }

                            let next_marker = resp
                                .next_part_number_marker
                                .and_then(|m| m.parse::<u32>().ok())
                                .and_then(|n| PartNumber::new(n).ok());

                            Ok(ListPartsOutcome {
                                parts,
                                is_truncated: resp.is_truncated.unwrap_or(false),
                                next_part_number_marker: next_marker,
                            })
                        }
                    },
                )
                .await?;

            Ok(result)
        })
    }

    fn list_uploads<'a>(
        &'a self,
        request: ListUploadsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        Box::pin(async move {
            request.validate()?;

            let prefix = request.prefix.clone();
            let delimiter = request.delimiter.clone();
            let max_uploads = request.max_uploads;
            let key_marker = request.key_marker.clone();
            let upload_id_marker = request.upload_id_marker.clone();

            let result = self
                .run(
                    &cancel,
                    |e| should_retry(e, true),
                    || {
                        let prefix = prefix.clone();
                        let delimiter = delimiter.clone();
                        let key_marker = key_marker.clone();
                        let upload_id_marker = upload_id_marker.clone();
                        async move {
                            let mut builder = self
                                .client
                                .list_multipart_uploads()
                                .bucket(&self.bucket)
                                .max_uploads(max_uploads as i32);
                            if let Some(prefix) = &prefix {
                                builder = builder.prefix(prefix);
                            }
                            if let Some(delimiter) = &delimiter {
                                builder = builder.delimiter(delimiter);
                            }
                            if let Some(marker) = &key_marker {
                                builder = builder.key_marker(marker);
                            }
                            if let Some(marker) = &upload_id_marker {
                                builder = builder.upload_id_marker(marker);
                            }

                            let resp = builder
                                .send()
                                .await
                                .map_err(|e| classify_sdk(e, None, None))?;

                            let mut uploads = Vec::new();
                            if let Some(list) = resp.uploads {
                                for up in list {
                                    let key_raw = up.key.ok_or_else(|| {
                                        provider_unexpected(
                                            "upload key",
                                            "list_multipart_uploads entry without key",
                                        )
                                    })?;
                                    let key = s3drive_core::ObjectKey::new(key_raw)
                                        .map_err(|e| provider_unexpected("upload key", e))?;
                                    let upload_id_raw = up.upload_id.ok_or_else(|| {
                                        provider_unexpected(
                                            "upload id",
                                            "list_multipart_uploads entry without upload id",
                                        )
                                    })?;
                                    let upload_id = s3drive_core::UploadId::new(upload_id_raw)
                                        .map_err(|e| provider_unexpected("upload id", e))?;
                                    uploads.push(s3drive_storage::ListedUpload {
                                        key,
                                        upload_id,
                                        // core types carry no clock; keep the
                                        // provider's own rendering for age policies.
                                        initiated: up.initiated.as_ref().map(ToString::to_string),
                                    });
                                }
                            }

                            let mut common_prefixes = Vec::new();
                            if let Some(prefixes) = resp.common_prefixes {
                                for p in prefixes {
                                    if let Some(prefix_str) = p.prefix {
                                        common_prefixes.push(prefix_str);
                                    }
                                }
                            }

                            Ok(ListUploadsOutcome {
                                uploads,
                                common_prefixes,
                                is_truncated: resp.is_truncated.unwrap_or(false),
                                next_key_marker: resp.next_key_marker,
                                next_upload_id_marker: resp.next_upload_id_marker,
                            })
                        }
                    },
                )
                .await?;

            Ok(result)
        })
    }
}

// -- tests --

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_core::{Checksum, Etag};
    use s3drive_storage::capabilities::ConditionalWriteSupport;

    fn caps_confirmed() -> Capabilities {
        Capabilities {
            conditional_writes: ConditionalWriteSupport::Confirmed,
            ..Capabilities::default()
        }
    }

    #[test]
    fn verify_checksum_sha256_matches() {
        use sha2::Digest as _;

        let data = b"hello world";
        let digest = sha2::Sha256::digest(data);
        let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        let expected = Checksum::new(ChecksumAlgorithm::Sha256, hex).unwrap();
        assert!(S3Store::verify_checksum(&expected, data).is_ok());
    }

    #[test]
    fn verify_checksum_sha256_mismatch() {
        let data = b"hello world";
        let expected = Checksum::new(ChecksumAlgorithm::Sha256, "deadbeef").unwrap();
        let err = S3Store::verify_checksum(&expected, data).unwrap_err();
        assert!(matches!(err, StorageError::ChecksumMismatch { .. }));
    }

    #[test]
    fn verify_checksum_unsupported_algorithm() {
        let expected = Checksum::new(ChecksumAlgorithm::Crc64Nvme, "abc").unwrap();
        let err = S3Store::verify_checksum(&expected, b"data").unwrap_err();
        assert!(matches!(err, StorageError::InvalidRequest(_)));
    }

    #[test]
    fn capabilities_reflect_config() {
        assert!(caps_confirmed().conditional_writes.is_confirmed());
        assert!(!Capabilities::default().conditional_writes.is_confirmed());
    }

    #[test]
    fn verify_checksum_accepts_base64_spelling() {
        // sha256("hello world") in base64 -- the provider spelling. callers
        // that took the value from provider headers must match too, not
        // just callers that hashed their own buffer to hex.
        let expected = Checksum::new(
            ChecksumAlgorithm::Sha256,
            "uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek=",
        )
        .unwrap();
        assert!(S3Store::verify_checksum(&expected, b"hello world").is_ok());
        assert_eq!(base64_encode(b"hello world"), "aGVsbG8gd29ybGQ=");
    }

    #[test]
    fn content_range_parses_and_checks() {
        let cr = parse_content_range("bytes 100-199/1234").unwrap();
        assert_eq!(
            cr,
            ContentRange {
                start: 100,
                end: 199,
                total: Some(1234)
            }
        );
        assert_eq!(parse_content_range("bytes 0-9/*").unwrap().total, None);
        assert!(parse_content_range("nonsense").is_none());

        // exact slice: fine, total surfaces
        assert_eq!(
            check_range_response(100, Some(100), 100, Some(cr)).unwrap(),
            Some(1234)
        );
        // provider shipped a different span than claimed: refuse
        assert!(check_range_response(100, Some(100), 50, Some(cr)).is_err());
        // wrong start: refuse
        assert!(check_range_response(0, Some(100), 100, Some(cr)).is_err());
        // no content-range and more bytes than asked: Range was ignored
        assert!(check_range_response(10, Some(5), 999, None).is_err());
        // open-ended range without headers: nothing to check against
        assert_eq!(check_range_response(10, None, 42, None).unwrap(), None);
    }

    #[test]
    fn condition_gates_refuse_unconfirmed_endpoints() {
        let unknown = Capabilities::default();
        let confirmed = caps_confirmed();
        let create_new = s3drive_core::WriteCondition::CreateNew;
        assert!(require_write_condition(&unknown, &create_new, "put").is_err());
        assert!(require_write_condition(&confirmed, &create_new, "put").is_ok());
        // unconditional always passes, confirmed or not
        assert!(
            require_write_condition(
                &unknown,
                &s3drive_core::WriteCondition::Unconditional,
                "put"
            )
            .is_ok()
        );
        let read = s3drive_core::ReadCondition::new(Some(Etag::new("\"a\"").unwrap()), None);
        assert!(require_read_condition(&unknown, &read, "head").is_err());
        assert!(require_read_condition(&confirmed, &read, "head").is_ok());
    }

    #[test]
    fn store_knows_its_bucket() {
        let store = crate::config::S3StoreConfig::new("test-bucket")
            .with_capabilities(caps_confirmed())
            .build()
            .unwrap();
        assert_eq!(store.bucket(), "test-bucket");
        assert!(store.capabilities().conditional_writes.is_confirmed());
    }
}
