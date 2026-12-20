//! Single-object operations: ranged get, put, head, delete, copy.
//!
//! Every function is one logical provider operation wrapped in
//! [`S3Store::run`] (permit, retry budget, cancellation); the pre-flight
//! condition/checksum gates run before a permit is spent.

use aws_sdk_s3::primitives::ByteStream;
use bytes::BytesMut;
use s3drive_storage::{
    BoxFuture, StorageError,
    objects::{
        CopyOutcome, CopyRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
        PutOutcome, PutRequest,
    },
};
use tokio_util::sync::CancellationToken;

use crate::checksum::{apply_checksum, locally_verifiable, reported_checksum, verify_checksum};
use crate::conditions::{require_read_condition, require_write_condition};
use crate::convert::{
    copy_source, core_u64, invalid, provider_unexpected, read_condition_headers,
    revision_from_provider, sdk_i64, write_condition_headers,
};
use crate::error::{CODE_SDK_STREAM, classify_sdk, should_retry};
use crate::response::{check_range_response, parse_content_range};
use crate::store::S3Store;

pub(crate) fn get_range<'a>(
    store: &'a S3Store,
    request: GetRangeRequest,
    cancel: CancellationToken,
) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
    Box::pin(async move {
        // pre-flight, before any permit/network: a read condition on an
        // endpoint that never confirmed conditional reads must not be
        // sent blindly, and an unverifiable expected checksum must not
        // cost a download.
        require_read_condition(&store.capabilities, &request.condition, "get_range")?;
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

        let result = store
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

                        let mut builder = store
                            .client
                            .get_object()
                            .bucket(&store.bucket)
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
                        let content_range = match resp.content_range.as_deref() {
                            Some(raw) => Some(parse_content_range(raw)?),
                            None => None,
                        };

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
                            verify_checksum(expected, &data)?;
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

pub(crate) fn put<'a>(
    store: &'a S3Store,
    request: PutRequest,
    cancel: CancellationToken,
) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
    Box::pin(async move {
        require_write_condition(&store.capabilities, &request.condition, "put")?;

        let key = request.key.clone();
        let size = request.data.len() as u64;
        let data = request.data.clone();
        let condition = request.condition.clone();
        let checksum = request.checksum.clone();
        let content_type = request.content_type.clone();

        let result = store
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

                        let mut builder = store
                            .client
                            .put_object()
                            .bucket(&store.bucket)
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

pub(crate) fn head<'a>(
    store: &'a S3Store,
    request: HeadRequest,
    cancel: CancellationToken,
) -> BoxFuture<'a, Result<s3drive_core::ObjectMetadata, StorageError>> {
    Box::pin(async move {
        require_read_condition(&store.capabilities, &request.condition, "head")?;

        let key = request.key.clone();
        let condition = request.condition.clone();

        let result = store
            .run(
                &cancel,
                |e| should_retry(e, true),
                || {
                    let condition = condition.clone();
                    let key = key.clone();
                    async move {
                        let (if_match, if_none_match) = read_condition_headers(&condition);

                        let mut builder = store
                            .client
                            .head_object()
                            .bucket(&store.bucket)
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

pub(crate) fn delete<'a>(
    store: &'a S3Store,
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
        require_read_condition(&store.capabilities, &request.condition, "delete")?;

        let key = request.key.clone();
        let if_match = if_match.clone();

        store
            .run(
                &cancel,
                |e| should_retry(e, true),
                || {
                    let key = key.clone();
                    let if_match = if_match.clone();
                    async move {
                        let mut builder = store
                            .client
                            .delete_object()
                            .bucket(&store.bucket)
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

pub(crate) fn copy<'a>(
    store: &'a S3Store,
    request: CopyRequest,
    cancel: CancellationToken,
) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
    Box::pin(async move {
        require_write_condition(&store.capabilities, &request.condition, "copy destination")?;
        require_read_condition(
            &store.capabilities,
            &request.source_condition,
            "copy source",
        )?;

        let source = request.source.clone();
        let destination = request.destination.clone();
        let source_condition = request.source_condition.clone();
        let condition = request.condition.clone();

        let result = store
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
                        let copy_src = copy_source(&store.bucket, source.as_str());

                        let mut builder = store
                            .client
                            .copy_object()
                            .bucket(&store.bucket)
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
                                    provider_unexpected("etag", "copy_object response had no etag")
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
