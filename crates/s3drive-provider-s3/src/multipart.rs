//! The multipart upload lifecycle: create, upload one part, complete, abort.
//! Listing uploads and parts lives in `listing` with the other page-based
//! calls.

use aws_sdk_s3::primitives::ByteStream;
use s3drive_storage::{
    BoxFuture, StorageError,
    multipart::{
        AbortMultipartRequest, CompleteMultipartOutcome, CompleteMultipartRequest,
        CreateMultipartOutcome, CreateMultipartRequest, UploadPartOutcome, UploadPartRequest,
    },
};
use tokio_util::sync::CancellationToken;

use crate::checksum::{apply_checksum, reported_checksum};
use crate::conditions::require_complete_condition;
use crate::convert::{
    etag_from_provider, provider_unexpected, revision_from_provider, sdk_checksum_algorithm,
    write_condition_headers,
};
use crate::error::{classify_sdk, should_retry};
use crate::store::S3Store;

pub(crate) fn create_multipart<'a>(
    store: &'a S3Store,
    request: CreateMultipartRequest,
    cancel: CancellationToken,
) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
    Box::pin(async move {
        let key = request.key.clone();
        let checksum_algorithm = request.checksum_algorithm;

        let result = store
            .run(
                &cancel,
                |e| should_retry(e, true),
                || {
                    let key = key.clone();
                    async move {
                        let client = store.client.clone();
                        let bucket = store.bucket.clone();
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
                            provider_unexpected(
                                "upload id",
                                "create_multipart_upload response had no upload id",
                            )
                        })?;
                        let upload_id = s3drive_core::UploadId::new(upload_id)
                            .map_err(|e| provider_unexpected("upload id", e))?;

                        Ok(CreateMultipartOutcome { upload_id })
                    }
                },
            )
            .await?;

        Ok(result)
    })
}

pub(crate) fn upload_part<'a>(
    store: &'a S3Store,
    request: UploadPartRequest,
    cancel: CancellationToken,
) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
    Box::pin(async move {
        let key = request.key.clone();
        let upload_id = request.upload_id.clone();
        let part_number = request.part_number;
        let data = request.data.clone();
        let checksum = request.checksum.clone();

        let result = store
            .run(
                &cancel,
                |e| should_retry(e, true),
                || {
                    let key = key.clone();
                    let upload_id = upload_id.clone();
                    let data = data.clone();
                    let checksum = checksum.clone();
                    async move {
                        let mut builder = store
                            .client
                            .upload_part()
                            .bucket(&store.bucket)
                            .key(key.as_str())
                            .part_number(part_number.get() as i32)
                            .upload_id(upload_id.as_str())
                            .body(ByteStream::from(data));

                        if let Some(cksum) = &checksum {
                            apply_checksum!(builder, cksum.clone());
                        }

                        let resp = builder
                            .send()
                            .await
                            .map_err(|e| classify_sdk(e, Some(&key), Some(upload_id.as_str())))?;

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

pub(crate) fn complete_multipart<'a>(
    store: &'a S3Store,
    request: CompleteMultipartRequest,
    cancel: CancellationToken,
) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
    Box::pin(async move {
        // validate + gate before a permit is spent: unordered parts or
        // an unconfirmed condition are caller/config errors, not
        // provider round trips.
        request.validate()?;
        require_complete_condition(
            &store.capabilities,
            &request.condition,
            "complete_multipart",
        )?;

        let key = request.key.clone();
        let upload_id = request.upload_id.clone();
        let parts = request.parts.clone();
        let condition = request.condition.clone();
        let checksum = request.checksum.clone();

        // 409 on multipart complete is not a retry of the complete call
        // -- the whole upload must restart with a fresh create. Surface
        // it immediately (should_retry with retry_conflict=false).
        let result = store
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

                        let mut builder = store
                            .client
                            .complete_multipart_upload()
                            .bucket(&store.bucket)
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
                        let resp = builder
                            .send()
                            .await
                            .map_err(|e| classify_sdk(e, Some(&key), Some(upload_id.as_str())))?;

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

pub(crate) fn abort_multipart<'a>(
    store: &'a S3Store,
    request: AbortMultipartRequest,
    cancel: CancellationToken,
) -> BoxFuture<'a, Result<(), StorageError>> {
    Box::pin(async move {
        let key = request.key.clone();
        let upload_id = request.upload_id.clone();

        store
            .run(
                &cancel,
                |e| should_retry(e, true),
                || {
                    let key = key.clone();
                    let upload_id = upload_id.clone();
                    async move {
                        let client = store.client.clone();
                        let bucket = store.bucket.clone();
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
