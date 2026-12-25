//! Page-based listing: objects, in-progress multipart uploads, and the parts
//! of one upload. One page per call -- the caller drives pagination with the
//! returned marker.

use s3drive_core::{ObjectKey, PartNumber, UploadId};
use s3drive_storage::{
    BoxFuture, ListedUpload, StorageError,
    multipart::{ListPartsOutcome, ListPartsRequest, ListUploadsOutcome, ListUploadsRequest},
    objects::{ListPageOutcome, ListRequest},
};
use tokio_util::sync::CancellationToken;

use crate::checksum::reported_checksum;
use crate::convert::{
    core_u64, etag_from_provider, provider_unexpected, revision_from_provider, system_time_from,
};
use crate::error::{classify_sdk, should_retry};
use crate::store::S3Store;

pub(crate) fn list_page<'a>(
    store: &'a S3Store,
    request: ListRequest,
    cancel: CancellationToken,
) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
    Box::pin(async move {
        request.validate()?;

        let prefix = request.prefix;
        let delimiter = request.delimiter.clone();
        let max_keys = request.max_keys;
        let continuation_token = request.continuation_token.clone();

        let result = store
            .run(
                &cancel,
                |e| should_retry(e, true),
                || {
                    let prefix = prefix.clone();
                    let delimiter = delimiter.clone();
                    let continuation_token = continuation_token.clone();
                    async move {
                        let mut builder = store.client.list_objects_v2().bucket(&store.bucket);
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
                                provider_unexpected("list page", "paginator ended without a page")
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
                                let key = ObjectKey::new(key_str)
                                    .map_err(|e| provider_unexpected("object key", e))?;
                                let size = obj
                                    .size
                                    .map(|v| core_u64(v, "size"))
                                    .transpose()?
                                    .unwrap_or(0);
                                let revision = revision_from_provider(obj.e_tag.as_deref(), None)?;
                                // list entries carry a checksum *algorithm* name
                                // but no value on this API, so checksum stays
                                // None here (head can fill it in when needed).
                                let mut metadata =
                                    s3drive_core::ObjectMetadata::new(key, size, revision);
                                metadata.last_modified = system_time_from(obj.last_modified);
                                entries.push(metadata);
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

pub(crate) fn list_parts<'a>(
    store: &'a S3Store,
    request: ListPartsRequest,
    cancel: CancellationToken,
) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
    Box::pin(async move {
        request.validate()?;

        let key = request.key.clone();
        let upload_id = request.upload_id.clone();
        let max_parts = request.max_parts;
        let part_number_marker = request.part_number_marker;

        let result = store
            .run(
                &cancel,
                |e| should_retry(e, true),
                || {
                    let key = key.clone();
                    let upload_id = upload_id.clone();
                    async move {
                        let client = store.client.clone();
                        let bucket = store.bucket.clone();
                        let mut builder = client
                            .list_parts()
                            .bucket(&bucket)
                            .key(key.as_str())
                            .upload_id(upload_id.as_str())
                            .max_parts(max_parts as i32);
                        if let Some(marker) = part_number_marker {
                            builder = builder.part_number_marker(marker.get().to_string());
                        }

                        let resp = builder
                            .send()
                            .await
                            .map_err(|e| classify_sdk(e, Some(&key), Some(upload_id.as_str())))?;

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

pub(crate) fn list_uploads<'a>(
    store: &'a S3Store,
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

        let result = store
            .run(
                &cancel,
                |e| should_retry(e, true),
                || {
                    let prefix = prefix.clone();
                    let delimiter = delimiter.clone();
                    let key_marker = key_marker.clone();
                    let upload_id_marker = upload_id_marker.clone();
                    async move {
                        let mut builder = store
                            .client
                            .list_multipart_uploads()
                            .bucket(&store.bucket)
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
                                let key = ObjectKey::new(key_raw)
                                    .map_err(|e| provider_unexpected("upload key", e))?;
                                let upload_id_raw = up.upload_id.ok_or_else(|| {
                                    provider_unexpected(
                                        "upload id",
                                        "list_multipart_uploads entry without upload id",
                                    )
                                })?;
                                let upload_id = UploadId::new(upload_id_raw)
                                    .map_err(|e| provider_unexpected("upload id", e))?;
                                uploads.push(ListedUpload {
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
