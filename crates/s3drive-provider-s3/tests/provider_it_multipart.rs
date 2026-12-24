//! Multipart contract against a real endpoint: two parts assemble into one
//! object whose bytes hash to the concatenation, and an aborted upload
//! disappears from `list_uploads` -- the path recovery uses to clean up after
//! a crashed writer.
//!
//! Same rules as the rest of the suite (`provider_it.rs` states them in full):
//! public `ObjectStore` only, skipped when `S3DRIVE_IT_ENDPOINT` is unset, no
//! weakened assertion and no sleep-and-retry.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use support::*;

const MIB: usize = 1024 * 1024;
// -- multipart --------------------------------------------------------------

/// Two five-mebibyte parts assemble into one object whose bytes hash to the
/// concatenation of the parts.
#[tokio::test]
async fn multipart_two_parts_assemble_into_the_same_bytes() {
    let Some(it) = It::new("multipart") else {
        return;
    };
    let key = it.key("multipart.bin");
    let part_one = payload(5 * MIB, 29);
    let part_two = payload(5 * MIB, 31);
    let mut expected = Vec::with_capacity(10 * MIB);
    expected.extend_from_slice(&part_one);
    expected.extend_from_slice(&part_two);
    let expected_hash = sha256_hex(&expected);

    let created = it
        .store
        .create_multipart(CreateMultipartRequest::new(key.clone()), it.token.clone())
        .await
        .expect("create the multipart upload");
    let upload_id = created.upload_id.clone();

    let first = it
        .store
        .upload_part(
            UploadPartRequest::new(
                key.clone(),
                upload_id.clone(),
                PartNumber::new(1).expect("part 1 is valid"),
                part_one,
            ),
            it.token.clone(),
        )
        .await
        .expect("upload part 1");
    let second = it
        .store
        .upload_part(
            UploadPartRequest::new(
                key.clone(),
                upload_id.clone(),
                PartNumber::new(2).expect("part 2 is valid"),
                part_two,
            ),
            it.token.clone(),
        )
        .await
        .expect("upload part 2");

    let completed = it
        .store
        .complete_multipart(
            CompleteMultipartRequest::new(
                key.clone(),
                upload_id,
                vec![
                    CompletedPart::new(PartNumber::new(1).expect("part 1 is valid"), first.etag),
                    CompletedPart::new(PartNumber::new(2).expect("part 2 is valid"), second.etag),
                ],
            ),
            it.token.clone(),
        )
        .await
        .expect("complete the multipart upload");
    assert!(
        completed.revision.etag.is_some(),
        "a completed upload returns a revision"
    );
    if let Some(size) = completed.size {
        assert_eq!(size, (10 * MIB) as u64);
    }

    let head = it
        .store
        .head(HeadRequest::new(key.clone()), it.token.clone())
        .await
        .expect("head the assembled object");
    assert_eq!(head.size, (10 * MIB) as u64);

    let read_back = it
        .store
        .get_range(
            GetRangeRequest::new(key, ByteRange::open_ended(0)),
            it.token.clone(),
        )
        .await
        .expect("read the assembled object");
    assert_eq!(read_back.data.len(), 10 * MIB);
    assert_eq!(
        sha256_hex(&read_back.data),
        expected_hash,
        "the assembled object is not the concatenation of its parts"
    );

    it.cleanup().await;
}

/// An aborted upload disappears: `list_uploads` sees it before the abort and
/// not after, and `list_parts` answers `NoSuchUpload` for its id. That is the
/// path recovery uses to clean up after a crashed writer.
#[tokio::test]
async fn aborted_multipart_disappears_from_list_uploads() {
    let Some(it) = It::new("multipart-abort") else {
        return;
    };
    let key = it.key("abandoned.bin");
    let created = it
        .store
        .create_multipart(CreateMultipartRequest::new(key.clone()), it.token.clone())
        .await
        .expect("create the upload");
    let upload_id = created.upload_id.clone();
    it.store
        .upload_part(
            UploadPartRequest::new(
                key.clone(),
                upload_id.clone(),
                PartNumber::new(1).expect("part 1 is valid"),
                payload(1024, 37),
            ),
            it.token.clone(),
        )
        .await
        .expect("upload one part so the upload is real");

    // the exact key as prefix: MinIO documents that its ListMultipartUploads
    // only matches the full object name, and a full name is a valid prefix
    // everywhere else.
    let uploads_for_key = || ListUploadsRequest {
        prefix: Some(key.as_str().to_owned()),
        ..ListUploadsRequest::default()
    };
    let before = it
        .store
        .list_uploads(uploads_for_key(), it.token.clone())
        .await
        .expect("list uploads before the abort");
    assert!(
        before
            .uploads
            .iter()
            .any(|upload| upload.upload_id == upload_id),
        "list_uploads did not see the in-progress upload {}",
        upload_id.as_str()
    );

    it.store
        .abort_multipart(
            AbortMultipartRequest {
                key: key.clone(),
                upload_id: upload_id.clone(),
            },
            it.token.clone(),
        )
        .await
        .expect("abort the upload");

    let after = it
        .store
        .list_uploads(uploads_for_key(), it.token.clone())
        .await
        .expect("list uploads after the abort");
    assert!(
        after.uploads.is_empty(),
        "the aborted upload is still listed: {:?}",
        after
            .uploads
            .iter()
            .map(|upload| upload.upload_id.as_str())
            .collect::<Vec<_>>()
    );

    let err = it
        .store
        .list_parts(ListPartsRequest::new(key, upload_id), it.token.clone())
        .await
        .expect_err("list_parts on an aborted upload must fail");
    assert!(
        matches!(err, StorageError::NoSuchUpload(_)),
        "expected NoSuchUpload, got {err:?}"
    );

    it.cleanup().await;
}
