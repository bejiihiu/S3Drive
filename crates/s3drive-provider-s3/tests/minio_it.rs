//! End-to-end conformance test against a real S3-compatible endpoint
//! (MinIO in practice). This file is also the conformance probe from the
//! provider research doc, section 10, reduced to the behaviours this
//! adapter relies on: conditional put/complete exactly-one-wins, ranged
//! GET returning exactly the slice, multipart lifecycle with
//! list-uploads/list-parts, conditional copy destination and guarded
//! delete.
//!
//! It is env-gated because there is no docker on the dev host to spin a
//! MinIO up automatically (verified: `docker` is not on PATH). With
//! `S3DRIVE_IT_S3=1` it talks to a real endpoint; without it, it passes
//! trivially and says so. Nothing here is faked: no stub server, no
//! in-memory provider. A provider that ignores conditional headers will
//! fail this test loudly, which is the point -- do not "fix" it by
//! weakening the assertions; fix the endpoint profile instead (the test
//! config claims `ConditionalWriteSupport::Confirmed` on purpose).
//!
//! Env knobs (all optional except the gate):
//! - `S3DRIVE_IT_S3=1`            enable
//! - `S3DRIVE_IT_S3_ENDPOINT`     default `http://127.0.0.1:9000`
//! - `S3DRIVE_IT_S3_BUCKET`       default `s3drive-it` (must exist)
//! - `S3DRIVE_IT_S3_REGION`       default `us-east-1`
//! - `S3DRIVE_IT_S3_ACCESS_KEY`   default `minioadmin`
//! - `S3DRIVE_IT_S3_SECRET_KEY`   default `minioadmin`

#![allow(clippy::unwrap_used, clippy::expect_used)]

use bytes::Bytes;
use s3drive_core::{
    ByteRange, Checksum, ChecksumAlgorithm, CompletedPart, Etag, ObjectKey, PartNumber,
    ReadCondition, WriteCondition,
};
use s3drive_provider_s3::S3StoreConfig;
use s3drive_storage::{
    AbortMultipartRequest, Capabilities, CompleteMultipartRequest, ConditionalWriteSupport,
    CopyRequest, CreateMultipartRequest, DeleteRequest, GetRangeRequest, HeadRequest, ListRequest,
    ListUploadsRequest, ObjectStore, PutRequest, StorageError, UploadPartRequest,
};
use sha2::Digest as _;
use tokio_util::sync::CancellationToken;

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_owned())
}

fn it_store() -> Option<s3drive_provider_s3::S3Store> {
    if std::env::var("S3DRIVE_IT_S3").ok().as_deref() != Some("1") {
        eprintln!(
            "skipping minio_it: S3DRIVE_IT_S3 != 1 (no real endpoint configured; \
             this env-gated test was NOT run against MinIO)"
        );
        return None;
    }
    let caps = Capabilities {
        conditional_writes: ConditionalWriteSupport::Confirmed,
        multipart: true,
        checksums: vec![ChecksumAlgorithm::Sha256],
        path_style: true,
        versioning: false,
        copy: true,
        range_reads: true,
    };
    let store = S3StoreConfig::new(env_or("S3DRIVE_IT_S3_BUCKET", "s3drive-it"))
        .with_region(env_or("S3DRIVE_IT_S3_REGION", "us-east-1"))
        .with_endpoint_url(env_or("S3DRIVE_IT_S3_ENDPOINT", "http://127.0.0.1:9000"))
        .with_force_path_style(true)
        .with_static_credentials(
            env_or("S3DRIVE_IT_S3_ACCESS_KEY", "minioadmin"),
            env_or("S3DRIVE_IT_S3_SECRET_KEY", "minioadmin"),
            None,
        )
        .with_capabilities(caps)
        .with_max_concurrent_requests(4)
        .build()
        .expect("build store from env");
    Some(store)
}

fn sha256_hex(data: &[u8]) -> String {
    sha2::Sha256::digest(data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[tokio::test]
async fn minio_end_to_end() {
    let Some(store) = it_store() else {
        return;
    };
    let token = CancellationToken::new();

    // unique prefix per run so parallel/repeated runs do not collide
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = format!("it-{}-{nanos}", std::process::id());
    let key = |name: &str| ObjectKey::new(format!("{base}/{name}")).unwrap();

    let file_key = key("file.txt");
    let data = Bytes::from_static(b"hello world, ranged!");

    // unconditional put, then conditional puts that must lose
    let put = store
        .put(
            PutRequest::new(file_key.clone(), data.clone()),
            token.clone(),
        )
        .await
        .expect("unconditional put");
    assert_eq!(put.size, data.len() as u64);
    assert!(put.revision.etag.is_some(), "put must return an etag");

    let mut create_new = PutRequest::new(file_key.clone(), data.clone());
    create_new.condition = WriteCondition::CreateNew;
    let err = store
        .put(create_new, token.clone())
        .await
        .expect_err("create-new on existing key must fail");
    assert!(
        matches!(err, StorageError::PreconditionFailed),
        "expected 412 classification, got {err:?}"
    );

    let etag = put.revision.etag.clone().unwrap();
    let mut stale = PutRequest::new(file_key.clone(), data.clone());
    stale.condition = WriteCondition::MatchEtag(Etag::new("\"0000deadbeef\"").unwrap());
    let err = store
        .put(stale, token.clone())
        .await
        .expect_err("stale-etag put must fail");
    assert!(
        matches!(err, StorageError::PreconditionFailed),
        "expected 412 classification, got {err:?}"
    );
    let _ = &etag;

    // head: present and missing
    let head = store
        .head(HeadRequest::new(file_key.clone()), token.clone())
        .await
        .expect("head existing");
    assert_eq!(head.key, file_key);
    assert_eq!(head.size, data.len() as u64);
    let err = store
        .head(HeadRequest::new(key("missing.txt")), token.clone())
        .await
        .expect_err("head missing must fail");
    assert!(
        matches!(err, StorageError::NotFound { .. }),
        "expected NotFound, got {err:?}"
    );

    // ranged read: exactly the slice, total size from Content-Range
    let mut get = GetRangeRequest::new(file_key.clone(), ByteRange::from_start_len(6, 5).unwrap());
    let slice = store
        .get_range(get.clone(), token.clone())
        .await
        .expect("ranged get");
    assert_eq!(&slice.data[..], b"world");
    assert_eq!(slice.total_size, Some(data.len() as u64));

    // expected checksum over the slice bytes: match, then mismatch
    get.expected_checksum =
        Some(Checksum::new(ChecksumAlgorithm::Sha256, sha256_hex(b"world")).unwrap());
    let verified = store
        .get_range(get.clone(), token.clone())
        .await
        .expect("ranged get with checksum");
    assert!(verified.checksum.is_some(), "verified checksum is reported");
    let mut wrong = get.clone();
    wrong.expected_checksum =
        Some(Checksum::new(ChecksumAlgorithm::Sha256, sha256_hex(b"other")).unwrap());
    let err = store
        .get_range(wrong, token.clone())
        .await
        .expect_err("checksum mismatch must fail");
    assert!(
        matches!(err, StorageError::ChecksumMismatch { .. }),
        "expected ChecksumMismatch, got {err:?}"
    );

    // listing sees the object under its prefix
    let page = store
        .list_page(ListRequest::new(format!("{base}/")), token.clone())
        .await
        .expect("list page");
    assert!(
        page.entries.iter().any(|e| e.key == file_key),
        "listing must contain the put object: {:?}",
        page.entries
            .iter()
            .map(|e| e.key.as_str())
            .collect::<Vec<_>>()
    );

    // server-side copy, then a create-new copy onto the existing key (412)
    let copied_key = key("copied.txt");
    let mut copy = CopyRequest::new(file_key.clone(), copied_key.clone());
    let copied = store.copy(copy.clone(), token.clone()).await.expect("copy");
    assert_eq!(copied.key, copied_key);
    copy.condition = WriteCondition::CreateNew;
    let err = store
        .copy(copy, token.clone())
        .await
        .expect_err("create-new copy onto existing destination must fail");
    assert!(
        matches!(err, StorageError::PreconditionFailed),
        "expected 412 classification, got {err:?}"
    );

    // multipart lifecycle: create -> list-uploads -> parts -> list-parts
    // -> conditional complete -> ranged tail read. first part obeys the
    // 5 MiB minimum for non-last parts.
    let multi_key = key("big.bin");
    let created = store
        .create_multipart(
            CreateMultipartRequest::new(multi_key.clone()),
            token.clone(),
        )
        .await
        .expect("create multipart");
    let upload_id = created.upload_id;

    let list_uploads = ListUploadsRequest {
        prefix: Some(format!("{base}/")),
        ..ListUploadsRequest::default()
    };
    let uploads = store
        .list_uploads(list_uploads, token.clone())
        .await
        .expect("list uploads");
    assert!(
        uploads.uploads.iter().any(|u| u.upload_id == upload_id),
        "list_uploads must rediscover the in-progress upload"
    );

    let part1_data = Bytes::from(vec![b'a'; 5 * 1024 * 1024 + 3]);
    let part1_len = part1_data.len() as u64;
    let part1 = store
        .upload_part(
            UploadPartRequest::new(
                multi_key.clone(),
                upload_id.clone(),
                PartNumber::new(1).unwrap(),
                part1_data,
            ),
            token.clone(),
        )
        .await
        .expect("upload part 1");
    let part2_data = Bytes::from_static(b"tail");
    let part2 = store
        .upload_part(
            UploadPartRequest::new(
                multi_key.clone(),
                upload_id.clone(),
                PartNumber::new(2).unwrap(),
                part2_data,
            ),
            token.clone(),
        )
        .await
        .expect("upload part 2");

    let parts = store
        .list_parts(
            s3drive_storage::ListPartsRequest::new(multi_key.clone(), upload_id.clone()),
            token.clone(),
        )
        .await
        .expect("list parts");
    assert_eq!(parts.parts.len(), 2, "both parts must be listed");

    let mut complete = CompleteMultipartRequest::new(
        multi_key.clone(),
        upload_id.clone(),
        vec![
            CompletedPart::new(PartNumber::new(1).unwrap(), part1.etag.clone()),
            CompletedPart::new(PartNumber::new(2).unwrap(), part2.etag.clone()),
        ],
    );
    complete.condition = WriteCondition::CreateNew;
    let done = store
        .complete_multipart(complete, token.clone())
        .await
        .expect("conditional complete (create-new)");
    assert!(done.revision.etag.is_some());

    let tail_range = ByteRange::from_start_len(part1_len, 4).unwrap();
    let tail = store
        .get_range(
            GetRangeRequest::new(multi_key.clone(), tail_range),
            token.clone(),
        )
        .await
        .expect("ranged get of multipart tail");
    assert_eq!(&tail.data[..], b"tail");

    // abort path: create a second upload, abort it, list_parts must say
    // NoSuchUpload (classified, carrying the upload id)
    let abort_key = key("abandoned.bin");
    let doomed = store
        .create_multipart(
            CreateMultipartRequest::new(abort_key.clone()),
            token.clone(),
        )
        .await
        .expect("create multipart to abort");
    store
        .abort_multipart(
            AbortMultipartRequest {
                key: abort_key.clone(),
                upload_id: doomed.upload_id.clone(),
            },
            token.clone(),
        )
        .await
        .expect("abort multipart");
    let err = store
        .list_parts(
            s3drive_storage::ListPartsRequest::new(abort_key, doomed.upload_id.clone()),
            token.clone(),
        )
        .await
        .expect_err("list_parts on aborted upload must fail");
    assert!(
        matches!(err, StorageError::NoSuchUpload(_)),
        "expected NoSuchUpload, got {err:?}"
    );

    // guarded delete: only the version we saw may be deleted
    let copied_head = store
        .head(HeadRequest::new(copied_key.clone()), token.clone())
        .await
        .expect("head copied");
    let copied_etag = copied_head.revision.etag.clone().unwrap();
    let mut guarded = DeleteRequest::new(copied_key.clone());
    guarded.condition = ReadCondition::new(Some(copied_etag), None);
    store
        .delete(guarded, token.clone())
        .await
        .expect("guarded delete with if_match");
    let err = store
        .head(HeadRequest::new(copied_key.clone()), token.clone())
        .await
        .expect_err("copied object must be gone");
    assert!(matches!(err, StorageError::NotFound { .. }), "got {err:?}");

    // cancellation: a pre-cancelled token must fail before any request
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let err = store
        .put(PutRequest::new(key("never.txt"), data.clone()), cancelled)
        .await
        .expect_err("cancelled put must fail");
    assert!(matches!(err, StorageError::Cancelled), "got {err:?}");

    // cleanup (best effort; leftovers under a unique prefix are harmless,
    // but a tidy probe bucket is a nicer probe bucket)
    for k in [file_key, multi_key] {
        let _ = store.delete(DeleteRequest::new(k), token.clone()).await;
    }
}
