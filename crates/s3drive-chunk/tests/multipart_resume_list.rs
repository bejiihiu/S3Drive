//! Resume after a rebuilt store, list_parts pages/markers, and list_uploads
//! filters, delimiter grouping, markers and RFC 3339 `initiated`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod multipart_support;
mod store_support;

use multipart_support::{abort, complete_etags, create_upload, upload_part, upload_part_raw};
use s3drive_core::{PartNumber, UploadId, WriteCondition};
use s3drive_storage::{ListPartsRequest, ListUploadsRequest, ObjectStore, StorageError};
use store_support::{CHUNK_SIZE, StoreFixture, content, small_chunk_policy, storage_key};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn a_rebuilt_store_resumes_the_same_upload_and_finalizes_it() {
    let fixture = StoreFixture::with_policy("mp-resume", &[("a", "d1")], small_chunk_policy());
    let key = "s3drive/data/resume";
    let total = CHUNK_SIZE as usize + 5_000;
    let data = content(8, total);
    let part_one = data[..CHUNK_SIZE as usize].to_vec();
    let part_two = data[CHUNK_SIZE as usize..].to_vec();

    let upload_id = create_upload(&fixture, key).await;
    let first = upload_part(&fixture, key, &upload_id, 1, part_one.clone()).await;
    assert_eq!(
        fixture.sql_count("SELECT chunks_finalized FROM chunk_uploads"),
        1
    );

    // simulate a crash + remount: a brand-new ChunkStore over the same catalog,
    // fleet, control plane and spool directory
    let resumed = fixture.builder().build().unwrap();
    let listed = resumed
        .list_parts(
            ListPartsRequest::new(storage_key(key), upload_id.clone()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(listed.parts.len(), 1);
    assert_eq!(listed.parts[0].etag.as_ref(), Some(&first.etag));

    // re-sending the consumed part is idempotent and hands the same etag back
    let resent = resumed
        .upload_part(
            s3drive_storage::UploadPartRequest::new(
                storage_key(key),
                upload_id.clone(),
                PartNumber::new(1).unwrap(),
                bytes::Bytes::from_static(b"not the same bytes"),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(resent.etag, first.etag);

    // the missing part goes up through the new store
    let second = resumed
        .upload_part(
            s3drive_storage::UploadPartRequest::new(
                storage_key(key),
                upload_id.clone(),
                PartNumber::new(2).unwrap(),
                bytes::Bytes::from(part_two.clone()),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let outcome = resumed
        .complete_multipart(
            {
                let mut request = s3drive_storage::CompleteMultipartRequest::new(
                    storage_key(key),
                    upload_id.clone(),
                    multipart_support::completed(&[
                        (1, first.etag.as_str()),
                        (2, second.etag.as_str()),
                    ]),
                );
                request.condition = WriteCondition::CreateNew;
                request.checksum = Some(multipart_support::composite_checksum(&[
                    part_one.as_slice(),
                    part_two.as_slice(),
                ]));
                request
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(outcome.size, Some(total as u64));
    let full = resumed
        .get_range(
            s3drive_storage::GetRangeRequest::new(
                storage_key(key),
                s3drive_core::ByteRange::open_ended(0),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(full.data.as_ref(), data.as_slice());
}

#[tokio::test]
async fn list_parts_pages_with_advancing_markers() {
    let fixture = StoreFixture::new("mp-listparts", &[("a", "d1")]);
    let key = "s3drive/data/listparts";
    let upload_id = create_upload(&fixture, key).await;
    let mut etags = Vec::new();
    for number in 1..=5_u32 {
        let outcome = upload_part(&fixture, key, &upload_id, number, vec![number as u8; 10]).await;
        etags.push((number, outcome.etag.as_str().to_owned()));
    }
    let list = |marker: Option<u32>, max: u32| {
        let store = &fixture.store;
        let filter_key = storage_key(key);
        let upload = upload_id.clone();
        async move {
            let mut request = ListPartsRequest::new(filter_key, upload);
            request.max_parts = max;
            request.part_number_marker = marker.and_then(|n| PartNumber::new(n).ok());
            store.list_parts(request, CancellationToken::new()).await
        }
    };

    let page1 = list(None, 2).await.unwrap();
    assert_eq!(
        page1
            .parts
            .iter()
            .map(|p| p.part_number.get())
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert!(page1.is_truncated);
    assert_eq!(page1.next_part_number_marker, PartNumber::new(2).ok());
    let page2 = list(page1.next_part_number_marker.map(PartNumber::get), 2)
        .await
        .unwrap();
    assert_eq!(
        page2
            .parts
            .iter()
            .map(|p| p.part_number.get())
            .collect::<Vec<_>>(),
        vec![3, 4]
    );
    assert!(page2.is_truncated);
    assert_eq!(page2.next_part_number_marker, PartNumber::new(4).ok());
    let page3 = list(page2.next_part_number_marker.map(PartNumber::get), 2)
        .await
        .unwrap();
    assert_eq!(
        page3
            .parts
            .iter()
            .map(|p| p.part_number.get())
            .collect::<Vec<_>>(),
        vec![5]
    );
    assert!(!page3.is_truncated);
    assert!(page3.next_part_number_marker.is_none());
    // a marker past the last part is a valid empty page
    let empty = list(Some(999), 2).await.unwrap();
    assert!(empty.parts.is_empty() && !empty.is_truncated);

    // page size rules
    assert!(matches!(
        list(None, 0).await,
        Err(StorageError::InvalidRequest(_))
    ));
    assert!(matches!(
        list(None, 1001).await,
        Err(StorageError::InvalidRequest(_))
    ));

    // unknown upload, wrong key, invalid id
    let ghost = multipart_support::upload_id_from("chk1:0190a5b2-0000-7000-8000-000000000000");
    let error = fixture
        .store
        .list_parts(
            ListPartsRequest::new(storage_key(key), ghost),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StorageError::NoSuchUpload(_)), "{error:?}");
    let error = fixture
        .store
        .list_parts(
            ListPartsRequest::new(storage_key("other"), upload_id.clone()),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, StorageError::InvalidRequest(_)),
        "{error:?}"
    );
    let bad = UploadId::new("chk1:../escape").unwrap();
    let error = fixture
        .store
        .list_parts(
            ListPartsRequest::new(storage_key(key), bad),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, StorageError::InvalidRequest(_)),
        "{error:?}"
    );

    // after abort the upload is no longer listable
    abort(&fixture, key, &upload_id).await.unwrap();
    let error = fixture
        .store
        .list_parts(
            ListPartsRequest::new(storage_key(key), upload_id),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StorageError::NoSuchUpload(_)), "{error:?}");
    let _ = etags;
}

#[tokio::test]
async fn list_uploads_filters_groups_pages_and_dates_open_uploads() {
    let fixture = StoreFixture::new("mp-listuploads", &[("a", "d1")]);
    let keys = ["a/one", "a/two", "a/sub/x", "b/three"];
    let mut uploads = Vec::new();
    for key in keys {
        uploads.push((key, create_upload(&fixture, key).await));
    }
    let list = |request: ListUploadsRequest| {
        let store = &fixture.store;
        async move { store.list_uploads(request, CancellationToken::new()).await }
    };

    // all open uploads, ordered by key; initiated is RFC 3339
    let all = list(ListUploadsRequest::default()).await.unwrap();
    assert!(!all.is_truncated);
    let listed_keys: Vec<&str> = all.uploads.iter().map(|u| u.key.as_str()).collect();
    assert_eq!(listed_keys, vec!["a/one", "a/sub/x", "a/two", "b/three"]);
    for upload in &all.uploads {
        let initiated = upload.initiated.as_deref().expect("initiated present");
        assert!(initiated.ends_with('Z'), "{initiated}");
        assert!(
            s3drive_utils::time::parse_rfc3339(initiated).is_some(),
            "{initiated}"
        );
    }

    // prefix filter
    let mut request = ListUploadsRequest::new();
    request.prefix = Some("a/".to_owned());
    let prefixed = list(request).await.unwrap();
    let keys: Vec<&str> = prefixed.uploads.iter().map(|u| u.key.as_str()).collect();
    assert_eq!(keys, vec!["a/one", "a/sub/x", "a/two"]);

    // delimiter grouping collapses keys past the delimiter
    let mut request = ListUploadsRequest::new();
    request.delimiter = Some("/".to_owned());
    let grouped = list(request).await.unwrap();
    assert!(grouped.uploads.is_empty());
    assert_eq!(grouped.common_prefixes, vec!["a/", "b/"]);

    let mut request = ListUploadsRequest::new();
    request.prefix = Some("a/".to_owned());
    request.delimiter = Some("/".to_owned());
    let grouped = list(request).await.unwrap();
    let keys: Vec<&str> = grouped.uploads.iter().map(|u| u.key.as_str()).collect();
    assert_eq!(keys, vec!["a/one", "a/two"]);
    assert_eq!(grouped.common_prefixes, vec!["a/sub/"]);

    // pagination with max_uploads = 2 moves both markers
    let mut request = ListUploadsRequest::new();
    request.max_uploads = 2;
    let page1 = list(request).await.unwrap();
    assert_eq!(page1.uploads.len(), 2);
    assert!(page1.is_truncated);
    assert_eq!(page1.next_key_marker.as_deref(), Some("a/sub/x"));
    assert!(page1.next_upload_id_marker.is_some());
    let mut request = ListUploadsRequest::new();
    request.max_uploads = 2;
    request.key_marker = page1.next_key_marker.clone();
    request.upload_id_marker = page1.next_upload_id_marker.clone();
    let page2 = list(request).await.unwrap();
    let keys: Vec<&str> = page2.uploads.iter().map(|u| u.key.as_str()).collect();
    assert_eq!(keys, vec!["a/two", "b/three"]);
    assert!(!page2.is_truncated);
    assert!(page2.next_key_marker.is_none());

    // a key marker skips everything at or before that key
    let mut request = ListUploadsRequest::new();
    request.key_marker = Some("a/one".to_owned());
    let after = list(request).await.unwrap();
    let keys: Vec<&str> = after.uploads.iter().map(|u| u.key.as_str()).collect();
    assert_eq!(keys, vec!["a/sub/x", "a/two", "b/three"]);

    // one-shot pages walked to the end collect every upload
    let mut seen = Vec::new();
    let mut request = ListUploadsRequest::new();
    request.max_uploads = 1;
    loop {
        let page = list(request.clone()).await.unwrap();
        for upload in &page.uploads {
            seen.push(upload.key.as_str().to_owned());
        }
        if !page.is_truncated {
            break;
        }
        request.key_marker = page.next_key_marker;
        request.upload_id_marker = page.next_upload_id_marker;
    }
    assert_eq!(seen, vec!["a/one", "a/sub/x", "a/two", "b/three"]);

    // aborted and completed uploads vanish from the listing
    abort(&fixture, "a/two", &uploads[1].1).await.unwrap();
    let key = "b/three";
    let part = upload_part(&fixture, key, &uploads[3].1, 1, b"done".to_vec()).await;
    complete_etags(
        &fixture,
        key,
        &uploads[3].1,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::CreateNew,
        None,
    )
    .await
    .unwrap();
    let remaining = list(ListUploadsRequest::default()).await.unwrap();
    let keys: Vec<&str> = remaining.uploads.iter().map(|u| u.key.as_str()).collect();
    assert_eq!(keys, vec!["a/one", "a/sub/x"]);

    // empty result for a prefix with no open uploads
    let mut request = ListUploadsRequest::new();
    request.prefix = Some("zzz".to_owned());
    let none = list(request).await.unwrap();
    assert!(none.uploads.is_empty() && !none.is_truncated);

    // request shape refusals
    let mut bad = ListUploadsRequest::new();
    bad.max_uploads = 0;
    assert!(matches!(
        list(bad).await,
        Err(StorageError::InvalidRequest(_))
    ));
    let mut bad = ListUploadsRequest::new();
    bad.prefix = Some("/leading".to_owned());
    assert!(matches!(
        list(bad).await,
        Err(StorageError::InvalidRequest(_))
    ));
    let mut bad = ListUploadsRequest::new();
    bad.delimiter = Some(String::new());
    assert!(matches!(
        list(bad).await,
        Err(StorageError::InvalidRequest(_))
    ));
    let mut bad = ListUploadsRequest::new();
    bad.key_marker = Some("a\u{0000}b".to_owned());
    assert!(matches!(
        list(bad).await,
        Err(StorageError::InvalidRequest(_))
    ));
}

#[tokio::test]
async fn a_second_upload_for_the_same_open_key_is_refused_until_the_first_ends() {
    let fixture = StoreFixture::new("mp-same-key", &[("a", "d1")]);
    let key = "s3drive/data/same";
    let upload_id = create_upload(&fixture, key).await;
    let error = multipart_support::create_with_algorithm(
        &fixture,
        key,
        Some(s3drive_core::ChecksumAlgorithm::Sha256),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            StorageError::Provider { .. } | StorageError::InvalidRequest(_)
        ),
        "{error:?}"
    );

    abort(&fixture, key, &upload_id).await.unwrap();
    let next = create_upload(&fixture, key).await;
    upload_part(&fixture, key, &next, 1, b"ok".to_vec()).await;
    let _ = upload_part_raw(&fixture, key, &next, 2, b"x".to_vec(), false).await;
}
