//! Multipart lifecycle and the capability matrix, proven through the trait.
//!
//! Two things the pool fleet depends on and neither is obvious: an upload id is a
//! *member's* identifier (it does not resume on another member), and the
//! capability matrix has to differ per member or a router has nothing to route
//! on.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use bytes::Bytes;
use s3drive_core::{CompletedPart, ObjectKey, PartNumber, WriteCondition};
use s3drive_fault_tests::fleet::{Fleet, Limits, MemberProfile};
use s3drive_storage::{
    AbortMultipartRequest, CompleteMultipartRequest, CreateMultipartRequest, ListPartsRequest,
    ListUploadsRequest, ObjectStore, PutRequest, StorageError, UploadPartRequest,
};
use tokio_util::sync::CancellationToken;

fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

fn token() -> CancellationToken {
    CancellationToken::new()
}

async fn upload_part(
    store: &dyn ObjectStore,
    object: &str,
    upload_id: s3drive_core::UploadId,
    number: u32,
    body: &'static [u8],
) -> CompletedPart {
    store
        .upload_part(
            UploadPartRequest::new(
                key(object),
                upload_id,
                PartNumber::new(number).unwrap(),
                Bytes::from_static(body),
            ),
            token(),
        )
        .await
        .map(|outcome| CompletedPart::new(PartNumber::new(number).unwrap(), outcome.etag))
        .unwrap()
}

/// create -> two parts -> list_parts -> list_uploads -> complete lands the
/// parts, in order, as one object, and retires the upload.
#[tokio::test]
async fn the_multipart_lifecycle_round_trips_in_order() {
    let member = s3drive_fault_tests::fleet::FakeMember::new(MemberProfile::new("mp"));
    let created = member
        .create_multipart(CreateMultipartRequest::new(key("big")), token())
        .await
        .unwrap();
    let upload_id = created.upload_id.clone();

    let first = upload_part(&member, "big", upload_id.clone(), 1, b"abc").await;
    let second = upload_part(&member, "big", upload_id.clone(), 2, b"def").await;

    let parts = member
        .list_parts(
            ListPartsRequest::new(key("big"), upload_id.clone()),
            token(),
        )
        .await
        .unwrap();
    assert_eq!(parts.parts.len(), 2, "both parts are on the member");

    let uploads = member
        .list_uploads(ListUploadsRequest::new(), token())
        .await
        .unwrap();
    assert_eq!(uploads.uploads.len(), 1, "the upload is discoverable");
    assert_eq!(uploads.uploads[0].upload_id, upload_id, "under its own id");

    let outcome = member
        .complete_multipart(
            CompleteMultipartRequest::new(key("big"), upload_id, vec![first, second]),
            token(),
        )
        .await
        .unwrap();
    assert_eq!(outcome.size, Some(6));
    assert_eq!(
        member.object("big").as_deref(),
        Some(b"abcdef".as_slice()),
        "parts concatenate in the order the complete named them"
    );
    assert_eq!(member.upload_count(), 0, "the upload is retired");
}

/// An aborted upload is gone, and completing it afterwards is `NoSuchUpload`.
#[tokio::test]
async fn an_aborted_upload_cannot_be_completed() {
    let member = s3drive_fault_tests::fleet::FakeMember::new(MemberProfile::new("mp"));
    let created = member
        .create_multipart(CreateMultipartRequest::new(key("big")), token())
        .await
        .unwrap();
    let part = upload_part(&member, "big", created.upload_id.clone(), 1, b"abc").await;

    member
        .abort_multipart(
            AbortMultipartRequest {
                key: key("big"),
                upload_id: created.upload_id.clone(),
            },
            token(),
        )
        .await
        .unwrap();
    assert_eq!(member.upload_count(), 0);

    let error = member
        .complete_multipart(
            CompleteMultipartRequest::new(key("big"), created.upload_id, vec![part]),
            token(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, StorageError::NoSuchUpload(_)),
        "got {error:?}"
    );
    assert_eq!(member.object("big"), None);
}

/// An upload id is scoped to the member that minted it: handing it to another
/// member is not a resume, it is an unknown upload.
#[tokio::test]
async fn an_upload_id_does_not_transfer_between_members() {
    let fleet = Fleet::example_four(11);
    let aws = fleet.handle("aws");
    let r2 = fleet.handle("r2");

    let created = aws
        .create_multipart(CreateMultipartRequest::new(key("huge.bin")), token())
        .await
        .unwrap();

    let error = r2
        .upload_part(
            UploadPartRequest::new(
                key("huge.bin"),
                created.upload_id.clone(),
                PartNumber::new(1).unwrap(),
                Bytes::from_static(b"chunk"),
            ),
            token(),
        )
        .await
        .unwrap_err();

    assert!(
        matches!(error, StorageError::NoSuchUpload(_)),
        "the id means nothing on another member: {error:?}"
    );
}

/// A complete whose part list is out of order is rejected by validation before
/// any bytes are assembled.
#[tokio::test]
async fn a_complete_with_unordered_parts_is_refused() {
    let member = s3drive_fault_tests::fleet::FakeMember::new(MemberProfile::new("mp"));
    let created = member
        .create_multipart(CreateMultipartRequest::new(key("big")), token())
        .await
        .unwrap();
    let first = upload_part(&member, "big", created.upload_id.clone(), 1, b"a").await;
    let second = upload_part(&member, "big", created.upload_id.clone(), 2, b"b").await;

    let error = member
        .complete_multipart(
            CompleteMultipartRequest::new(key("big"), created.upload_id, vec![second, first]),
            token(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, StorageError::InvalidRequest(_)),
        "got {error:?}"
    );
    assert_eq!(member.object("big"), None);
}

/// A complete that names a part never uploaded is refused, not silently
/// assembled from what happens to be there.
#[tokio::test]
async fn a_complete_naming_a_missing_part_is_refused() {
    let member = s3drive_fault_tests::fleet::FakeMember::new(MemberProfile::new("mp"));
    let created = member
        .create_multipart(CreateMultipartRequest::new(key("big")), token())
        .await
        .unwrap();
    let phantom = CompletedPart::new(
        PartNumber::new(9).unwrap(),
        s3drive_core::Etag::new("\"never\"").unwrap(),
    );

    let error = member
        .complete_multipart(
            CompleteMultipartRequest::new(key("big"), created.upload_id, vec![phantom]),
            token(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, StorageError::InvalidRequest(_)),
        "got {error:?}"
    );
}

/// `list_uploads` filters by prefix, so an orphan sweep can look at one corner.
#[tokio::test]
async fn list_uploads_filters_by_prefix() {
    let member = s3drive_fault_tests::fleet::FakeMember::new(MemberProfile::new("mp"));
    member
        .create_multipart(CreateMultipartRequest::new(key("a/big")), token())
        .await
        .unwrap();
    member
        .create_multipart(CreateMultipartRequest::new(key("z/big")), token())
        .await
        .unwrap();

    let mut request = ListUploadsRequest::new();
    request.prefix = Some("a/".to_owned());
    let page = member.list_uploads(request, token()).await.unwrap();
    assert_eq!(page.uploads.len(), 1);
    assert_eq!(page.uploads[0].key.as_str(), "a/big");
}

/// The example fixture really is four different providers: the capability
/// matrix is not a constant.
#[tokio::test]
async fn the_four_member_fixture_has_four_capability_matrices() {
    let fleet = Fleet::example_four(5);
    assert_eq!(fleet.len(), 4);
    assert_eq!(fleet.member_ids(), vec!["aws", "b2", "minio", "r2"]);

    let aws = fleet.member("aws").capabilities();
    let b2 = fleet.member("b2").capabilities();
    let minio = fleet.member("minio").capabilities();

    assert!(
        aws.supports_condition(&WriteCondition::CreateNew),
        "aws honours conditional writes"
    );
    assert!(
        !b2.supports_condition(&WriteCondition::CreateNew),
        "b2 does not: it would overwrite silently"
    );
    assert!(
        !b2.supports_complete_condition(&WriteCondition::CreateNew),
        "and it does not honour the condition on complete either"
    );
    assert!(!minio.copy, "minio in this fixture has no server-side copy");
    assert!(aws.multipart && b2.multipart && minio.multipart);

    // and the capacities differ, which is what a placement test reads
    let capacities: Vec<u64> = fleet
        .members()
        .map(s3drive_fault_tests::fleet::FakeMember::configured_capacity)
        .collect();
    let mut sorted = capacities.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), 4, "four distinct capacities: {capacities:?}");
}

/// A member can be told it does not implement multipart at all; the refusal is
/// typed, not a panic and not an empty success.
#[tokio::test]
async fn a_member_without_multipart_refuses_the_lifecycle() {
    let member =
        s3drive_fault_tests::fleet::FakeMember::new(MemberProfile::new("no-mp").multipart(false));
    let error = member
        .create_multipart(CreateMultipartRequest::new(key("big")), token())
        .await
        .unwrap_err();
    match &error {
        StorageError::Provider { code, .. } => {
            assert_eq!(code.as_deref(), Some("NotImplemented"))
        }
        other => panic!("expected a typed refusal, got {other:?}"),
    }
    assert!(!member.capabilities().multipart);
}

/// A member's object ceiling also applies to a completed multipart, before any
/// bytes land under the key.
#[tokio::test]
async fn a_complete_over_the_ceiling_writes_nothing() {
    let member =
        s3drive_fault_tests::fleet::FakeMember::new(MemberProfile::new("tiny").limits(Limits {
            max_object_bytes: 4,
            max_parts: 10_000,
            list_page_cap: 1_000,
        }));
    let created = member
        .create_multipart(CreateMultipartRequest::new(key("big")), token())
        .await
        .unwrap();
    let part = upload_part(&member, "big", created.upload_id.clone(), 1, b"too long").await;

    let error = member
        .complete_multipart(
            CompleteMultipartRequest::new(key("big"), created.upload_id, vec![part]),
            token(),
        )
        .await
        .unwrap_err();
    match &error {
        StorageError::Provider { code, .. } => assert_eq!(code.as_deref(), Some("EntityTooLarge")),
        other => panic!("expected a typed refusal, got {other:?}"),
    }
    assert_eq!(member.object("big"), None);
}

/// A complete that would overflow the member's capacity is refused before the
/// object lands. The upload survives the refusal, so the caller can place the
/// bytes elsewhere and still abort what it left here.
#[tokio::test]
async fn a_complete_past_the_member_capacity_writes_nothing() {
    let member = s3drive_fault_tests::fleet::FakeMember::new(
        MemberProfile::new("cramped").capacity_bytes(4),
    );
    let created = member
        .create_multipart(CreateMultipartRequest::new(key("big")), token())
        .await
        .unwrap();
    let part = upload_part(&member, "big", created.upload_id.clone(), 1, b"too long").await;

    let error = member
        .complete_multipart(
            CompleteMultipartRequest::new(key("big"), created.upload_id, vec![part]),
            token(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            &error,
            StorageError::InsufficientCapacity {
                member: named,
                needed: 8,
                free: 4,
            } if named == "cramped"
        ),
        "eight bytes assembled, four of room: {error:?}"
    );
    assert_eq!(member.object("big"), None);
    assert_eq!(
        member.upload_count(),
        1,
        "the upload is still there to be aborted"
    );
}

/// A plain put and a completed multipart on the same key produce the same kind
/// of object: the trait does not leak which path was taken.
#[tokio::test]
async fn a_multipart_object_looks_like_a_put_object() {
    let member = s3drive_fault_tests::fleet::FakeMember::new(MemberProfile::new("mp"));
    member
        .put(
            PutRequest::new(key("plain"), Bytes::from_static(b"abcdef")),
            token(),
        )
        .await
        .unwrap();

    let created = member
        .create_multipart(CreateMultipartRequest::new(key("assembled")), token())
        .await
        .unwrap();
    let first = upload_part(&member, "assembled", created.upload_id.clone(), 1, b"abc").await;
    let second = upload_part(&member, "assembled", created.upload_id.clone(), 2, b"def").await;
    member
        .complete_multipart(
            CompleteMultipartRequest::new(key("assembled"), created.upload_id, vec![first, second]),
            token(),
        )
        .await
        .unwrap();

    assert_eq!(member.object("plain"), member.object("assembled"));
    let plain = member
        .head(s3drive_storage::HeadRequest::new(key("plain")), token())
        .await
        .unwrap();
    let assembled = member
        .head(s3drive_storage::HeadRequest::new(key("assembled")), token())
        .await
        .unwrap();
    assert_eq!(plain.size, assembled.size);
    assert_ne!(
        plain.revision, assembled.revision,
        "each write is its own revision"
    );
}
