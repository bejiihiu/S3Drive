//! Self-tests for the member fake: the capability matrix and the "no silent
//! overwrite" promise, proven through the `ObjectStore` surface.
//!
//! A fake nobody can trust is worse than none, so each of these shows a caller
//! can *observe* the member's real behaviour: the member that ignores a
//! condition has to overwrite, the one that honours it has to refuse.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use bytes::Bytes;
use s3drive_core::{ByteRange, ObjectKey, WriteCondition};
use s3drive_fault_tests::fleet::{FakeMember, MemberProfile};
use s3drive_storage::{
    CopyRequest, DeleteRequest, GetRangeRequest, HeadRequest, ListRequest, ObjectStore, PutRequest,
    StorageError,
};
use tokio_util::sync::CancellationToken;

fn one(profile: MemberProfile) -> FakeMember {
    FakeMember::new(profile)
}

fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

fn token() -> CancellationToken {
    CancellationToken::new()
}

async fn put(store: &FakeMember, k: &str, body: &[u8]) -> Result<(), StorageError> {
    store
        .put(
            PutRequest::new(key(k), Bytes::copy_from_slice(body)),
            token(),
        )
        .await
        .map(|_| ())
}

async fn put_conditional(
    store: &FakeMember,
    k: &str,
    body: &[u8],
    condition: WriteCondition,
) -> Result<(), StorageError> {
    let mut request = PutRequest::new(key(k), Bytes::copy_from_slice(body));
    request.condition = condition;
    store.put(request, token()).await.map(|_| ())
}

/// The whole reason the capability gate exists: a member that accepts
/// `If-None-Match: *` and ignores it turns a guarded commit into an overwrite.
#[tokio::test]
async fn a_member_without_conditional_writes_overwrites_an_existing_object() {
    let member = one(MemberProfile::new("b2-like").conditional_writes(false));
    put(&member, "locked", b"the first writer").await.unwrap();

    let result = put_conditional(
        &member,
        "locked",
        b"the second writer",
        WriteCondition::CreateNew,
    )
    .await;

    assert!(
        result.is_ok(),
        "the header is accepted, not rejected: {result:?}"
    );
    assert_eq!(
        member.object("locked").as_deref(),
        Some(b"the second writer".as_slice()),
        "the condition was ignored and the object was silently rewritten"
    );
    assert!(
        !member
            .capabilities()
            .supports_condition(&WriteCondition::CreateNew),
        "the member advertises that a condition means nothing here"
    );
}

/// The same call against a member that honours conditions must fail 412 and
/// leave the first writer's bytes alone.
#[tokio::test]
async fn a_member_with_conditional_writes_refuses_to_overwrite() {
    let member = one(MemberProfile::new("r2-like"));
    put(&member, "locked", b"the first writer").await.unwrap();

    let error = put_conditional(
        &member,
        "locked",
        b"the second writer",
        WriteCondition::CreateNew,
    )
    .await
    .unwrap_err();

    assert!(
        matches!(error, StorageError::PreconditionFailed),
        "got {error:?}"
    );
    assert_eq!(
        member.object("locked").as_deref(),
        Some(b"the first writer".as_slice()),
        "a refused condition changes nothing"
    );
}

/// An endpoint can honour a condition on put and quietly ignore it on complete.
/// That combination is worse than no condition at all, and the fake reproduces
/// it one axis at a time.
#[tokio::test]
async fn complete_can_ignore_the_condition_while_put_honours_it() {
    let member = one(MemberProfile::new("half-honest")
        .conditional_writes(true)
        .conditional_complete(Some(false)));
    put(&member, "obj", b"old").await.unwrap();

    let upload = member
        .create_multipart(
            s3drive_storage::CreateMultipartRequest::new(key("obj")),
            token(),
        )
        .await
        .unwrap();
    let part = member
        .upload_part(
            s3drive_storage::UploadPartRequest::new(
                key("obj"),
                upload.upload_id.clone(),
                s3drive_core::PartNumber::new(1).unwrap(),
                Bytes::from_static(b"new"),
            ),
            token(),
        )
        .await
        .unwrap();
    let mut complete = s3drive_storage::CompleteMultipartRequest::new(
        key("obj"),
        upload.upload_id,
        vec![s3drive_core::CompletedPart::new(
            s3drive_core::PartNumber::new(1).unwrap(),
            part.etag,
        )],
    );
    complete.condition = WriteCondition::CreateNew;
    let outcome = member.complete_multipart(complete, token()).await;

    assert!(
        outcome.is_ok(),
        "the complete accepts the condition and ignores it: {outcome:?}"
    );
    assert_eq!(member.object("obj").as_deref(), Some(b"new".as_slice()));
    assert!(
        !member
            .capabilities()
            .supports_complete_condition(&WriteCondition::CreateNew),
        "and the capability matrix says so, so a router can avoid this member"
    );
}

/// `copy` is a real server-side copy on a member that has it, and a typed
/// refusal on one that does not.
#[tokio::test]
async fn copy_works_or_is_a_typed_refusal_per_member() {
    let capable = one(MemberProfile::new("copier"));
    put(&capable, "src", b"payload").await.unwrap();
    let copied = capable
        .copy(CopyRequest::new(key("src"), key("dst")), token())
        .await
        .unwrap();
    assert_eq!(
        capable.object("dst").as_deref(),
        Some(b"payload".as_slice())
    );
    assert_ne!(
        capable.object_etag("src").unwrap(),
        copied.revision.etag.unwrap().as_str(),
        "a copy is a new revision, not the same tag"
    );

    let limited = one(MemberProfile::new("no-copy").copy(false));
    put(&limited, "src", b"payload").await.unwrap();
    let error = limited
        .copy(CopyRequest::new(key("src"), key("dst")), token())
        .await
        .unwrap_err();
    match &error {
        StorageError::Provider { code, .. } => assert_eq!(code.as_deref(), Some("NotImplemented")),
        other => panic!("expected a typed refusal, got {other:?}"),
    }
    assert_eq!(limited.object("dst"), None);
}

/// The fake has to fill the whole trait, not the convenient half: a caller
/// ranging over the surface must not hit a "not implemented" stub.
#[tokio::test]
async fn every_trait_method_answers() {
    let member = one(MemberProfile::new("complete"));
    put(&member, "obj", b"bytes").await.unwrap();

    let _ = member
        .get_range(
            GetRangeRequest::new(key("obj"), ByteRange::open_ended(0)),
            token(),
        )
        .await
        .unwrap();
    let _ = member
        .head(HeadRequest::new(key("obj")), token())
        .await
        .unwrap();
    let _ = member
        .list_page(ListRequest::new(""), token())
        .await
        .unwrap();
    let _ = member
        .list_uploads(s3drive_storage::ListUploadsRequest::new(), token())
        .await
        .unwrap();
    let upload = member
        .create_multipart(
            s3drive_storage::CreateMultipartRequest::new(key("m")),
            token(),
        )
        .await
        .unwrap();
    let _ = member
        .list_parts(
            s3drive_storage::ListPartsRequest::new(key("m"), upload.upload_id.clone()),
            token(),
        )
        .await
        .unwrap();
    member
        .abort_multipart(
            s3drive_storage::AbortMultipartRequest {
                key: key("m"),
                upload_id: upload.upload_id,
            },
            token(),
        )
        .await
        .unwrap();
    member
        .copy(CopyRequest::new(key("obj"), key("obj2")), token())
        .await
        .unwrap();
    member
        .delete(DeleteRequest::new(key("obj2")), token())
        .await
        .unwrap();
}

/// `assert_no_writes_for` is only useful if it can tell a read from a write and
/// a different key from the one asked about.
#[tokio::test]
async fn assert_no_writes_for_is_specific_to_the_key() {
    let fleet = s3drive_fault_tests::fleet::Fleet::example_four(3);
    let aws = fleet.handle("aws");
    aws.put(
        PutRequest::new(key("kept"), Bytes::from_static(b"x")),
        token(),
    )
    .await
    .unwrap();
    aws.get_range(
        GetRangeRequest::new(key("kept"), ByteRange::open_ended(0)),
        token(),
    )
    .await
    .unwrap();

    fleet.assert_no_writes_for("never-written");

    let writes = fleet.writes_for("kept");
    assert_eq!(
        writes,
        vec![("aws".to_owned(), s3drive_fault_tests::fleet::Method::Put)],
        "a read of the same key is not a write"
    );
}
