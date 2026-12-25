//! Self-tests for every fault knob: the misbehaviour a member can be told to
//! exhibit has to be reachable through `ObjectStore`, with the exact error
//! class a real provider would produce.
//!
//! If a knob here stops showing up, the harness has gone back to being a bucket
//! that only ever says yes, and every federation test built on it is quietly
//! testing nothing.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use bytes::Bytes;
use s3drive_core::{ByteRange, ObjectKey};
use s3drive_fault_tests::fleet::{
    CODE_RATE_LIMITED, CODE_TIMEOUT, CODE_TOO_LARGE, CODE_TOO_MANY_PARTS, FakeMember, Fault,
    Limits, MemberProfile,
};
use s3drive_storage::{
    DeleteRequest, GetRangeRequest, HeadRequest, ListRequest, ObjectStore, PutRequest, StorageError,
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

async fn get(store: &FakeMember, k: &str) -> Result<Bytes, StorageError> {
    store
        .get_range(
            GetRangeRequest::new(key(k), ByteRange::open_ended(0)),
            token(),
        )
        .await
        .map(|outcome| outcome.data)
}

fn provider_code(error: &StorageError) -> Option<&str> {
    match error {
        StorageError::Provider { code, .. } => code.as_deref(),
        _ => None,
    }
}

/// An outage is one thing and only one thing: the member could not be reached.
/// It must never read as "the file is gone", and it must not promise that
/// repeating the call is the fix -- the caller retries another member or
/// another copy, which is what the storage contract says `Unavailable` means.
fn assert_unavailable(error: &StorageError, member_id: &str) {
    match error {
        StorageError::Unavailable { member, reason } => {
            assert_eq!(
                member, member_id,
                "the failure has to name the member to skip: {error}"
            );
            assert!(!reason.is_empty(), "and say why it was unreachable");
        }
        other => panic!("expected Unavailable, got {other:?}"),
    }
    assert!(
        !matches!(error, StorageError::NotFound { .. }),
        "an offline member must not claim the file is gone"
    );
    assert!(
        !error.is_retryable(),
        "a dead endpoint is not fixed by repeating the call: the retry goes to another member"
    );
}

/// An offline member answers "unavailable", never "not found": the difference
/// between a network outage and a deleted file is the whole redteam objection.
#[tokio::test]
async fn an_offline_member_is_unavailable_and_never_not_found() {
    let member = one(MemberProfile::new("down"));
    put(&member, "present", b"bytes").await.unwrap();
    member.set_offline(true);

    let read = get(&member, "present").await.unwrap_err();
    assert_unavailable(&read, "down");

    let head = member
        .head(HeadRequest::new(key("present")), token())
        .await
        .unwrap_err();
    assert_unavailable(&head, "down");

    let write = put(&member, "fresh", b"bytes").await.unwrap_err();
    assert_unavailable(&write, "down");

    let list = member
        .list_page(ListRequest::new(""), token())
        .await
        .unwrap_err();
    assert_unavailable(&list, "down");

    // and the bytes that were there are untouched by the outage
    member.set_offline(false);
    assert_eq!(get(&member, "present").await.unwrap().as_ref(), b"bytes");
}

/// A throttled endpoint tells you when to come back; the fake keeps that
/// number, so a caller that ignores it can be shown to.
#[tokio::test]
async fn a_rate_limited_member_names_its_retry_after() {
    let member = one(MemberProfile::new("throttled"));
    member.set_rate_limit(Some(7));

    let error = put(&member, "k", b"x").await.unwrap_err();
    assert_eq!(provider_code(&error), Some(CODE_RATE_LIMITED));
    assert!(
        error.to_string().contains("7s"),
        "the retry-after has to survive to the caller: {error}"
    );
    assert!(error.is_retryable());
}

/// A server-side failure carries its provider code, not a vague transport
/// error.
#[tokio::test]
async fn a_server_error_member_reports_the_provider_code() {
    let member = one(MemberProfile::new("sick"));
    member.set_server_error(Some("503"));

    let error = get(&member, "k").await.unwrap_err();
    assert_eq!(provider_code(&error), Some("503"));
    assert!(error.is_retryable());
}

/// Corrupt bytes come back at the promised length: only the caller's integrity
/// check can catch this, which is exactly what a provider fault test proves.
#[tokio::test]
async fn a_corrupt_read_returns_the_right_length_of_wrong_bytes() {
    let member = one(MemberProfile::new("bitrot"));
    put(&member, "obj", b"hello world").await.unwrap();
    member.set_corrupt_reads(true);

    let data = get(&member, "obj").await.unwrap();
    assert_eq!(data.len(), 11, "the length lies with the bytes");
    assert_ne!(data.as_ref(), b"hello world", "the bytes really changed");
}

/// A truncated `206`: the status line promised the range, the body is short.
#[tokio::test]
async fn a_short_read_returns_fewer_bytes_than_the_range_asked_for() {
    let member = one(MemberProfile::new("truncating"));
    put(&member, "obj", &[0_u8; 16]).await.unwrap();
    member.set_short_reads(true);

    let outcome = member
        .get_range(
            GetRangeRequest::new(key("obj"), ByteRange::from_start_len(0, 16).unwrap()),
            token(),
        )
        .await
        .unwrap();
    assert_eq!(outcome.data.len(), 15, "one byte short of the promise");
}

/// The object disappears between two reads.
#[tokio::test]
async fn an_object_that_vanishes_mid_read_is_not_found_the_second_time() {
    let member = one(MemberProfile::new("flaky"));
    put(&member, "obj", b"here for now").await.unwrap();
    // call 1 is the put, so the Vanish has to be scheduled for call 3: the
    // second read, not the first
    member.expect_at_call(3, Fault::Vanish);

    assert_eq!(
        get(&member, "obj").await.unwrap(),
        Bytes::from_static(b"here for now")
    );
    let second = get(&member, "obj").await.unwrap_err();
    assert!(
        matches!(second, StorageError::NotFound { .. }),
        "got {second:?}"
    );
    assert_eq!(member.object("obj"), None, "the member no longer holds it");
    assert!(
        member.pending_faults().is_empty(),
        "the scheduled fault fired"
    );
}

/// The write lands upstream and the answer is lost: the caller sees a timeout
/// while the object exists.
#[tokio::test]
async fn a_lost_put_response_leaves_the_object_written() {
    let member = one(MemberProfile::new("lossy"));
    member.set_lose_put_response(true);

    let error = put(&member, "obj", b"landed").await.unwrap_err();
    assert_eq!(provider_code(&error), Some(CODE_TIMEOUT));
    assert_eq!(
        member.object("obj").as_deref(),
        Some(b"landed".as_slice()),
        "the caller must retry against a bucket that already has the bytes"
    );
}

/// A `409` on complete writes nothing and leaves the upload in place, so a
/// caller can restart it.
#[tokio::test]
async fn a_conflicting_complete_is_a_409_and_writes_nothing() {
    let member = one(MemberProfile::new("conflicting"));
    let upload = member
        .create_multipart(
            s3drive_storage::CreateMultipartRequest::new(key("big")),
            token(),
        )
        .await
        .unwrap();
    let part = member
        .upload_part(
            s3drive_storage::UploadPartRequest::new(
                key("big"),
                upload.upload_id.clone(),
                s3drive_core::PartNumber::new(1).unwrap(),
                Bytes::from_static(b"data"),
            ),
            token(),
        )
        .await
        .unwrap();
    member.set_complete_conflicts(true);

    let complete = s3drive_storage::CompleteMultipartRequest::new(
        key("big"),
        upload.upload_id,
        vec![s3drive_core::CompletedPart::new(
            s3drive_core::PartNumber::new(1).unwrap(),
            part.etag,
        )],
    );
    let error = member
        .complete_multipart(complete, token())
        .await
        .unwrap_err();

    assert!(
        matches!(error, StorageError::ConditionalConflict),
        "got {error:?}"
    );
    assert_eq!(member.object("big"), None, "nothing was assembled");
    assert_eq!(
        member.upload_count(),
        1,
        "the upload survives to be retried"
    );
}

/// A listing that always says "more" and hands back the same marker: a caller
/// without a repeat guard loops forever, and the fake proves it deterministically.
#[tokio::test]
async fn a_listing_that_repeats_its_token_never_ends() {
    let member = one(MemberProfile::new("endless"));
    put(&member, "a", b"1").await.unwrap();
    put(&member, "b", b"2").await.unwrap();
    put(&member, "c", b"3").await.unwrap();
    member.set_repeat_list_token(true);

    let first = member
        .list_page(ListRequest::new(""), token())
        .await
        .unwrap();
    assert!(first.is_truncated);
    let marker = first.next_continuation_token.clone().unwrap();

    let mut next = ListRequest::new("");
    next.continuation_token = Some(marker.clone());
    let second = member.list_page(next, token()).await.unwrap();
    assert!(second.is_truncated);
    assert_eq!(
        second.next_continuation_token.as_deref(),
        Some(marker.as_str()),
        "the same marker comes back forever"
    );
}

/// Delete succeeds, then `head` still sees the object for a while: the
/// eventual-consistency window that makes two mounts disagree.
#[tokio::test]
async fn a_delete_is_still_visible_to_head_inside_the_consistency_window() {
    let member = one(MemberProfile::new("eventual"));
    put(&member, "obj", b"bytes").await.unwrap();
    member.set_stale_head_after_delete(Some(2));

    member
        .delete(DeleteRequest::new(key("obj")), token())
        .await
        .unwrap();

    let stale = member.head(HeadRequest::new(key("obj")), token()).await;
    assert!(
        stale.is_ok(),
        "the delete has not propagated yet: {stale:?}"
    );
    let stale_again = member.head(HeadRequest::new(key("obj")), token()).await;
    assert!(stale_again.is_ok(), "the window is two heads wide");
    let gone = member.head(HeadRequest::new(key("obj")), token()).await;
    assert!(
        matches!(gone, Err(StorageError::NotFound { .. })),
        "then it is gone: {gone:?}"
    );
}

/// A member whose clock is off reports skewed `last_modified` values, and only
/// on metadata answers.
#[tokio::test]
async fn a_skewed_clock_shows_on_every_metadata_answer() {
    const SKEW_MS: i64 = 3_600_000;
    let member = one(MemberProfile::new("skewed"));
    put(&member, "obj", b"bytes").await.unwrap();
    let written = member.logical_now_ms();

    member.set_clock_skew_ms(SKEW_MS);
    let skewed = member
        .head(HeadRequest::new(key("obj")), token())
        .await
        .unwrap();
    let stamped = skewed
        .last_modified
        .unwrap()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    assert_eq!(
        stamped,
        written + SKEW_MS as u64,
        "the member reports its own, wrong clock"
    );

    member.set_clock_skew_ms(0);
    let honest = member
        .head(HeadRequest::new(key("obj")), token())
        .await
        .unwrap();
    let stamped = honest
        .last_modified
        .unwrap()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    assert_eq!(stamped, written, "the true write time is what is stored");
}

/// A member with an object ceiling refuses the write and stores nothing.
#[tokio::test]
async fn an_object_over_the_member_ceiling_is_refused_and_not_stored() {
    let member = one(MemberProfile::new("small").limits(Limits {
        max_object_bytes: 10,
        max_parts: 10_000,
        list_page_cap: 1_000,
    }));

    let error = put(&member, "obj", &[0_u8; 11]).await.unwrap_err();
    assert_eq!(provider_code(&error), Some(CODE_TOO_LARGE));
    assert_eq!(
        member.object("obj"),
        None,
        "an oversized write is not truncated, it is refused"
    );

    put(&member, "obj", &[0_u8; 10]).await.unwrap();
    assert_eq!(member.object("obj").unwrap().len(), 10);
}

/// A member with a configured capacity refuses the write that does not fit and
/// stores nothing: the bytes have to go elsewhere, not halfway here. A full
/// member is not transient, so the refusal must not ask to be retried in place.
#[tokio::test]
async fn a_write_past_the_member_capacity_reports_the_room_it_had() {
    let member = one(MemberProfile::new("cramped").capacity_bytes(10));
    put(&member, "first", b"123456").await.unwrap();

    let error = put(&member, "second", b"12345").await.unwrap_err();
    assert!(
        matches!(
            &error,
            StorageError::InsufficientCapacity {
                member: named,
                needed: 5,
                free: 4,
            } if named == "cramped"
        ),
        "five bytes offered, four free out of ten: {error:?}"
    );
    assert!(
        !error.is_retryable(),
        "a full member cannot be fixed by repeating the write"
    );
    assert_eq!(member.object("second"), None, "nothing was stored");
    assert_eq!(
        member.object("first").as_deref(),
        Some(b"123456".as_slice()),
        "and what was already there is untouched"
    );

    // an overwrite hands its own key's bytes back before the new size is
    // measured, so a same-size replacement is not a false full disk
    put(&member, "first", b"abcdef").await.unwrap();
    assert_eq!(member.object("first").unwrap().len(), 6);

    // freeing the key frees the room again
    member
        .delete(DeleteRequest::new(key("first")), token())
        .await
        .unwrap();
    put(&member, "third", b"1234567890").await.unwrap();
    assert_eq!(member.object("third").unwrap().len(), 10);
}

/// A part number past the member's limit is refused before it is stored.
#[tokio::test]
async fn a_part_number_past_the_member_limit_is_refused() {
    let member = one(MemberProfile::new("few-parts").limits(Limits {
        max_object_bytes: 1 << 20,
        max_parts: 2,
        list_page_cap: 1_000,
    }));
    let upload = member
        .create_multipart(
            s3drive_storage::CreateMultipartRequest::new(key("big")),
            token(),
        )
        .await
        .unwrap();
    let part = |n: u32| {
        s3drive_storage::UploadPartRequest::new(
            key("big"),
            upload.upload_id.clone(),
            s3drive_core::PartNumber::new(n).unwrap(),
            Bytes::from_static(b"x"),
        )
    };
    member.upload_part(part(1), token()).await.unwrap();

    let error = member.upload_part(part(3), token()).await.unwrap_err();
    assert_eq!(provider_code(&error), Some(CODE_TOO_MANY_PARTS));

    let listed = member
        .list_parts(
            s3drive_storage::ListPartsRequest::new(key("big"), upload.upload_id),
            token(),
        )
        .await
        .unwrap();
    assert_eq!(listed.parts.len(), 1, "the refused part was not stored");
}

/// A member never returns more keys than its page cap, whatever the caller
/// asked for, and following the token still reaches every key exactly once.
#[tokio::test]
async fn a_listing_never_returns_more_than_the_members_page_cap() {
    let member = one(MemberProfile::new("paged").limits(Limits {
        max_object_bytes: 1 << 20,
        max_parts: 10_000,
        list_page_cap: 2,
    }));
    for name in ["a0", "a1", "a2", "a3", "a4"] {
        put(&member, name, b"x").await.unwrap();
    }

    let mut seen = Vec::new();
    let mut marker = None;
    loop {
        let mut request = ListRequest::new("");
        request.max_keys = 1_000;
        request.continuation_token = marker.clone();
        let page = member.list_page(request, token()).await.unwrap();
        assert!(
            page.entries.len() <= 2,
            "the cap holds: {} keys",
            page.entries.len()
        );
        seen.extend(
            page.entries
                .iter()
                .map(|entry| entry.key.as_str().to_owned()),
        );
        marker = page.next_continuation_token;
        if marker.is_none() {
            break;
        }
    }
    seen.sort();
    assert_eq!(seen, vec!["a0", "a1", "a2", "a3", "a4"]);
}

/// Latency is charged to the logical clock and recorded; nothing sleeps.
#[tokio::test]
async fn latency_is_charged_to_the_clock_and_never_slept() {
    let member = one(MemberProfile::new("slow").latency_ms(250));
    let before = member.logical_now_ms();
    put(&member, "a", b"x").await.unwrap();
    put(&member, "b", b"y").await.unwrap();
    assert_eq!(
        member.logical_now_ms(),
        before + 500,
        "two calls at 250 ms each is 500 ms of recorded time"
    );
    let calls = member.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].clock_ms - calls[0].clock_ms, 250);
}

/// A fault scheduled for a call number lands there and nowhere else.
#[tokio::test]
async fn a_fault_scheduled_for_a_call_number_lands_there_and_only_there() {
    let member = one(MemberProfile::new("once"));
    put(&member, "obj", &[0_u8; 8]).await.unwrap();
    member.expect_at_call(3, Fault::ShortRange);

    assert_eq!(
        get(&member, "obj").await.unwrap().len(),
        8,
        "call 2 is whole"
    );
    assert_eq!(
        get(&member, "obj").await.unwrap().len(),
        7,
        "call 3 is short"
    );
    assert_eq!(
        get(&member, "obj").await.unwrap().len(),
        8,
        "call 4 is whole again"
    );
    assert!(member.pending_faults().is_empty());
}

/// A fault scheduled after a byte count lands on the write that crosses it.
#[tokio::test]
async fn a_fault_scheduled_after_a_byte_count_lands_on_the_crossing_write() {
    let member = one(MemberProfile::new("quota"));
    member.expect_after_bytes(5, Fault::PutLandsThenLosesResponse);

    put(&member, "first", b"abc").await.unwrap();
    let crossing = put(&member, "second", b"def").await.unwrap_err();
    assert_eq!(provider_code(&crossing), Some(CODE_TIMEOUT));
    assert_eq!(
        member.object("second").as_deref(),
        Some(b"def".as_slice()),
        "the write that crossed the mark is the one that lost its answer"
    );
    put(&member, "third", b"ghi").await.unwrap();
}
