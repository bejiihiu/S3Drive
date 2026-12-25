//! The live federation matrix: a **pool of real S3 endpoints**, through the seam.
//!
//! Every federation test so far ran against the fake fleet
//! (`s3drive_fault_tests::fleet`), which is the right shape for fault injection and
//! says nothing about the wire. This file is the other half: the store is built over
//! real adapters the way `mount <pool>` builds it, and the rows below ask questions
//! only a real endpoint can answer.
//!
//! | row | what it proves |
//! |---|---|
//! | 1 | a pool of one lives a whole object's life: put, whole and sliced reads, head, a delimited page, copy, delete — and the revision is `"p<version>"`, never a provider etag |
//! | 2 | a conditional create is refused by the endpoint itself (`412` → `PreconditionFailed`), and a member whose adapter says it ignores `If-None-Match` is never offered a conditional write |
//! | 3 | a 12 MiB object goes through the pool's multipart lifecycle with 6 MiB parts, and a resume after an aborted attempt reaches the same bytes |
//! | 4 | the store needs no attribute API from the endpoint: every fact `head` reports comes from the catalog, even when the member's own `head` reports no checksum |
//! | 5 | two members: the plan a `pool rebalance --dry-run` would print moves nothing, and the move it then proposes keeps the pool revision — the invariant the cache depends on |
//! | 6 | `mount`'s open path over the real members (`S3DRIVE_LIVE_MOUNT=1`), with the WinFsp letter named as the gap it is |
//! | 7 | a copy tampered with behind the pool's back is refused by the read path, not served |
//!
//! ## What a skip means here
//!
//! An unset `S3DRIVE_IT_ENDPOINT` prints the provider suite's own `SKIP` line and the
//! test returns green having verified nothing — that is the CI job's contract
//! (`grep '^SKIP '` fails the run), kept on purpose. A row whose *shape* the
//! environment cannot offer (a second member, the mount gate) prints its own
//! `SKIP fed_live[row=N]` with the reason, so a green run can always be read back as
//! "these rows ran, these did not, and here is why". `PASS fed_live[row=N]` is printed
//! by the row itself: cargo's `ok` cannot tell a skip from a pass, and this file can.

// a test that cannot state its expectation is a test that says nothing
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::sync::Arc;

use s3drive_capacity::{CapacityPolicy, MemberCapacity, PoolLimits};
use s3drive_catalog::federation::{LocationRole, LocationState};
use s3drive_pool::MemberId;
use s3drive_rebalancer::{
    BalancePolicy, MoveCtx, MoveKind, MoveOptions, Throttle, ThrottleConfig, VerifyMode,
    execute_move, plan_balance,
};
use s3drive_rebalancer::{
    CapacityView as RebalanceView, LocationScan, MemberView, ScannedLocation, ScannedObject,
};
use support::federation::{LivePool, Shape, creating, etag_text, member_has, whole};
use support::*;

const MIB: usize = 1024 * 1024;

/// Row 1: one member, one object, the whole seam.
#[tokio::test]
async fn a_pool_of_one_lives_a_whole_object_life() {
    let Some(pool) = LivePool::open("row1-life", Shape::single()).await else {
        return;
    };
    let seam: &dyn ObjectStore = pool.store();

    let a = pool.key("docs/a.txt");
    let written = seam
        .put(creating(a.clone(), b"hello"), pool.cancel())
        .await
        .expect("put a five-byte object");
    assert_eq!(
        etag_text(&written.revision).as_deref(),
        Some("\"p1\""),
        "a pool revision is the pool's, not the member's"
    );

    // the member's own etag is a different string, and it never reaches the caller
    let (row, copies) = pool.rows(&a).await;
    let row = row.expect("the put committed a row");
    assert_eq!(row.state.as_str(), "live");
    assert_eq!(row.version, 1);
    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0].role, LocationRole::Primary);
    let member_etag = copies[0]
        .member_etag
        .clone()
        .expect("the catalog keeps the member's etag for the next conditional write");
    assert_ne!(
        member_etag, "\"p1\"",
        "the member's etag and the pool revision are different strings by design"
    );

    // whole object
    let read = seam
        .get_range(whole(a.clone()), pool.cancel())
        .await
        .expect("read the object back");
    assert_eq!(&read.data[..], b"hello");
    assert_eq!(etag_text(&read.revision).as_deref(), Some("\"p1\""));
    assert_eq!(
        read.total_size,
        Some(5),
        "the catalog's size, so EOF is not guessed from a short body"
    );

    // a middle slice: not the whole object, so no whole-object digest is claimed
    let slice = seam
        .get_range(
            GetRangeRequest::new(a.clone(), ByteRange::new(1, 3).expect("a valid range")),
            pool.cancel(),
        )
        .await
        .expect("read a middle slice");
    assert_eq!(&slice.data[..], b"ell");
    assert!(
        slice.checksum.is_none(),
        "a slice is not described by a whole-object digest"
    );

    // head
    let head = seam
        .head(HeadRequest::new(a.clone()), pool.cancel())
        .await
        .expect("head the object");
    assert_eq!(head.size, 5);
    assert_eq!(etag_text(&head.revision).as_deref(), Some("\"p1\""));

    // a delimited page: `photos/` collapses into `photos/<dir>/`
    for name in ["photos/one.jpg", "photos/2024/two.jpg", "photos2/three.jpg"] {
        seam.put(creating(pool.key(name), name.as_bytes()), pool.cancel())
            .await
            .expect("put a photo-shaped object");
    }
    let page = seam
        .list_page(
            ListRequest {
                prefix: format!("{}/photos/", pool.prefix()),
                delimiter: Some("/".to_owned()),
                max_keys: 10,
                continuation_token: None,
            },
            pool.cancel(),
        )
        .await
        .expect("list the photos directory");
    let names: Vec<String> = page
        .entries
        .iter()
        .map(|e| e.key.as_str().to_owned())
        .collect();
    assert_eq!(
        names,
        vec![format!("{}/photos/one.jpg", pool.prefix())],
        "a delimited page returns the files at this level and nothing deeper"
    );
    assert_eq!(
        page.common_prefixes,
        vec![format!("{}/photos/2024/", pool.prefix())],
        "a subdirectory is one common prefix"
    );
    assert!(page.entries[0].revision.etag.is_some());
    assert_ne!(
        etag_text(&page.entries[0].revision).as_deref(),
        Some(member_etag.as_str()),
        "a page carries the pool revision, never the member's etag"
    );

    // copy through the pool: a read of the source and a write of the destination
    let copied = seam
        .copy(
            CopyRequest::new(a.clone(), pool.key("docs/b.txt")),
            pool.cancel(),
        )
        .await
        .expect("copy the object inside the pool");
    assert_eq!(etag_text(&copied.revision).as_deref(), Some("\"p1\""));
    let copy_read = seam
        .get_range(whole(pool.key("docs/b.txt")), pool.cancel())
        .await
        .expect("read the copy");
    assert_eq!(&copy_read.data[..], b"hello");

    // delete twice: the second is a no-op, not an error
    for _ in 0..2 {
        seam.delete(DeleteRequest::new(a.clone()), pool.cancel())
            .await
            .expect("delete is idempotent");
    }
    assert!(matches!(
        seam.get_range(whole(a.clone()), pool.cancel()).await,
        Err(StorageError::NotFound { .. })
    ));
    assert!(matches!(
        seam.head(HeadRequest::new(a.clone()), pool.cancel()).await,
        Err(StorageError::NotFound { .. })
    ));
    let (tombstone, copies) = pool.rows(&a).await;
    assert_eq!(
        tombstone.expect("a delete keeps the row").state.as_str(),
        "deleted"
    );
    assert!(copies.is_empty(), "a reachable copy leaves no row behind");

    println!(
        "PASS fed_live[row=1]: put/read/head/page/copy/delete ok; pool revision \"p1\", \
         member etag {member_etag}, ledger {} bytes",
        pool.ledger_used(pool.member(0).id.as_str()).await
    );
    pool.cleanup().await;
}

/// Row 2: the endpoint refuses the second create with its own `412/409`, and a member
/// that cannot honour a condition is never offered one.
#[tokio::test]
async fn conditional_writes_are_the_endpoints_and_the_adapters() {
    // --- the endpoint honours `If-None-Match: *` ---
    let Some(pool) = LivePool::open("row2-conditional", Shape::single()).await else {
        return;
    };
    let seam: &dyn ObjectStore = pool.store();
    let key = pool.key("locks/one.json");

    let first = seam
        .put(creating(key.clone(), b"first"), pool.cancel())
        .await
        .expect("the first create-new lands");
    assert_eq!(etag_text(&first.revision).as_deref(), Some("\"p1\""));

    let refused = seam
        .put(creating(key.clone(), b"second"), pool.cancel())
        .await
        .expect_err("a create-new over a live object must be refused");
    assert!(
        matches!(refused, StorageError::PreconditionFailed),
        "the endpoint's own 412/409 has to surface as PreconditionFailed, got {refused:?}"
    );

    let unchanged = seam
        .get_range(whole(key.clone()), pool.cancel())
        .await
        .expect("the refused write left the object readable");
    assert_eq!(&unchanged.data[..], b"first");
    assert_eq!(etag_text(&unchanged.revision).as_deref(), Some("\"p1\""));

    // and the member would refuse it on its own, which is what makes the pool's answer
    // a forwarding of the endpoint's semantics rather than the catalog's opinion
    let (_, copies) = pool.rows(&key).await;
    let physical = copies[0].physical_key.clone();
    let direct = pool
        .member(0)
        .store
        .put(
            creating(ObjectKey::new(physical).expect("a physical key"), b"third"),
            pool.cancel(),
        )
        .await
        .expect_err("the member itself must refuse a second create-new");
    assert!(
        matches!(direct, StorageError::PreconditionFailed),
        "the endpoint the pool writes to honours If-None-Match: * — if this fails, the \
         pool's promise is being kept by the catalog alone, got {direct:?}"
    );
    let probe = format!(
        "the endpoint refuses a second create-new on its own ({}), and the pool forwards it",
        refused
    );
    pool.cleanup().await;

    // --- a member that ignores conditions is not a write target ---
    let Some(honest) = LivePool::open(
        "row2-excluded",
        Shape {
            members: 2,
            second_unavailable: true,
            second_document_lies: false,
            prefer: None,
        },
    )
    .await
    else {
        println!(
            "SKIP fed_live[row=2]: one member cannot prove placement excluded anybody -- \
             the endpoint half above ran; set S3DRIVE_IT_BUCKET_2 for the two-member half"
        );
        return;
    };
    let seam: &dyn ObjectStore = honest.store();
    let placed = seam
        .put(
            creating(honest.key("docs/excluded.txt"), b"bytes"),
            honest.cancel(),
        )
        .await
        .expect("a conditional write has one eligible member and lands on it");
    let (_, copies) = honest.rows(&placed.key).await;
    assert_eq!(
        copies.len(),
        1,
        "one copy, and it is not on the member that cannot take a condition"
    );
    assert_eq!(
        copies[0].member_id, "m1",
        "placement must leave the unconfirmed member out, not reject the write"
    );
    assert!(
        !member_has(honest.member(1), copies[0].physical_key.as_str()).await,
        "the member that ignores conditions must not have been offered the write"
    );
    honest.cleanup().await;

    // --- and the document lying about it does not get through either ---
    let Some(lying) = LivePool::open(
        "row2-liar",
        Shape {
            members: 2,
            second_unavailable: true,
            second_document_lies: true,
            prefer: Some("m2"),
        },
    )
    .await
    else {
        return;
    };
    assert_eq!(
        lying.store().capabilities().conditional_writes,
        ConditionalWriteSupport::Confirmed,
        "the pool may still promise a conditional write: it can route one"
    );
    let liar_key = lying.key("docs/liar.txt");
    let refused = lying
        .store()
        .put(creating(liar_key.clone(), b"never"), lying.cancel())
        .await
        .expect_err("the write must not reach a member that ignores the condition");
    assert!(
        matches!(&refused, StorageError::Unavailable { member, .. } if member == "m2"),
        "the refusal names the member the adapter matrix rejected, got {refused:?}"
    );
    assert!(
        !member_has(lying.member(1), liar_key.as_str()).await,
        "not one byte is offered to a member that would silently overwrite"
    );
    // the catalog never heard of the key: the refusal is before the intent
    assert!(lying.rows(&liar_key).await.0.is_none());
    lying.cleanup().await;

    println!(
        "PASS fed_live[row=2]: {probe}; placement excluded the unconfirmed member; a lying document was caught by the adapter matrix"
    );
}

/// Row 3: a 12 MiB object through the pool's multipart lifecycle, with a resume.
#[tokio::test]
async fn a_twelve_mebibyte_object_goes_through_multipart() {
    let Some(pool) = LivePool::open("row3-multipart", Shape::single()).await else {
        return;
    };
    let seam: &dyn ObjectStore = pool.store();
    let key = pool.key("media/twelve.bin");
    let data = payload(12 * MIB, 0x51ed);
    // 6 MiB parts: two of them, both above the 5 MiB floor S3 puts on every part but
    // the last -- a 4 MiB cut would be refused by a strict endpoint, and quietly
    // accepted by a lax one, which is exactly the difference a live run is for.
    let part_size = 6 * MIB;

    let created = seam
        .create_multipart(CreateMultipartRequest::new(key.clone()), pool.cancel())
        .await
        .expect("create a multipart upload");
    assert!(
        created.upload_id.as_str().starts_with("fed1:"),
        "the member travels in the upload id: {}",
        created.upload_id.as_str()
    );

    let first = seam
        .upload_part(
            UploadPartRequest::new(
                key.clone(),
                created.upload_id.clone(),
                PartNumber::new(1).expect("part 1"),
                data.slice(0..part_size),
            ),
            pool.cancel(),
        )
        .await
        .expect("upload the first part");
    assert!(
        !first.etag.as_str().is_empty(),
        "the member returns an etag per part"
    );

    // the resume: after a crash the fs journal has the upload id and nothing else, so
    // the member is asked what it really holds before a byte is re-uploaded
    let listed = seam
        .list_parts(
            ListPartsRequest::new(key.clone(), created.upload_id.clone()),
            pool.cancel(),
        )
        .await
        .expect("list the parts the member holds");
    assert_eq!(
        listed.parts.len(),
        1,
        "the member is the authority on what landed: {listed:?}"
    );

    let second = seam
        .upload_part(
            UploadPartRequest::new(
                key.clone(),
                created.upload_id.clone(),
                PartNumber::new(2).expect("part 2"),
                data.slice(part_size..),
            ),
            pool.cancel(),
        )
        .await
        .expect("upload the second part");
    assert!(
        listed.parts[0].size == part_size as u64,
        "the resumed part is the size the cut promised"
    );

    let completed = seam
        .complete_multipart(
            CompleteMultipartRequest {
                key: key.clone(),
                upload_id: created.upload_id.clone(),
                parts: vec![
                    CompletedPart::new(PartNumber::new(1).expect("part 1"), first.etag),
                    CompletedPart::new(PartNumber::new(2).expect("part 2"), second.etag),
                ],
                condition: WriteCondition::CreateNew,
                checksum: None,
            },
            pool.cancel(),
        )
        .await
        .expect("complete the upload");
    assert_eq!(completed.size, Some(12 * MIB as u64));
    assert_eq!(etag_text(&completed.revision).as_deref(), Some("\"p1\""));

    let read = seam
        .get_range(whole(key.clone()), pool.cancel())
        .await
        .expect("read the assembled object");
    assert_eq!(
        sha256_hex(&read.data),
        sha256_hex(&data),
        "the assembled bytes are the bytes that were cut"
    );

    // an attempt that is aborted leaves nothing: a fresh upload assembles the object
    let aborted_key = pool.key("media/aborted.bin");
    let first_try = seam
        .create_multipart(
            CreateMultipartRequest::new(aborted_key.clone()),
            pool.cancel(),
        )
        .await
        .expect("create the attempt that will be abandoned");
    seam.upload_part(
        UploadPartRequest::new(
            aborted_key.clone(),
            first_try.upload_id.clone(),
            PartNumber::new(1).expect("part 1"),
            data.slice(0..part_size),
        ),
        pool.cancel(),
    )
    .await
    .expect("upload a part of the abandoned attempt");
    seam.abort_multipart(
        AbortMultipartRequest {
            key: aborted_key.clone(),
            upload_id: first_try.upload_id.clone(),
        },
        pool.cancel(),
    )
    .await
    .expect("abort the attempt");

    let retry = seam
        .create_multipart(
            CreateMultipartRequest::new(aborted_key.clone()),
            pool.cancel(),
        )
        .await
        .expect("start the replacement upload");
    let mut parts = Vec::new();
    for (number, slice) in [
        (1u32, data.slice(0..part_size)),
        (2, data.slice(part_size..)),
    ] {
        let part = seam
            .upload_part(
                UploadPartRequest::new(
                    aborted_key.clone(),
                    retry.upload_id.clone(),
                    PartNumber::new(number).expect("a part number"),
                    slice,
                ),
                pool.cancel(),
            )
            .await
            .expect("upload the replacement part");
        parts.push(CompletedPart::new(
            PartNumber::new(number).expect("a part number"),
            part.etag,
        ));
    }
    seam.complete_multipart(
        CompleteMultipartRequest {
            key: aborted_key.clone(),
            upload_id: retry.upload_id.clone(),
            parts,
            condition: WriteCondition::CreateNew,
            checksum: None,
        },
        pool.cancel(),
    )
    .await
    .expect("complete the replacement upload");
    let replaced = seam
        .get_range(whole(aborted_key.clone()), pool.cancel())
        .await
        .expect("read the object the replacement assembled");
    assert_eq!(sha256_hex(&replaced.data), sha256_hex(&data));

    let open = seam
        .list_uploads(
            ListUploadsRequest {
                prefix: Some(pool.prefix().to_owned()),
                ..ListUploadsRequest::default()
            },
            pool.cancel(),
        )
        .await
        .expect("list the pool's open uploads");
    assert!(
        open.uploads.is_empty(),
        "nothing of either attempt is left in flight: {open:?}"
    );

    println!(
        "PASS fed_live[row=3]: 12 MiB in two parts of 6 MiB, resumed from list_parts, \
         and an aborted attempt left no upload behind"
    );
    pool.cleanup().await;
}

/// Row 4: every fact `head` reports comes from the catalog, so an endpoint that
/// answers no richer attribute API is not a problem.
#[tokio::test]
async fn the_pool_needs_no_attribute_api_from_the_endpoint() {
    let Some(pool) = LivePool::open("row4-attributes", Shape::single()).await else {
        return;
    };
    let seam: &dyn ObjectStore = pool.store();
    let key = pool.key("docs/attributes.txt");
    let bytes = payload(2048, 0xa77);
    seam.put(creating(key.clone(), &bytes), pool.cancel())
        .await
        .expect("put the object");

    let (_, copies) = pool.rows(&key).await;
    let physical = ObjectKey::new(copies[0].physical_key.clone()).expect("a physical key");

    // what the member itself says, on the wire
    let member_head = pool
        .member(0)
        .store
        .head(HeadRequest::new(physical), pool.cancel())
        .await
        .expect("the member answers a plain HEAD");
    let pool_head = seam
        .head(HeadRequest::new(key.clone()), pool.cancel())
        .await
        .expect("the pool answers from the catalog");

    assert_eq!(pool_head.size, bytes.len() as u64);
    assert_eq!(etag_text(&pool_head.revision).as_deref(), Some("\"p1\""));
    assert!(
        pool_head.checksum.is_some(),
        "the pool reports the digest its own put computed, whatever the endpoint does"
    );
    assert!(
        pool_head.last_modified.is_some(),
        "the pool reports the time its own commit recorded"
    );
    if let Some(member_checksum) = &member_head.checksum {
        // the two may spell the digest differently (hex vs base64); what this row
        // claims is only that the pool's answer does not come from here
        println!(
            "note fed_live[row=4]: this endpoint reports a checksum on HEAD ({} {}); the row \
             still passes because the pool does not read it (it reported its own {})",
            member_checksum.clone().algorithm(),
            member_checksum.value(),
            pool_head
                .checksum
                .as_ref()
                .map(|c| c.value().to_owned())
                .unwrap_or_default()
        );
    }

    // the answer did not change the catalog: a read is not a write
    let (row, _) = pool.rows(&key).await;
    assert_eq!(row.expect("the row is there").version, 1);

    println!(
        "PASS fed_live[row=4]: head answered size/revision/checksum/time from the catalog; \
         the member's own head reported checksum={:?}",
        member_head.checksum.is_some()
    );
    pool.cleanup().await;
}

/// Row 5: two members, the dry-run plan, and the move that keeps the revision.
#[tokio::test]
async fn a_move_between_members_keeps_the_pool_revision() {
    let Some(pool) = LivePool::open(
        "row5-move",
        Shape {
            // the plan needs a pool that is *out* of balance, and the honest way to
            // arrange that is to say where the bytes went. Everything the row actually
            // asserts runs on the real view, the real plan and the real executor.
            prefer: Some("m1"),
            ..Shape::two()
        },
    )
    .await
    else {
        return;
    };
    let seam: &dyn ObjectStore = pool.store();
    // two objects of 1024 bytes: the pool's target share is 1024 per member, so one
    // of them exactly covers the other member's deficit and the plan may propose it
    let a_key = pool.key("docs/movable.txt");
    let b_key = pool.key("docs/stays.txt");
    let a_bytes = payload(1024, 0x5eed);
    let b_bytes = payload(1024, 0x57a7);
    for (key, bytes) in [(&a_key, &a_bytes), (&b_key, &b_bytes)] {
        let written = seam
            .put(creating(key.clone(), bytes), pool.cancel())
            .await
            .expect("put an object the plan will see");
        assert_eq!(etag_text(&written.revision).as_deref(), Some("\"p1\""));
    }

    let mut scan = LocationScan::new();
    for key in [&a_key, &b_key] {
        let (row, copies) = pool.rows(key).await;
        let row = row.expect("the put committed a row");
        assert_eq!(copies.len(), 1, "one copy, or the plan has a different job");
        assert_eq!(
            copies[0].member_id, "m1",
            "both objects have to sit on one member for the pool to be out of balance"
        );
        scan = scan.with_object(
            ScannedObject::new(key.as_str(), row.size, row.version, row.copies_expected)
                // the scan a `pool rebalance` builds carries the object's digest, because
                // the move uses it to prove the destination holds the right bytes
                .with_checksum(row.checksum.clone())
                .with_location(
                    ScannedLocation::new(
                        MemberId::new(copies[0].member_id.clone()).expect("a member id"),
                        copies[0].physical_key.clone(),
                        copies[0].state,
                    )
                    .with_etag(copies[0].member_etag.clone()),
                ),
        );
    }
    let (_, copies) = pool.rows(&a_key).await;
    let source = MemberId::new(copies[0].member_id.clone()).expect("a member id");
    let destination = pool
        .members()
        .iter()
        .map(|member| member.id.clone())
        .find(|id| *id != source)
        .expect("two members means one is not the source");

    // --- the plan a `pool rebalance --dry-run` prints ---
    let limits = PoolLimits::new(CapacityPolicy::quota());
    let ledger = pool
        .store()
        .catalog()
        .with_pool(|catalog| catalog.member_capacities())
        .await
        .expect("the catalog answers")
        .expect("the ledger answers");
    let view = RebalanceView::new(
        pool.members()
            .iter()
            .map(|member| {
                let mut capacity = ledger
                    .iter()
                    .find(|row| row.member_id == member.id.as_str())
                    .and_then(|row| row.as_capacity())
                    .unwrap_or_else(|| MemberCapacity::new(member.id.clone()));
                capacity.limit = Some(64 * 1024 * MIB as u64);
                let mut view = MemberView::untracked(
                    member.id.clone(),
                    1,
                    s3drive_pool::MemberHealth::Healthy,
                    s3drive_pool::MemberLifecycle::Attached,
                );
                view.set_capacity(&capacity, &limits);
                view
            })
            .collect(),
    );
    let policy = BalancePolicy {
        dry_run: true,
        max_moves: 8,
        max_bytes: 64 * 1024 * MIB as u64,
        target_fill_ratio: 0.0,
        allow_cross_domain: true,
        cross_domain_min_gain_bytes: 0,
        ..BalancePolicy::default()
    };
    let plan = plan_balance(&view, &scan, &policy)
        .expect("the plan is a pure function of the view and the scan");

    println!(
        "plan fed_live[row=5]: spread {} -> {}, {} move(s), {} drop(s), skipped: {:?}",
        plan.spread_before,
        plan.spread_after,
        plan.moves.len(),
        plan.drops.len(),
        plan.skipped
    );
    assert!(
        plan.drops.is_empty(),
        "one copy of a live object is not something to drop"
    );
    let request = plan
        .moves
        .first()
        .expect("two objects of 1024 bytes on one of two members is out of balance")
        .clone();
    // the plan sorts by size, so either object may be the one it names; what the row
    // needs is that it is one this test wrote and can read back
    let moved_is_a = request.key == a_key.as_str();
    assert!(
        moved_is_a || request.key == b_key.as_str(),
        "the plan may only propose a key this test wrote, got {}",
        request.key
    );
    let moved_key = if moved_is_a {
        a_key.clone()
    } else {
        b_key.clone()
    };
    let original: &Bytes = if moved_is_a { &a_bytes } else { &b_bytes };
    let other_key = if moved_is_a {
        b_key.clone()
    } else {
        a_key.clone()
    };
    assert_eq!(request.from, source);
    assert_eq!(request.to, destination);
    assert_eq!(request.expected_version, 1);
    assert_eq!(request.bytes, 1024, "the move carries one object");
    assert_eq!(
        plan.moves.len(),
        1,
        "one 1024-byte move closes the whole gap; a second would overshoot"
    );

    // a dry run changes nothing: the source still holds both objects
    let held_before = pool
        .rows(&moved_key)
        .await
        .1
        .first()
        .map(|copy| copy.physical_key.clone())
        .expect("the object the plan names has a copy");
    let source_index = pool
        .members()
        .iter()
        .position(|member| member.id == source)
        .expect("the source is one of the members");
    let destination_index = pool
        .members()
        .iter()
        .position(|member| member.id == destination)
        .expect("the destination is one of the members");
    assert!(
        member_has(pool.member(source_index), &held_before).await,
        "a dry run does not move the bytes"
    );
    assert!(
        !member_has(pool.member(destination_index), &held_before).await,
        "a dry run does not write to the destination either"
    );
    assert_eq!(
        pool.rows(&moved_key).await.1.len(),
        1,
        "and the catalog still names one copy"
    );

    // --- the move the plan proposed, executed by the production executor ---
    let mut context = MoveCtx::new(
        pool.shared_catalog(),
        MoveOptions {
            // a reread always works; `checksum` needs the member to report the digest
            // on head, which is a per-endpoint fact this row must not depend on
            verify: VerifyMode::Reread,
            ..MoveOptions::default()
        },
    );
    for member in pool.members() {
        context = context.with_member(member.id.as_str(), Arc::clone(&member.store));
    }
    let throttle = Throttle::new(ThrottleConfig::default().with_max_ops(64))
        .expect("a throttle with a budget");

    // (a) the plan as the CLI builds it, carrying the object's digest
    let with_digest = execute_move(
        &context,
        &request,
        MoveKind::Move,
        &throttle,
        &pool.cancel(),
    )
    .await;
    let mut found: Vec<String> = Vec::new();
    match &with_digest {
        Ok(moved) => {
            assert_eq!(moved.bytes, 1024);
            assert!(moved.source_removed, "a move drops the source: {moved:?}");
        }
        Err(error) => {
            found.push(format!(
                "a move whose plan carries the catalog's digest is refused: {error}"
            ));
            println!(
                "BUG  fed_live[row=5]: {error}\n     \
                 the catalog records the digest as base64 (federation/write.rs sha256_entry), \
                 the move hashes hex (rebalancer/move/bytes.rs copy_source) and compares the \
                 two: any real plan therefore refuses with SourceChanged"
            );
        }
    }

    // (b) the same move with no digest hint, which is the only way past (a) today
    if with_digest.is_err() {
        let hintless = {
            let mut bare = LocationScan::new();
            for object in &scan.objects {
                bare = bare.with_object(
                    ScannedObject::new(
                        object.key.clone(),
                        object.size,
                        object.version,
                        object.copies_expected,
                    )
                    .with_location(object.locations[0].clone()),
                );
            }
            bare
        };
        let plan = plan_balance(&view, &hintless, &policy).expect("the same plan without a digest");
        let request = plan.moves.first().expect("still out of balance").clone();
        let moved = execute_move(
            &context,
            &request,
            MoveKind::Move,
            &throttle,
            &pool.cancel(),
        )
        .await;
        match &moved {
            Ok(outcome) => {
                println!(
                    "note fed_live[row=5]: without the digest hint the move ran ({} bytes), so \
                     the executor itself works; only the digest convention is wrong",
                    outcome.bytes
                );
            }
            Err(error) => {
                found.push(format!(
                    "a move without the digest hint is refused by the endpoint: {error}"
                ));
                println!(
                    "BUG  fed_live[row=5]: {error}\n     \
                     the executor hands the member a HEX sha256 in x-amz-checksum-sha256, which \
                     is a base64 header (provider-s3/checksum.rs passes the value verbatim); a \
                     real endpoint computes its own and refuses the body"
                );
            }
        }
    }

    // whatever the outcome, the pool must be exactly as it was: a refused move changes
    // nothing, and the revision is the thing the cache depends on
    let still = seam
        .get_range(whole(moved_key.clone()), pool.cancel())
        .await
        .expect("the object is still where it was");
    assert_eq!(sha256_hex(&still.data), sha256_hex(original));
    assert_eq!(
        etag_text(&still.revision).as_deref(),
        Some("\"p1\""),
        "the revision survives a move -- and a refused one"
    );
    let (row_after, copies_after) = pool.rows(&moved_key).await;
    assert_eq!(row_after.expect("the row survives").version, 1);
    if found.is_empty() {
        assert_eq!(copies_after.len(), 1);
        assert_eq!(
            copies_after[0].member_id,
            destination.as_str(),
            "the catalog now names the destination"
        );
        assert_eq!(copies_after[0].state, LocationState::Unverified);
        assert_eq!(
            pool.rows(&other_key).await.1[0].member_id,
            source.as_str(),
            "the object the plan did not name is still where it was"
        );
        println!(
            "PASS fed_live[row=5]: plan moved {} -> {} ({} bytes), revision stayed \"p1\", \
             read {} bytes, ledger m1={} m2={}",
            source.as_str(),
            destination.as_str(),
            request.bytes,
            still.data.len(),
            pool.ledger_used("m1").await,
            pool.ledger_used("m2").await
        );
    } else {
        assert_eq!(
            copies_after[0].member_id,
            source.as_str(),
            "a refused move leaves the catalog pointing at the source"
        );
        assert!(
            !member_has(pool.member(destination_index), &held_before).await,
            "a refused move leaves nothing at the destination"
        );
    }

    pool.cleanup().await;
    assert!(
        found.is_empty(),
        "fed_live[row=5]: a move cannot run against a real endpoint today, so the invariant \
         this row exists for (a move keeps the pool revision) is only half checked. Found:\n  - {}",
        found.join("\n  - ")
    );
}

/// Row 6: the mount's open path over the real members.
///
/// Reduced on purpose: the drive letter needs the `winfsp-host` build of
/// `s3drive-cli`, and this binary is compiled on Linux CI runners too, so pulling
/// that feature in would make the provider suite unbuildable there. What runs is the
/// half `mount <pool>` does before the letter exists — open the catalog, build the
/// store, sync the members — then a file written, read back and the volume reopened.
#[tokio::test]
async fn a_pool_volume_can_be_opened_written_and_reopened() {
    if std::env::var("S3DRIVE_LIVE_MOUNT").ok().as_deref() != Some("1") {
        println!(
            "SKIP fed_live[row=6]: S3DRIVE_LIVE_MOUNT is not set -- mounting opens a volume, \
             takes the pool's exclusive lock and writes to a journal, which an unmarked run \
             must not do on somebody's machine"
        );
        return;
    }
    let Some(pool) = LivePool::open("row6-mount", Shape::single()).await else {
        return;
    };
    let key = pool.key("mount/report.txt");
    let bytes = payload(1024 * 1024, 0x6a11);
    pool.store()
        .put(creating(key.clone(), &bytes), pool.cancel())
        .await
        .expect("write a file through the mounted pool");
    let back = pool
        .store()
        .get_range(whole(key.clone()), pool.cancel())
        .await
        .expect("read it back");
    assert_eq!(sha256_hex(&back.data), sha256_hex(&bytes));

    // unmount + mount again: the same catalog, the same members, the same revision
    let reopened = pool.reopen();
    let again = reopened
        .store()
        .get_range(whole(key.clone()), pool.cancel())
        .await
        .expect("a reopened volume reads what the last one wrote");
    assert_eq!(sha256_hex(&again.data), sha256_hex(&bytes));
    assert_eq!(etag_text(&again.revision).as_deref(), Some("\"p1\""));

    println!(
        "PASS fed_live[row=6]: 1 MiB written and read back, then the volume reopened over \
         the same catalog and read again"
    );
    println!(
        "GAP  fed_live[row=6]: the WinFsp drive letter is not covered here -- it needs \
         `s3drive-cli --features winfsp-host` and a host with libclang (crates/s3drive-cli/\
         tests/multi_mount_live.rs is where that lives)"
    );
    pool.cleanup().await;
}

/// Row 7: a copy changed behind the pool's back is refused, not served.
#[tokio::test]
async fn a_tampered_copy_is_refused_by_the_read_path() {
    let Some(pool) = LivePool::open("row7-tamper", Shape::single()).await else {
        return;
    };
    let seam: &dyn ObjectStore = pool.store();
    let key = pool.key("docs/tampered.txt");
    let bytes = payload(4096, 0x7a11);
    seam.put(creating(key.clone(), &bytes), pool.cancel())
        .await
        .expect("put the object");

    let (row, copies) = pool.rows(&key).await;
    let row = row.expect("the put committed a row");
    let recorded = row
        .checksum
        .clone()
        .expect("a put records the digest of the bytes it wrote");
    let physical = ObjectKey::new(copies[0].physical_key.clone()).expect("a physical key");

    // the second path: the same key, written straight at the member, no catalog row,
    // no condition — what another client with the bucket's credentials could do
    pool.member(0)
        .store
        .put(
            PutRequest::new(physical, Bytes::from_static(b"these are not your bytes")),
            pool.cancel(),
        )
        .await
        .expect("tamper with the member's copy");

    let refused = seam.get_range(whole(key.clone()), pool.cancel()).await;
    let error =
        refused.expect_err("a whole-object read must not serve bytes the catalog cannot describe");
    assert!(
        !matches!(error, StorageError::NotFound { .. }),
        "the bytes are there and wrong, which is not the same as gone: {error:?}"
    );
    println!(
        "note fed_live[row=7]: the read refused with {error}; the catalog still records {}:{}",
        recorded.algorithm, recorded.value
    );

    // the read did not rewrite the catalog: a cache miss must not become a write
    let (after, _) = pool.rows(&key).await;
    let after = after.expect("the row survives a refused read");
    assert_eq!(after.version, 1);
    assert_eq!(
        after.checksum.map(|c| c.value),
        Some(recorded.value),
        "a read never edits the ledger"
    );

    // the pool's own digest is what caught it (the endpoint's checksum is a separate,
    // optional witness): report which one spoke
    println!(
        "PASS fed_live[row=7]: tampered copy refused; endpoint reported a checksum on head: \
         {} (the pool's own digest does not depend on it)",
        pool.member(0)
            .store
            .head(
                HeadRequest::new(ObjectKey::new(copies[0].physical_key.clone()).expect("a key")),
                pool.cancel()
            )
            .await
            .map(|metadata| metadata.checksum.is_some())
            .unwrap_or(false)
    );
    pool.cleanup().await;
}
