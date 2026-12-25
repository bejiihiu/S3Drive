//! Fleet-level contract: counters, domains, ordering, trait-object handles and
//! -- the one that makes the harness usable in CI -- determinism.
//!
//! A fleet whose trace changes between two runs cannot be trusted to fail the
//! same way twice, so "same seed, same log" is asserted structurally: the whole
//! call log, byte for byte, timestamps included.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use bytes::Bytes;
use s3drive_core::{ByteRange, ObjectKey};
use s3drive_fault_tests::fleet::{Fleet, MemberProfile};
use s3drive_storage::{GetRangeRequest, ListRequest, ObjectStore, PutRequest, StorageError};
use tokio_util::sync::CancellationToken;

fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

fn token() -> CancellationToken {
    CancellationToken::new()
}

/// The identical script both determinism runs execute.
async fn drive(fleet: &Fleet) {
    for id in ["aws", "r2", "b2", "minio"] {
        let member = fleet.member(id);
        member
            .put(
                PutRequest::new(key("shared.bin"), Bytes::from_static(b"payload")),
                token(),
            )
            .await
            .unwrap();
        member
            .get_range(
                GetRangeRequest::new(key("shared.bin"), ByteRange::open_ended(0)),
                token(),
            )
            .await
            .unwrap();
        member
            .list_page(ListRequest::new(""), token())
            .await
            .unwrap();
    }
}

/// Same seed, same trace: every call, its timestamp, its etag effects.
#[tokio::test]
async fn two_runs_on_the_same_seed_produce_the_same_trace() {
    let first = Fleet::example_four(42);
    drive(&first).await;
    let second = Fleet::example_four(42);
    drive(&second).await;

    assert_eq!(
        first.call_log(),
        second.call_log(),
        "the call log is the whole trace: same seed, same log"
    );
    for id in ["aws", "r2", "b2", "minio"] {
        assert_eq!(
            first.member(id).object_etag("shared.bin"),
            second.member(id).object_etag("shared.bin"),
            "member {id} minted a different etag on the second run"
        );
    }
}

/// A different seed has to move something, or the seed is decoration. Jitter
/// rides on the logical clock, so a new seed stamps different instants.
#[tokio::test]
async fn a_different_seed_produces_a_different_trace() {
    let first = Fleet::example_four(42);
    drive(&first).await;
    let second = Fleet::example_four(43);
    drive(&second).await;

    assert_ne!(
        first.call_log(),
        second.call_log(),
        "a different seed must produce a different trace"
    );
}

/// Counters are kept per member, not just fleet-wide: a placement decision that
/// leans on "who is being hit" needs the breakdown.
#[tokio::test]
async fn request_and_byte_counters_are_per_member() {
    let fleet = Fleet::example_four(1);
    let aws = fleet.member("aws");
    let r2 = fleet.member("r2");

    aws.put(
        PutRequest::new(key("k"), Bytes::from_static(b"12345")),
        token(),
    )
    .await
    .unwrap();
    aws.get_range(
        GetRangeRequest::new(key("k"), ByteRange::open_ended(0)),
        token(),
    )
    .await
    .unwrap();
    r2.put(
        PutRequest::new(key("k"), Bytes::from_static(b"123")),
        token(),
    )
    .await
    .unwrap();

    assert_eq!(aws.requests(), 2);
    assert_eq!(aws.bytes_in(), 5);
    assert_eq!(aws.bytes_out(), 5);
    assert_eq!(aws.bytes_accepted(), 5);

    assert_eq!(r2.requests(), 1);
    assert_eq!(fleet.bytes("r2"), (3, 0));

    assert_eq!(fleet.total_requests(), 3);
    assert_eq!(fleet.total_bytes_in(), 8);
    assert_eq!(fleet.total_bytes_out(), 5);
}

/// `for_each` has to reach every member, in order, with its id.
#[tokio::test]
async fn for_each_visits_every_member_in_id_order() {
    let fleet = Fleet::example_four(1);
    let mut visited = Vec::new();
    fleet.for_each(|id, member| {
        assert_eq!(id, member.id());
        visited.push(id.to_owned());
    });
    assert_eq!(visited, fleet.member_ids());
    assert_eq!(visited, vec!["aws", "b2", "minio", "r2"]);
}

/// Two members can be declared to share a provider/account domain; a
/// failure-domain test reads that, not their names.
#[tokio::test]
async fn a_shared_domain_is_declared_not_guessed() {
    let fleet = Fleet::builder(9)
        .member(MemberProfile::new("aws-eu").domain("aws-production"))
        .member(MemberProfile::new("aws-us").domain("aws-production"))
        .member(MemberProfile::new("r2").domain("cloudflare-account"))
        .build();

    assert!(fleet.same_domain("aws-eu", "aws-us"));
    assert!(!fleet.same_domain("aws-eu", "r2"));

    let domains = fleet.domains();
    assert_eq!(domains["aws-production"], vec!["aws-eu", "aws-us"]);
    assert_eq!(domains["cloudflare-account"], vec!["r2"]);

    // the example fixture keeps all four apart on purpose
    let example = Fleet::example_four(1);
    assert_eq!(example.domains().len(), 4);
    assert!(!example.same_domain("aws", "r2"));
}

/// Members come out as `Arc<dyn ObjectStore>`, the shape a federation store
/// actually consumes.
#[tokio::test]
async fn members_are_usable_as_trait_objects() {
    let fleet = Fleet::example_four(1);
    let stores = fleet.stores();
    assert_eq!(stores.len(), 4);

    let (id, store) = &stores[0];
    assert_eq!(id, "aws");
    store
        .put(
            PutRequest::new(key("via-trait"), Bytes::from_static(b"ok")),
            token(),
        )
        .await
        .unwrap();
    assert_eq!(
        fleet.member("aws").object("via-trait").as_deref(),
        Some(b"ok".as_slice()),
        "writing through the trait object lands on the same member"
    );
}

/// The same bytes on two different providers carry different etags: a revision
/// never transfers, which is why the pool needs a logical one.
#[tokio::test]
async fn the_same_bytes_get_a_different_etag_on_each_member() {
    let fleet = Fleet::example_four(1);
    for id in ["aws", "r2", "b2", "minio"] {
        fleet
            .member(id)
            .put(
                PutRequest::new(key("same"), Bytes::from_static(b"identical")),
                token(),
            )
            .await
            .unwrap();
    }
    let etags: Vec<String> = fleet
        .members()
        .map(|member| member.object_etag("same").unwrap())
        .collect();
    let mut unique = etags.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), 4, "four providers, four tags: {etags:?}");
}

/// A fresh fleet has written nothing: the starting state for a placement test.
#[tokio::test]
async fn a_fresh_fleet_has_no_writes() {
    let fleet = Fleet::example_four(1);
    fleet.assert_no_writes();
    fleet.assert_no_writes_for("anything");
}

/// An offline member still reports "unavailable" per member, and the fleet keeps
/// the ids that are down distinguishable: the id is in the error, so a caller
/// knows which member to route around.
#[tokio::test]
async fn an_offline_member_stays_out_of_the_healthy_ones() {
    let fleet = Fleet::example_four(1);
    fleet.member("b2").set_offline(true);

    let down = fleet
        .member("b2")
        .head(s3drive_storage::HeadRequest::new(key("x")), token())
        .await
        .unwrap_err();
    assert!(
        matches!(&down, StorageError::Unavailable { member, .. } if member == "b2"),
        "the failure names the member that is down: {down:?}"
    );
    assert!(
        !matches!(down, StorageError::NotFound { .. }),
        "an outage is not a missing file: {down:?}"
    );

    let healthy = fleet
        .member("aws")
        .put(PutRequest::new(key("x"), Bytes::from_static(b"y")), token())
        .await;
    assert!(healthy.is_ok(), "the other members are unaffected");
}

/// The call log is ordered the way the fleet lived it, so a failure prints a
/// readable sequence rather than a pile of per-member logs.
#[tokio::test]
async fn the_call_log_is_in_time_order() {
    let fleet = Fleet::example_four(2);
    drive(&fleet).await;
    let log = fleet.call_log();
    assert_eq!(log.len(), 12, "four members, three calls each");
    for pair in log.windows(2) {
        assert!(
            pair[0].1.clock_ms <= pair[1].1.clock_ms,
            "log went backwards: {pair:?}"
        );
    }
}

/// A member with no latency and no jitter leaves the logical clock where it is:
/// nothing silently advances time behind a test's back.
#[tokio::test]
async fn a_quiet_member_does_not_move_the_clock() {
    let member = s3drive_fault_tests::fleet::FakeMember::new(MemberProfile::new("quiet"));
    let before = member.logical_now_ms();
    member
        .put(PutRequest::new(key("k"), Bytes::from_static(b"x")), token())
        .await
        .unwrap();
    assert_eq!(member.logical_now_ms(), before);
}
