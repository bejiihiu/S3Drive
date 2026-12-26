//! Copy accounting through the crate's public surface: rows in, decision out.
//!
//! The fixtures are deliberately explicit — four members over three provider
//! domains, two of them buckets of one provider — because half of what this crate
//! decides is which member sits in which domain, and a fixture that hides that
//! hides the bug.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_catalog::federation::{
    LocationRole, LocationRow, LocationState, ObjectOrigin, ObjectRow, ObjectState,
};
use s3drive_pool::{
    ConditionalWriteSupport, DomainScope, Endpoint, FailureDomain, HostPolicy, MemberHealth,
    MemberId, MemberLifecycle, MemberSet, MemberSpec, MetadataPolicy, PieceCandidate, Pool, PoolId,
    Protection, ProtectionPolicy, ProtectionRule, ProviderKind,
};
use s3drive_replication::{
    MemberHealthMap, ReplicationError, UnderReplicationReport, read_order, repair_tasks, status_of,
};

const KIB: u64 = 1024;

fn id(text: &str) -> MemberId {
    MemberId::new(text).unwrap()
}

/// A member that would take writes: conditional writes confirmed, managed.
fn spec(text: &str, provider: ProviderKind, host: &str, bucket: &str) -> MemberSpec {
    let mut member = MemberSpec::new(
        id(text),
        provider,
        Endpoint::parse(host, &HostPolicy::strict()).unwrap(),
        "eu-central-1",
        bucket,
    )
    .unwrap();
    member.conditional_writes = ConditionalWriteSupport::Confirmed;
    member
}

/// `aws-a` and `aws-b` are two buckets of *one* provider, so one failure domain;
/// `r2` and `b2` are two more domains. That is the point of the fixture: two
/// copies on two members is not two copies in two domains.
fn members() -> Vec<MemberSpec> {
    vec![
        spec("aws-a", ProviderKind::S3, "https://s3.example.com", "one"),
        spec("aws-b", ProviderKind::S3, "https://s3b.example.com", "two"),
        spec("r2", ProviderKind::R2, "https://r2.example.com", "three"),
        spec("b2", ProviderKind::B2, "https://b2.example.com", "four"),
    ]
}

fn set() -> MemberSet {
    MemberSet::new(members()).unwrap()
}

/// A pool whose default protection stores `copies` pieces per chunk: the legacy
/// object repair reads the copy count from protection, so 2 means `mirror-2`
/// and everything else keeps the single-copy default (the object's own
/// `copies_expected` carries any higher promise).
fn pool(copies: u8) -> Pool {
    let mut pool = Pool::new(
        PoolId::new("prod").unwrap(),
        set(),
        MetadataPolicy::new(id("aws-a")),
    )
    .unwrap();
    pool.protection = ProtectionPolicy::new(if copies == 2 {
        Protection::Mirror2
    } else {
        Protection::Single
    });
    pool.validate().unwrap();
    pool
}

/// The single-copy default, plus one rule that mirrors `important/`.
fn pool_with_a_rule() -> Pool {
    let mut pool = pool(1);
    pool.protection.rules = vec![ProtectionRule::new("important/", Protection::Mirror2)];
    pool.validate().unwrap();
    pool
}

fn candidate(member: &str, health: MemberHealth, free: u64) -> PieceCandidate {
    PieceCandidate {
        id: id(member),
        health,
        lifecycle: MemberLifecycle::Attached,
        failure_domain: FailureDomain::Named(format!("test-{member}")),
        free,
        total: Some(free),
        weight: 1,
        latency_ema_micros: None,
        cost_micros_per_gib_month: None,
        max_object_bytes: u64::MAX,
        multipart: true,
        conditional_writes: ConditionalWriteSupport::Confirmed,
    }
}

/// Every member of the fixture, healthy and with `free` bytes each.
fn candidates(free: u64) -> Vec<PieceCandidate> {
    members()
        .iter()
        .map(|member| candidate(member.id.as_str(), MemberHealth::Healthy, free))
        .collect()
}

fn object(key: &str, size: u64, copies_expected: u8) -> ObjectRow {
    ObjectRow {
        key: key.to_owned(),
        size,
        version: 1,
        checksum: None,
        content_type: None,
        created_at_ms: 0,
        modified_at_ms: 0,
        state: ObjectState::Live,
        deleted_at_ms: None,
        copies_expected,
        origin: ObjectOrigin::Created,
    }
}

fn location(key: &str, member: &str, role: LocationRole, state: LocationState) -> LocationRow {
    LocationRow {
        object_key: key.to_owned(),
        member_id: member.to_owned(),
        physical_key: format!("{member}/keys/{key}"),
        key_digest: None,
        endpoint_fingerprint: None,
        member_etag: Some(format!("\"{member}-etag\"")),
        member_size: None,
        role,
        state,
        verified_at_ms: Some(1),
        written_at_ms: 0,
    }
}

fn present(key: &str, member: &str) -> LocationRow {
    location(key, member, LocationRole::Replica, LocationState::Present)
}

fn primary(key: &str, member: &str) -> LocationRow {
    location(key, member, LocationRole::Primary, LocationState::Present)
}

fn healthy(members: &[&str]) -> MemberHealthMap {
    members
        .iter()
        .map(|member| (id(member), MemberHealth::Healthy))
        .collect()
}

fn health(pairs: &[(&str, MemberHealth)]) -> MemberHealthMap {
    pairs
        .iter()
        .map(|(member, health)| (id(member), *health))
        .collect()
}

// ---------------------------------------------------------------------------
// status: what the rows add up to
// ---------------------------------------------------------------------------

#[test]
fn a_mirrored_object_holds_its_promise() {
    let obj = object("objects/a", 8 * KIB, 2);
    let locs = [primary("objects/a", "aws-a"), present("objects/a", "r2")];

    let status = status_of(&obj, &locs, &healthy(&["aws-a", "r2"])).unwrap();

    assert_eq!(status.copies_expected, 2);
    assert_eq!(status.copies_present, 2);
    assert_eq!(status.copies_verified, 2);
    assert_eq!(status.copies_unreachable, 0);
    assert!(!status.degraded);
    assert!(status.is_satisfied());
}

#[test]
fn a_copy_on_an_offline_member_is_unreachable_not_missing() {
    // two copies, one of them on a member that stopped answering: the copy still
    // exists, we just cannot see it, so the object keeps its promise and a repair
    // would be a lie about lost bytes.
    let obj = object("objects/b", 8 * KIB, 2);
    let locs = [primary("objects/b", "aws-a"), present("objects/b", "r2")];
    let status = status_of(
        &obj,
        &locs,
        &health(&[
            ("aws-a", MemberHealth::Healthy),
            ("r2", MemberHealth::Offline),
        ]),
    )
    .unwrap();

    assert_eq!(status.copies_present, 2, "it is present, not missing");
    assert_eq!(status.copies_verified, 1);
    assert_eq!(status.copies_unreachable, 1);
    assert!(!status.degraded);
}

#[test]
fn an_object_whose_only_copy_is_out_of_sight_is_degraded() {
    // one copy, on a member nobody can reach: the count is right, the object is
    // not readable, and a status that said "fine" would be the useful lie.
    let obj = object("objects/c", KIB, 1);
    let locs = [primary("objects/c", "r2")];
    let status = status_of(&obj, &locs, &health(&[("r2", MemberHealth::Offline)])).unwrap();

    assert_eq!(status.copies_present, 1);
    assert_eq!(status.copies_unreachable, 1);
    assert!(status.degraded);
}

#[test]
fn a_member_nobody_observed_does_not_count_as_answering() {
    // silence is not health: a copy nobody can vouch for is unreachable, not
    // verified.
    let obj = object("objects/d", KIB, 2);
    let locs = [primary("objects/d", "aws-a"), present("objects/d", "r2")];
    let status = status_of(&obj, &locs, &healthy(&["aws-a"])).unwrap();

    assert_eq!(status.copies_present, 2);
    assert_eq!(status.copies_verified, 1);
    assert_eq!(status.copies_unreachable, 1);
}

#[test]
fn a_stale_or_unverified_copy_is_present_but_not_verified() {
    let obj = object("objects/e", 2 * KIB, 3);
    let locs = [
        primary("objects/e", "aws-a"),
        location(
            "objects/e",
            "aws-b",
            LocationRole::Replica,
            LocationState::Unverified,
        ),
        location(
            "objects/e",
            "r2",
            LocationRole::Replica,
            LocationState::Stale,
        ),
    ];
    let status = status_of(&obj, &locs, &healthy(&["aws-a", "aws-b", "r2"])).unwrap();

    assert_eq!(status.copies_present, 3);
    assert_eq!(
        status.copies_verified, 1,
        "only the present one is verified"
    );
    assert_eq!(status.copies_unreachable, 0);
    assert!(!status.degraded);
}

#[test]
fn a_missing_copy_is_a_lost_copy() {
    let obj = object("objects/f", 4 * KIB, 2);
    let locs = [
        primary("objects/f", "aws-a"),
        location(
            "objects/f",
            "r2",
            LocationRole::Replica,
            LocationState::Missing,
        ),
    ];
    let status = status_of(&obj, &locs, &healthy(&["aws-a", "r2"])).unwrap();

    assert_eq!(status.copies_present, 1, "a 404 is not a copy");
    assert_eq!(status.copies_verified, 1);
    assert_eq!(status.copies_unreachable, 0, "missing is not unreachable");
    assert!(status.degraded);
}

#[test]
fn a_duplicated_row_cannot_inflate_the_count() {
    // the catalog cannot hold two rows for one member, and the count must not
    // believe it if one ever appears.
    let obj = object("objects/g", KIB, 2);
    let locs = [
        primary("objects/g", "aws-a"),
        present("objects/g", "aws-a"),
        present("objects/g", "aws-a"),
    ];
    let status = status_of(&obj, &locs, &healthy(&["aws-a"])).unwrap();

    assert_eq!(status.copies_present, 1);
    assert!(status.degraded);
}

#[test]
fn a_member_id_the_pool_cannot_read_is_refused_not_counted() {
    let obj = object("objects/h", KIB, 1);
    let locs = [present("objects/h", "R2 bucket")];
    let refused = status_of(&obj, &locs, &healthy(&[]));

    assert!(
        matches!(refused, Err(ReplicationError::UnreadableMember { ref value, .. }) if value == "R2 bucket"),
        "{refused:?}"
    );
}

// ---------------------------------------------------------------------------
// read order: which copy to try first
// ---------------------------------------------------------------------------

fn latency(pairs: &[(&str, u32)]) -> std::collections::BTreeMap<String, u32> {
    pairs
        .iter()
        .map(|(member, micros)| ((*member).to_owned(), *micros))
        .collect()
}

fn order(
    locs: &[LocationRow],
    health: &MemberHealthMap,
    latencies: &std::collections::BTreeMap<String, u32>,
) -> Vec<(String, LocationRole)> {
    read_order(locs, health, &|member: &MemberId| {
        latencies.get(member.as_str()).copied()
    })
    .unwrap()
    .into_iter()
    .map(|(member, role)| (member.as_str().to_owned(), role))
    .collect()
}

#[test]
fn the_verified_primary_comes_first_then_the_fastest_verified_replica() {
    let locs = [
        primary("objects/i", "aws-a"),
        present("objects/i", "r2"),
        present("objects/i", "minio"),
    ];
    let latencies = latency(&[("aws-a", 900), ("r2", 300), ("minio", 50)]);

    let order = order(&locs, &healthy(&["aws-a", "r2", "minio"]), &latencies);

    assert_eq!(
        order,
        [
            ("aws-a".to_owned(), LocationRole::Primary),
            ("minio".to_owned(), LocationRole::Replica),
            ("r2".to_owned(), LocationRole::Replica),
        ],
        "the primary first, then the replicas by latency — not by how fast the primary is"
    );
}

#[test]
fn an_unverified_copy_is_a_fallback_the_caller_can_see() {
    let locs = [
        primary("objects/j", "aws-a"),
        location(
            "objects/j",
            "r2",
            LocationRole::Replica,
            LocationState::Unverified,
        ),
        location(
            "objects/j",
            "b2",
            LocationRole::Replica,
            LocationState::Stale,
        ),
    ];
    let latencies = latency(&[("aws-a", 400), ("r2", 10), ("b2", 20)]);

    let order = order(&locs, &healthy(&["aws-a", "r2", "b2"]), &latencies);

    assert_eq!(
        order
            .iter()
            .map(|(member, _)| member.as_str())
            .collect::<Vec<_>>(),
        ["aws-a", "r2", "b2"],
        "an unverified copy never goes in front of a verified one, however fast it measures"
    );
}

#[test]
fn an_unreachable_member_is_tried_last_never_first() {
    let locs = [
        primary("objects/k", "aws-a"),
        present("objects/k", "r2"),
        present("objects/k", "aws-b"),
    ];
    let latencies = latency(&[("aws-a", 500), ("r2", 500), ("aws-b", 5)]);
    let health = health(&[
        ("aws-a", MemberHealth::Healthy),
        ("r2", MemberHealth::Healthy),
        ("aws-b", MemberHealth::Offline),
    ]);

    let order = order(&locs, &health, &latencies);

    assert_eq!(
        order.last().map(|(member, _)| member.as_str()),
        Some("aws-b"),
        "the offline member is last even though it holds the primary-class copy"
    );
    assert_eq!(
        order
            .iter()
            .map(|(member, _)| member.as_str())
            .collect::<Vec<_>>(),
        ["aws-a", "r2", "aws-b"]
    );
}

#[test]
fn an_offline_primary_still_loses_to_a_healthier_replica() {
    let locs = [primary("objects/l", "aws-a"), present("objects/l", "r2")];
    let health = health(&[
        ("aws-a", MemberHealth::Offline),
        ("r2", MemberHealth::Healthy),
    ]);

    let order = order(&locs, &health, &latency(&[]));

    assert_eq!(
        order
            .iter()
            .map(|(member, _)| member.as_str())
            .collect::<Vec<_>>(),
        ["r2", "aws-a"]
    );
}

#[test]
fn a_missing_row_is_not_worth_a_round_trip() {
    let locs = [
        primary("objects/m", "aws-a"),
        location(
            "objects/m",
            "r2",
            LocationRole::Replica,
            LocationState::Missing,
        ),
    ];

    let order = order(&locs, &healthy(&["aws-a", "r2"]), &latency(&[]));

    assert_eq!(
        order
            .iter()
            .map(|(member, _)| member.as_str())
            .collect::<Vec<_>>(),
        ["aws-a"],
        "the catalog already answered 'gone' for r2"
    );
}

#[test]
fn an_unmeasured_member_is_tried_after_a_measured_one() {
    let locs = [present("objects/n", "aws-a"), present("objects/n", "r2")];
    let latencies = latency(&[("aws-a", 4_000_000)]);

    let order = order(&locs, &healthy(&["aws-a", "r2"]), &latencies);

    assert_eq!(
        order
            .iter()
            .map(|(member, _)| member.as_str())
            .collect::<Vec<_>>(),
        ["aws-a", "r2"],
        "no sample is not evidence of speed"
    );
}

#[test]
fn the_same_rows_in_another_order_give_the_same_order() {
    let locs = [
        primary("objects/o", "aws-a"),
        present("objects/o", "r2"),
        present("objects/o", "aws-b"),
    ];
    let mut reversed = locs.clone();
    reversed.reverse();
    let latencies = latency(&[("aws-a", 100), ("r2", 200), ("aws-b", 300)]);
    let health = healthy(&["aws-a", "r2", "aws-b"]);

    assert_eq!(
        order(&locs, &health, &latencies),
        order(&reversed, &health, &latencies),
        "the tie-break is total, so the input order cannot leak into the read path"
    );
}

// ---------------------------------------------------------------------------
// repair: what should happen next
// ---------------------------------------------------------------------------

fn tasks(
    obj: &ObjectRow,
    locs: &[LocationRow],
    pool: &Pool,
    path: Option<&str>,
    health: &MemberHealthMap,
    candidates: &[PieceCandidate],
) -> Vec<(Option<String>, String, String, u64)> {
    repair_tasks(obj, locs, pool, path, health, candidates)
        .unwrap()
        .into_iter()
        .map(|task| {
            (
                task.missing_member.map(|member| member.as_str().to_owned()),
                task.target.as_str().to_owned(),
                task.source.as_str().to_owned(),
                task.bytes,
            )
        })
        .collect()
}

#[test]
fn a_lost_copy_is_restored_from_the_copy_that_is_left() {
    let obj = object("objects/p", 8 * KIB, 2);
    let locs = [
        primary("objects/p", "aws-a"),
        location(
            "objects/p",
            "r2",
            LocationRole::Replica,
            LocationState::Missing,
        ),
    ];
    // aws-b has the most room but shares aws-a's provider domain, so the new copy
    // may not go there: two copies on one provider are not two domains.
    let mut candidates = candidates(64 * KIB);
    candidates[1].free = 1024 * KIB;
    candidates[0].free = KIB;

    let planned = tasks(
        &obj,
        &locs,
        &pool(2),
        None,
        &healthy(&["aws-a", "r2", "aws-b", "b2"]),
        &candidates,
    );

    assert_eq!(
        planned,
        [(
            Some("r2".to_owned()),
            "r2".to_owned(),
            "aws-a".to_owned(),
            8 * KIB
        )],
        "the lost copy is regrown on the member that lost it, from the copy that is left"
    );
}

#[test]
fn an_offline_copy_is_not_a_lost_copy_and_asks_for_no_repair() {
    let obj = object("objects/q", 8 * KIB, 2);
    let locs = [primary("objects/q", "aws-a"), present("objects/q", "r2")];
    let health = health(&[
        ("aws-a", MemberHealth::Healthy),
        ("r2", MemberHealth::Offline),
    ]);

    let planned = tasks(&obj, &locs, &pool(2), None, &health, &candidates(64 * KIB));

    assert!(
        planned.is_empty(),
        "the copy on r2 still exists, we just cannot see it: {planned:?}"
    );

    // and a single-copy object whose only copy is on that member is no different.
    let single = object("objects/q2", 8 * KIB, 1);
    let locs = [present("objects/q2", "r2")];
    let planned = tasks(
        &single,
        &locs,
        &pool(1),
        None,
        &health,
        &candidates(64 * KIB),
    );
    assert!(planned.is_empty(), "{planned:?}");
}

#[test]
fn two_copies_on_one_provider_are_not_enough() {
    let obj = object("objects/r", 8 * KIB, 2);
    let locs = [primary("objects/r", "aws-a"), present("objects/r", "aws-b")];

    // the copy count is met, so `degraded` (which counts copies) says nothing —
    // and the policy is still not honoured, which is what repair is for.
    let status = status_of(&obj, &locs, &healthy(&["aws-a", "aws-b"])).unwrap();
    assert_eq!(status.copies_present, 2);
    assert!(!status.degraded);

    let planned = tasks(
        &obj,
        &locs,
        &pool(2),
        None,
        &healthy(&["aws-a", "aws-b", "r2", "b2"]),
        &candidates(64 * KIB),
    );

    assert_eq!(planned.len(), 1, "{planned:?}");
    let (missing, target, source, bytes) = &planned[0];
    assert!(missing.is_none(), "nothing was lost, a domain is missing");
    assert!(
        ["r2", "b2"].contains(&target.as_str()),
        "the third copy has to leave provider:aws, got {target}"
    );
    assert_eq!(source.as_str(), "aws-a", "the primary is the source");
    assert_eq!(*bytes, 8 * KIB);
}

#[test]
fn a_three_copy_policy_asks_for_one_task_per_missing_domain() {
    let obj = object("objects/s", 8 * KIB, 3);
    let locs = [primary("objects/s", "aws-a")];

    let planned = tasks(
        &obj,
        &locs,
        &pool(3),
        None,
        &healthy(&["aws-a", "aws-b", "r2", "b2"]),
        &candidates(64 * KIB),
    );

    let targets: Vec<&str> = planned
        .iter()
        .map(|(_, target, _, _)| target.as_str())
        .collect();
    assert_eq!(targets, ["b2", "r2"], "one copy per new domain, tie by id");
}

#[test]
fn copies_expected_of_one_never_repairs() {
    let obj = object("objects/t", 8 * KIB, 1);
    let locs = [primary("objects/t", "aws-a")];

    let planned = tasks(
        &obj,
        &locs,
        &pool(1),
        None,
        &healthy(&["aws-a", "r2"]),
        &candidates(64 * KIB),
    );

    assert!(planned.is_empty(), "{planned:?}");
}

#[test]
fn a_repair_never_reads_from_an_unreachable_source() {
    let obj = object("objects/u", 8 * KIB, 2);
    let locs = [
        primary("objects/u", "aws-a"),
        location(
            "objects/u",
            "r2",
            LocationRole::Replica,
            LocationState::Missing,
        ),
    ];
    let health = health(&[
        ("aws-a", MemberHealth::Offline),
        ("r2", MemberHealth::Healthy),
    ]);

    let refused = repair_tasks(&obj, &locs, &pool(2), None, &health, &candidates(64 * KIB));

    assert!(
        matches!(refused, Err(ReplicationError::NoSourceCopy { ref key }) if key == "objects/u"),
        "{refused:?}"
    );
}

#[test]
fn a_policy_the_members_cannot_satisfy_is_refused_by_name() {
    let obj = object("objects/v", 8 * KIB, 2);
    let locs = [
        primary("objects/v", "aws-a"),
        location(
            "objects/v",
            "r2",
            LocationRole::Replica,
            LocationState::Missing,
        ),
    ];
    // only the two aws buckets are left: one already holds the object, the other
    // is in the same domain.
    let candidates = [
        candidate("aws-a", MemberHealth::Healthy, 64 * KIB),
        candidate("aws-b", MemberHealth::Healthy, 64 * KIB),
    ];

    let refused = repair_tasks(
        &obj,
        &locs,
        &pool(2),
        None,
        &healthy(&["aws-a", "aws-b", "r2"]),
        &candidates,
    );

    match refused {
        Err(ReplicationError::PolicyUnsatisfiable {
            key,
            needed,
            used,
            available,
            domain,
        }) => {
            assert_eq!(key, "objects/v");
            assert_eq!(needed, 1);
            assert_eq!(domain, DomainScope::Provider);
            assert_eq!(used, 1, "provider:aws is already occupied");
            assert_eq!(available, 0, "aws-b cannot add a second aws domain");
        }
        other => panic!("expected PolicyUnsatisfiable, got {other:?}"),
    }
}

#[test]
fn a_member_holding_a_stale_copy_is_not_a_repair_target() {
    let obj = object("objects/w", 8 * KIB, 2);
    let locs = [
        primary("objects/w", "aws-a"),
        location(
            "objects/w",
            "aws-b",
            LocationRole::Replica,
            LocationState::Stale,
        ),
    ];
    // aws-b is the roomiest member and the object "already lives there" as far as
    // a count is concerned, so it is exactly the wrong target.
    let candidates = [
        candidate("aws-a", MemberHealth::Healthy, KIB),
        candidate("aws-b", MemberHealth::Healthy, 1024 * KIB),
        candidate("r2", MemberHealth::Healthy, 8 * KIB),
        candidate("b2", MemberHealth::Healthy, 64 * KIB),
    ];

    let planned = tasks(
        &obj,
        &locs,
        &pool(2),
        None,
        &healthy(&["aws-a", "aws-b", "r2", "b2"]),
        &candidates,
    );

    assert_eq!(planned.len(), 1, "{planned:?}");
    assert_eq!(planned[0].1, "b2", "aws-b holds bytes already");
}

#[test]
fn the_policy_checked_is_the_one_the_pool_resolved() {
    let obj = object("objects/x", 8 * KIB, 1);
    let locs = [primary("objects/x", "aws-a")];
    let pool = pool_with_a_rule();
    let candidates = candidates(64 * KIB);

    assert!(
        tasks(
            &obj,
            &locs,
            &pool,
            None,
            &healthy(&["aws-a", "r2"]),
            &candidates
        )
        .is_empty(),
        "outside the rule the object keeps one copy"
    );
    let planned = tasks(
        &obj,
        &locs,
        &pool,
        Some("important/legal/x.bin"),
        &healthy(&["aws-a", "r2", "b2"]),
        &candidates,
    );
    assert_eq!(
        planned.len(),
        1,
        "inside the rule the same object owes two copies: {planned:?}"
    );
}

#[test]
fn a_tombstone_is_not_repaired() {
    let mut obj = object("objects/y", 8 * KIB, 2);
    obj.state = ObjectState::Deleted;
    let locs = [primary("objects/y", "aws-a")];

    let planned = tasks(
        &obj,
        &locs,
        &pool(2),
        None,
        &healthy(&["aws-a", "r2"]),
        &candidates(64 * KIB),
    );

    assert!(planned.is_empty(), "a delete is not an under-replication");
}

// ---------------------------------------------------------------------------
// report: how much of the pool is below its promise
// ---------------------------------------------------------------------------

#[test]
fn the_report_counts_objects_bytes_and_the_members_that_must_grow() {
    let mut report = UnderReplicationReport::new();

    // short by one copy, and the member that lost it is known
    report
        .record(
            &object("objects/z1", 4 * KIB, 2),
            &[
                primary("objects/z1", "aws-a"),
                location(
                    "objects/z1",
                    "r2",
                    LocationRole::Replica,
                    LocationState::Missing,
                ),
            ],
        )
        .unwrap();
    // healthy, and not counted
    report
        .record(
            &object("objects/z2", KIB, 1),
            &[primary("objects/z2", "aws-a")],
        )
        .unwrap();
    // short by one copy that was never written: no member to blame
    report
        .record(
            &object("objects/z3", 2 * KIB, 2),
            &[primary("objects/z3", "aws-a")],
        )
        .unwrap();
    // every copy out of sight but the count is right: not a shortfall of copies
    report
        .record(
            &object("objects/z4", 8 * KIB, 2),
            &[primary("objects/z4", "aws-a"), present("objects/z4", "r2")],
        )
        .unwrap();

    assert_eq!(report.objects, 2);
    assert_eq!(report.bytes, 6 * KIB, "4 KiB + 2 KiB of logical bytes");
    assert_eq!(
        report.members_missing,
        [(id("r2"), 4 * KIB)].into_iter().collect(),
        "only the member that answered 404 has to grow back"
    );
}

#[test]
fn a_member_that_lost_copies_of_two_objects_sees_both() {
    let mut report = UnderReplicationReport::new();
    for (index, size) in [(1, 2 * KIB), (2, 3 * KIB)] {
        let key = format!("objects/z5-{index}");
        report
            .record(
                &object(&key, size, 2),
                &[
                    primary(&key, "aws-a"),
                    location(&key, "r2", LocationRole::Replica, LocationState::Missing),
                ],
            )
            .unwrap();
    }

    assert_eq!(report.objects, 2);
    assert_eq!(report.bytes, 5 * KIB);
    assert_eq!(
        report.members_missing,
        [(id("r2"), 5 * KIB)].into_iter().collect()
    );
}

#[test]
fn a_tombstone_is_not_under_replicated() {
    let mut obj = object("objects/z6", 8 * KIB, 2);
    obj.state = ObjectState::Deleted;
    let mut report = UnderReplicationReport::new();

    report
        .record(&obj, &[primary("objects/z6", "aws-a")])
        .unwrap();

    assert!(report.is_empty());
    assert_eq!(report, UnderReplicationReport::default());
}

#[test]
fn a_lost_copy_on_an_unnameable_member_is_refused() {
    let mut report = UnderReplicationReport::new();
    let obj = object("objects/z7", KIB, 2);

    let refused = report.record(
        &obj,
        &[
            primary("objects/z7", "aws-a"),
            location(
                "objects/z7",
                "R2 bucket",
                LocationRole::Replica,
                LocationState::Missing,
            ),
        ],
    );

    assert!(
        matches!(refused, Err(ReplicationError::UnreadableMember { .. })),
        "{refused:?}"
    );
}
