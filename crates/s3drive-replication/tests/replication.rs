//! Copy accounting through the crate's public surface: rows in, decision out.
//!
//! The fixtures are deliberately explicit — three members over two provider
//! domains — because half of what this crate decides is which member sits in
//! which domain, and a fixture that hides that hides the bug.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_catalog::federation::{
    LocationRole, LocationRow, LocationState, ObjectOrigin, ObjectRow, ObjectState,
};
use s3drive_pool::{MemberHealth, MemberId};
use s3drive_replication::{MemberHealthMap, ReplicationError, status_of};

const KIB: u64 = 1024;

fn id(text: &str) -> MemberId {
    MemberId::new(text).unwrap()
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
