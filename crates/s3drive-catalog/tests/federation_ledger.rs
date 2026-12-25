//! The capacity ledger through its public surface: the arithmetic of `reserve`,
//! the release paths a dead writer's recovery uses, the lease and its sweep, the
//! `indexed_used` hook with its reconciliation, and thirty-two writers racing for
//! the same member's room.
//!
//! Members, locations and multipart rows are seeded straight into the file: those
//! tables belong to the objects and multipart sides, and the ledger's job is to be
//! right about whatever rows they leave behind.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;
use std::sync::{Arc, Barrier};

use rusqlite::{Connection, params};
use s3drive_capacity::{
    CapacityPolicy, MemberCapacity, MemberId, PoolLimits, ReportedUsage, UsageSource, free_of,
};
use s3drive_catalog::federation::ledger::{
    LedgerError, MemberCapacityRow, MemberLimit, MemberReconciliation, NewReservation,
    RESERVATION_TTL_MS, ReservationId,
};
use s3drive_catalog::federation::{PoolCatalog, PoolMeta};
use s3drive_pool as pool;
use s3drive_testkit::TestDir;

/// A fixed, late timestamp: big enough that `now - 24 h` is still positive, so the
/// sweep's boundary is arithmetic a reader can check by hand.
const NOW: u64 = 1_700_000_000_000;

/// Room nobody can exhaust: a member with a stated ceiling far above every byte
/// this file asks for. A member with *no* ceiling is a different thing now — see
/// `a_member_that_states_no_ceiling_admits_nothing`.
const PLENTY: u64 = 1 << 40;

fn plenty() -> MemberLimit {
    MemberLimit::of(PLENTY)
}

fn claim<'a>(member: &'a str, key: &'a str, bytes: u64) -> NewReservation<'a> {
    NewReservation {
        member_id: member,
        object_key: key,
        bytes,
        owner: None,
    }
}

fn add_member(path: &Path, id: &str) {
    // the product's door: a member reaches `members` through `sync_members`, never a
    // hand-written insert. One member here, because that is all a ledger test declares.
    let mut catalog = PoolCatalog::open(path, PoolMeta::new("pool"), NOW).unwrap();
    catalog
        .sync_members(&pool::MemberSet::new([member_spec(id)]).unwrap(), NOW)
        .unwrap();
}

/// The pool's own description of one of these members: its own bucket, the bucket root.
fn member_spec(id: &str) -> pool::MemberSpec {
    pool::MemberSpec::builder(
        pool::MemberId::new(id).unwrap(),
        pool::ProviderKind::S3,
        pool::Endpoint::parse_strict("https://s3.example").unwrap(),
        pool::HostPolicy::strict(),
        "us-east-1",
        format!("pool-{id}"),
    )
    .build()
    .unwrap()
}

fn set_capacity(path: &Path, id: &str, indexed: u64, reported: Option<u64>, floor: u64) {
    let conn = Connection::open(path).unwrap();
    conn.execute(
        "INSERT INTO capacity(member_id, indexed_used, reported_used, reported_at_ms,
             reserve_floor)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(member_id) DO UPDATE SET indexed_used = excluded.indexed_used,
             reported_used = excluded.reported_used, reserve_floor = excluded.reserve_floor",
        params![
            id,
            i64::try_from(indexed).unwrap(),
            reported.map(|value| i64::try_from(value).unwrap()),
            reported.map(|_| 42_i64),
            i64::try_from(floor).unwrap()
        ],
    )
    .unwrap();
}

fn add_multipart(path: &Path, upload_key: &str, member: &str, object_key: &str, reserved: u64) {
    let conn = Connection::open(path).unwrap();
    conn.execute(
        "INSERT INTO multipart(upload_key, object_key, member_id, physical_key, bytes_reserved,
             started_at_ms, touched_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, 0, 0)",
        params![
            upload_key,
            object_key,
            member,
            format!("physical/{upload_key}"),
            i64::try_from(reserved).unwrap()
        ],
    )
    .unwrap();
}

/// One live object with one location on `member`; `member_size` is what the member
/// reported for the copy, if it said anything.
fn add_copy(path: &Path, key: &str, size: u64, member: &str, member_size: Option<u64>) {
    let conn = Connection::open(path).unwrap();
    conn.execute(
        "INSERT INTO objects(key, size, version, created_at_ms, modified_at_ms, state,
             copies_expected, origin)
         VALUES (?1, ?2, 1, 0, 0, 'live', 1, 'created')",
        params![key, i64::try_from(size).unwrap()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO locations(object_key, member_id, physical_key, member_size, role, state,
             written_at_ms)
         VALUES (?1, ?2, ?3, ?4, 'primary', 'present', 0)",
        params![
            key,
            member,
            format!("physical/{key}"),
            member_size.map(|value| i64::try_from(value).unwrap())
        ],
    )
    .unwrap();
}

/// Reserve, retrying only while sqlite says the file is busy. No sleeping: the
/// connection's own `busy_timeout` does the waiting, and a busy answer that
/// survives it is retried here a bounded number of times.
fn reserve_with_retry(
    catalog: &mut PoolCatalog,
    new: NewReservation<'_>,
    limit: MemberLimit,
    now_ms: u64,
) -> Result<ReservationId, LedgerError> {
    let mut attempts = 0;
    loop {
        match catalog.reserve(new, limit, now_ms) {
            Err(error) if error.is_transient() && attempts < 16 => {
                attempts += 1;
                std::thread::yield_now();
            }
            other => return other,
        }
    }
}

#[test]
fn a_claim_that_fits_is_taken_and_the_next_one_is_refused_with_the_numbers() {
    let dir = TestDir::new("fed-ledger-fit");
    let path = dir.join("catalog.db");
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
    add_member(&path, "aws");

    let id = catalog
        .reserve(claim("aws", "a.bin", 125), MemberLimit::of(1_000), NOW)
        .unwrap();
    assert_eq!(id.as_str().len(), 36);
    assert_eq!(id, ReservationId::parse(id.as_str()).unwrap());

    let refused = catalog
        .reserve(claim("aws", "b.bin", 900), MemberLimit::of(1_000), NOW)
        .unwrap_err();
    // a refusal is a verdict, not a lock: retrying it changes nothing
    assert!(!refused.is_transient());
    match refused {
        LedgerError::NoRoom { member, need, free } => {
            assert_eq!(member, "aws");
            assert_eq!(need, 900);
            // 1000 total, nothing indexed, nothing kept free, 125 promised
            assert_eq!(free, 875);
        }
        other => panic!("expected NoRoom, got {other:?}"),
    }

    // the refused claim left no row behind
    let capacities = catalog.member_capacities().unwrap();
    assert_eq!(capacities.len(), 1);
    assert_eq!(capacities[0].reserved_bytes, 125);
}

#[test]
fn the_room_is_total_minus_indexed_minus_floor_minus_promised() {
    let dir = TestDir::new("fed-ledger-arithmetic");
    let path = dir.join("catalog.db");
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
    add_member(&path, "aws");
    set_capacity(&path, "aws", 200, None, 100);
    // an upload already in flight holds 50 of the same member's budget
    add_multipart(&path, "fed1:aws:u1", "aws", "big.bin", 50);

    // 1000 - 200 indexed - 100 kept free - 50 promised = 650
    let refused = catalog
        .reserve(claim("aws", "a.bin", 651), MemberLimit::of(1_000), NOW)
        .unwrap_err();
    assert!(matches!(refused, LedgerError::NoRoom { free: 650, .. }));

    catalog
        .reserve(claim("aws", "a.bin", 650), MemberLimit::of(1_000), NOW)
        .unwrap();
    let capacities = catalog.member_capacities().unwrap();
    // 650 promised by hand + 50 by the upload in flight
    assert_eq!(capacities[0].reserved_bytes, 700);
}

#[test]
fn the_room_takes_the_larger_used_number_and_never_their_sum() {
    let dir = TestDir::new("fed-ledger-used");
    let path = dir.join("catalog.db");
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
    add_member(&path, "aws");
    set_capacity(&path, "aws", 100, Some(400), 0);

    // 1000 - max(100, 400) = 600. A sum would have answered 500 and this fit would
    // have been refused; the larger number is what keeps the pool from overcommitting.
    catalog
        .reserve(claim("aws", "a.bin", 600), MemberLimit::of(1_000), NOW)
        .unwrap();
    let refused = catalog
        .reserve(claim("aws", "b.bin", 1), MemberLimit::of(1_000), NOW)
        .unwrap_err();
    assert!(matches!(refused, LedgerError::NoRoom { free: 0, .. }));
}

#[test]
fn the_ledger_refuses_with_the_number_the_capacity_arithmetic_computes() {
    const TOTAL: u64 = 1_000;
    const POOL_RESERVE: u64 = 300;

    let dir = TestDir::new("fed-ledger-agrees");
    let path = dir.join("catalog.db");
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
    add_member(&path, "aws");
    // every input of the sum has a value: our count below the provider's, one
    // reservation in flight, one unfinished upload, and both floors
    set_capacity(&path, "aws", 200, Some(400), 100);
    add_multipart(&path, "fed1:aws:u1", "aws", "big.bin", 50);
    catalog
        .reserve(claim("aws", "held.bin", 70), MemberLimit::of(TOTAL), NOW)
        .unwrap();

    // the same facts in the capacity crate's shape, assembled here by hand so this
    // is an agreement with the arithmetic, not with this crate's own reader
    let facts = MemberCapacity {
        limit: Some(TOTAL),
        indexed_used: 200,
        reported_usage: Some(ReportedUsage {
            value: 400,
            source: UsageSource::ProviderMetrics,
            at_ms: 42,
        }),
        reserved: 70,
        pending_uploads: 50,
        reserve_floor: 100,
        ..MemberCapacity::new(MemberId::new("aws").unwrap())
    };
    let limits = PoolLimits::new(CapacityPolicy::quota()).with_reserve(POOL_RESERVE);
    // 1000 - max(200, 400) - 70 - 50 - max(100, 300) = 180
    let expected = free_of(&facts, &limits);
    assert_eq!(expected, 180);

    // the ledger's own row reading of the same facts answers the same
    let rows = catalog.member_capacities().unwrap();
    let mut read_back = rows[0].as_capacity().unwrap();
    read_back.limit = Some(TOTAL);
    assert_eq!(free_of(&read_back, &limits), expected);

    // one byte over that number is refused, and the refusal carries it verbatim
    let refused = catalog
        .reserve(
            claim("aws", "over.bin", expected + 1),
            MemberLimit::of(TOTAL).with_reserve(POOL_RESERVE),
            NOW,
        )
        .unwrap_err();
    match refused {
        LedgerError::NoRoom {
            member,
            need,
            free: reported,
        } => {
            assert_eq!(member, "aws");
            assert_eq!(need, expected + 1);
            assert_eq!(
                reported, expected,
                "the ledger's free figure and the capacity arithmetic must not disagree"
            );
        }
        other => panic!("expected NoRoom, got {other:?}"),
    }

    // exactly that many bytes is taken ...
    catalog
        .reserve(
            claim("aws", "exact.bin", expected),
            MemberLimit::of(TOTAL).with_reserve(POOL_RESERVE),
            NOW,
        )
        .unwrap();
    // ... and one more byte is not
    let refused = catalog
        .reserve(
            claim("aws", "late.bin", 1),
            MemberLimit::of(TOTAL).with_reserve(POOL_RESERVE),
            NOW,
        )
        .unwrap_err();
    assert!(matches!(refused, LedgerError::NoRoom { free: 0, .. }));
}

#[test]
fn a_member_that_states_no_ceiling_admits_nothing() {
    let dir = TestDir::new("fed-ledger-no-ceiling");
    let path = dir.join("catalog.db");
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
    add_member(&path, "r2");

    // no total is not a generous default: the arithmetic answers zero free, which
    // is the same number `pool status` prints for this member and the same rule a
    // quota-mode member with no `capacity_limit` gets
    let refused = catalog
        .reserve(claim("r2", "a.bin", 1), MemberLimit::undeclared(), NOW)
        .unwrap_err();
    match refused {
        LedgerError::NoRoom { member, need, free } => {
            assert_eq!(member, "r2");
            assert_eq!(need, 1);
            assert_eq!(free, 0);
        }
        other => panic!("expected NoRoom, got {other:?}"),
    }

    // and the same member with a stated ceiling takes the same write
    catalog
        .reserve(claim("r2", "a.bin", 1), MemberLimit::of(1), NOW)
        .unwrap();
}

#[test]
fn releasing_gives_the_bytes_back_once() {
    let dir = TestDir::new("fed-ledger-release");
    let path = dir.join("catalog.db");
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
    add_member(&path, "aws");

    let id = catalog
        .reserve(claim("aws", "a.bin", 1_000), MemberLimit::of(1_000), NOW)
        .unwrap();
    assert!(catalog.release(&id).unwrap());
    // idempotent: a failed write and a sweep may both release the same claim
    assert!(!catalog.release(&id).unwrap());
    assert_eq!(catalog.member_capacities().unwrap()[0].reserved_bytes, 0);
    // and the room is really back
    catalog
        .reserve(claim("aws", "b.bin", 1_000), MemberLimit::of(1_000), NOW)
        .unwrap();
}

#[test]
fn releasing_by_key_takes_every_claim_a_crashed_writer_left() {
    let dir = TestDir::new("fed-ledger-release-key");
    let path = dir.join("catalog.db");
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
    add_member(&path, "aws");
    add_member(&path, "r2");

    // a two-copy write: one claim per member, same object
    catalog
        .reserve(claim("aws", "a.bin", 100), plenty(), NOW)
        .unwrap();
    catalog
        .reserve(claim("r2", "a.bin", 100), plenty(), NOW)
        .unwrap();
    catalog
        .reserve(claim("aws", "other.bin", 100), plenty(), NOW)
        .unwrap();

    assert_eq!(catalog.release_for_key("a.bin").unwrap(), 2);
    assert_eq!(catalog.release_for_key("a.bin").unwrap(), 0);
    let capacities = catalog.member_capacities().unwrap();
    assert_eq!(capacities[0].reserved_bytes, 100);
    assert_eq!(capacities[1].reserved_bytes, 0);
}

#[test]
fn touching_a_claim_keeps_it_through_the_sweep() {
    let dir = TestDir::new("fed-ledger-touch");
    let path = dir.join("catalog.db");
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
    add_member(&path, "aws");

    let untouched = catalog
        .reserve(claim("aws", "a.bin", 300), plenty(), NOW)
        .unwrap();
    let long_upload = catalog
        .reserve(claim("aws", "b.bin", 300), plenty(), NOW)
        .unwrap();
    assert!(
        catalog
            .touch(&long_upload, NOW + RESERVATION_TTL_MS / 2)
            .unwrap()
    );

    // exactly one grace later the untouched stamp is not yet "in the past"
    assert_eq!(catalog.expire(NOW + RESERVATION_TTL_MS).unwrap(), 0);
    // a millisecond later it is
    assert_eq!(catalog.expire(NOW + RESERVATION_TTL_MS + 1).unwrap(), 1);
    assert!(!catalog.touch(&untouched, NOW).unwrap());
    assert_eq!(catalog.member_capacities().unwrap()[0].reserved_bytes, 300);

    // the long upload dies on its own day, measured from its last touch
    let after_its_own_grace = NOW + RESERVATION_TTL_MS / 2 + RESERVATION_TTL_MS + 1;
    assert_eq!(catalog.expire(after_its_own_grace).unwrap(), 1);
    assert_eq!(catalog.member_capacities().unwrap()[0].reserved_bytes, 0);
}

#[test]
fn a_stamp_in_the_future_survives_the_sweep() {
    let dir = TestDir::new("fed-ledger-future");
    let path = dir.join("catalog.db");
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
    add_member(&path, "aws");

    let id = catalog
        .reserve(claim("aws", "a.bin", 500), plenty(), NOW)
        .unwrap();
    // a clock that jumped forward: the writer's own stamp is ahead of ours
    catalog.touch(&id, NOW + 10 * RESERVATION_TTL_MS).unwrap();

    assert_eq!(catalog.expire(NOW + RESERVATION_TTL_MS + 1).unwrap(), 0);
    assert_eq!(catalog.expire(NOW + 9 * RESERVATION_TTL_MS).unwrap(), 0);
    assert_eq!(catalog.member_capacities().unwrap()[0].reserved_bytes, 500);
}

#[test]
fn a_clock_younger_than_the_grace_releases_nothing() {
    let dir = TestDir::new("fed-ledger-early-clock");
    let path = dir.join("catalog.db");
    // a test or a fresh install can have a clock in the first day of the epoch
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), 1_000).unwrap();
    add_member(&path, "aws");
    catalog
        .reserve(claim("aws", "a.bin", 500), plenty(), 1_000)
        .unwrap();

    assert_eq!(catalog.expire(1_000).unwrap(), 0);
    assert_eq!(catalog.expire(RESERVATION_TTL_MS / 2).unwrap(), 0);
    assert_eq!(catalog.member_capacities().unwrap()[0].reserved_bytes, 500);
}

#[test]
fn indexed_used_moves_and_refuses_to_go_negative() {
    let dir = TestDir::new("fed-ledger-indexed");
    let path = dir.join("catalog.db");
    let catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
    add_member(&path, "aws");

    // no capacity row yet: a fresh member looks empty, not absent
    assert_eq!(catalog.adjust_indexed("aws", 500).unwrap(), 500);
    assert_eq!(catalog.adjust_indexed("aws", -200).unwrap(), 300);
    assert_eq!(catalog.adjust_indexed("aws", 0).unwrap(), 300);

    let refused = catalog.adjust_indexed("aws", -301).unwrap_err();
    match refused {
        LedgerError::IndexedBelowZero {
            member,
            current,
            delta,
        } => {
            assert_eq!(member, "aws");
            assert_eq!(current, 300);
            assert_eq!(delta, -301);
        }
        other => panic!("expected IndexedBelowZero, got {other:?}"),
    }
    // refused, never clamped: the number is exactly where it was
    assert_eq!(catalog.member_capacities().unwrap()[0].indexed_used, 300);

    let unknown = catalog.adjust_indexed("nowhere", 1).unwrap_err();
    assert!(matches!(unknown, LedgerError::UnknownMember { .. }));
}

#[test]
fn member_capacities_reports_held_promised_and_reported_per_member() {
    let dir = TestDir::new("fed-ledger-capacities");
    let path = dir.join("catalog.db");
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
    add_member(&path, "aws");
    add_member(&path, "r2");
    set_capacity(&path, "aws", 400, Some(900), 100);
    add_multipart(&path, "fed1:aws:u1", "aws", "big.bin", 50);
    catalog
        .reserve(claim("aws", "a.bin", 70), plenty(), NOW)
        .unwrap();

    assert_eq!(
        catalog.member_capacities().unwrap(),
        vec![
            MemberCapacityRow {
                member_id: "aws".to_owned(),
                indexed_used: 400,
                // 70 promised by hand plus 50 by the upload in flight, and the
                // upload's half is shown on its own too
                reserved_bytes: 120,
                pending_uploads: 50,
                reported_used: Some(900),
                reported_at_ms: Some(42),
                reported_source: "none".to_owned(),
                reserve_floor: 100,
            },
            // a member with no capacity row and nothing promised
            MemberCapacityRow {
                member_id: "r2".to_owned(),
                indexed_used: 0,
                reserved_bytes: 0,
                pending_uploads: 0,
                reported_used: None,
                reported_at_ms: None,
                reported_source: "none".to_owned(),
                reserve_floor: 0,
            },
        ]
    );
}

#[test]
fn reconcile_reports_drift_and_a_clean_catalog_reports_none() {
    let dir = TestDir::new("fed-ledger-reconcile");
    let path = dir.join("catalog.db");
    let catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
    add_member(&path, "aws");
    add_member(&path, "r2");
    // two copies on the same member: the size the member reported, else the object's
    add_copy(&path, "a.bin", 100, "aws", None);
    add_copy(&path, "b.bin", 300, "aws", Some(280));

    // the objects side did its job: every location insert moved the number
    catalog.adjust_indexed("aws", 100).unwrap();
    catalog.adjust_indexed("aws", 280).unwrap();

    let report = catalog.reconcile().unwrap();
    assert!(report.is_clean());
    assert_eq!(report.drifted().count(), 0);
    assert_eq!(
        report.members,
        vec![MemberReconciliation {
            member_id: "aws".to_owned(),
            stored: 380,
            derived: 380,
            drift: 0,
        }]
    );

    // somebody clamped instead of refusing, and a second member kept a number for
    // rows that are gone
    set_capacity(&path, "aws", 100, None, 0);
    set_capacity(&path, "r2", 500, None, 0);

    let report = catalog.reconcile().unwrap();
    assert!(!report.is_clean());
    assert_eq!(report.drifted().count(), 2);
    assert_eq!(
        report.members,
        vec![
            MemberReconciliation {
                member_id: "aws".to_owned(),
                stored: 100,
                derived: 380,
                drift: 280,
            },
            MemberReconciliation {
                member_id: "r2".to_owned(),
                stored: 500,
                derived: 0,
                drift: -500,
            },
        ]
    );
}

#[test]
fn a_claim_on_a_member_this_catalog_does_not_hold_is_refused_by_name() {
    let dir = TestDir::new("fed-ledger-unknown");
    let path = dir.join("catalog.db");
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();

    let refused = catalog
        .reserve(claim("nowhere", "a.bin", 1), MemberLimit::of(1_000), NOW)
        .unwrap_err();
    match refused {
        LedgerError::UnknownMember { member } => assert_eq!(member, "nowhere"),
        other => panic!("expected UnknownMember, got {other:?}"),
    }
}

#[test]
fn a_reservation_id_from_outside_has_to_be_a_uuid4() {
    assert!(ReservationId::parse("6f9619ff-8b86-4d01-b42d-00cf4fc964ff").is_ok());
    let refused = ReservationId::parse("not-an-id").unwrap_err();
    match refused {
        LedgerError::Catalog(s3drive_catalog::federation::FederationError::InvalidKey {
            field,
            ..
        }) => assert_eq!(field, "reservation id"),
        other => panic!("expected InvalidKey, got {other:?}"),
    }
    // a v1 uuid is not one this catalog writes
    assert!(ReservationId::parse("6f9619ff-8b86-1d01-b42d-00cf4fc964ff").is_err());
}

#[test]
fn thirty_two_writers_on_one_member_never_exceed_the_limit() {
    const WRITERS: usize = 32;
    const SLICE: u64 = 125; // an eighth of the member's thousand bytes
    const TOTAL: u64 = 1_000;

    let dir = TestDir::new("fed-ledger-race");
    let path = dir.join("catalog.db");
    let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
    add_member(&path, "aws");

    // one connection per writer, the way two processes (a mount and a CLI) would
    // hold two; opened here so the race is the reservation, not the file creation
    let mut catalogs: Vec<PoolCatalog> = (0..WRITERS)
        .map(|_| PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap())
        .collect();
    let barrier = Arc::new(Barrier::new(WRITERS));

    let handles: Vec<_> = (0..WRITERS)
        .map(|index| {
            let mut catalog = catalogs.pop().unwrap();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                let key = format!("w{index}.bin");
                barrier.wait();
                reserve_with_retry(
                    &mut catalog,
                    claim("aws", &key, SLICE),
                    MemberLimit::of(TOTAL),
                    NOW,
                )
            })
        })
        .collect();

    let mut taken = 0_u32;
    let mut refused = 0_u32;
    for handle in handles {
        match handle.join().unwrap() {
            Ok(_) => taken += 1,
            Err(LedgerError::NoRoom { member, need, free }) => {
                assert_eq!(member, "aws");
                assert_eq!(need, SLICE);
                // the member is exactly full, never overdrawn
                assert_eq!(free, 0);
                refused += 1;
            }
            Err(other) => panic!("unexpected failure: {other:?}"),
        }
    }
    assert_eq!(taken, 8);
    assert_eq!(refused, WRITERS as u32 - 8);

    // the claims that succeeded are the limit exactly, and not one byte more
    let capacities = catalog.member_capacities().unwrap();
    assert_eq!(capacities[0].reserved_bytes, u64::from(taken) * SLICE);
    assert_eq!(capacities[0].reserved_bytes, TOTAL);

    let refused = catalog
        .reserve(claim("aws", "late.bin", 1), MemberLimit::of(TOTAL), NOW)
        .unwrap_err();
    assert!(matches!(refused, LedgerError::NoRoom { free: 0, .. }));
}
