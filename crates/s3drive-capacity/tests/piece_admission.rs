//! Piece admission: one piece of one chunk landing on one member (or anywhere).
//!
//! A piece is the unit the ledger and the member both see — one raw object or
//! one EC shard. The arithmetic is the crate's existing `free_of`; what this
//! suite pins is that a piece question gets the same answer an object question
//! would, with the piece's own size and the reserves, floors and reservations
//! already in the member's numbers.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_capacity::{
    Admission, CapacityError, CapacityPolicy, CapacityView, MemberCapacity, PoolLimits, PoolMember,
    Reservation, ReservationBook, ReservationKind, admit_piece, free_of,
};
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle};

fn id(raw: &str) -> MemberId {
    MemberId::new(raw).unwrap()
}

fn member(raw: &str, limit: Option<u64>, used: u64) -> PoolMember {
    let mut capacity = MemberCapacity::new(id(raw));
    capacity.limit = limit;
    capacity.indexed_used = used;
    PoolMember::new(capacity, MemberHealth::Healthy, MemberLifecycle::Attached)
}

fn view(limits: PoolLimits, members: Vec<PoolMember>) -> CapacityView {
    CapacityView::new(limits, members)
}

#[test]
fn a_named_member_with_room_admits_the_exact_piece_bytes() {
    let v = view(PoolLimits::default(), vec![member("a", Some(1_000), 100)]);
    assert_eq!(
        admit_piece(&v, Some(&id("a")), 900).unwrap(),
        Admission {
            member: id("a"),
            bytes: 900
        }
    );
}

#[test]
fn a_piece_that_does_not_fit_is_refused_with_the_numbers() {
    let v = view(PoolLimits::default(), vec![member("a", Some(1_000), 100)]);
    assert_eq!(
        admit_piece(&v, Some(&id("a")), 901),
        Err(CapacityError::NoRoom {
            member: id("a"),
            need: 901,
            free: 900
        })
    );
}

#[test]
fn a_zero_byte_piece_is_refused_before_any_room_check() {
    let v = view(PoolLimits::default(), vec![member("a", Some(1_000), 0)]);
    assert_eq!(
        admit_piece(&v, Some(&id("a")), 0),
        Err(CapacityError::EmptyPiece)
    );
    assert_eq!(
        admit_piece(&v, None, 0),
        Err(CapacityError::EmptyPiece),
        "nowhere is a piece of nothing stored"
    );
}

#[test]
fn the_pool_reserve_and_the_member_floor_both_hold_back_space() {
    let mut a = member("a", Some(10_000), 1_000);
    a.capacity.reserve_floor = 2_000;
    let limits = PoolLimits::default().with_reserve(500);
    let v = view(limits, vec![a]);
    // 10_000 - 1_000 used - 2_000 floor = 7_000; the pool floor of 500 loses
    let free = free_of(&v.member(&id("a")).unwrap().capacity, v.limits());
    assert_eq!(free, 7_000);
    assert!(admit_piece(&v, Some(&id("a")), 7_000).is_ok());
    assert!(matches!(
        admit_piece(&v, Some(&id("a")), 7_001),
        Err(CapacityError::NoRoom { free: 7_000, .. })
    ));
}

#[test]
fn reservations_and_pending_parts_eat_a_pieces_room() {
    let mut a = member("a", Some(1_000), 0);
    a.capacity.reserved = 300;
    a.capacity.pending_uploads = 200;
    let v = view(PoolLimits::default(), vec![a]);
    assert!(admit_piece(&v, Some(&id("a")), 500).is_ok());
    assert_eq!(
        admit_piece(&v, Some(&id("a")), 501),
        Err(CapacityError::NoRoom {
            member: id("a"),
            need: 501,
            free: 500
        })
    );
}

#[test]
fn an_admitted_piece_then_reserved_agrees_with_free_of() {
    let base = member("a", Some(10_000), 1_000);
    let limits = PoolLimits::default().with_reserve(500);
    let v = view(limits.clone(), vec![base.clone()]);
    let admitted = admit_piece(&v, Some(&id("a")), 4_000).unwrap();
    assert_eq!(admitted.bytes, 4_000);

    let free_before = free_of(&base.capacity, &limits);
    let book = ReservationBook::new(&[Reservation::new(id("a"), 4_000, ReservationKind::Put, 1)]);
    let after = book.apply(&base.capacity);
    let free_after = free_of(&after, &limits);
    assert_eq!(free_after, free_before - 4_000);
    assert!(book.check(&base.capacity, &limits, 4_000).is_ok());
    assert!(book.check(&base.capacity, &limits, free_after + 1).is_err());

    // the same reservation, as the next admission sees it
    let v_after = view(
        limits,
        vec![PoolMember::new(after, base.health, base.lifecycle)],
    );
    let next = admit_piece(&v_after, Some(&id("a")), free_after + 1);
    assert!(matches!(next, Err(CapacityError::NoRoom { free, .. }) if free == free_after));
}

#[test]
fn quota_provider_and_virtual_modes_all_answer_a_piece() {
    let mut a = member("a", None, 100);
    a.capacity.provider_total = Some(2_000);

    let quota = CapacityView::new(
        PoolLimits::new(CapacityPolicy::quota()),
        vec![PoolMember::new(
            MemberCapacity {
                limit: Some(1_000),
                ..a.capacity.clone()
            },
            a.health,
            a.lifecycle,
        )],
    );
    assert!(admit_piece(&quota, None, 900).is_ok());
    assert!(matches!(
        admit_piece(&quota, None, 901),
        Err(CapacityError::AllMembersFull)
    ));

    let provider = view(PoolLimits::new(CapacityPolicy::provider()), vec![a.clone()]);
    assert!(admit_piece(&provider, None, 1_900).is_ok());
    assert!(admit_piece(&provider, None, 1_901).is_err());

    let virtual_pool = view(
        PoolLimits::new(CapacityPolicy::virtual_with_limit(5_000)),
        vec![PoolMember::new(
            MemberCapacity {
                limit: None,
                provider_total: None,
                ..a.capacity.clone()
            },
            a.health,
            a.lifecycle,
        )],
    );
    assert!(admit_piece(&virtual_pool, None, 4_900).is_ok());
    assert!(admit_piece(&virtual_pool, None, 4_901).is_err());
}

#[test]
fn the_piece_ceiling_is_the_pools_object_ceiling() {
    // EC shards are smaller than the chunk: a shard that fits is admitted even
    // when the whole chunk would not be.
    let limits = PoolLimits::default().with_max_object_bytes(100);
    let v = view(limits, vec![member("a", Some(10_000), 0)]);
    assert!(admit_piece(&v, Some(&id("a")), 100).is_ok());
    assert_eq!(
        admit_piece(&v, Some(&id("a")), 101),
        Err(CapacityError::ObjectTooLarge {
            bytes: 101,
            max_object_bytes: 100
        })
    );
}

#[test]
fn an_offline_full_or_draining_member_is_refused_by_name() {
    let limits = PoolLimits::default();

    let mut offline = member("a", Some(1_000), 0);
    offline.health = MemberHealth::Offline;
    let v = view(limits.clone(), vec![offline]);
    assert_eq!(
        admit_piece(&v, Some(&id("a")), 1),
        Err(CapacityError::MemberOffline(id("a")))
    );

    let mut full = member("a", Some(1_000), 0);
    full.health = MemberHealth::Full;
    let v = view(limits.clone(), vec![full]);
    assert!(matches!(
        admit_piece(&v, Some(&id("a")), 1),
        Err(CapacityError::MemberNotEligible {
            health: MemberHealth::Full,
            ..
        })
    ));

    let mut draining = member("a", Some(1_000), 0);
    draining.lifecycle = MemberLifecycle::Draining;
    let v = view(limits, vec![draining]);
    assert!(matches!(
        admit_piece(&v, Some(&id("a")), 1),
        Err(CapacityError::MemberNotEligible { .. })
    ));
}

#[test]
fn an_unknown_member_and_a_member_without_a_total_keep_their_own_refusals() {
    let v = view(
        PoolLimits::default(),
        vec![member("a", Some(1_000), 0), member("b", None, 0)],
    );
    assert_eq!(
        admit_piece(&v, Some(&id("gone")), 1),
        Err(CapacityError::UnknownMember(id("gone")))
    );
    assert_eq!(
        admit_piece(&v, Some(&id("b")), 1),
        Err(CapacityError::NoLimitDeclared { member: id("b") })
    );
}

#[test]
fn anywhere_takes_the_first_eligible_member_that_fits_the_piece() {
    let mut offline = member("off", Some(1_000), 0);
    offline.health = MemberHealth::Offline;
    let v = view(
        PoolLimits::default(),
        vec![
            offline,
            member("tight", Some(100), 100),
            member("b", Some(1_000), 0),
        ],
    );
    assert_eq!(
        admit_piece(&v, None, 500).unwrap(),
        Admission {
            member: id("b"),
            bytes: 500
        }
    );
    assert_eq!(
        admit_piece(&v, None, 1_001),
        Err(CapacityError::AllMembersFull)
    );
}

#[test]
fn the_view_exposes_the_four_numbers_through_pool_totals() {
    let v = view(
        PoolLimits::default(),
        vec![member("a", Some(1_000), 100), member("b", Some(2_000), 400)],
    );
    let totals = v.totals(42).unwrap();
    assert_eq!(totals.total, Some(3_000));
    assert_eq!(totals.used, 500);
    assert_eq!(totals.free, 2_500);
}

#[test]
fn extremes_saturate_instead_of_panicking() {
    let mut a = member("max", Some(u64::MAX), u64::MAX - 10);
    a.capacity.reserved = u64::MAX;
    let v = view(PoolLimits::default(), vec![a]);
    assert!(matches!(
        admit_piece(&v, Some(&id("max")), 1),
        Err(CapacityError::NoRoom { free: 0, .. })
    ));
    assert!(matches!(
        admit_piece(&v, None, u64::MAX),
        Err(CapacityError::AllMembersFull)
    ));
}
