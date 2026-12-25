//! Property tests for the one thing this crate must never get wrong: the four
//! numbers add up, and an admission never promises more than `free` says.
//!
//! The design states the invariant as `used + reserved + free <= total`. Written
//! with saturating arithmetic that literal form cannot hold for an overcommitted
//! member — when `used + reserved` already exceeds `total`, `free` is clamped to
//! zero and the saturating sum is the overcommit, which is greater than `total`.
//! What is pinned here is the exact statement that does hold for every input:
//!
//! - `free <= total`;
//! - if `used + reserved + reserve <= total`, then `used + reserved + reserve +
//!   free == total` exactly — the pool covers the whole gap, never less;
//! - otherwise `free == 0` — the only honest figure for a member that is already
//!   over its limit.
//!
//! Inputs include `u64::MAX` in every field on purpose: that is where a wrapping
//! subtraction would turn a full member into an empty one.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use proptest::prelude::*;
use s3drive_capacity::{
    AdmissionRequest, CapacityMode, CapacityPolicy, MemberCapacity, PoolLimits, PoolMember,
    ReportedUsage, Reservation, ReservationBook, ReservationKind, UsageSource, admit,
    claimed_bytes, free_of, member_total, pool_totals,
};
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle};

fn arb_mode() -> impl Strategy<Value = CapacityMode> {
    prop_oneof![
        Just(CapacityMode::Quota),
        Just(CapacityMode::Provider),
        Just(CapacityMode::Virtual),
    ]
}

/// Limits that pass the structural checks, so a property about the arithmetic is
/// not silently measuring a refusal. `allow_overcommit` is on here: whether a
/// claim above the declared sum is allowed is the table test's business.
fn arb_limits() -> impl Strategy<Value = PoolLimits> {
    (
        arb_mode(),
        1u64..=u64::MAX,
        any::<u64>(),
        prop::option::of(any::<u64>()),
    )
        .prop_map(|(mode, claim, reserve, max_object_bytes)| {
            let policy = CapacityPolicy {
                mode,
                limit: match mode {
                    CapacityMode::Virtual => Some(claim),
                    _ => None,
                },
                allow_overcommit: true,
            };
            PoolLimits {
                policy,
                reserve,
                max_object_bytes,
            }
        })
}

fn arb_capacity(index: u8) -> impl Strategy<Value = MemberCapacity> {
    (
        prop::option::of(any::<u64>()),
        prop::option::of(any::<u64>()),
        any::<u64>(),
        any::<u64>(),
        any::<u64>(),
        any::<u64>(),
        prop::option::of(any::<u64>()),
    )
        .prop_map(
            move |(limit, provider_total, indexed, reserved, pending, floor, reported)| {
                let mut capacity = MemberCapacity::new(MemberId::new(format!("m{index}")).unwrap());
                capacity.limit = limit;
                capacity.provider_total = provider_total;
                capacity.indexed_used = indexed;
                capacity.reserved = reserved;
                capacity.pending_uploads = pending;
                capacity.reserve_floor = floor;
                capacity.reported_usage = reported.map(|value| ReportedUsage {
                    value,
                    source: UsageSource::ProviderMetrics,
                    at_ms: 0,
                });
                capacity
            },
        )
}

fn arb_health() -> impl Strategy<Value = MemberHealth> {
    prop_oneof![
        Just(MemberHealth::Healthy),
        Just(MemberHealth::Degraded),
        Just(MemberHealth::Offline),
        Just(MemberHealth::ReadOnly),
        Just(MemberHealth::Full),
    ]
}

fn arb_lifecycle() -> impl Strategy<Value = MemberLifecycle> {
    prop_oneof![
        Just(MemberLifecycle::Attached),
        Just(MemberLifecycle::Draining),
        Just(MemberLifecycle::Migrating),
        Just(MemberLifecycle::Verifying),
        Just(MemberLifecycle::Detached),
    ]
}

fn arb_pool_member() -> impl Strategy<Value = PoolMember> {
    (arb_capacity(1), arb_health(), arb_lifecycle())
        .prop_map(|(capacity, health, lifecycle)| PoolMember::new(capacity, health, lifecycle))
}

proptest! {
    /// The four numbers add up, for every member shape in every mode.
    #[test]
    fn the_ledger_adds_up(member in arb_capacity(0), limits in arb_limits()) {
        let Some(total) = member_total(&member, &limits) else {
            prop_assert_eq!(free_of(&member, &limits), 0, "no total means no free figure");
            return Ok(());
        };
        let claimed = claimed_bytes(&member, &limits);
        let free = free_of(&member, &limits);

        prop_assert!(free <= total, "free {free} exceeds total {total}");
        if claimed <= total {
            prop_assert_eq!(
                claimed + free,
                total,
                "used + reserved + reserve + free must cover the total exactly"
            );
        } else {
            prop_assert_eq!(free, 0, "an overcommitted member has no free space");
        }
    }

    /// Free space never exceeds the limit, whatever the provider claims.
    #[test]
    fn free_never_exceeds_the_limit(member in arb_capacity(0), limits in arb_limits()) {
        if let Some(total) = member_total(&member, &limits) {
            prop_assert!(free_of(&member, &limits) <= total);
        }
    }

    /// `u64::MAX` everywhere is a shape, not a crash.
    #[test]
    fn extremes_saturate_instead_of_panicking(limits in arb_limits(), health in arb_health(), lifecycle in arb_lifecycle()) {
        let mut member = MemberCapacity::new(MemberId::new("max").unwrap());
        member.limit = Some(u64::MAX);
        member.provider_total = Some(u64::MAX);
        member.indexed_used = u64::MAX;
        member.reserved = u64::MAX;
        member.pending_uploads = u64::MAX;
        member.reserve_floor = u64::MAX;
        member.reported_usage = Some(ReportedUsage { value: u64::MAX, source: UsageSource::ProviderMetrics, at_ms: u64::MAX });

        let free = free_of(&member, &limits);
        prop_assert_eq!(free, 0);
        let _ = claimed_bytes(&member, &limits);
        let _ = s3drive_capacity::capacity_info(&member, &limits, u64::MAX);
        let _ = pool_totals(&limits, &[PoolMember::new(member.clone(), health, lifecycle)], u64::MAX);
    }

    /// An admission is only ever granted when the free figure it reports covers
    /// the request. This is the promise a caller reads `Ok` as.
    #[test]
    fn admit_never_promises_more_than_free(
        member in arb_capacity(0),
        limits in arb_limits(),
        health in arb_health(),
        lifecycle in arb_lifecycle(),
        bytes in any::<u64>(),
    ) {
        let id = member.id.clone();
        let pool_member = PoolMember::new(member, health, lifecycle);
        let request = AdmissionRequest {
            limits: &limits,
            members: std::slice::from_ref(&pool_member),
            target: Some(&id),
            bytes,
        };
        if let Ok(admission) = admit(&request) {
            let free = free_of(&pool_member.capacity, &limits);
            prop_assert_eq!(&admission.member, &id);
            prop_assert_eq!(admission.bytes, bytes);
            prop_assert!(
                bytes <= free,
                "admitted {bytes} bytes with only {free} free"
            );
        }
    }

    /// The same promise for the "anywhere" question: whichever member the pool
    /// names has room for what was admitted.
    #[test]
    fn admit_anywhere_names_a_member_with_room(
        members in prop::collection::vec(arb_pool_member(), 0..4),
        limits in arb_limits(),
        bytes in any::<u64>(),
    ) {
        let request = AdmissionRequest {
            limits: &limits,
            members: &members,
            target: None,
            bytes,
        };
        if let Ok(admission) = admit(&request) {
            let chosen = members
                .iter()
                .find(|member| member.capacity.id == admission.member)
                .expect("an admitted member is one of the candidates");
            let free = free_of(&chosen.capacity, &limits);
            prop_assert!(
                bytes <= free,
                "admitted {bytes} bytes to {} with only {free} free",
                admission.member
            );
        }
    }

    /// A pool never advertises more free space than it claims to have, and never
    /// more reachable bytes than its total.
    #[test]
    fn pool_totals_stay_inside_the_claim(
        members in prop::collection::vec(arb_pool_member(), 0..4),
        limits in arb_limits(),
        now_ms in any::<u64>(),
    ) {
        let Ok(totals) = pool_totals(&limits, &members, now_ms) else {
            return Ok(());
        };
        if let Some(total) = totals.total {
            prop_assert!(totals.free <= total, "free {} exceeds total {total}", totals.free);
            prop_assert!(totals.reachable_bytes <= total);
        }
    }

    /// The reservation book is the sum of its rows, and its verdict is exactly
    /// the free figure of the member it produced.
    #[test]
    fn the_reservation_view_agrees_with_the_arithmetic(
        rows in prop::collection::vec(
            (0u8..3, any::<u64>(), prop_oneof![
                Just(ReservationKind::Put),
                Just(ReservationKind::Multipart),
                Just(ReservationKind::Move),
                Just(ReservationKind::Repair),
            ]),
            0..6,
        ),
        member in arb_capacity(0),
        limits in arb_limits(),
        bytes in any::<u64>(),
    ) {
        let reservations: Vec<Reservation> = rows
            .into_iter()
            .map(|(slot, bytes, kind)| {
                let id = if slot == 0 {
                    member.id.clone()
                } else {
                    MemberId::new(format!("other{slot}")).unwrap()
                };
                Reservation::new(id, bytes, kind, 0)
            })
            .collect();
        let book = ReservationBook::new(&reservations);

        // independent oracle: group the rows by hand, without calling back into
        // the book, so a bug in the book cannot agree with itself
        let (plain, pending) = reservations
            .iter()
            .filter(|row| row.member == member.id)
            .fold((0u64, 0u64), |(plain, pending), row| {
                if row.kind.is_pending_upload() {
                    (plain, pending.saturating_add(row.bytes))
                } else {
                    (plain.saturating_add(row.bytes), pending)
                }
            });

        let applied = book.apply(&member);
        prop_assert_eq!(applied.reserved, plain);
        prop_assert_eq!(applied.pending_uploads, pending);
        prop_assert_eq!(applied.reserved_total(), plain.saturating_add(pending));
        prop_assert_eq!(
            book.reserved_bytes(&member.id),
            plain.saturating_add(pending)
        );

        let verdict = book.check(&member, &limits, bytes);
        let free = free_of(&applied, &limits);
        prop_assert_eq!(verdict.is_ok(), bytes <= free);
    }
}
