//! Property tests for the chunk and piece arithmetic.
//!
//! Three families of invariants live here:
//!
//! - a piece admission never promises more than `free_of` says, and reserving
//!   the admitted bytes moves free by exactly that many bytes — the same `free_of`
//!   is the oracle, never a second formula;
//! - a footprint never stores less than the content, its pieces sum to `stored`,
//!   EC overhead is at least 1.5x with only rounding slack above it, and the
//!   chunk ceiling refuses absurd sizes instead of panicking;
//! - usage sums saturate and keep `physical = data + parity >= unique`, and the
//!   allocation factor is bounded by free, monotone, exact against a u128
//!   oracle, and zero when the protection lacks domains.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use proptest::prelude::*;
use s3drive_capacity::{
    CapacityError, CapacityMode, CapacityPolicy, CapacityView, ChunkEncoding, ChunkUsage,
    ChunkUsageRow, MemberCapacity, PoolLimits, PoolMember, Protection, ReportedUsage, Reservation,
    ReservationBook, ReservationKind, UsageSource, admit_piece, allocation_of,
    allocation_of_with_domains, footprint, free_alloc, free_of, protection_footprint,
    shard_size_for, total_alloc, usage_of,
};
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle};

fn arb_protection() -> impl Strategy<Value = Protection> {
    prop_oneof![
        Just(Protection::Single),
        Just(Protection::Mirror2),
        Just(Protection::Ec42),
    ]
}

fn arb_encoding() -> impl Strategy<Value = ChunkEncoding> {
    prop_oneof![Just(ChunkEncoding::Raw), Just(ChunkEncoding::Ec42)]
}

fn arb_mode() -> impl Strategy<Value = CapacityMode> {
    prop_oneof![
        Just(CapacityMode::Quota),
        Just(CapacityMode::Provider),
        Just(CapacityMode::Virtual),
    ]
}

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

fn arb_usage_row() -> impl Strategy<Value = ChunkUsageRow> {
    prop_oneof![
        any::<u64>().prop_map(ChunkUsageRow::file),
        (any::<u64>(), arb_encoding(), 1u8..=2)
            .prop_map(|(size, encoding, copies)| ChunkUsageRow::chunk(size, encoding, copies)),
    ]
}

/// Independent reference for `allocation_of`, in u128 so it cannot overflow:
/// `single = free`, `mirror-2 = free/2`, `ec-4-2 = floor(4*free/6)`.
fn reference_allocation(free: u64, protection: Protection) -> u64 {
    let free = u128::from(free);
    let value = match protection {
        Protection::Single => free,
        Protection::Mirror2 => free / 2,
        Protection::Ec42 => free * 4 / 6,
    };
    u64::try_from(value).expect("the result is never above free")
}

proptest! {
    /// A piece admission only succeeds when the same `free_of` the rest of the
    /// crate uses covers the bytes; a room refusal carries exactly that figure.
    #[test]
    fn a_piece_is_admitted_only_within_free(
        member in arb_capacity(0),
        limits in arb_limits(),
        health in arb_health(),
        lifecycle in arb_lifecycle(),
        bytes in any::<u64>(),
    ) {
        let id = member.id.clone();
        let pool_member = PoolMember::new(member, health, lifecycle);
        let view = CapacityView::new(limits.clone(), vec![pool_member.clone()]);
        let free = free_of(&pool_member.capacity, &limits);

        match admit_piece(&view, Some(&id), bytes) {
            Ok(admission) => {
                prop_assert!(bytes > 0, "an empty piece is never admitted");
                prop_assert_eq!(&admission.member, &id);
                prop_assert_eq!(admission.bytes, bytes);
                prop_assert!(bytes <= free, "admitted {bytes} with only {free} free");
            }
            Err(CapacityError::EmptyPiece) => prop_assert_eq!(bytes, 0),
            Err(CapacityError::NoRoom { free: reported, .. }) => {
                prop_assert_eq!(reported, free);
                prop_assert!(bytes > free);
            }
            Err(CapacityError::ObjectTooLarge { .. }) => {
                let max = limits.max_object_bytes.unwrap_or(u64::MAX);
                prop_assert!(bytes > max);
            }
            Err(_) => {}
        }
    }

    /// Anywhere admission names a member whose own `free_of` covers the piece.
    #[test]
    fn an_anywhere_piece_admission_picks_a_member_with_room(
        members in prop::collection::vec(
            (arb_capacity(1), arb_health(), arb_lifecycle())
                .prop_map(|(capacity, health, lifecycle)| PoolMember::new(capacity, health, lifecycle)),
            0..4,
        ),
        limits in arb_limits(),
        bytes in any::<u64>(),
    ) {
        let view = CapacityView::new(limits.clone(), members.clone());
        if let Ok(admission) = admit_piece(&view, None, bytes) {
            let chosen = members
                .iter()
                .find(|member| member.capacity.id == admission.member)
                .expect("the admitted member is one of the view's members");
            let free = free_of(&chosen.capacity, &limits);
            prop_assert!(bytes <= free);
        }
    }

    /// `admit` then `reserve` agrees with `free_of`: reserving the admitted
    /// bytes leaves exactly `free_before - bytes`, and one more byte is refused.
    #[test]
    fn an_admitted_piece_reserved_moves_free_by_exactly_bytes(
        member in arb_capacity(0),
        limits in arb_limits(),
        health in arb_health(),
        lifecycle in arb_lifecycle(),
        bytes in 1u64..=u64::MAX,
    ) {
        let id = member.id.clone();
        let pool_member = PoolMember::new(member.clone(), health, lifecycle);
        let view = CapacityView::new(limits.clone(), vec![pool_member]);
        if admit_piece(&view, Some(&id), bytes).is_err() {
            return Ok(());
        }
        let free_before = free_of(&member, &limits);

        // model the member's existing holds as reservation rows too, so the
        // book is the full picture and not just the new claim
        let mut rows = vec![
            Reservation::new(id.clone(), member.reserved, ReservationKind::Put, 0),
            Reservation::new(id.clone(), member.pending_uploads, ReservationKind::Multipart, 0),
            Reservation::new(id.clone(), bytes, ReservationKind::Put, 1),
        ];
        if member.reserved == 0 && member.pending_uploads == 0 {
            rows.remove(0);
            rows.remove(0);
        }
        let book = ReservationBook::new(&rows);
        let reserved = book.apply(&member);
        let free_after = free_of(&reserved, &limits);

        prop_assert_eq!(free_after, free_before - bytes);
        prop_assert!(free_after <= free_before);

        let after_view = CapacityView::new(
            limits.clone(),
            vec![PoolMember::new(reserved, health, lifecycle)],
        );
        prop_assert!(admit_piece(&after_view, Some(&id), free_after.saturating_add(1)).is_err());
    }

    /// The footprint arithmetic for every legal chunk length and protection.
    #[test]
    fn footprint_adds_up_and_never_stores_less_than_the_content(
        content in 0u64..=s3drive_capacity::MAX_CHUNK_BYTES,
        protection in arb_protection(),
    ) {
        let f = footprint(content, protection).unwrap();
        prop_assert_eq!(f.logical, content);
        prop_assert!(f.stored >= content);
        prop_assert_eq!(f.stored, f.data_stored + f.parity_stored);
        prop_assert_eq!(f.overhead, f.stored - content);
        prop_assert_eq!(f.piece_count(), protection.pieces());
        prop_assert_eq!(f.piece_sizes().len(), usize::from(protection.pieces()));
        prop_assert_eq!(f.piece_sizes().iter().sum::<u64>(), f.stored);
        prop_assert_eq!(protection_footprint(content, protection).unwrap(), f.stored);

        match protection {
            Protection::Single => {
                prop_assert_eq!(f.stored, content);
                prop_assert_eq!(f.overhead, 0);
                prop_assert_eq!(f.shard_size, None);
            }
            Protection::Mirror2 => {
                prop_assert_eq!(f.stored, content * 2);
                prop_assert_eq!(f.overhead, content);
                prop_assert_eq!(f.shard_size, None);
            }
            Protection::Ec42 => {
                let shard = u64::from(shard_size_for(content));
                prop_assert_eq!(f.shard_size, Some(shard as u32));
                prop_assert_eq!(f.stored, shard * 6);
                prop_assert_eq!(f.data_stored, shard * 4);
                prop_assert_eq!(f.parity_stored, shard * 2);
                // at least 1.5x, and at most 1.5x plus the even-rounding slack
                prop_assert!(f.stored * 2 >= content * 3);
                prop_assert!(f.stored * 2 <= content * 3 + 21);
                if content % 8 == 0 {
                    prop_assert_eq!(f.stored * 2, content * 3, "aligned content is exactly 1.5x");
                }
            }
        }
    }

    /// The shard size is `ceil(len/4)` rounded up to even for every legal chunk.
    #[test]
    fn shard_size_matches_the_even_rounding_formula(
        content in 0u64..=s3drive_capacity::MAX_CHUNK_BYTES,
    ) {
        let quarter = content.div_ceil(4);
        let expected = quarter + (quarter & 1);
        prop_assert_eq!(u64::from(shard_size_for(content)), expected);
    }

    /// Anything over the chunk ceiling is a typed refusal, never a panic or wrap.
    #[test]
    fn a_chunk_over_the_ceiling_is_refused(
        excess in 1u64..=u64::MAX.saturating_sub(s3drive_capacity::MAX_CHUNK_BYTES),
        protection in arb_protection(),
    ) {
        let bytes = s3drive_capacity::MAX_CHUNK_BYTES.saturating_add(excess);
        if bytes > s3drive_capacity::MAX_CHUNK_BYTES {
            prop_assert_eq!(
                footprint(bytes, protection),
                Err(CapacityError::ChunkTooLarge {
                    bytes,
                    limit: s3drive_capacity::MAX_CHUNK_BYTES
                })
            );
            prop_assert!(protection_footprint(bytes, protection).is_err());
        }
    }

    /// Usage sums saturate, keep their invariants and agree with a u128 oracle.
    #[test]
    fn usage_sums_agree_with_an_independent_oracle(rows in prop::collection::vec(arb_usage_row(), 0..20)) {
        let usage = usage_of(rows.iter().copied());

        let mut logical = 0u64;
        let mut unique = 0u64;
        let mut data: u128 = 0;
        let mut parity: u128 = 0;
        for row in &rows {
            match *row {
                ChunkUsageRow::File { size } => logical = logical.saturating_add(size),
                ChunkUsageRow::Chunk { size, encoding, copies } => {
                    unique = unique.saturating_add(size);
                    match encoding {
                        ChunkEncoding::Raw => data += u128::from(size) * u128::from(copies),
                        ChunkEncoding::Ec42 => {
                            let quarter = u128::from(size).div_ceil(4);
                            let shard = quarter + (quarter & 1);
                            data += shard * 4;
                            parity += shard * 2;
                        }
                    }
                }
            }
        }
        let clamp = |value: u128| u64::try_from(value).unwrap_or(u64::MAX);
        let expected = ChunkUsage {
            logical,
            unique,
            data_stored: clamp(data),
            parity_stored: clamp(parity),
            physical: clamp(data + parity),
        };
        prop_assert_eq!(usage, expected);
        prop_assert_eq!(usage.physical, usage.data_stored.saturating_add(usage.parity_stored));
        prop_assert!(usage.physical >= usage.unique);
        prop_assert!(usage.data_stored >= usage.unique);
    }

    /// Allocation is bounded, monotone, exact against u128 and domain-guarded.
    #[test]
    fn allocation_is_bounded_monotone_and_exact(
        free in any::<u64>(),
        extra in any::<u64>(),
        protection in arb_protection(),
        domains in 0usize..=8,
    ) {
        let allocated = allocation_of(free, protection);
        prop_assert!(allocated <= free);
        prop_assert_eq!(allocated, reference_allocation(free, protection));
        prop_assert_eq!(free_alloc(free, protection), allocated);
        prop_assert_eq!(total_alloc(Some(free), protection), allocated);
        prop_assert_eq!(total_alloc(None, protection), 0);
        prop_assert!(allocated <= allocation_of(free.saturating_add(extra), protection));

        let guarded = allocation_of_with_domains(free, protection, domains);
        if domains < usize::from(protection.required_domains()) {
            prop_assert_eq!(guarded, 0);
        } else {
            prop_assert_eq!(guarded, allocated);
        }
    }

    /// `free_of` still saturates for a view's member numbers (the one formula).
    #[test]
    fn free_of_stays_bounded_and_saturating(
        member in arb_capacity(0),
        limits in arb_limits(),
    ) {
        let free = free_of(&member, &limits);
        if let Some(total) = s3drive_capacity::member_total(&member, &limits) {
            prop_assert!(free <= total);
        } else {
            prop_assert_eq!(free, 0);
        }
    }
}
