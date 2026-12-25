//! What the four numbers cost over a pool of `N` members.
//!
//! Capacity is pure arithmetic — no I/O, no clock, no async — but it runs on the
//! hot paths a user feels: every write asks admission for room, and
//! `pool status` / the volume's free-space number ask for the totals. The costs
//! are different shapes, which is why all three are here:
//!
//! - [`free_of`] is O(1) per member, so the number to watch is the **sum over the
//!   pool** (that is what a status line does) — it should grow with `N`;
//! - [`pool_totals`] is one pass over the rows and the place a second per-member
//!   formula would show up as a factor;
//! - [`admit`] is the write path's question, and it walks the write-eligible
//!   members once.
//!
//! Input shape, pinned: `N` healthy, attached members with a 1 TiB ceiling and
//! `indexed_used` stepping by 1 MiB, so every member has room and every `free`
//! differs. No reservations and no reported usage: the arithmetic must not
//! depend on either being present.
//!
//! What a regression costs a user: a formula copy that went quadratic, or an
//! allocation per member, turns `Free` (the number Windows shows) into a stall on
//! every metadata refresh, and turns admission into a per-write cost that grows
//! with the pool.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use s3drive_capacity::{
    AdmissionRequest, CapacityPolicy, MemberCapacity, PoolLimits, PoolMember, admit, free_of,
    pool_totals,
};
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle};

const SIZES: [usize; 3] = [10, 100, 1_000];

const NOW: u64 = 2_000;

/// One mebibyte, the object size every `admit` here asks for.
const OBJECT: u64 = 1 << 20;

fn members(n: usize) -> Vec<PoolMember> {
    (0..n)
        .map(|index| {
            let capacity = MemberCapacity {
                limit: Some(1 << 40),
                // 0, 1, 2, ... MiB used: every member has a different free number
                indexed_used: (index as u64) << 20,
                ..MemberCapacity::new(MemberId::new(format!("m{index:03}")).unwrap())
            };
            PoolMember::new(capacity, MemberHealth::Healthy, MemberLifecycle::Attached)
        })
        .collect()
}

fn arithmetic(c: &mut Criterion) {
    let limits = PoolLimits::new(CapacityPolicy::quota());

    let mut group = c.benchmark_group("capacity_free_of");
    for n in SIZES {
        let set = members(n);
        group.throughput(Throughput::Elements(n as u64));
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, _| {
            b.iter(|| {
                // the status line's own loop: one call per member, summed
                let free: u64 = set
                    .iter()
                    .map(|member| free_of(&member.capacity, &limits))
                    .sum();
                assert!(free > 0, "a pool of empty members must not show no room");
                free
            });
        });
    }
    group.finish();

    let mut group = c.benchmark_group("capacity_pool_totals");
    for n in SIZES {
        let set = members(n);
        group.throughput(Throughput::Elements(n as u64));
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, _| {
            b.iter(|| {
                let totals = pool_totals(&limits, &set, NOW).unwrap();
                assert_eq!(
                    totals.total,
                    Some(set.len() as u64 * (1 << 40)),
                    "quota mode sums what every member declared"
                );
                assert!(
                    totals.free > 0 && totals.free <= totals.total.unwrap(),
                    "free must be a budget inside the total"
                );
                totals
            });
        });
    }
    group.finish();

    let mut group = c.benchmark_group("capacity_admit");
    for n in SIZES {
        let set = members(n);
        group.throughput(Throughput::Elements(n as u64));
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, _| {
            b.iter(|| {
                let admitted = admit(&AdmissionRequest {
                    limits: &limits,
                    members: &set,
                    target: None,
                    bytes: OBJECT,
                })
                .unwrap();
                assert_eq!(admitted.bytes, OBJECT);
                assert!(
                    free_of(
                        &set.iter()
                            .find(|member| member.capacity.id == admitted.member)
                            .unwrap()
                            .capacity,
                        &limits
                    ) >= OBJECT,
                    "admission may not name a member that cannot hold the bytes"
                );
                admitted
            });
        });

        // the same question with a named member, which is the replica path
        let target = set.last().unwrap().capacity.id.clone();
        group.bench_with_input(BenchmarkId::new("named_target", n), &n, |b, _| {
            b.iter(|| {
                let admitted = admit(&AdmissionRequest {
                    limits: &limits,
                    members: &set,
                    target: Some(&target),
                    bytes: OBJECT,
                })
                .unwrap();
                assert_eq!(&admitted.member, &target);
                admitted
            });
        });
    }
    group.finish();
}

criterion_group!(benches, arithmetic);
criterion_main!(benches);
