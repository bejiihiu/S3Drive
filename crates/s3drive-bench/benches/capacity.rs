//! What the capacity arithmetic costs over a pool of `N` members and `N` chunks.
//!
//! Capacity is pure arithmetic — no I/O, no clock, no async — but it runs on the
//! hot paths a user feels: every piece write asks admission for room, the chunk
//! writer asks what a chunk's footprint is, `pool analytics` sums chunk usage, and
//! `pool status` / the volume's free-space number ask for the totals. The costs
//! are different shapes, which is why all of them are here:
//!
//! - [`free_of`] is O(1) per member, so the number to watch is the **sum over the
//!   pool** (that is what a status line does) — it should grow with `N`;
//! - [`pool_totals`] is one pass over the rows and the place a second per-member
//!   formula would show up as a factor;
//! - [`admit_piece`] is the write path's question: a named member (the replica /
//!   shard path) or any member (the first piece of a chunk), walking the
//!   write-eligible members once;
//! - [`footprint`] is what one chunk writes under each protection: the EC 4+2
//!   geometry (`ceil(len/4)` rounded up to even) is per-chunk work the writer and
//!   the allocator both ask for;
//! - [`usage_of`] folds a catalog-sized row stream into the Logical / Unique /
//!   Physical numbers; a per-row allocation or a second geometry copy would show
//!   up here.
//!
//! Input shape, pinned: `N` healthy, attached members with a 1 TiB ceiling and
//! `indexed_used` stepping by 1 MiB, so every member has room and every `free`
//! differs. No reservations and no reported usage: the arithmetic must not
//! depend on either being present. Every piece asked for is 1 MiB.
//!
//! What a regression costs a user: a formula copy that went quadratic, or an
//! allocation per member, turns `Free` (the number Windows shows) into a stall on
//! every metadata refresh, and turns piece admission into a per-write cost that
//! grows with the pool.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use s3drive_capacity::{
    CapacityPolicy, CapacityView, ChunkEncoding, ChunkUsageRow, MemberCapacity, PoolLimits,
    PoolMember, Protection, admit_piece, footprint, free_of, pool_totals, usage_of,
};
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle};

const SIZES: [usize; 3] = [10, 100, 1_000];

const NOW: u64 = 2_000;

/// One mebibyte: the piece size every `admit_piece` here asks for.
const PIECE: u64 = 1 << 20;

/// The chunk sizes a write path actually sees: small file, default chunk, ceiling.
const CHUNK_SIZES: [u64; 3] = [1 << 20, 16 << 20, 64 << 20];

const PROTECTIONS: [Protection; 3] = [Protection::Single, Protection::Mirror2, Protection::Ec42];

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

    let mut group = c.benchmark_group("capacity_admit_piece");
    for n in SIZES {
        let view = CapacityView::new(limits.clone(), members(n));
        group.throughput(Throughput::Elements(n as u64));
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, _| {
            b.iter(|| {
                let admitted = admit_piece(&view, None, PIECE).unwrap();
                assert_eq!(admitted.bytes, PIECE);
                let chosen = view
                    .member(&admitted.member)
                    .expect("admission names a member of the view");
                assert!(
                    free_of(&chosen.capacity, &limits) >= PIECE,
                    "admission may not name a member that cannot hold the piece"
                );
                admitted
            });
        });

        // the same question with a named member: the replica / EC shard path
        let target = view.members()[n - 1].capacity.id.clone();
        group.bench_with_input(BenchmarkId::new("named_target", n), &n, |b, _| {
            b.iter(|| {
                let admitted = admit_piece(&view, Some(&target), PIECE).unwrap();
                assert_eq!(&admitted.member, &target);
                admitted
            });
        });
    }
    group.finish();

    let mut group = c.benchmark_group("capacity_footprint");
    for protection in PROTECTIONS {
        let label = protection.as_str();
        for size in CHUNK_SIZES {
            group.throughput(Throughput::Bytes(size));
            group.bench_with_input(
                BenchmarkId::new(label, size),
                &(size, protection),
                |b, &(size, protection)| {
                    b.iter(|| {
                        let fp = footprint(size, protection).unwrap();
                        assert_eq!(fp.logical, size);
                        assert_eq!(fp.stored, fp.data_stored + fp.parity_stored);
                        assert_eq!(
                            fp.piece_sizes().iter().sum::<u64>(),
                            fp.stored,
                            "the pieces of a chunk must add up to what it stores"
                        );
                        fp
                    });
                },
            );
        }
    }
    group.finish();

    let mut group = c.benchmark_group("capacity_usage_of");
    for n in SIZES {
        // `n` live files (two refs each, so logical is twice the unique bytes)
        // and `n` chunks: every third is mirror-2, every third ec-4-2, the rest raw.
        let mut rows: Vec<ChunkUsageRow> = Vec::with_capacity(n * 3);
        for index in 0..n {
            rows.push(ChunkUsageRow::file(PIECE));
            rows.push(ChunkUsageRow::file(PIECE));
            let (encoding, copies) = match index % 3 {
                0 => (ChunkEncoding::Raw, 2),
                1 => (ChunkEncoding::Ec42, 1),
                _ => (ChunkEncoding::Raw, 1),
            };
            rows.push(ChunkUsageRow::chunk(PIECE, encoding, copies));
        }
        group.throughput(Throughput::Elements(rows.len() as u64));
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, _| {
            b.iter(|| {
                let usage = usage_of(rows.iter().copied());
                assert_eq!(usage.logical, usage.logical.max(PIECE));
                assert_eq!(usage.physical, usage.data_stored + usage.parity_stored);
                assert!(usage.physical >= usage.unique);
                usage
            });
        });
    }
    group.finish();
}

criterion_group!(benches, arithmetic);
criterion_main!(benches);
