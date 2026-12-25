//! A 4 MiB read through the federated store: one copy, a broken primary, and
//! three replicas.
//!
//! `§7.5` says a read walks the copies in order, moves on when a copy fails, and
//! never hands up bytes the catalog's digest does not describe. All three shapes
//! below go through the same public call (`get_range` on the seam), so the cost
//! difference *is* the difference between "the primary answered" and "the primary
//! lied and a replica had to answer".
//!
//! The failure path is the reason this bench exists at all: a fake fleet makes a
//! member serve the right length of wrong bytes for free, so the fallback can be
//! measured instead of argued about. Each target asserts the number of member
//! calls it made, from the fleet's own counters — the "one copy" case must ask
//! exactly one member, the degraded case exactly two, and the three-replica case
//! exactly one (replicas must not multiply the cost of a healthy read). A read
//! that returns 4 MiB of the right bytes while asking the wrong number of members
//! fails here rather than looking fast.
//!
//! Input shape, pinned: one 4 MiB object, every byte `0x5a`, written through the
//! seam (`put`) so the catalog row and its sha256 are the ones a real commit
//! leaves; members in memory, no latency model. Numbers are "local work over the
//! pool's own bookkeeping plus a digest", never what a network costs — and the
//! sha256 of 4 MiB is part of the number on purpose, because the digest check is
//! what makes the fallback safe.
//!
//! What a regression costs a user: this is opening a video file. If the digest
//! check goes away the corrupt copy is served (wrong bytes, right length); if the
//! fallback goes away the file fails to open while a good copy sits on another
//! member; if the read order starts asking every replica the file opens slower
//! for no reason.

#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "support/mod.rs"]
mod support;

use bytes::Bytes;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use s3drive_catalog::federation::LocationRole;
use support::Harness;
use tokio::runtime::Runtime;

/// The object size. 4 MiB is the block-size ceiling the engine will put in one
/// piece, so it is the large single read a mount really makes.
const SIZE: u64 = 4 << 20;

/// The fill byte. The fake member's corruption flips the *first* byte, so
/// checking that one byte is enough to catch a copy that lied.
const MARK: u8 = 0x5a;

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn payload() -> Bytes {
    Bytes::from(vec![MARK; SIZE as usize])
}

/// One copy: the primary answers, one member is asked.
fn one_copy(c: &mut Criterion) {
    let rt = runtime();
    let harness = Harness::new(11, &["aws", "b2"], 1);
    rt.block_on(harness.put_new("objects/read-one.bin", payload()));

    let mut group = c.benchmark_group("federated_read");
    group.sample_size(20);
    group.throughput(Throughput::Bytes(SIZE));
    group.bench_function("one_copy", |b| {
        b.iter(|| {
            let before = harness.total_requests();
            let outcome = rt.block_on(harness.read_whole("objects/read-one.bin"));
            assert_eq!(
                harness.total_requests() - before,
                1,
                "a healthy object costs exactly one member read"
            );
            assert_eq!(
                outcome.data.len() as u64,
                SIZE,
                "the whole object came back"
            );
            assert_eq!(outcome.data[0], MARK, "and it is the object's own bytes");
            assert_eq!(outcome.total_size, Some(SIZE));
            outcome
        });
    });
    group.finish();
}

/// Two copies, the primary corrupted: the digest check sends the read to the
/// replica, and the caller never sees the bad bytes.
fn degraded_primary(c: &mut Criterion) {
    let rt = runtime();
    let harness = Harness::new(13, &["aws", "b2"], 2);
    rt.block_on(harness.put_new("objects/read-degraded.bin", payload()));

    let copies = rt.block_on(harness.locations("objects/read-degraded.bin"));
    assert_eq!(copies.len(), 2, "the pool was asked for two copies");
    let primary = copies
        .iter()
        .find(|row| row.role == LocationRole::Primary)
        .expect("one copy is the primary")
        .member_id
        .clone();
    harness.member(&primary).set_corrupt_reads(true);

    let mut group = c.benchmark_group("federated_read");
    group.sample_size(20);
    group.throughput(Throughput::Bytes(SIZE));
    group.bench_function("primary_corrupt_second_copy_answers", |b| {
        b.iter(|| {
            let before = harness.total_requests();
            let outcome = rt.block_on(harness.read_whole("objects/read-degraded.bin"));
            assert_eq!(
                harness.total_requests() - before,
                2,
                "the corrupt copy has to be tried before the good one is asked"
            );
            assert_eq!(outcome.data.len() as u64, SIZE);
            assert_eq!(
                outcome.data[0], MARK,
                "a copy whose digest does not match must never be what the caller gets"
            );
            assert!(
                outcome.checksum.is_some(),
                "the read carries the digest it was verified against"
            );
            outcome
        });
    });
    group.finish();
}

/// Three replicas and a healthy primary: still one member, one digest check.
fn three_replicas(c: &mut Criterion) {
    let rt = runtime();
    let harness = Harness::new(17, &["aws", "r2", "b2"], 3);
    rt.block_on(harness.put_new("objects/read-three.bin", payload()));

    let copies = rt.block_on(harness.locations("objects/read-three.bin"));
    assert_eq!(copies.len(), 3, "the pool was asked for three copies");

    let mut group = c.benchmark_group("federated_read");
    group.sample_size(20);
    group.throughput(Throughput::Bytes(SIZE));
    group.bench_function("three_replicas", |b| {
        b.iter(|| {
            let before = harness.total_requests();
            let outcome = rt.block_on(harness.read_whole("objects/read-three.bin"));
            assert_eq!(
                harness.total_requests() - before,
                1,
                "replicas are insurance, not extra work on every healthy read"
            );
            assert_eq!(outcome.data.len() as u64, SIZE);
            assert_eq!(outcome.data[0], MARK);
            outcome
        });
    });
    group.finish();
}

criterion_group!(benches, one_copy, degraded_primary, three_replicas);
criterion_main!(benches);
