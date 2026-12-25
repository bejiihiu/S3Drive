//! A put through the federated store, end to end, for the two sizes a mount
//! actually writes and one or two copies.
//!
//! The sequence a put walks is the whole subsystem in miniature: the capacity
//! view, placement for a key nobody holds, the intent row, the ledger claim, the
//! member's own put, the catalog commit and the pool revision. This bench touches
//! every one of them and nothing else — no retry, no probe, no cache.
//!
//! Input shape, pinned: an object every iteration that no member holds yet
//! (`CreateNew`), so placement really runs; distinct keys, so the catalog grows
//! like a mount's does; 64 KiB and 4 MiB, the two shapes the design cares about
//! (one member put under the single-put ceiling, one over it — where the real
//! engine would go multipart, and the multipart path has its own target); one
//! and two copies, so the price of the second copy is visible rather than
//! assumed.
//!
//! Two choices worth knowing:
//!
//! - **the catalog is in memory**, so these numbers carry no fsync. They are the
//!   local work of a put (sha256, sql, ledger arithmetic, the in-memory member
//!   write), not "how long a save takes on a disk". Comparing before/after on one
//!   machine is what this is for;
//! - **each iteration deletes the object it wrote `LIVE_AHEAD` writes ago**, in
//!   untimed setup. Without it a long run holds every byte it ever wrote (a 4 MiB
//!   shape at thousands of iterations is gigabytes); with it a run is bounded at
//!   `LIVE_AHEAD` objects and the steady state keeps growing, like a mount's.
//!
//! What a regression costs a user: this is every save. The member calls are
//! asserted per iteration against the fleet's counter (one put per copy, never a
//! retry and never a verification head), so a "fast" number cannot come from
//! skipping the member write or the second copy.

#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "support/mod.rs"]
mod support;

use bytes::Bytes;
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use support::Harness;
use tokio::runtime::Runtime;

/// Objects kept alive at once: the bound that keeps a long run from holding
/// every byte it ever wrote. Comfortably above one criterion sample.
const LIVE_AHEAD: usize = 16;

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn name(index: usize) -> String {
    format!("objects/write-{index:06}.bin")
}

fn writes(c: &mut Criterion) {
    let rt = runtime();
    for (label, size) in [("64kib", 64 * 1024u64), ("4mib", 4 << 20)] {
        let payload = Bytes::from(vec![0x33; usize::try_from(size).unwrap()]);
        let mut group = c.benchmark_group(format!("federated_write/{label}"));
        group.sample_size(20);
        group.throughput(Throughput::Bytes(size));

        for copies in [1u8, 2] {
            // a fresh pool per shape, so one group's ledger and catalog never
            // colour the next
            let harness = Harness::new(23 + u64::from(copies), &["aws", "b2"], copies);
            let mut next = 0usize;

            group.bench_with_input(
                BenchmarkId::from_parameter(copies),
                &copies,
                |b, &copies| {
                    b.iter_batched(
                        || {
                            // untimed: pick the next fresh key, and give back the
                            // bytes this bench wrote LIVE_AHEAD writes ago
                            let key = name(next);
                            if next >= LIVE_AHEAD {
                                rt.block_on(harness.delete_object(&name(next - LIVE_AHEAD)));
                            }
                            next += 1;
                            key
                        },
                        |key| {
                            let before = harness.total_requests();
                            let outcome = rt.block_on(harness.put_new(&key, payload.clone()));
                            assert_eq!(outcome.size, size, "the put reports its own size");
                            assert!(
                                outcome.checksum.is_some(),
                                "a put records the digest it computed"
                            );
                            assert_eq!(
                                harness.total_requests() - before,
                                u64::from(copies),
                                "one member write per copy: no retry, no extra head"
                            );
                            outcome
                        },
                        BatchSize::PerIteration,
                    );
                },
            );

            assert!(next > 0, "the write target measured nothing");
            let copies_seen = rt.block_on(harness.locations(&name(next - 1)));
            assert_eq!(
                copies_seen.len(),
                usize::from(copies),
                "the catalog holds one location per copy the pool was asked for"
            );
        }
        group.finish();
    }
}

criterion_group!(benches, writes);
criterion_main!(benches);
