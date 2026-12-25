//! A 12 MiB object through the store's multipart path, with a small part size.
//!
//! A large write is not "a put with more bytes": the engine opens an upload, sends
//! parts, and completes, and the pool adds its own bookkeeping to each step (the
//! upload map row, a ledger claim per part, the completion's condition and
//! commit). The part size is the caller's, so this is where a small part size
//! costs what it costs.
//!
//! Input shape, pinned: 12 MiB in **1 MiB parts — twelve of them**, on a
//! one-copy pool, a fresh object every iteration, completed with `CreateNew` on a
//! key nobody holds. Twelve is far above any threshold where the cost could be a
//! single call, and well under the member's `max_parts`, so nothing here is a
//! ceiling test.
//!
//! The assertion that matters is the part count, from the fleet's own counters:
//! one `create`, twelve `upload_part`, one `complete`, and **all of them on the
//! one member the upload id names** (a part must never go to a different member
//! mid-upload). A "fast" number that skipped parts, batched them, or completed
//! without sending them fails here. After the run the call log is counted again,
//! so twelve parts per object really are twelve member calls.
//!
//! Like the write target, each iteration deletes the object it wrote
//! `LIVE_AHEAD` uploads ago in untimed setup: 12 MiB per iteration would
//! otherwise be gigabytes over a full criterion run.
//!
//! What a regression costs a user: this is copying a video onto the volume. The
//! knobs it guards are real — part size, part count, per-part reservation — and a
//! regression shows up as a stalled copy, not as a slow file open.

#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "support/mod.rs"]
mod support;

use bytes::Bytes;
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use s3drive_catalog::federation::multipart::decode_upload_id;
use s3drive_core::Etag;
use s3drive_fault_tests::fleet::Method;
use support::Harness;
use tokio::runtime::Runtime;

/// The object size.
const TOTAL: u64 = 12 << 20;

/// The part size a caller with a small buffer picks.
const PART: u64 = 1 << 20;

/// What `TOTAL / PART` is, spelled out so the assertions can name it.
const PARTS: u32 = 12;

/// Uploads kept alive at once: the bound that keeps a long run small.
const LIVE_AHEAD: usize = 4;

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn name(index: usize) -> String {
    format!("objects/multipart-{index:06}.bin")
}

fn uploads(c: &mut Criterion) {
    let rt = runtime();
    let harness = Harness::new(37, &["aws", "b2"], 1);
    let part = Bytes::from(vec![0x44; usize::try_from(PART).unwrap()]);
    let mut next = 0usize;

    let mut group = c.benchmark_group("federated_multipart");
    group.sample_size(20);
    group.throughput(Throughput::Bytes(TOTAL));
    group.bench_function("twelve_parts", |b| {
        b.iter_batched(
            || {
                // untimed: name the next key and hand back the upload written
                // LIVE_AHEAD uploads ago
                let key = name(next);
                if next >= LIVE_AHEAD {
                    rt.block_on(harness.delete_object(&name(next - LIVE_AHEAD)));
                }
                next += 1;
                key
            },
            |key| {
                let before = harness.total_requests();
                let upload = rt.block_on(harness.create_upload(&key));
                // the pool upload id names its member; the rest of the upload has
                // to stay there
                let (member, _raw) = decode_upload_id(upload.as_str()).unwrap();
                let after_create = harness.requests(&member);

                let mut etags: Vec<(u32, Etag)> = Vec::with_capacity(PARTS as usize);
                for number in 1..=PARTS {
                    let answered =
                        rt.block_on(harness.upload_part_of(&key, &upload, number, part.clone()));
                    etags.push((number, answered.etag));
                }
                let done = rt.block_on(harness.complete_upload(&key, &upload, &etags));

                assert_eq!(
                    done.size,
                    Some(TOTAL),
                    "the completed object holds every part's bytes"
                );
                assert_eq!(
                    harness.requests(&member) - after_create,
                    u64::from(PARTS) + 1,
                    "twelve parts and one complete, all on the member the id names"
                );
                assert_eq!(
                    harness.total_requests() - before,
                    u64::from(PARTS) + 2,
                    "one create, twelve parts, one complete — and no other member was asked"
                );
                done
            },
            BatchSize::PerIteration,
        );
    });
    group.finish();

    // the moment the per-iteration counters cannot show: twelve parts per object,
    // really sent
    let parts = harness
        .fleet
        .call_log()
        .iter()
        .filter(|(_, call)| call.method == Method::UploadPart)
        .count();
    assert_eq!(
        parts,
        next * PARTS as usize,
        "every object in this run has to be twelve real part uploads"
    );
    assert!(next > 0, "the multipart target measured nothing");
}

criterion_group!(benches, uploads);
criterion_main!(benches);
