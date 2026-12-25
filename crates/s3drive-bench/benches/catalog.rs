//! The catalog calls a mount makes on almost every operation.
//!
//! The pool catalog is the pool's authority: it says what an object is, which
//! members hold copies, and what the namespace holds. Every read asks it where to
//! go, every commit writes it, every listing walks it. So these four are the
//! numbers that decide whether a federated volume feels like a disk:
//!
//! - `commit_put` on a **new** key (insert: object row, location row, ledger
//!   delta, pool revision) and on an **overwrite** (the same work against a row
//!   that already exists — the path every save takes, and where a ledger delta
//!   computed from the wrong side shows up as cost and as drift);
//! - `locations_of`, the copy list a read and a delete start from, on one copy and
//!   on three;
//! - `list_page` over a **ten-thousand-key** catalog. This is the expensive one: it
//!   is the call Explorer makes when a directory is opened, and unlike the other
//!   three it costs O(page) sql work against an ordered index. It is measured at
//!   three page sizes, and once more from a cursor nine thousand keys in, which is
//!   the case a regression to a full scan or a `LIKE` filter blows up on.
//!
//! Every call goes through `store.catalog()` / `store.list_page`, i.e. the same
//! `spawn_blocking` door and the same lock the store pays — the point is the cost
//! as the store pays it, not a microbenchmark of sqlite. The catalog is
//! **in-memory** (no fsync; production is WAL with `synchronous = FULL`), so these
//! numbers are the sql and row-mapping work, not durability.
//!
//! Each target asserts the shape it measured: a fresh key really inserted, an
//! overwrite really kept its one copy, `locations_of` really answered every copy,
//! a page really returned its page size and really truncated, and the deep page
//! really starts where the cursor pointed. A listing that got fast by returning
//! nothing fails here.
//!
//! What a regression costs a user: an extra query per commit is a slower save on
//! every file; a listing that stopped using the key index is Explorer freezing on
//! a big folder.

#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "support/mod.rs"]
mod support;

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use s3drive_catalog::federation::objects::{self, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{LocationRole, ObjectOrigin};
use s3drive_federation::StoreError;
use s3drive_storage::{ListRequest, ObjectStore as _};
use support::{Harness, NOW};
use tokio::runtime::Runtime;

/// A catalog the size of a real folder: 10 000 objects.
const SEEDED: usize = 10_000;

/// Every object is the same size, so an overwrite is a pure replace.
const OBJECT: u64 = 4 * 1024;

/// The prefix every seeded key sits under, so a page walks it as a range.
const PREFIX: &str = "objects/catalog-";

/// One object with three copies, outside the seeded range.
const THREE: &str = "objects/three-copies.bin";

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn catalog_name(index: usize) -> String {
    format!("{PREFIX}{index:05}.bin")
}

/// A commit for one pool object on one member, which is what a put leaves behind.
fn committed(key: &str, member: &str) -> CommittedPut {
    let mut put = CommittedPut::new(key, OBJECT, ObjectOrigin::Created, NOW);
    put.copies_expected = 1;
    put.locations
        .push(location(key, member, LocationRole::Primary));
    put
}

fn location(key: &str, member: &str, role: LocationRole) -> CommittedLocation {
    let mut location = CommittedLocation::new(member, key, role);
    location.member_size = Some(OBJECT);
    location
}

/// Fill the catalog in one transaction, so the setup is not 10 000 of them.
fn seed(rt: &Runtime, harness: &Harness) {
    rt.block_on(async {
        harness
            .store
            .catalog()
            .write(move |tx| {
                for index in 0..SEEDED {
                    let key = catalog_name(index);
                    objects::commit_put(tx, committed(&key, "aws")).map_err(StoreError::from)?;
                }
                // the replicated shape `locations_of` is measured on
                let mut three = CommittedPut::new(THREE, OBJECT, ObjectOrigin::Created, NOW);
                three.copies_expected = 3;
                for (index, member) in ["aws", "r2", "b2"].into_iter().enumerate() {
                    let role = if index == 0 {
                        LocationRole::Primary
                    } else {
                        LocationRole::Replica
                    };
                    three.locations.push(location(THREE, member, role));
                }
                objects::commit_put(tx, three).map_err(StoreError::from)?;
                Ok(())
            })
            .await
            .unwrap();
    });
}

/// One commit, in the door the write path uses (`BEGIN IMMEDIATE`: the revision is
/// read and written in one window).
fn commits(c: &mut Criterion) {
    let rt = runtime();
    let harness = Harness::new(29, &["aws", "r2", "b2"], 1);
    seed(&rt, &harness);

    let mut group = c.benchmark_group("catalog_commit_put");

    // a key nobody holds: the insert path every new file takes, and the one that
    // grows the catalog
    let mut next = SEEDED;
    group.bench_function("new_object", |b| {
        b.iter_batched(
            || {
                let key = catalog_name(next);
                next += 1;
                committed(&key, "aws")
            },
            |put| {
                let outcome = rt
                    .block_on(harness.store.catalog().write_immediate(move |tx| {
                        objects::commit_put(tx, put).map_err(StoreError::from)
                    }))
                    .unwrap();
                assert!(
                    outcome.created,
                    "a key nobody holds has to be an insert, not an update"
                );
                assert_eq!(outcome.locations, 1);
                outcome
            },
            BatchSize::SmallInput,
        );
    });

    // the same key again: the overwrite path, where the ledger delta has to be
    // zero because nothing moved
    let overwritten = catalog_name(0);
    group.bench_function("overwrite", |b| {
        b.iter_batched(
            || committed(&overwritten, "aws"),
            |put| {
                let outcome = rt
                    .block_on(harness.store.catalog().write_immediate(move |tx| {
                        objects::commit_put(tx, put).map_err(StoreError::from)
                    }))
                    .unwrap();
                assert!(!outcome.created, "the row was already there");
                assert_eq!(outcome.locations, 1, "the copy list did not move");
                outcome
            },
            BatchSize::SmallInput,
        );
    });
    group.finish();

    // the copy list a read starts from: one copy, and the replicated shape
    let mut group = c.benchmark_group("catalog_locations_of");
    group.bench_function("one_copy", |b| {
        b.iter(|| {
            let key = overwritten.clone();
            let rows = rt
                .block_on(
                    harness.store.catalog().read(move |catalog| {
                        catalog.read(|conn| objects::locations_of(conn, &key))
                    }),
                )
                .unwrap();
            assert_eq!(rows.len(), 1, "one copy is one row");
            rows
        });
    });
    group.bench_function("three_copies", |b| {
        b.iter(|| {
            let rows = rt
                .block_on(
                    harness.store.catalog().read(move |catalog| {
                        catalog.read(|conn| objects::locations_of(conn, THREE))
                    }),
                )
                .unwrap();
            assert_eq!(rows.len(), 3, "every copy of the object has to be listed");
            rows
        });
    });
    group.finish();
}

/// A page of a 10 000-key catalog, at three page sizes and from a deep cursor.
fn paging(c: &mut Criterion) {
    let rt = runtime();
    let harness = Harness::new(31, &["aws", "r2", "b2"], 1);
    seed(&rt, &harness);

    // walk to nine thousand keys in, a full page at a time, and keep that cursor:
    // the page below is "the end of a big directory"
    let mut token = None;
    for _ in 0..9 {
        let page = rt
            .block_on(
                harness
                    .store
                    .list_page(request(1_000, token.clone()), support::cancel()),
            )
            .unwrap();
        token = page.next_continuation_token;
    }
    let deep = token.expect("nine full pages leave a cursor");

    let mut group = c.benchmark_group("catalog_list_page");
    group.throughput(Throughput::Elements(SEEDED as u64));
    for size in [100u32, 500, 1_000] {
        group.bench_with_input(BenchmarkId::from_parameter(size), &size, |b, &size| {
            b.iter(|| {
                let page = rt
                    .block_on(
                        harness
                            .store
                            .list_page(request(size, None), support::cancel()),
                    )
                    .unwrap();
                assert_eq!(
                    page.entries.len(),
                    usize::try_from(size).unwrap(),
                    "a page that returned fewer rows than it was allowed did not measure a page"
                );
                assert!(
                    page.is_truncated && page.next_continuation_token.is_some(),
                    "ten thousand keys do not fit in one page"
                );
                page
            });
        });
    }
    group.bench_function("page_100_deep_cursor", |b| {
        b.iter(|| {
            let page = rt
                .block_on(
                    harness
                        .store
                        .list_page(request(100, Some(deep.clone())), support::cancel()),
                )
                .unwrap();
            assert_eq!(page.entries.len(), 100);
            assert_eq!(
                page.entries[0].key.as_str(),
                catalog_name(9_000).as_str(),
                "the deep page starts where the cursor pointed"
            );
            page
        });
    });
    group.finish();
}

fn request(max_keys: u32, token: Option<String>) -> ListRequest {
    ListRequest {
        max_keys,
        continuation_token: token,
        ..ListRequest::new(PREFIX)
    }
}

criterion_group!(benches, commits, paging);
criterion_main!(benches);
