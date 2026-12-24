//! Stress: a volume with many small files, and several writers at once.
//!
//! Neither test looks for a wrong answer in one call. The first one asks
//! whether listing and walking get more expensive than they should (a
//! quadratic pass over 5000 entries is 25 million index operations: it does
//! not return, it times out). The second one asks whether four writers that
//! are *actually* concurrent -- parked on a barrier, not staggered by sleeps
//! -- still agree about the volume afterwards.
//!
//! The clock is a detector here, never a requirement: the budgets are an order
//! of magnitude above what the honest path costs, so a green run says "not
//! quadratic" instead of "this machine is fast today", and a red run names the
//! phase that blew up.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use s3drive_fault_tests::support::{FaultStore, World, payload_of};
use s3drive_fs::Access;
use s3drive_metadata::Synchronous;
use s3drive_namespace::Revision;
use tokio::sync::Barrier;

/// How many small files the listing test creates.
const SMALL_FILES: usize = 5_000;

/// Small files are 0..16 bytes: the interesting end of the range, where a
/// block is bigger than the file and a size of zero is a real case.
fn small_size(index: usize) -> usize {
    index % 17
}

/// A million-to-one guard against a quadratic pass: 5000 entries is a few
/// milliseconds of honest work on any machine, and minutes if the walk is
/// quadratic.
fn walk_budget() -> Duration {
    Duration::from_secs(60)
}

/// Creating 5000 files means 5000 sqlite transactions and 5000 staging
/// fsyncs; that is disk-bound work, not a complexity claim, so the budget is
/// generous and separate from the listing one.
fn create_budget() -> Duration {
    Duration::from_secs(300)
}

/// List a big flat directory and walk every entry: names, sizes, and content
/// for a sample. A quadratic walk over 5000 entries never finishes inside the
/// timeout, which is the detector.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn five_thousand_small_files_list_and_walk_without_quadratic_work() {
    let world = World::new("many-small-files").with_synchronous(Synchronous::Normal);
    let session = world.mount().await;
    let engine = session.engine.clone();

    let started = Instant::now();
    // four creators over disjoint name ranges: the fsyncs overlap instead of
    // queueing. the volumes are independent keys, so this is the same work,
    // just not one-at-a-time.
    let per_creator = SMALL_FILES / 4;
    let mut creators = Vec::new();
    for creator in 0..4usize {
        let engine = engine.clone();
        creators.push(tokio::spawn(async move {
            for index in creator * per_creator..(creator + 1) * per_creator {
                let name = format!("f{index:04}");
                let size = small_size(index);
                let data = payload_of(index as u64, size as u64);
                let entry = engine.create_file("", &name).await.unwrap();
                if data.is_empty() {
                    // a zero-byte file that was never written: no object, no
                    // revision
                    assert_eq!(entry.size, 0);
                    continue;
                }
                let handle = engine.open_entry(entry, Access::ReadWrite).await.unwrap();
                handle.write_at(0, &data).await.unwrap();
                handle.close().await.unwrap();
            }
        }));
    }
    for creator in creators {
        creator.await.unwrap();
    }
    let created = started.elapsed();
    assert!(
        created < create_budget(),
        "creating {SMALL_FILES} small files took {created:?}, budget {:?}",
        create_budget()
    );

    let expected: BTreeSet<String> = (0..SMALL_FILES)
        .map(|index| format!("f{index:04}"))
        .collect();

    let listed_start = Instant::now();
    for round in 0..5 {
        let names: BTreeSet<String> = engine
            .list("")
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.name)
            .collect();
        assert_eq!(
            names, expected,
            "listing round {round} did not return the {SMALL_FILES} entries that were created"
        );
    }
    let listed = listed_start.elapsed();
    assert!(
        listed < walk_budget() / 6,
        "five listings of {SMALL_FILES} entries took {listed:?}: a flat directory is meant to be \
         one query, not a scan per lookup"
    );

    // walk: every name resolved through the index and every size read back.
    // a per-entry re-scan of the directory would make this quadratic.
    let walk_start = Instant::now();
    let entries = engine.list("").await.unwrap();
    assert_eq!(entries.len(), SMALL_FILES);
    for entry in &entries {
        assert_eq!(entry.kind, s3drive_namespace::EntryKind::File);
        let looked_up = engine.lookup("", &entry.name).await.unwrap();
        assert_eq!(
            looked_up.as_ref().map(|found| found.id),
            Some(entry.id),
            "looking up {:?} by name found a different entry",
            entry.name
        );
        let attrs = engine.getattr(&entry.name).await.unwrap();
        assert_eq!(
            attrs.size,
            small_size(entry.name[1..].parse::<usize>().unwrap()) as u64,
            "{:?} came back with the wrong size",
            entry.name
        );
    }
    let walked = walk_start.elapsed();
    assert!(
        walked < walk_budget(),
        "walking {SMALL_FILES} entries with a lookup and a getattr each took {walked:?}, budget \
         {:?}",
        walk_budget()
    );

    // spot-check content: the sizes are model-checked above, the bytes below
    for index in (0..SMALL_FILES).step_by(211) {
        let name = format!("f{index:04}");
        let size = small_size(index);
        if size == 0 {
            continue;
        }
        let handle = engine.open(&name, Access::Read).await.unwrap();
        let served = handle.read_at(0, size).await.unwrap();
        handle.close().await.unwrap();
        assert_eq!(
            served.as_ref(),
            payload_of(index as u64, size as u64).as_slice(),
            "{name} served the wrong bytes"
        );
    }

    eprintln!(
        "[many-files] create {SMALL_FILES} in {created:?}, 5 listings in {listed:?}, walk in \
         {walked:?}"
    );
}

/// Four writers on four files, one bucket. All four stage their bytes before
/// any of them commits (the barrier is what makes that true on every run), so
/// the commits genuinely overlap. Afterwards every file must read back as the
/// bytes its own writer wrote -- no shared buffer, no cross-key bleed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_writers_on_four_files_all_land() {
    let store = FaultStore::arc();
    let world = World::native("four-writers").with_store(store.clone());
    let session = world.mount().await;
    let barrier = Arc::new(Barrier::new(4));

    let mut tasks = Vec::new();
    for index in 0..4u64 {
        let engine = session.engine.clone();
        let barrier = Arc::clone(&barrier);
        tasks.push(tokio::spawn(async move {
            let name = format!("w{index}.bin");
            let data = payload_of(3_000 + index, 40 + index * 137);
            let entry = engine.create_file("", &name).await.unwrap();
            let handle = engine.open_entry(entry, Access::ReadWrite).await.unwrap();
            handle.write_at(0, &data).await.unwrap();
            // every writer has its bytes staged before the first one commits
            barrier.wait().await;
            handle.close().await.unwrap();
            (name, data)
        }));
    }

    let mut written = Vec::new();
    for task in tasks {
        written.push(task.await.unwrap());
    }

    for (name, data) in &written {
        let served = s3drive_fault_tests::support::soak::read_file(&session.engine, name)
            .await
            .unwrap();
        assert_eq!(
            served.as_ref(),
            data.as_slice(),
            "{name} did not come back as the bytes its own writer staged"
        );
        assert_eq!(
            store.object(name).as_deref(),
            Some(data.as_slice()),
            "the bucket object for {name} is not the writer's bytes"
        );
    }
    let entries = {
        let index = session.engine.index();
        let guard = index.lock().await;
        guard.entry_count().unwrap()
    };
    assert_eq!(entries, 5, "root plus four files, nothing else");
}

/// Four mounts, one bucket, one native key. Native mode maps the path to the
/// object key, so all four writers aim at the same object; `CreateNew` is the
/// only thing that can stop a silent overwrite. Exactly one wins, the bucket
/// holds exactly the winner's bytes, and the losers keep their local copy and
/// an index that never claims the commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_writers_on_one_native_key_leave_one_winner_and_three_conflicts() {
    let store = FaultStore::arc();
    let barrier = Arc::new(Barrier::new(4));

    let mut tasks = Vec::new();
    for index in 0..4u64 {
        let world = World::native(&format!("one-key-{index}")).with_store(store.clone());
        let barrier = Arc::clone(&barrier);
        tasks.push(tokio::spawn(async move {
            let session = world.mount().await;
            let data = payload_of(4_000 + index, 16 + index * 23);
            let entry = session.engine.create_file("", "shared.bin").await.unwrap();
            let key = entry.object_key.clone();
            let handle = session
                .engine
                .open_entry(entry.clone(), Access::ReadWrite)
                .await
                .unwrap();
            handle.write_at(0, &data).await.unwrap();
            barrier.wait().await;
            let closed = handle.close().await;
            let kept_staging = session.world.staging_path(entry.id).exists();
            let revision = session
                .engine
                .getattr_by_id(entry.id)
                .await
                .unwrap()
                .revision;
            (index, key, data, closed, kept_staging, revision)
        }));
    }

    let mut results = Vec::new();
    for task in tasks {
        results.push(task.await.unwrap());
    }

    let winners: Vec<_> = results.iter().filter(|result| result.3.is_ok()).collect();
    let losers: Vec<_> = results.iter().filter(|result| result.3.is_err()).collect();
    assert_eq!(
        winners.len(),
        1,
        "exactly one writer can create the object, got {} winners out of {}: {:?}",
        winners.len(),
        results.len(),
        results
            .iter()
            .map(|result| (result.0, result.3.as_ref().err().map(ToString::to_string)))
            .collect::<Vec<_>>()
    );
    assert_eq!(losers.len(), 3);

    let winner = winners[0];
    assert_eq!(
        store.object(&winner.1).as_deref(),
        Some(winner.2.as_slice()),
        "the bucket holds something other than the winner's bytes"
    );
    for loser in &losers {
        let error = loser.3.as_ref().unwrap_err();
        assert!(
            error.is_conflict(),
            "writer {} lost the race and must be told it is a conflict, got {error:?}",
            loser.0
        );
        assert!(
            loser.4,
            "writer {} lost the race and its staged bytes must still be on disk",
            loser.0
        );
        assert_eq!(
            loser.5,
            Revision::none(),
            "writer {} lost the race and its index must not claim a revision",
            loser.0
        );
        assert_eq!(
            loser.1, winner.1,
            "all four writers aimed at the same object key, otherwise this is not a race"
        );
        assert_ne!(
            loser.2, winner.2,
            "each writer staged different bytes, otherwise the conflict is invisible"
        );
    }
}
