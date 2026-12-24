//! Soak: a seeded random walk over a real volume, with a model as the oracle.
//!
//! The unit tests around this crate name one edge at a time. These two say
//! something weaker and harder: *after any mixture of operations, the volume
//! still agrees with itself*. The mixture is create / overwrite / append /
//! truncate (both directions) / a write past the end / rename / move / delete /
//! mkdir / rmdir / read, picked by a seeded SplitMix64, with the whole model
//! checked every batch of steps.
//!
//! The second test does the same walk with a crash every K steps: the engine
//! is dropped without a flush or a close (`Session::crash`), the world is
//! mounted again, recovery settles the journal, and the file that had bytes in
//! flight has to come back as either its old self or its new self -- whole.
//!
//! ## running a long one
//!
//! ```
//! S3DRIVE_SOAK_STEPS=50000 cargo test -p s3drive-fault-tests --test soak
//! S3DRIVE_SOAK_SEEDS=1,2,3,4,5 cargo test -p s3drive-fault-tests --test soak
//! ```
//!
//! A failure prints the seed, the step, the last forty operations and the path
//! of the full journal, so the next step is `S3DRIVE_SOAK_SEEDS=<that seed>`.
//!
//! ## what a failure here means
//!
//! The model is written by the same test that reads the volume back, so a red
//! test is one of: a write that never reached the index, a read that serves
//! bytes nobody wrote, a listing that leaks or hides an entry, a revision that
//! moved on its own, a delete-pending entry left behind, a staging file that
//! outlived its handle, or a crash that left half a file. Every one of those
//! is a real volume losing data or lying about it.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_fault_tests::support::soak::{Soak, read_file};
use s3drive_fault_tests::support::{World, describe, payload_of};
use s3drive_fs::Access;
use s3drive_metadata::Synchronous;

/// A soak world: small blocks so a 50-byte file still spans several of them,
/// and sqlite on `Normal` sync because every "crash" here is a process death
/// (`Session::crash`), not a power cut -- the ordering under test is the
/// journal's. The production default (`Full`) is what the other tests use.
fn soak_world(tag: &str) -> World {
    World::new(tag)
        .with_block_size(256)
        .with_synchronous(Synchronous::Normal)
}

/// Default steps per seed. Short enough that the ordinary `cargo test` run
/// stays under a minute; `S3DRIVE_SOAK_STEPS` is the long version.
const DEFAULT_STEPS: usize = 2_000;

/// The three seeds an ordinary run replays. Fixed on purpose: a green default
/// run always means these three walks are green.
const DEFAULT_SEEDS: [u64; 3] = [0x5EED_0001, 0x5EED_0002, 0x5EED_0003];

fn steps() -> usize {
    match std::env::var("S3DRIVE_SOAK_STEPS") {
        Ok(value) => value
            .trim()
            .parse()
            .expect("S3DRIVE_SOAK_STEPS must be a number"),
        Err(_) => DEFAULT_STEPS,
    }
}

fn seeds() -> Vec<u64> {
    match std::env::var("S3DRIVE_SOAK_SEEDS") {
        Ok(list) => {
            let parsed: Vec<u64> = list
                .split(',')
                .filter(|part| !part.trim().is_empty())
                .map(|part| {
                    part.trim()
                        .parse()
                        .expect("S3DRIVE_SOAK_SEEDS is a comma-separated list of numbers")
                })
                .collect();
            assert!(!parsed.is_empty(), "S3DRIVE_SOAK_SEEDS named no seeds");
            parsed
        }
        Err(_) => DEFAULT_SEEDS.to_vec(),
    }
}

/// The plain soak: no faults, no crashes. Every operation has to land, and the
/// model has to match the volume after each batch of them. This is the run
/// that catches a leak of state between operations -- a staging file that
/// outlives its handle, an index row that survives a delete, a revision that
/// moves when nothing was written.
///
/// The seeds are independent worlds, so they run at the same time: the run is
/// disk-bound (one fsync and a few sqlite commits per operation), and three
/// seeds side by side keep the whole thing inside a normal `cargo test`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seeded_mix_of_operations_keeps_the_index_and_the_model_in_step() {
    let steps = steps();
    let mut tasks = Vec::new();
    for seed in seeds() {
        tasks.push(tokio::spawn(async move {
            let world = soak_world("soak");
            let mut soak = Soak::start(world, seed).await;
            let outcome = soak.run(steps).await;
            (soak, outcome)
        }));
    }
    for task in tasks {
        let (soak, outcome) = task.await.expect("the soak task must not panic");
        if let Err(error) = outcome {
            panic!("{}", soak.report(&error));
        }
        assert_eq!(soak.steps(), steps, "the run stopped early");
        assert!(
            !soak.model.files().is_empty(),
            "a seed never created a file, so it proved nothing"
        );
        eprintln!(
            "[soak] {steps} steps: {} files, {} dirs, {}",
            soak.model.files().len(),
            soak.model.dirs().len(),
            soak.summary()
        );
    }
}

/// The same walk with a crash every K steps. Two invariants are on top of the
/// plain ones: after recovery no journal operation is still open, and the file
/// that had uncommitted bytes is either the old file or the new one -- whole,
/// at the right length, with no zeros invented and no short read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_every_k_steps_leaves_a_world_that_agrees_with_itself() {
    let steps = steps();
    // a tenth of the run, so a short `S3DRIVE_SOAK_STEPS` still restarts
    // several times and a long one keeps the restarts spread out
    let crash_every = (steps / 10).max(7);
    let mut tasks = Vec::new();
    for seed in seeds() {
        tasks.push(tokio::spawn(async move {
            let world = soak_world("soak-crash");
            let mut soak = Soak::start(world, seed).await;
            soak.set_crash_every(Some(crash_every));
            let outcome = soak.run(steps).await;
            (soak, outcome)
        }));
    }
    for task in tasks {
        let (soak, outcome) = task.await.expect("the soak task must not panic");
        if let Err(error) = outcome {
            panic!("{}", soak.report(&error));
        }
        assert!(
            soak.restarts() > 0,
            "a seed ran {steps} steps without a crash, so the restart path was never exercised \
             (crash every {crash_every} steps)"
        );
        assert!(
            !soak.model.files().is_empty(),
            "a seed never created a file, so it proved nothing"
        );
        eprintln!(
            "[soak-crash] {steps} steps, {} restarts: {} files, {} dirs, {}",
            soak.restarts(),
            soak.model.files().len(),
            soak.model.dirs().len(),
            soak.summary()
        );
    }
}

/// A crash can leave a write with nothing but its staging: bytes on disk and
/// *no* journal row (`recover` reports `examined=0`, there is no operation to
/// settle). Those bytes are unconfirmed -- a writer staged them and never
/// published them -- so the volume has to keep them out of everybody else's
/// view until a writer or recovery takes them over.
///
/// This test pins the three doors of that rule. A **read-only** open does not
/// adopt the staging (its read serves the committed revision, at the committed
/// size) and its close publishes nothing: no size, no revision, no upload. The
/// bytes are still the writer's: a write-access open later adopts them, reads
/// them, and its close commits them.
///
/// The rule it replaces said the opposite -- a read was a write, and the
/// reader's close was the commit -- which meant reading a crashed file could
/// move its revision and hand the reader a conflict.
#[tokio::test]
async fn a_read_after_a_crash_serves_the_committed_bytes_and_its_close_commits_nothing() {
    let world = soak_world("adopt-on-read");
    let session = world.mount().await;
    let old = payload_of(9_001, 16);
    let entry = session.commit_write("doc.bin", &old).await;
    let revision_before = entry.revision.clone();

    // bytes in staging, nothing in the journal, engine dropped without a close
    let handle = session
        .engine
        .open("doc.bin", Access::ReadWrite)
        .await
        .unwrap();
    let staged = payload_of(9_002, 40);
    handle.write_at(0, &staged).await.unwrap();
    drop(handle);

    let world = session.crash();
    let session = world.mount().await;
    let report = session.engine.recover().await.unwrap();
    assert_eq!(
        report.examined,
        0,
        "nothing was journalled, so recovery has nothing to settle: {}",
        describe(&report)
    );
    let attrs = session.engine.getattr("doc.bin").await.unwrap();
    assert_eq!(
        attrs.size,
        old.len() as u64,
        "the index still describes the committed file, not the staged one"
    );
    assert_eq!(attrs.revision, revision_before);
    assert!(
        session.staging_path(entry.id).exists(),
        "the dead writer's bytes are still on disk"
    );

    // a read-only open reads the committed revision: the staged bytes are the
    // writer's, and nothing confirmed them
    let served = read_file(&session.engine, "doc.bin").await.unwrap();
    assert_eq!(
        served.as_ref(),
        old.as_slice(),
        "a read-only handle must not serve bytes the writer never confirmed"
    );

    // and its close was the last close, which used to be the commit
    let after = session.engine.getattr("doc.bin").await.unwrap();
    assert_eq!(
        after.size,
        old.len() as u64,
        "closing a read-only handle published nothing, so the size cannot move"
    );
    assert_eq!(
        after.revision, revision_before,
        "and the revision stays where the committed write left it"
    );
    assert_eq!(
        read_file(&session.engine, "doc.bin")
            .await
            .unwrap()
            .as_ref(),
        old.as_slice(),
        "reading twice is still the committed file"
    );
    assert!(
        session.staging_path(entry.id).exists(),
        "the unconfirmed bytes stay staged, for a writer or for recovery"
    );

    // a writer still owns them: write access adopts the staging, the read
    // serves it, and that handle's close is what publishes it
    let writer = session
        .engine
        .open("doc.bin", Access::ReadWrite)
        .await
        .unwrap();
    assert_eq!(
        writer
            .read_at(0, staged.len() as usize)
            .await
            .unwrap()
            .as_ref(),
        staged.as_slice(),
        "a write-access handle sees the bytes the crashed writer staged"
    );
    assert_eq!(
        session.engine.getattr("doc.bin").await.unwrap().size,
        staged.len() as u64,
        "and the pending size is that writer's view while it is open"
    );
    writer.close().await.unwrap();

    let committed = session.engine.getattr("doc.bin").await.unwrap();
    assert_eq!(
        committed.size,
        staged.len() as u64,
        "the writer's close published the {} staged bytes",
        staged.len()
    );
    assert_ne!(
        committed.revision, revision_before,
        "publishing the staged bytes moves the revision"
    );
    assert_eq!(
        read_file(&session.engine, "doc.bin")
            .await
            .unwrap()
            .as_ref(),
        staged.as_slice()
    );
    assert!(
        !session.staging_path(entry.id).exists(),
        "the committed staging copy is gone"
    );
}
