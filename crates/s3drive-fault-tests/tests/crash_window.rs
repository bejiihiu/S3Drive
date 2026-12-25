//! Crash windows: the process dies between two steps of a commit, or the
//! network dies in the middle of one, and the next start has to settle what
//! is left without guessing.
//!
//! Every test here states the invariant it checks first, then arranges the
//! exact state a crash leaves behind. Most of them do it the honest way: drive
//! the engine, break the bucket with one injected fault, then drop the engine
//! without a flush, a close or any cleanup -- the disk stays where it was and
//! the next mount has to settle it. One goes through a real killed process
//! (`tests/process_kill.rs`). The rest build a journal state with the same
//! calls the engine itself makes, because a crash between `commit_file` and
//! the journal's last step cannot be triggered from outside.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::SystemTime;

use s3drive_fs::FsError;
use s3drive_metadata::{JournalOpType, JournalState, JournalStore, MetadataError, NamespaceStore};
use s3drive_namespace::Revision;
use s3drive_storage::ObjectStore;

use s3drive_fault_tests::support::{
    FaultStore, Injection, PART, SplitMix64, World, describe, payload_of,
};

/// The invariant every crash case must keep: the bucket either has the old
/// object or the complete new one, never a partial or a mixed one.
fn assert_object_is_whole(
    store: &s3drive_fault_tests::support::FaultStore,
    key: &str,
    whole: &[u8],
) {
    if let Some(bytes) = store.object(key) {
        assert!(
            bytes.as_ref() == whole,
            "the bucket holds {} bytes under {key}, which is not the {}-byte file: a half-written \
             object is exactly what a reader must never see",
            bytes.len(),
            whole.len()
        );
    }
}

/// A complete whose response was lost: the object landed, the caller was told
/// it failed. Recovery must notice the bytes are already ours and commit them,
/// not upload them again on top of a moved base.
#[tokio::test]
async fn a_lost_complete_response_is_settled_by_comparing_bytes() {
    let world = World::new("lost-complete");
    let data = payload_of(1, PART + 4096);
    let session = world.mount().await;

    let (entry, handle) = session.stage_write("big.bin", &data).await;
    world.store.arm(Injection::CompleteLandsThenFails);
    let error = handle.flush().await.unwrap_err();
    assert!(
        matches!(error, FsError::Storage(_)),
        "a lost response is not a conflict -- the engine has no way to know \
         whether to retry, so it must say so instead of guessing: {error:?}"
    );
    assert!(
        world.store.pending_injections().is_empty(),
        "the injection never fired, so this test proves nothing"
    );
    assert_object_is_whole(&world.store, &entry.object_key, &data);
    assert_eq!(
        world.store.upload_count(),
        0,
        "the failed upload was aborted"
    );

    drop(handle);
    let crash = session.crash();

    let recovered = crash.mount().await;
    let report = recovered.engine.recover().await.unwrap();
    assert!(report.failed.is_empty(), "{}", describe(&report));
    assert_eq!(
        report.resumed,
        vec![entry.id],
        "our bytes are in the bucket, so recovery resumes rather than re-ups: {}",
        describe(&report)
    );
    assert_object_is_whole(&world.store, &entry.object_key, &data);
    assert!(
        !crash.staging_path(entry.id).exists(),
        "the local copy is cache once the bucket owns the bytes"
    );

    let entry_after = recovered.engine.getattr_by_id(entry.id).await.unwrap();
    assert_eq!(entry_after.size, data.len() as u64);
    assert!(entry_after.revision.etag.is_some(), "{entry_after:?}");
    assert_eq!(recovered.read_all("big.bin").await.as_ref(), &data[..]);

    let again = recovered.engine.recover().await.unwrap();
    assert!(
        again.is_clean(),
        "recover is idempotent: {}",
        describe(&again)
    );
}

/// A complete that failed before it applied anything: nothing landed, so
/// recovery redoes the whole upload. The bucket must not have been touched in
/// between.
#[tokio::test]
async fn a_complete_that_never_applied_is_uploaded_again() {
    let world = World::new("never-applied");
    let data = payload_of(2, PART + 4096);
    let session = world.mount().await;

    let (entry, handle) = session.stage_write("big.bin", &data).await;
    world.store.arm(Injection::CompleteFailsBeforeApply);
    handle.flush().await.unwrap_err();
    assert!(
        world.store.object(&entry.object_key).is_none(),
        "the fault says nothing landed, so nothing may be there"
    );

    drop(handle);
    let crash = session.crash();

    let recovered = crash.mount().await;
    let report = recovered.engine.recover().await.unwrap();
    assert!(report.failed.is_empty(), "{}", describe(&report));
    assert_eq!(report.resumed, vec![entry.id], "{}", describe(&report));
    assert_object_is_whole(&world.store, &entry.object_key, &data);
    assert_eq!(recovered.read_all("big.bin").await.as_ref(), &data[..]);
}

/// A part that dies mid-transfer. The rule is the same one the whole upload
/// path is built on: a multipart object exists only when the complete lands, so
/// an interrupted part must leave the bucket with nothing. What it must *not*
/// do is throw away the parts that did land: the upload is the resume state,
/// and the journal names it.
#[tokio::test]
async fn an_interrupted_part_leaves_no_object_behind() {
    let world = World::new("part-interrupt").with_part_concurrency(1);
    let data = payload_of(3, PART + 4096);
    let session = world.mount().await;

    let (entry, handle) = session.stage_write("big.bin", &data).await;
    world.store.arm(Injection::PartInterrupted { part: 1 });
    let error = handle.flush().await.unwrap_err();
    assert!(matches!(error, FsError::Storage(_)), "{error:?}");
    assert!(world.store.pending_injections().is_empty());
    assert!(
        world.store.object(&entry.object_key).is_none(),
        "one part out of two is not a file"
    );
    assert_eq!(
        world.store.upload_count(),
        1,
        "the upload survives the failed part: it holds nothing yet, but the next \
         attempt continues it instead of starting over"
    );
    assert_eq!(
        world.store.aborts(),
        0,
        "a part failure is not an abort -- the upload is what makes a resume possible"
    );

    drop(handle);
    let crash = session.crash();

    let recovered = crash.mount().await;
    let report = recovered.engine.recover().await.unwrap();
    assert!(report.failed.is_empty(), "{}", describe(&report));
    assert_eq!(report.resumed, vec![entry.id], "{}", describe(&report));
    assert_object_is_whole(&world.store, &entry.object_key, &data);
    assert_eq!(recovered.read_all("big.bin").await.as_ref(), &data[..]);
}

/// The whole point of the journal's multipart record: a commit that died
/// between two parts is finished by the next start, and it sends only the parts
/// the provider does not have.
#[tokio::test]
async fn a_crashed_multipart_is_resumed_part_by_part() {
    const PARTS: u64 = 3;
    let world = World::new("part-resume").with_part_concurrency(1);
    let data = payload_of(30, (PARTS - 1) * PART + 4096);
    let session = world.mount().await;

    let (entry, handle) = session.stage_write("big.bin", &data).await;
    // part 1 lands, part 2 dies: the process never gets to abort anything
    world.store.arm(Injection::PartInterrupted { part: 2 });
    handle.flush().await.unwrap_err();
    assert!(world.store.pending_injections().is_empty());
    assert_eq!(world.store.parts(), 2, "part 1 landed, part 2 was refused");
    assert_eq!(world.store.upload_count(), 1, "the upload is still open");
    let parts_before = world.store.parts();

    drop(handle);
    let crash = session.crash();
    assert!(
        crash.staging_path(entry.id).exists(),
        "the staged bytes are the only copy and they stay"
    );

    let recovered = crash.mount().await;
    let report = recovered.engine.recover().await.unwrap();
    assert!(report.failed.is_empty(), "{}", describe(&report));
    assert_eq!(report.resumed, vec![entry.id], "{}", describe(&report));

    assert_eq!(
        world.store.part_lists(),
        1,
        "recovery asked the provider what it already holds"
    );
    assert_eq!(
        world.store.parts() - parts_before,
        (PARTS - 1) as usize,
        "only the missing parts were sent: part 1 was not uploaded twice"
    );
    assert_eq!(
        world.store.creates(),
        1,
        "the same upload was continued, not replaced"
    );
    assert_object_is_whole(&world.store, &entry.object_key, &data);

    let after = recovered.engine.getattr_by_id(entry.id).await.unwrap();
    assert_eq!(after.size, data.len() as u64);
    assert_eq!(recovered.read_all("big.bin").await.as_ref(), &data[..]);
    assert!(!crash.staging_path(entry.id).exists());

    let again = recovered.engine.recover().await.unwrap();
    assert!(again.is_clean(), "{}", describe(&again));
}

/// An upload the provider forgot (a lifecycle rule, an operator with a bucket
/// console) cannot be continued. The staged bytes are still the only copy, so
/// the operation starts over -- and still lands the whole file.
#[tokio::test]
async fn an_expired_multipart_starts_over_with_the_staged_bytes() {
    let world = World::new("part-expired").with_part_concurrency(1);
    let data = payload_of(31, PART + 4096);
    let session = world.mount().await;

    let (entry, handle) = session.stage_write("big.bin", &data).await;
    world.store.arm(Injection::PartInterrupted { part: 2 });
    handle.flush().await.unwrap_err();
    assert_eq!(world.store.upload_count(), 1, "one part is in the upload");
    drop(handle);
    let crash = session.crash();

    // the provider expired it: the id means nothing and the parts are gone
    world.store.expire_uploads();
    assert_eq!(world.store.upload_count(), 0);

    let recovered = crash.mount().await;
    let report = recovered.engine.recover().await.unwrap();
    assert!(report.failed.is_empty(), "{}", describe(&report));
    assert_eq!(report.resumed, vec![entry.id], "{}", describe(&report));
    assert_eq!(
        world.store.parts(),
        4,
        "the expired upload held nothing usable: two parts before the crash, and \
         the retried commit sent both again"
    );
    assert_eq!(
        world.store.creates(),
        2,
        "the expired upload could not be continued: a fresh one holds the file"
    );
    assert_object_is_whole(&world.store, &entry.object_key, &data);
    assert_eq!(recovered.read_all("big.bin").await.as_ref(), &data[..]);
}

/// A provider that rejected the complete (checksum or condition) took the
/// upload with it: the next attempt has to build a new one, and the staged
/// bytes are still on disk for it to build it from.
#[tokio::test]
async fn a_complete_the_provider_refused_aborts_and_keeps_staging() {
    let world = World::new("complete-checksum").with_part_concurrency(1);
    let data = payload_of(32, PART + 4096);
    let session = world.mount().await;

    let (entry, handle) = session.stage_write("big.bin", &data).await;
    world.store.arm(Injection::CompleteChecksumMismatch);
    let error = handle.flush().await.unwrap_err();
    assert!(
        matches!(&error, FsError::Storage(storage) if storage.to_string().contains("BadDigest")),
        "a rejected checksum is a storage failure with the provider's code: {error:?}"
    );
    assert!(world.store.pending_injections().is_empty());
    assert_eq!(
        world.store.aborts(),
        1,
        "the upload a refused complete leaves behind is aborted"
    );
    assert_eq!(world.store.upload_count(), 0, "nothing to resume");
    assert!(
        session.staging_path(entry.id).exists(),
        "the user's bytes stay staged"
    );
    assert!(
        world.store.object(&entry.object_key).is_none(),
        "a refused complete lands nothing"
    );

    drop(handle);
    let crash = session.crash();
    let recovered = crash.mount().await;
    let report = recovered.engine.recover().await.unwrap();
    assert!(report.failed.is_empty(), "{}", describe(&report));
    assert_eq!(report.resumed, vec![entry.id], "{}", describe(&report));
    assert_eq!(
        world.store.upload_count(),
        0,
        "the retried commit completed its upload"
    );
    assert_object_is_whole(&world.store, &entry.object_key, &data);
}

/// A dying abort is a warning, not a new failure: the upload the caller was
/// told about must still be the error it gets, and the dead upload must not
/// turn into a stuck journal row.
#[tokio::test]
async fn a_failed_abort_does_not_hide_the_original_failure() {
    let world = World::new("abort-fails");
    let data = payload_of(4, PART + 4096);
    let session = world.mount().await;

    let (entry, handle) = session.stage_write("big.bin", &data).await;
    world
        .store
        .arm_all([Injection::CompleteFailsBeforeApply, Injection::AbortFails]);
    let error = handle.flush().await.unwrap_err();
    assert!(
        matches!(error, FsError::Storage(_)),
        "the abort failure must not replace the complete failure: {error:?}"
    );
    assert!(world.store.pending_injections().is_empty());
    assert_eq!(world.store.aborts(), 1);

    drop(handle);
    let crash = session.crash();

    let recovered = crash.mount().await;
    let report = recovered.engine.recover().await.unwrap();
    assert!(report.failed.is_empty(), "{}", describe(&report));
    assert_eq!(report.resumed, vec![entry.id], "{}", describe(&report));
    assert_object_is_whole(&world.store, &entry.object_key, &data);
}

/// The crash between `commit_file` and the journal's last step: the bucket has
/// the bytes, the index has the new revision, the staging copy is still there
/// and still dirty. Settling it must not touch the entry's revision or the
/// object -- only release the local copy and close the operation.
#[tokio::test]
async fn a_committed_put_only_needs_its_local_half_finished() {
    let world = World::new("committed-local");
    let data = payload_of(5, 977);
    let session = world.mount().await;
    let (entry, handle) = session.stage_write("small.bin", &data).await;
    drop(handle);

    let now = SystemTime::now();
    let committed = Revision::new(Some("e9"), None);
    let path = session.staging_path(entry.id);
    {
        let index = session.index();
        let mut index = index.lock().await;
        let operation = index
            .begin_journal(
                entry.id,
                JournalOpType::Put,
                Revision::none(),
                Some(path.clone()),
                now,
            )
            .unwrap();
        index
            .transition_journal(operation.id, JournalState::Staged, now)
            .unwrap();
        index
            .transition_journal(operation.id, JournalState::Uploading, now)
            .unwrap();
        // the upload landed, then the process died inside `commit_file`'s
        // sibling step: entry updated, journal row still `uploading`
        world.store.external_put(&entry.object_key, &data);
        index
            .commit_file(operation.id, data.len() as u64, committed.clone(), now)
            .unwrap();
    }

    let crash = session.crash();

    let recovered = crash.mount().await;
    let report = recovered.engine.recover().await.unwrap();
    assert!(report.failed.is_empty(), "{}", describe(&report));
    assert_eq!(report.cleaned, vec![entry.id], "{}", describe(&report));
    assert!(
        report.resumed.is_empty() && report.rolled_back.is_empty(),
        "a committed operation has nothing left to upload or roll back: {}",
        describe(&report)
    );
    assert!(!crash.staging_path(entry.id).exists());
    // the stored entry, not a `getattr`: a getattr asks the bucket and would
    // adopt the etag this fixture wrote there -- the claim is about what
    // recovery left in the index
    let after = {
        let index = recovered.index();
        let index = index.lock().await;
        index.get(entry.id).unwrap()
    };
    assert_eq!(after.size, data.len() as u64);
    assert_eq!(
        after.revision, committed,
        "settling a committed operation never moves the entry's revision"
    );
    assert_object_is_whole(&world.store, &entry.object_key, &data);

    let again = recovered.engine.recover().await.unwrap();
    assert!(again.is_clean(), "{}", describe(&again));
}

/// Staging deleted from under us (a cleaner, a user, a broken disk). The
/// journal still says bytes are owed. Recovery must roll the operation back
/// with the entry unchanged -- it must not invent content, and it must not
/// leave a journal row that every later pass trips over.
#[tokio::test]
async fn staging_that_vanished_rolls_back_without_inventing_bytes() {
    let world = World::new("staging-gone");
    let data = payload_of(6, PART + 4096);
    let session = world.mount().await;
    let (entry, handle) = session.stage_write("big.bin", &data).await;
    // the journal only exists once a commit started, so make one start and
    // fail: that is the operation whose bytes then disappear
    world.store.arm(Injection::CompleteFailsBeforeApply);
    handle.flush().await.unwrap_err();
    let path = session.staging_path(entry.id);
    assert!(path.exists(), "the staged bytes must be on disk first");
    std::fs::remove_file(&path).unwrap();

    drop(handle);
    let crash = session.crash();

    let recovered = crash.mount().await;
    let report = recovered.engine.recover().await.unwrap();
    assert!(report.failed.is_empty(), "{}", describe(&report));
    assert_eq!(report.rolled_back, vec![entry.id], "{}", describe(&report));
    let after = recovered.engine.getattr_by_id(entry.id).await.unwrap();
    assert_eq!(
        after.size, 0,
        "nothing was ever told durable, nothing appears"
    );
    assert_eq!(after.revision, Revision::none());
    assert!(
        world.store.object(&entry.object_key).is_none(),
        "a rolled-back operation writes nothing to the bucket"
    );

    let again = recovered.engine.recover().await.unwrap();
    assert!(again.is_clean(), "{}", describe(&again));
    let stripped = {
        let index = recovered.index();
        let index = index.lock().await;
        index.get_staging(&path).unwrap()
    };
    assert!(
        stripped.is_none(),
        "the registry row must not outlive the bytes it described"
    );
}

/// What a seeded fault schedule decides for one iteration.
struct Plan {
    seed: u64,
    /// Somebody else wrote the object between our write and our flush.
    external: bool,
    injection: Option<Injection>,
    abort_fails: bool,
}

impl Plan {
    fn for_seed(seed: u64) -> Self {
        let mut rng = SplitMix64::new(seed);
        let external = rng.below(5) == 0;
        let part = 1 + u32::try_from(rng.below(2)).unwrap();
        let injection = match rng.below(6) {
            0 => Some(Injection::PartInterrupted { part }),
            1 => Some(Injection::CompleteLandsThenFails),
            2 => Some(Injection::CompleteFailsBeforeApply),
            3 => Some(Injection::CompletePreconditionFailed),
            4 => Some(Injection::CompleteConflict),
            _ => None,
        };
        let abort_fails = rng.below(3) == 0;
        Self {
            seed,
            external,
            injection,
            abort_fails,
        }
    }

    fn describe(&self) -> String {
        format!(
            "seed {}: external={} injection={:?} abort_fails={}",
            self.seed, self.external, self.injection, self.abort_fails
        )
    }
}

/// The property the whole journal exists for, over a fixed set of seeds:
/// **after a crash and one recovery pass, the file is either entirely the old
/// version or entirely the new one, the bucket never holds a partial object,
/// and a second pass has nothing to do.**
///
/// Each seed arms one deterministic fault, optionally puts a foreign write in
/// the bucket, stages a two-part file, flushes, then takes a crash image.
#[tokio::test]
async fn every_seeded_crash_ends_in_a_world_that_agrees_with_itself() {
    const SEEDS: u64 = 16;
    let foreign: &[u8] = b"someone else's version, nobody told us";

    for seed in 0..SEEDS {
        let plan = Plan::for_seed(seed);
        let world = World::new(&format!("seeded-{seed}"));
        let data = payload_of(seed + 100, PART + 4096);
        let session = world.mount().await;
        let (entry, handle) = session.stage_write("big.bin", &data).await;

        if plan.external {
            world.store.external_put(&entry.object_key, foreign);
        }
        if let Some(injection) = plan.injection {
            world.store.arm(injection);
        }
        if plan.abort_fails {
            world.store.arm(Injection::AbortFails);
        }

        let flush = handle.flush().await;
        if let Some(injection) = plan.injection
            && !plan.external
        {
            assert!(
                !world.store.pending_injections().contains(&injection),
                "{}: the armed injection never fired, the test proves nothing",
                plan.describe()
            );
        }
        if plan.external {
            // a foreign write under the base revision may surface as a
            // conflict (the write condition caught it) or as a storage
            // failure (an injected fault caught it first) -- what it may
            // never do is succeed
            assert!(
                flush.is_err(),
                "{}: a foreign write under the base revision must not be overwritten: {flush:?}",
                plan.describe()
            );
        }

        drop(handle);
        let crash = session.crash();

        // the invariant, before recovery even runs: whatever the bucket holds
        // is a whole version of the file, never a fragment of ours
        if let Some(bytes) = world.store.object(&entry.object_key) {
            assert!(
                bytes.as_ref() == data.as_slice() || bytes.as_ref() == foreign,
                "{}: the bucket holds {} bytes that are neither version of the file",
                plan.describe(),
                bytes.len()
            );
        }

        let recovered = crash.mount().await;
        let report = recovered.engine.recover().await.unwrap();
        let after = recovered.engine.getattr_by_id(entry.id).await.unwrap();

        if plan.external {
            assert!(
                report.conflicts.contains(&entry.id),
                "{}: recovery must surface the conflict, not settle it: {}",
                plan.describe(),
                describe(&report)
            );
            assert_eq!(
                after.size,
                0,
                "{}: the entry never saw a successful commit",
                plan.describe()
            );
            assert_eq!(after.revision, Revision::none(), "{}", plan.describe());
            assert_eq!(
                world.store.object(&entry.object_key).as_deref(),
                Some(foreign),
                "{}: the other writer's bytes are untouched",
                plan.describe()
            );
            assert!(
                crash.staging_path(entry.id).exists(),
                "{}: our bytes stay staged for the user to resolve",
                plan.describe()
            );

            let again = recovered.engine.recover().await.unwrap();
            assert_eq!(
                report,
                again,
                "{}: a second pass over a conflict changes nothing",
                plan.describe()
            );
            assert_eq!(
                world.store.object(&entry.object_key).as_deref(),
                Some(foreign),
                "{}",
                plan.describe()
            );
            continue;
        }

        assert!(
            report.failed.is_empty(),
            "{}: recovery failed: {}",
            plan.describe(),
            describe(&report)
        );
        let whole = world.store.object(&entry.object_key);
        match after.size {
            size if size == data.len() as u64 => {
                assert_eq!(
                    whole.as_deref(),
                    Some(data.as_slice()),
                    "{}: the index says the file is committed, the bucket has to agree",
                    plan.describe()
                );
                assert_eq!(
                    recovered.read_all("big.bin").await.as_ref(),
                    &data[..],
                    "{}",
                    plan.describe()
                );
                assert!(
                    !crash.staging_path(entry.id).exists(),
                    "{}",
                    plan.describe()
                );
            }
            0 => {
                assert_eq!(after.revision, Revision::none(), "{}", plan.describe());
                assert!(
                    whole.is_none(),
                    "{}: a rolled-back first upload leaves no object",
                    plan.describe()
                );
            }
            size => panic!(
                "{}: the file came back as {size} bytes, which is neither the old size nor the \
                 new one ({})",
                plan.describe(),
                data.len()
            ),
        }
        let again = recovered.engine.recover().await.unwrap();
        assert!(
            again.is_clean(),
            "{}: recovery is idempotent: {}",
            plan.describe(),
            describe(&again)
        );
    }
}

/// The empty-file path: a truncate to zero commits a single `PutObject` with
/// an empty body, and that put can land without answering too. Same rule as
/// the multipart case -- the next start compares what it has (nothing, zero
/// bytes) with what the bucket has (an empty object) and commits it.
#[tokio::test]
async fn a_lost_put_response_for_an_empty_file_is_settled_by_size() {
    let world = World::new("empty-put");
    let session = world.mount().await;
    let entry = session.commit_write("a.bin", b"a body").await;

    let handle = session
        .engine
        .open_entry(entry.clone(), s3drive_fs::Access::ReadWrite)
        .await
        .unwrap();
    handle.truncate(0).await.unwrap();
    world.store.arm(Injection::PutLandsThenFails);
    let error = handle.flush().await.unwrap_err();
    assert!(
        matches!(error, FsError::Storage(_)),
        "the answer was lost, so the flush cannot claim success: {error:?}"
    );
    assert_eq!(
        world.store.puts(),
        1,
        "one empty put, not a multipart upload"
    );
    assert_eq!(
        world.store.object(&entry.object_key).map(|b| b.len()),
        Some(0),
        "the empty object did land"
    );

    drop(handle);
    let crash = session.crash();
    let recovered = crash.mount().await;
    let report = recovered.engine.recover().await.unwrap();
    assert!(report.failed.is_empty(), "{}", describe(&report));
    assert_eq!(report.resumed, vec![entry.id], "{}", describe(&report));

    let after = recovered.engine.getattr_by_id(entry.id).await.unwrap();
    assert_eq!(after.size, 0);
    assert_ne!(
        after.revision, entry.revision,
        "the empty version is a new revision, not the old one with size 0"
    );
    assert_eq!(recovered.read_all("a.bin").await.len(), 0);
    let again = recovered.engine.recover().await.unwrap();
    assert!(again.is_clean(), "{}", describe(&again));
}

/// The database held by someone else -- a backup tool, an antivirus scanner, a
/// second reader mid-transaction. sqlite answers `SQLITE_BUSY` once the busy
/// timeout expires, and the engine has to surface that as a typed metadata
/// failure: no hang, no panic, no half-written row. Once the lock is released
/// the very same call works, which is what makes an external lock survivable
/// rather than fatal.
#[tokio::test]
async fn a_locked_metadata_database_is_a_typed_error_and_a_retry_works() {
    use rusqlite::ErrorCode;

    let world = World::new("db-locked").with_busy_timeout(std::time::Duration::from_millis(200));
    let session = world.mount().await;
    session.commit_write("a.bin", b"bytes").await;

    let holder = rusqlite::Connection::open(&world.db_path).unwrap();
    holder.execute_batch("BEGIN IMMEDIATE;").unwrap();

    let error = session
        .engine
        .create_file("", "blocked.bin")
        .await
        .expect_err("a held write lock has to fail the call, not wait forever");
    match &error {
        FsError::Metadata(MetadataError::Sqlite(rusqlite::Error::SqliteFailure(code, _))) => {
            assert_eq!(code.code, ErrorCode::DatabaseBusy, "{error:?}");
        }
        other => panic!("expected SQLITE_BUSY, got {other:?}"),
    }

    holder.execute_batch("ROLLBACK;").unwrap();
    drop(holder);

    let created = session
        .engine
        .create_file("", "blocked.bin")
        .await
        .expect("the same call works once the lock is gone");
    assert_eq!(created.name, "blocked.bin");
    assert_eq!(
        session
            .engine
            .lookup("", "blocked.bin")
            .await
            .unwrap()
            .map(|e| e.id),
        Some(created.id)
    );
}

/// A journal operation stamped in the future -- exactly what a clock that was
/// ahead when the write happened, or a clock that was set back afterwards,
/// leaves behind. `recover_journal` considers rows older than `now - min_age`
/// (`s3drive-metadata/src/journal/queries.rs`), and a future-dated row is
/// *never* older than that: the mount-path recovery used to be blind to it
/// until wall clock caught up with the stamp, which can be days. Freshness is
/// a guard against racing a live writer, and a writer reading this clock
/// cannot have touched a row stamped ahead of it, so a future stamp is
/// recovered like a stale one.
#[tokio::test]
async fn a_future_stamped_operation_is_still_recovered() {
    use s3drive_consistency::{RecoveryAction, RecoveryManager, RecoveryPolicy, StagedPolicy};
    use s3drive_metadata::{MetadataDb, StagingStore};
    use tokio_util::sync::CancellationToken;

    let world = World::new("clock-skew");
    let data = payload_of(7, PART + 4096);
    let session = world.mount().await;
    let (entry, handle) = session.stage_write("skewed.bin", &data).await;
    world.store.arm(Injection::CompleteFailsBeforeApply);
    handle.flush().await.unwrap_err();
    let staged = session.staging_path(entry.id);
    drop(handle);
    let crash = session.crash();

    // a day in the future: the row was written by a clock that ran ahead
    {
        let connection = rusqlite::Connection::open(&crash.db_path).unwrap();
        let shift = 24i64 * 60 * 60 * 1_000_000_000;
        connection
            .execute(
                "UPDATE journal_operations SET updated_at = updated_at + ?1, \
                 created_at = created_at + ?1",
                rusqlite::params![shift],
            )
            .unwrap();
    }

    let now = SystemTime::now();
    let mut db = MetadataDb::open(&crash.db_path, crash.mode.clone(), now).unwrap();
    let manager = RecoveryManager::new(RecoveryPolicy {
        min_age: std::time::Duration::from_secs(30),
        staged: StagedPolicy::Resume,
        upload_grace: std::time::Duration::from_secs(3600),
    });
    let cancel = CancellationToken::new();
    let report = manager
        .recover(
            &mut db,
            Some(&*world.store as &dyn ObjectStore),
            now,
            &cancel,
        )
        .await
        .unwrap();
    match report.actions() {
        [RecoveryAction::ResumedUpload { entry: resumed, .. }] => assert_eq!(*resumed, entry.id),
        other => panic!("a future stamp must not park the operation: {other:?}"),
    }
    let still_open = db.list_pending_journal().unwrap();
    assert_eq!(
        still_open.len(),
        1,
        "the work is still owed, and it was handed back rather than settled"
    );
    assert_eq!(
        still_open[0].retry_count, 1,
        "the pass really looked at the operation"
    );
    assert!(
        still_open[0].updated_at <= now,
        "the pass re-stamped it with our clock: {:?}",
        still_open[0].updated_at
    );
    assert!(
        world.store.object(&entry.object_key).is_none(),
        "resume hands the work back; it does not upload it"
    );
    assert!(
        staged.exists(),
        "the staged bytes are still the only copy and they stay pinned"
    );
    assert!(
        db.staging_can_evict(&staged)
            .map_or(true, |evictable| !evictable),
        "a resumed upload is pinned, so eviction cannot eat it before the retry"
    );
}

/// A listing that drops the connection in the middle of a recovery pass: the
/// pass has to fail loudly and leave the journal exactly as it was, and the
/// next pass (bucket back) has to finish the job.
#[tokio::test]
async fn a_broken_listing_fails_the_pass_and_the_next_one_finishes_it() {
    use s3drive_consistency::{RecoveryManager, RecoveryPolicy, StagedPolicy};
    use s3drive_metadata::MetadataDb;
    use tokio_util::sync::CancellationToken;

    let world = World::new("list-breaks");
    let data = payload_of(8, PART + 4096);
    let session = world.mount().await;
    let (entry, handle) = session.stage_write("big.bin", &data).await;
    world.store.arm(Injection::PartInterrupted { part: 2 });
    handle.flush().await.unwrap_err();
    drop(handle);
    let crash = session.crash();

    let now = SystemTime::now();
    let mut db = MetadataDb::open(&crash.db_path, crash.mode.clone(), now).unwrap();
    let manager = RecoveryManager::new(RecoveryPolicy {
        min_age: std::time::Duration::ZERO,
        staged: StagedPolicy::Resume,
        upload_grace: std::time::Duration::from_secs(3600),
    });
    let cancel = CancellationToken::new();

    world.store.arm(Injection::ListUploadsBreaks);
    let error = manager
        .recover(
            &mut db,
            Some(&*world.store as &dyn ObjectStore),
            now,
            &cancel,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, s3drive_consistency::ConsistencyError::Storage(_)),
        "a dead listing is a storage failure, not a silent success: {error:?}"
    );
    assert_eq!(
        db.list_pending_journal().unwrap().len(),
        1,
        "the operation is untouched"
    );

    // the next pass has to look at the operation again: `recover_journal`
    // stamped it with `now`, so a pass at the same instant would skip it
    let later = now + std::time::Duration::from_secs(1);
    let report = manager
        .recover(
            &mut db,
            Some(&*world.store as &dyn ObjectStore),
            later,
            &cancel,
        )
        .await
        .unwrap();
    match report.actions() {
        [s3drive_consistency::RecoveryAction::ResumedUpload { entry: resumed, .. }] => {
            assert_eq!(*resumed, entry.id)
        }
        other => panic!("expected the upload to be handed back for resuming: {other:?}"),
    }
    assert!(
        world.store.object(&entry.object_key).is_none(),
        "the pass hands the work back; the engine is what uploads"
    );
    let after = db.get_entry(entry.id).unwrap().unwrap();
    assert_eq!(
        after.size, 0,
        "nothing was committed, so the entry keeps its old size"
    );
}

/// A provider that confirmed SHA-256 is sent the object's checksum on the
/// complete -- and the value is the composite one S3 defines for a multipart
/// object, not the digest of the whole file: SHA-256 over the raw digests of the
/// parts, in part order. An endpoint that verifies it has something to verify
/// against; a wrong shape would fail every large commit on such a provider.
#[tokio::test]
async fn a_complete_carries_the_composite_sha256() {
    use s3drive_core::ChecksumAlgorithm;
    use sha2::Digest as _;

    let world = World::new("composite-checksum")
        .with_store(FaultStore::arc_with_checksums(vec![
            ChecksumAlgorithm::Sha256,
        ]))
        .with_part_concurrency(1);
    let data = payload_of(33, PART + 4096);
    let session = world.mount().await;

    let entry = session.commit_write("big.bin", &data).await;
    assert_eq!(
        world
            .store
            .object(&entry.object_key)
            .map(|bytes| bytes.len()),
        Some(data.len())
    );

    let mut checksum_of_checksums = sha2::Sha256::new();
    for chunk in data.chunks(PART as usize) {
        checksum_of_checksums.update(sha2::Sha256::digest(chunk));
    }
    let expected = s3drive_utils::base64_encode(&checksum_of_checksums.finalize());

    let sent = world.store.complete_checksums();
    assert_eq!(sent.len(), 1, "one complete, one checksum");
    let checksum = sent[0]
        .clone()
        .expect("an endpoint that confirmed SHA-256 gets a checksum");
    assert_eq!(checksum.clone().algorithm(), ChecksumAlgorithm::Sha256);
    assert_eq!(
        checksum.value(),
        expected,
        "the complete carries the checksum of the part digests"
    );
}
