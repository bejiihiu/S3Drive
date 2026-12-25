//! Races: two writers on one bucket, and one reader while a commit is in
//! flight.
//!
//! Both are driven by a barrier, not by a sleep: the fake bucket parks inside
//! a call until the test opens the gate, so the "other" side of the race runs
//! at exactly the interesting moment and the outcome is the same on every
//! machine and every run.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use bytes::Bytes;
use s3drive_cache::{BlockFetchError, CacheError};
use s3drive_fault_tests::support::{FaultStore, Gate, World};
use s3drive_fs::{Access, FsError};

/// Two volumes over one bucket, the same path in native mode, one key. The
/// second writer staged its bytes against "the object does not exist"; by the
/// time it commits, the first writer's object is there. The write condition
/// is the only thing standing between a user and a silent overwrite, and the
/// second writer has to come back with a *conflict* -- local bytes kept, the
/// other side untouched.
#[tokio::test]
async fn a_second_writer_cannot_silently_overwrite_the_first() {
    let store = FaultStore::arc();
    let alice_world = World::native("writer-alice").with_store(store.clone());
    let bob_world = World::native("writer-bob").with_store(store.clone());

    let alice = alice_world.mount().await;
    let alice_entry = alice.commit_write("shared.txt", b"alice was here").await;
    let bucket_key = alice_entry.object_key.clone();
    assert_eq!(
        store.object(&bucket_key).as_deref(),
        Some(b"alice was here".as_slice())
    );

    let bob = bob_world.mount().await;
    let (bob_entry, handle) = bob.stage_write("shared.txt", b"bob was here").await;
    assert_eq!(
        bob_entry.object_key, bucket_key,
        "native mode maps a path to a key, which is the whole point of the test"
    );
    let error = handle.flush().await.unwrap_err();
    assert!(
        error.is_conflict(),
        "the object moved under bob's base revision, so bob gets a conflict: {error:?}"
    );
    assert!(
        store.pending_injections().is_empty(),
        "this conflict has to come from the write condition, not from a fault"
    );
    assert_eq!(
        store.object(&bucket_key).as_deref(),
        Some(b"alice was here".as_slice()),
        "the other writer's bytes are exactly where they were"
    );
    assert!(
        bob_world.staging_path(bob_entry.id).exists(),
        "bob's bytes are still staged: a conflict keeps the local copy"
    );
    let bob_after = bob.engine.getattr_by_id(bob_entry.id).await.unwrap();
    assert_eq!(
        bob_after.revision,
        s3drive_namespace::Revision::none(),
        "the index never claims a commit that did not happen (the 12-byte pending size is the \
         staged overlay, not a revision)"
    );
}

/// The bucket accepted our complete but the answer is still on the wire: the
/// object already carries the new bytes under a new etag, the index still
/// says the old revision. A reader that arrives now must not receive those
/// new bytes as if they were the old version -- the fetcher compares the etag
/// it asked for with the one the store returns and refuses the mismatch. Once
/// the commit lands, the same reader sees the new version.
#[tokio::test]
async fn a_reader_during_a_commit_gets_the_old_version_or_an_error_never_a_mix() {
    let world = World::new("reader-race");
    let writer = world.mount().await;
    let old: Bytes = Bytes::from_static(b"the first version");
    let new: Bytes = Bytes::from_static(b"the second version!");
    let entry = writer.commit_write("doc.txt", &old).await;

    // a reader that already read the file: its answer is the old version, and
    // it never has to touch the bucket again
    let before = world.sibling("before").mount().await;
    assert_eq!(before.read_all("doc.txt").await, old);

    // a reader that has cached nothing yet, mounted while the commit is about
    // to be in flight
    let during = world.sibling("during").mount().await;

    let handle = writer
        .engine
        .open_entry(entry.clone(), Access::ReadWrite)
        .await
        .unwrap();
    let mut staged = new.to_vec();
    staged.extend_from_slice(b" and a tail"); // same prefix, longer file
    handle.write_at(0, &staged).await.unwrap();

    let gate = Gate::new();
    world.store.gate_complete_after_apply(gate.clone());
    let flush = {
        let engine = writer.engine.clone();
        let id = entry.id;
        tokio::spawn(async move { engine.flush_entry(id).await })
    };
    gate.wait_until_reached().await;
    assert!(gate.reached());

    // the bucket has the new bytes and a new etag. a reader whose last look is
    // still inside the ttl does not ask again: it keeps the revision the index
    // knows, and the blocks cached under it are the old version, whole.
    assert_eq!(
        before.read_all("doc.txt").await,
        old,
        "a reader inside the ttl serves the version it knew"
    );

    // this one has cached nothing and its look is due, so the open asks the
    // bucket and adopts the new revision -- it gets the whole new file. a
    // reader that does not ask (the check off, or the ttl covering it) gets a
    // typed mismatch from the fetcher. either answer, never a mix.
    let raced = during.try_read_all("doc.txt").await;
    match &raced {
        Ok(bytes) => assert_eq!(
            bytes.as_ref(),
            &staged[..],
            "a revalidated reader gets the whole new version"
        ),
        Err(FsError::Cache(CacheError::Fetch(BlockFetchError::Permanent(reason)))) => {
            assert!(
                reason.contains("moved"),
                "the reader has to say the object moved, not invent bytes: {reason}"
            );
        }
        other => panic!(
            "a reader in the commit window must get one whole version, got {:?}",
            other.as_ref().map(Bytes::len)
        ),
    }

    gate.open();
    flush.await.unwrap().expect("the commit itself succeeds");
    assert_eq!(
        writer.engine.getattr_by_id(entry.id).await.unwrap().size,
        staged.len() as u64
    );

    // now the same reader resolves the new revision and sees the new file
    let after = during.read_all("doc.txt").await;
    assert_eq!(after.as_ref(), staged.as_slice());
}
