//! Behaviour of the engine through its public surface: what a Windows caller
//! would see after a write, a conflict, a crash and a delete.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use s3drive_consistency::conflict::{ConflictPolicy, ConflictResolver};
use s3drive_fs::{Access, DeleteOutcome, FsError, SetTimes};
use s3drive_metadata::MetadataError;
use s3drive_namespace::IndexError;
use support::{CompleteFault, FakeStore, Harness};

/// The mount's conflict area, read the way the CLI reads it.
fn resolver(h: &Harness) -> ConflictResolver {
    ConflictResolver::new(h.dir.join("conflicts"), ConflictPolicy::Manual)
}

#[tokio::test]
async fn write_is_readable_through_another_handle_before_commit() {
    let h = Harness::new().await;
    let file = h.create_file("a.txt").await;

    let writer = h.engine.open("a.txt", Access::ReadWrite).await.unwrap();
    writer.write_at(0, b"hello world").await.unwrap();

    // a second handle sees the staged bytes without any flush: a writer is
    // still holding the entry, so staging is the live copy of the file
    let reader = h.engine.open("a.txt", Access::Read).await.unwrap();
    assert_eq!(
        reader.read_at(0, 11).await.unwrap(),
        Bytes::from_static(b"hello world")
    );
    assert_eq!(
        h.engine.getattr("a.txt").await.unwrap().size,
        11,
        "the writer's pending size is what the volume reports"
    );

    // the writer's close is the durability point even while a reader holds
    // the entry: nothing else would ever publish these bytes
    writer.close().await.unwrap();
    assert_eq!(h.object(&file).unwrap(), Bytes::from_static(b"hello world"));
    let committed = h.engine.getattr_by_id(file.id).await.unwrap();
    assert_eq!(committed.size, 11);
    assert!(committed.revision.etag.is_some(), "commit sets a revision");

    // and the reader still reads the bytes, now from the committed revision
    assert_eq!(
        reader.read_at(0, 11).await.unwrap(),
        Bytes::from_static(b"hello world")
    );
    assert!(
        h.object(&file).is_some(),
        "a reader's close publishes nothing"
    );
    reader.close().await.unwrap();
    assert_eq!(h.engine.getattr_by_id(file.id).await.unwrap(), committed);
}

/// A staging file that survived a dead writer is *unconfirmed* bytes: no
/// journal row, nobody to answer for them. A read-only handle must not adopt
/// them, must not serve them, and its close must publish nothing -- otherwise
/// a read is a write and a reader is handed a commit it never asked for.
#[tokio::test]
async fn a_leftover_staging_is_invisible_to_a_read_only_handle() {
    let h = Harness::new().await;
    let file = h.create_file("s.txt").await;
    let committed = Bytes::from_static(b"the committed version");
    {
        let writer = h.engine.open("s.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, &committed).await.unwrap();
        writer.close().await.unwrap();
    }
    let base = h.engine.getattr_by_id(file.id).await.unwrap();

    // bytes in staging, nothing in the journal, engine gone without a close:
    // the shape a killed writer leaves behind
    {
        let writer = h.engine.open("s.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"bytes nobody confirmed").await.unwrap();
        drop(writer);
    }
    let (index, store, dir) = h.restart();
    let h = Harness::over(index, store, dir).await;
    let staging = h.dir.join("staging").join(format!("{}.stage", file.id));
    assert!(
        staging.exists(),
        "the dead writer's staging file is still on disk"
    );
    let before = h.engine.getattr_by_id(file.id).await.unwrap();
    assert_eq!(before.size, base.size, "the crash moved nothing");
    assert_eq!(before.revision, base.revision);

    // a read-only handle reads the committed revision, at the committed size
    let reader = h.engine.open("s.txt", Access::Read).await.unwrap();
    assert_eq!(
        reader.read_at(0, 64).await.unwrap(),
        committed,
        "a read-only handle must not serve bytes the writer never confirmed"
    );
    assert_eq!(
        h.engine.getattr("s.txt").await.unwrap().size,
        base.size,
        "and must not report the staged size"
    );

    // its close is bookkeeping: no commit, no revision, no conflict
    reader.close().await.unwrap();
    let after = h.engine.getattr_by_id(file.id).await.unwrap();
    assert_eq!(after.size, base.size, "a reader's close publishes nothing");
    assert_eq!(after.revision, base.revision, "and moves no revision");
    assert_eq!(
        h.object(&file).unwrap(),
        committed,
        "the bucket still holds what the writer committed"
    );
    assert!(
        staging.exists(),
        "the unconfirmed bytes stay staged, for a writer or for recovery"
    );
    assert_eq!(
        h.engine.local_state_count().await,
        0,
        "a read-only close leaves no local state behind"
    );
}

/// A read-only close has no commit to make, so it can never be handed the
/// commit's conflict -- not even when it is the last close and the staged
/// bytes *would* conflict. The writer's bytes stay staged for whoever owns
/// them; the reader only lets go.
#[tokio::test]
async fn a_reader_close_never_conflicts_even_when_the_commit_would() {
    let h = Harness::new().await;
    let file = h.create_file("rc.txt").await;
    let local = vec![b'c'; support::BLOCK as usize];
    let theirs = vec![b'b'; support::BLOCK as usize];
    {
        let writer = h.engine.open("rc.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, &local).await.unwrap();
        writer.close().await.unwrap();
    }

    let writer = h.engine.open("rc.txt", Access::ReadWrite).await.unwrap();
    writer.write_at(0, b"local edit").await.unwrap();
    // somebody else moves the object between our write and our close
    h.store.external_put(&file.object_key, &theirs);

    // a reader sees the live writer's staged bytes, and nothing else
    let reader = h.engine.open("rc.txt", Access::Read).await.unwrap();
    assert_eq!(
        reader.read_at(0, 10).await.unwrap(),
        Bytes::from_static(b"local edit")
    );
    // the writer is gone without a close (an application that was killed), so
    // the reader's close is the last one -- and it is not a committer
    drop(writer);
    reader
        .close()
        .await
        .expect("a read-only close has nothing to publish and nothing to refuse");

    assert_eq!(
        h.object(&file).unwrap(),
        Bytes::from(theirs),
        "the moved object is untouched"
    );
    assert!(
        h.dir
            .join("staging")
            .join(format!("{}.stage", file.id))
            .exists(),
        "the writer's bytes are kept for whoever resolves the conflict"
    );
}

#[tokio::test]
async fn truncate_cuts_and_extends_with_zeros() {
    let h = Harness::new().await;
    let file = h.create_file("t.txt").await;
    let handle = h.engine.open("t.txt", Access::ReadWrite).await.unwrap();

    handle.write_at(0, b"0123456789").await.unwrap();
    handle.truncate(5).await.unwrap();
    assert_eq!(
        handle.read_at(0, 10).await.unwrap(),
        Bytes::from_static(b"01234"),
        "a read past EOF is short, not stale"
    );
    assert_eq!(h.engine.getattr("t.txt").await.unwrap().size, 5);

    // extend across a block boundary: the new tail reads as zeros
    handle.truncate(support::BLOCK + 6).await.unwrap();
    let grown = handle
        .read_at(0, (support::BLOCK + 6) as usize)
        .await
        .unwrap();
    assert_eq!(&grown[..5], b"01234");
    assert!(grown[5..].iter().all(|byte| *byte == 0));

    handle.close().await.unwrap();
    let committed = h.object(&file).unwrap();
    assert_eq!(committed.len() as u64, support::BLOCK + 6);
    assert_eq!(&committed[..5], b"01234");
    assert!(committed[5..].iter().all(|byte| *byte == 0));
}

#[tokio::test]
async fn a_moved_object_turns_a_commit_into_a_conflict() {
    let h = Harness::new().await;
    let file = h.create_file("c.txt").await;
    let ours = vec![b'a'; support::BLOCK as usize];
    let theirs = vec![b'b'; support::BLOCK as usize];
    let local = vec![b'c'; support::BLOCK as usize];

    let first = h.engine.open("c.txt", Access::ReadWrite).await.unwrap();
    first.write_at(0, &ours).await.unwrap();
    first.close().await.unwrap();
    let base = h.engine.getattr_by_id(file.id).await.unwrap().revision;

    // somebody else overwrites the object while our writer already holds the
    // file: the open adopted nothing (a live write keeps its base), so the
    // commit is based on the revision we committed and must be refused
    let writer = h.engine.open("c.txt", Access::ReadWrite).await.unwrap();
    let their_etag = h.store.external_put(&file.object_key, &theirs);
    writer.write_at(0, &local).await.unwrap();
    let error = writer.flush().await.unwrap_err();
    let (record, preserved) = match error {
        FsError::Conflict {
            copies: Some(copies),
            ..
        } => (copies.record, copies.preserved),
        other => panic!("expected a catalogued conflict, got {other:?}"),
    };
    assert!(record.is_file(), "the record is on disk");

    // the other writer's bytes are untouched, our revision is unchanged, and
    // the local bytes are still readable through the handle
    assert_eq!(h.object(&file).unwrap(), Bytes::from(theirs));
    let still = h.engine.getattr_by_id(file.id).await.unwrap();
    assert_eq!(still.revision, base, "a conflict never moves the revision");
    assert_eq!(still.size, support::BLOCK);
    assert_eq!(
        writer.read_at(0, support::BLOCK as usize).await.unwrap(),
        Bytes::from(local.clone())
    );
    assert_eq!(h.store.upload_count(), 0, "the failed upload was aborted");

    // ...and the decision is now visible: a copy of the local bytes in the
    // conflict area, one record, the staging bytes still held
    assert_eq!(
        std::fs::read(&preserved).unwrap(),
        local,
        "the conflict area holds exactly the bytes the user wrote"
    );
    assert!(
        h.dir
            .join("staging")
            .join(format!("{}.stage", file.id))
            .exists(),
        "a parked conflict keeps the staging copy"
    );
    let open = resolver(&h).open_conflicts().await.unwrap();
    assert_eq!(open.len(), 1, "{open:?}");
    let record = &open[0];
    assert_eq!(record.object_key, file.object_key);
    assert_eq!(record.size, support::BLOCK, "the record knows the size");
    assert_eq!(
        record.remote_revision.etag.as_deref(),
        Some(their_etag.trim_matches('"')),
        "the record names the revision the bucket holds"
    );
    assert_eq!(record.preserved, preserved);
    assert!(record.is_open(), "manual is the default policy");
}

#[tokio::test]
async fn commit_is_refused_when_the_provider_never_confirmed_conditions() {
    let h = Harness::with_store(Arc::new(FakeStore::unconditioned())).await;
    h.create_file("n.txt").await;

    let writer = h.engine.open("n.txt", Access::ReadWrite).await.unwrap();
    writer.write_at(0, b"x").await.unwrap();
    let error = writer.flush().await.unwrap_err();
    assert!(
        matches!(
            error,
            FsError::ConditionalWritesUnavailable {
                operation: "commit"
            }
        ),
        "got {error:?}"
    );
}

#[tokio::test]
async fn a_multipart_commit_refuses_when_the_complete_drops_its_condition() {
    // the endpoint takes the condition on a put but ignores it on complete:
    // the upload must stop before it overwrites somebody else's object. the
    // file is small on purpose, so the single-put threshold is switched off
    // here: this case is about the complete, not about the shape a small
    // commit takes (that is `a_small_file_commits_as_one_put`)
    let h = Harness::with_store_tuned(Arc::new(FakeStore::confirms_put_only()), |config| {
        config.with_put_threshold(0)
    })
    .await;
    h.create_file("m.txt").await;

    let writer = h.engine.open("m.txt", Access::ReadWrite).await.unwrap();
    writer.write_at(0, b"three").await.unwrap();
    let error = writer.flush().await.unwrap_err();
    assert!(
        matches!(
            error,
            FsError::ConditionalWritesUnavailable {
                operation: "complete_multipart"
            }
        ),
        "got {error:?}"
    );
    assert_eq!(h.store.upload_count(), 0, "the upload was aborted");

    // the documented escape hatch: an operator who says so gets the write
    let h = Harness::with_store_tuned(Arc::new(FakeStore::confirms_put_only()), |config| {
        config
            .with_unconditional_commits(true)
            .with_put_threshold(0)
    })
    .await;
    let file = h.create_file("m.txt").await;
    let writer = h.engine.open("m.txt", Access::ReadWrite).await.unwrap();
    writer.write_at(0, b"three").await.unwrap();
    writer.flush().await.unwrap();
    assert_eq!(h.object(&file).unwrap(), Bytes::from_static(b"three"));
}

#[tokio::test]
async fn recovery_accepts_an_upload_whose_response_was_lost() {
    let h = Harness::new().await;
    let file = h.create_file("r.txt").await;
    {
        let writer = h.engine.open("r.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"durable bytes").await.unwrap();
        h.store.set_fault(CompleteFault::LandThenFail);
        let error = writer.flush().await.unwrap_err();
        assert!(matches!(error, FsError::Storage(_)), "got {error:?}");
    }

    let (index, store, dir) = h.restart();
    store.set_fault(CompleteFault::None);
    let h = Harness::over(index, store, dir).await;

    let report = h.engine.recover().await.unwrap();
    assert_eq!(report.resumed, vec![file.id], "{report:?}");
    assert!(report.conflicts.is_empty() && report.rolled_back.is_empty());

    assert_eq!(
        h.object(&file).unwrap(),
        Bytes::from_static(b"durable bytes")
    );
    let entry = h.engine.getattr_by_id(file.id).await.unwrap();
    assert_eq!(entry.size, 13);
    let reader = h.engine.open("r.txt", Access::Read).await.unwrap();
    assert_eq!(
        reader.read_at(0, 13).await.unwrap(),
        Bytes::from_static(b"durable bytes")
    );
}

#[tokio::test]
async fn recovery_reuploads_when_nothing_landed() {
    let h = Harness::new().await;
    let file = h.create_file("p.txt").await;
    {
        let writer = h.engine.open("p.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"never sent").await.unwrap();
        h.store.set_fault(CompleteFault::FailBeforeApply);
        assert!(writer.flush().await.is_err());
    }
    assert!(h.object(&file).is_none());

    let (index, store, dir) = h.restart();
    store.set_fault(CompleteFault::None);
    let h = Harness::over(index, store, dir).await;

    let report = h.engine.recover().await.unwrap();
    assert_eq!(report.resumed, vec![file.id], "{report:?}");
    assert_eq!(h.object(&file).unwrap(), Bytes::from_static(b"never sent"));
}

#[tokio::test]
async fn recovery_keeps_local_bytes_when_the_remote_moved() {
    let h = Harness::new().await;
    let file = h.create_file("x.txt").await;
    {
        let writer = h.engine.open("x.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"ours").await.unwrap();
        h.store.set_fault(CompleteFault::FailBeforeApply);
        assert!(writer.flush().await.is_err());
    }
    // the object changed while we were down: a different size, so the bytes
    // cannot be ours
    h.store.external_put(&file.object_key, b"someone else");

    let (index, store, dir) = h.restart();
    store.set_fault(CompleteFault::None);
    let h = Harness::over(index, store, dir).await;

    let report = h.engine.recover().await.unwrap();
    assert_eq!(report.conflicts, vec![file.id], "{report:?}");
    assert_eq!(
        h.object(&file).unwrap(),
        Bytes::from_static(b"someone else"),
        "recovery never overwrites a moved object"
    );
    let entry = h.engine.getattr_by_id(file.id).await.unwrap();
    assert_eq!(
        entry.size, 0,
        "the entry still describes the committed object"
    );
}

#[tokio::test]
async fn recovery_rolls_back_when_the_staged_bytes_are_gone() {
    let h = Harness::new().await;
    let file = h.create_file("g.txt").await;
    {
        let writer = h.engine.open("g.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"lost").await.unwrap();
        h.store.set_fault(CompleteFault::FailBeforeApply);
        assert!(writer.flush().await.is_err());
    }
    // staging was evicted (or the disk died): the bytes we were told about
    // are not recoverable, and the operation must close without inventing any
    let staging = h.dir.join("staging").join(format!("{}.stage", file.id));
    tokio::fs::remove_file(&staging).await.unwrap();

    let (index, store, dir) = h.restart();
    store.set_fault(CompleteFault::None);
    let h = Harness::over(index, store, dir).await;

    let report = h.engine.recover().await.unwrap();
    assert_eq!(report.rolled_back, vec![file.id], "{report:?}");
    assert!(h.object(&file).is_none(), "nothing was uploaded");
    assert_eq!(h.engine.getattr_by_id(file.id).await.unwrap().size, 0);

    // idempotent: a second pass has nothing left to do
    let again = h.engine.recover().await.unwrap();
    assert!(again.is_clean(), "{again:?}");
}

#[tokio::test]
async fn delete_waits_for_the_last_handle() {
    let h = Harness::new().await;
    let file = h.create_file("d.txt").await;
    {
        let writer = h.engine.open("d.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"bye").await.unwrap();
        writer.close().await.unwrap();
    }
    assert!(h.object(&file).is_some());

    let holder = h.engine.open("d.txt", Access::Read).await.unwrap();
    h.engine.remove("d.txt").await.unwrap();

    let marked = h.engine.lookup("", "d.txt").await.unwrap().unwrap();
    assert!(marked.is_delete_pending(), "the name is still taken");
    assert!(
        h.object(&file).is_some(),
        "the object waits for the last handle to close"
    );

    holder.close().await.unwrap();
    assert!(h.object(&file).is_none(), "last close removed the object");
    assert!(
        h.engine.lookup("", "d.txt").await.unwrap().is_none(),
        "the entry is purged"
    );
}

#[tokio::test]
async fn deleting_without_open_handles_is_immediate() {
    let h = Harness::new().await;
    let file = h.create_file("u.txt").await;
    {
        let writer = h.engine.open("u.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"gone soon").await.unwrap();
        writer.close().await.unwrap();
    }
    assert!(h.object(&file).is_some());

    h.engine.remove("u.txt").await.unwrap();
    assert!(h.object(&file).is_none());
    assert!(h.engine.lookup("", "u.txt").await.unwrap().is_none());
}

#[tokio::test]
async fn empty_directory_delete_is_index_only() {
    let h = Harness::new().await;
    h.engine.create_dir("", "sub").await.unwrap();
    h.engine.remove("sub").await.unwrap();
    assert!(h.engine.lookup("", "sub").await.unwrap().is_none());
}

#[tokio::test]
async fn a_stalled_store_times_out_and_keeps_staging_and_journal() {
    let h = Harness::with_store_timeout(Duration::from_millis(50)).await;
    let file = h.create_file("slow.txt").await;
    let writer = h.engine.open("slow.txt", Access::ReadWrite).await.unwrap();
    writer.write_at(0, b"never lands").await.unwrap();

    // the store goes quiet on everything: the deadline has to end the wait
    h.store.set_delay(Duration::from_secs(30));
    let error = writer.flush().await.unwrap_err();
    assert!(
        matches!(error, FsError::Timeout { .. }),
        "a stalled store is a typed timeout, got {error:?}"
    );

    // nothing local was thrown away: the bytes are still under the handle,
    // staging still holds them, and the journal row is still open.
    assert_eq!(
        writer.read_at(0, 11).await.unwrap(),
        Bytes::from_static(b"never lands")
    );
    let staging = h.dir.join("staging").join(format!("{}.stage", file.id));
    assert!(
        tokio::fs::metadata(&staging).await.is_ok(),
        "staging survives a timeout"
    );
    assert!(h.object(&file).is_none(), "nothing landed");
    drop(writer);

    // and once the store answers again, recovery finishes the operation
    let (index, store, dir) = h.restart();
    store.set_delay(Duration::ZERO);
    let h = Harness::over(index, store, dir).await;
    let report = h.engine.recover().await.unwrap();
    assert_eq!(report.resumed, vec![file.id], "{report:?}");
    assert_eq!(h.object(&file).unwrap(), Bytes::from_static(b"never lands"));
}

#[tokio::test]
async fn a_prompt_store_is_not_disturbed_by_the_deadline() {
    let h = Harness::with_store_timeout(Duration::from_secs(30)).await;
    let file = h.create_file("quick.txt").await;
    {
        let writer = h.engine.open("quick.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"lands").await.unwrap();
        writer.close().await.unwrap();
    }
    assert_eq!(h.object(&file).unwrap(), Bytes::from_static(b"lands"));
}

#[tokio::test]
async fn set_times_lands_in_the_index() {
    let h = Harness::new().await;
    let file = h.create_file("times.txt").await;
    let at = |secs: u64| SystemTime::UNIX_EPOCH + Duration::from_secs(secs);
    let (created, accessed, modified) = (at(1_000_000), at(2_000_000), at(3_000_000));

    h.engine
        .set_times(
            file.id,
            SetTimes {
                created: Some(created),
                accessed: Some(accessed),
                modified: Some(modified),
            },
        )
        .await
        .unwrap();

    let read = h.engine.getattr("times.txt").await.unwrap();
    assert_eq!(read.created_at, created);
    assert_eq!(read.accessed_at, accessed);
    assert_eq!(read.modified_at, modified);

    // a partial change leaves the other two exactly as they were
    let touched = at(4_000_000);
    h.engine
        .set_times(file.id, SetTimes::modified(touched))
        .await
        .unwrap();
    let read = h.engine.getattr_by_id(file.id).await.unwrap();
    assert_eq!(read.modified_at, touched);
    assert_eq!(read.created_at, created);
    assert_eq!(read.accessed_at, accessed);
    assert_eq!(read.size, 0, "a timestamp is not content");
    assert!(read.revision.etag.is_none(), "and not a revision either");

    // directories carry times too
    let dir = h.engine.create_dir("", "d").await.unwrap();
    h.engine
        .set_times(dir.id, SetTimes::modified(touched))
        .await
        .unwrap();
    assert_eq!(
        h.engine.getattr("d").await.unwrap().modified_at,
        touched,
        "a directory timestamp is settable"
    );
}

#[tokio::test]
async fn marking_a_delete_waits_for_the_last_handle() {
    let h = Harness::new().await;
    let file = h.create_file("m.txt").await;
    {
        let writer = h.engine.open("m.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"bye").await.unwrap();
        writer.close().await.unwrap();
    }
    let holder = h.engine.open("m.txt", Access::Read).await.unwrap();

    h.engine.mark_delete(file.id).await.unwrap();
    let marked = h.engine.getattr_by_id(file.id).await.unwrap();
    assert!(marked.is_delete_pending(), "the marking is visible");
    assert!(h.object(&file).is_some(), "nothing is gone yet");

    // finishing now is a no-op while a handle still has the file open
    assert_eq!(
        h.engine.finish_defer(file.id).await.unwrap(),
        DeleteOutcome::Deferred
    );
    assert!(h.object(&file).is_some());

    // the last close purges, exactly like a plain remove does
    holder.close().await.unwrap();
    assert!(h.object(&file).is_none());
    assert!(h.engine.lookup("", "m.txt").await.unwrap().is_none());

    // and finishing again is idempotent, not an error
    assert_eq!(
        h.engine.finish_defer(file.id).await.unwrap(),
        DeleteOutcome::Purged
    );
}

#[tokio::test]
async fn finishing_without_handles_purges_right_away() {
    let h = Harness::new().await;
    let file = h.create_file("f.txt").await;
    {
        let writer = h.engine.open("f.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"gone").await.unwrap();
        writer.close().await.unwrap();
    }

    h.engine.mark_delete(file.id).await.unwrap();
    assert!(
        h.object(&file).is_some(),
        "the marking alone removes nothing"
    );
    assert_eq!(
        h.engine.finish_defer(file.id).await.unwrap(),
        DeleteOutcome::Purged
    );
    assert!(h.object(&file).is_none());
    assert!(h.engine.lookup("", "f.txt").await.unwrap().is_none());
}

#[tokio::test]
async fn cancelling_a_marking_gives_the_name_back() {
    let h = Harness::new().await;
    let file = h.create_file("c.txt").await;
    {
        let writer = h.engine.open("c.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"mine").await.unwrap();
        writer.close().await.unwrap();
    }

    h.engine.mark_delete(file.id).await.unwrap();
    let back = h.engine.cancel_delete(file.id).await.unwrap();
    assert!(!back.is_delete_pending(), "the entry is active again");
    assert_eq!(
        h.engine.lookup("", "c.txt").await.unwrap().unwrap().id,
        file.id,
        "the name resolves to the same entry"
    );

    // it is a normal file again: writable, and the old bytes are still there
    let handle = h.engine.open("c.txt", Access::ReadWrite).await.unwrap();
    assert_eq!(
        handle.read_at(0, 4).await.unwrap(),
        Bytes::from_static(b"mine")
    );
    handle.write_at(0, b"still mine").await.unwrap();
    handle.close().await.unwrap();
    assert_eq!(h.object(&file).unwrap(), Bytes::from_static(b"still mine"));

    // the cancelled delete left nothing for recovery to finish
    let report = h.engine.recover().await.unwrap();
    assert!(report.is_clean(), "{report:?}");
    assert!(
        h.object(&file).is_some(),
        "recovery never deletes a live entry"
    );
}

#[tokio::test]
async fn flushing_without_a_handle_leaves_no_local_state_behind() {
    let h = Harness::new().await;
    let file = h.create_file("fl.txt").await;
    {
        let writer = h.engine.open("fl.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"pending").await.unwrap();
        // the upload never answers, so the bytes stay staged and the journal
        // stays open -- the same shape a crash leaves
        h.store.set_fault(CompleteFault::FailBeforeApply);
        assert!(writer.flush().await.is_err());
    }

    let (index, store, dir) = h.restart();
    store.set_fault(CompleteFault::None);
    let h = Harness::over(index, store, dir).await;
    assert_eq!(h.engine.local_state_count().await, 0);

    // nobody holds a handle, so every one of these has to adopt the staging,
    // commit it and let go again
    for _ in 0..3 {
        h.engine.flush_entry(file.id).await.unwrap();
    }

    assert_eq!(
        h.engine.local_state_count().await,
        0,
        "a flush without a handle must not leave an entry in the open map"
    );
    assert_eq!(h.object(&file).unwrap(), Bytes::from_static(b"pending"));
    assert!(
        !h.dir
            .join("staging")
            .join(format!("{}.stage", file.id))
            .exists(),
        "the committed staging copy is gone"
    );
}

#[tokio::test]
async fn a_marked_entry_accepts_no_new_handle_until_the_marking_is_gone() {
    let h = Harness::new().await;
    let file = h.create_file("np.txt").await;
    {
        let writer = h.engine.open("np.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"data").await.unwrap();
        writer.close().await.unwrap();
    }
    let holder = h.engine.open("np.txt", Access::Read).await.unwrap();
    h.engine.mark_delete(file.id).await.unwrap();

    // both doors refuse: by path, and by the record the adapter carries
    let by_path = h
        .engine
        .open("np.txt", Access::Read)
        .await
        .err()
        .expect("a marked entry takes no new handle");
    assert!(
        matches!(by_path, FsError::DeletePending { id } if id == file.id),
        "{by_path:?}"
    );
    let by_id = h
        .engine
        .open_entry(file.clone(), Access::Read)
        .await
        .err()
        .expect("a marked entry takes no new handle");
    assert!(
        matches!(by_id, FsError::DeletePending { id } if id == file.id),
        "{by_id:?}"
    );

    // the handle that already had the file keeps working, as windows wants
    assert_eq!(
        holder.read_at(0, 4).await.unwrap(),
        Bytes::from_static(b"data")
    );

    // taking the marking back gives the name back
    h.engine.cancel_delete(file.id).await.unwrap();
    let handle = h.engine.open("np.txt", Access::Read).await.unwrap();
    handle.close().await.unwrap();
    holder.close().await.unwrap();
}

#[tokio::test]
async fn cancelling_a_finished_delete_is_an_error() {
    let h = Harness::new().await;
    let file = h.create_file("z.txt").await;
    h.engine.mark_delete(file.id).await.unwrap();
    h.engine.finish_defer(file.id).await.unwrap();

    let error = h.engine.cancel_delete(file.id).await.unwrap_err();
    assert!(
        matches!(
            error,
            FsError::Index(IndexError::EntryNotFound { .. })
                | FsError::Metadata(MetadataError::Index(IndexError::EntryNotFound { .. }))
        ),
        "a purged entry cannot be cancelled, got {error:?}"
    );
}
