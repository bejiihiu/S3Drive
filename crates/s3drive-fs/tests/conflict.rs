//! What a commit does when the bucket says somebody else got there first:
//! where the copies land, which side a policy keeps, and how a person decides
//! a parked conflict afterwards.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use bytes::Bytes;
use s3drive_consistency::conflict::{ConflictPolicy, ConflictRecord, ConflictResolver, Resolution};
use s3drive_fs::{Access, ConflictSide, FileHandle, FsError};
use s3drive_namespace::EntryRecord;
use support::{BLOCK, Harness};

fn resolver(h: &Harness) -> ConflictResolver {
    ConflictResolver::new(h.dir.join("conflicts"), ConflictPolicy::Manual)
}

fn staging(h: &Harness, entry: &EntryRecord) -> std::path::PathBuf {
    h.dir.join("staging").join(format!("{}.stage", entry.id))
}

/// The shape every conflict starts from: a committed base, somebody else's
/// version in the bucket, and one open writer whose bytes are based on the
/// revision the other writer already replaced.
async fn contested(h: &Harness) -> (EntryRecord, Vec<u8>, Vec<u8>, FileHandle, String) {
    let file = h.create_file("doc.txt").await;
    let ours = vec![b'a'; BLOCK as usize];
    let theirs = vec![b'b'; BLOCK as usize];
    let local = vec![b'c'; BLOCK as usize];
    {
        let first = h.engine.open("doc.txt", Access::ReadWrite).await.unwrap();
        first.write_at(0, &ours).await.unwrap();
        first.close().await.unwrap();
    }
    let writer = h.engine.open("doc.txt", Access::ReadWrite).await.unwrap();
    let their_etag = h.store.external_put(&file.object_key, &theirs);
    writer.write_at(0, &local).await.unwrap();
    (file, theirs, local, writer, their_etag)
}

/// `on_conflict = "manual"`: park the file. The copy and the record exist, the
/// staging bytes are still there, the bucket is untouched.
#[tokio::test]
async fn manual_parks_the_conflict_and_keeps_every_copy() {
    let h = Harness::new().await;
    let (file, theirs, local, writer, their_etag) = contested(&h).await;

    let error = writer.flush().await.unwrap_err();
    let (record_file, preserved) = match error {
        FsError::Conflict {
            copies: Some(copies),
            ..
        } => (copies.record, copies.preserved),
        other => panic!("expected a catalogued conflict, got {other:?}"),
    };

    assert!(record_file.is_file(), "the record is on disk");
    assert_eq!(
        std::fs::read(&preserved).unwrap(),
        local,
        "the copy is the user's bytes, not a placeholder"
    );
    assert!(staging(&h, &file).exists(), "parked keeps the staging copy");
    assert_eq!(h.object(&file).unwrap(), Bytes::from(theirs));

    let open = resolver(&h).open_conflicts().await.unwrap();
    assert_eq!(open.len(), 1, "{open:?}");
    assert_eq!(open[0].object_key, file.object_key);
    assert_eq!(open[0].size, BLOCK);
    assert_eq!(
        open[0].remote_revision.etag.as_deref(),
        Some(their_etag.trim_matches('"'))
    );
    assert_eq!(open[0].preserved, preserved);
}

/// `on_conflict = "remote"`: the bucket's revision is adopted, the local bytes
/// are still on disk, and the staging copy is released.
#[tokio::test]
async fn remote_policy_keeps_a_copy_of_our_bytes_and_takes_theirs() {
    let h = Harness::with_conflict_policy(ConflictPolicy::RemoteWins).await;
    let (file, theirs, local, writer, their_etag) = contested(&h).await;

    writer
        .flush()
        .await
        .expect("taking the bucket's version is not an error");
    let committed = h
        .engine
        .getattr_by_id(file.id)
        .await
        .expect("the entry is readable after the commit");

    assert_eq!(h.object(&file).unwrap(), Bytes::from(theirs));
    assert_eq!(
        committed.revision.etag.as_deref(),
        Some(their_etag.trim_matches('"')),
        "the entry adopts the revision the bucket reported"
    );
    assert_eq!(committed.size, BLOCK);
    assert!(
        !staging(&h, &file).exists(),
        "the local staging copy is released after being preserved"
    );

    let records = resolver(&h).records().await.unwrap();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].resolution, Resolution::RemoteWins);
    assert_eq!(
        std::fs::read(&records[0].preserved).unwrap(),
        local,
        "dropping the edit left the edit on disk"
    );
    assert!(resolver(&h).open_conflicts().await.unwrap().is_empty());

    // nothing is left for recovery to guess at
    let report = h.engine.recover().await.unwrap();
    assert!(report.is_clean(), "{report:?}");
}

/// `on_conflict = "local"`: the bucket's version is copied first, then our
/// bytes overwrite it under the revision we just read.
#[tokio::test]
async fn local_policy_copies_theirs_then_overwrites_with_ours() {
    let h = Harness::with_conflict_policy(ConflictPolicy::LocalWins).await;
    let (file, theirs, local, writer, their_etag) = contested(&h).await;

    writer
        .flush()
        .await
        .expect("keeping our bytes re-uploads under the fresh revision");
    let committed = h
        .engine
        .getattr_by_id(file.id)
        .await
        .expect("the entry is readable after the overwrite");

    assert_eq!(h.object(&file).unwrap(), Bytes::from(local.clone()));
    assert_eq!(committed.size, BLOCK);
    assert_ne!(
        committed.revision.etag.as_deref(),
        Some(their_etag.trim_matches('"')),
        "the overwrite landed a new revision"
    );

    let records = resolver(&h).records().await.unwrap();
    assert_eq!(records.len(), 1, "{records:?}");
    let record = &records[0];
    assert_eq!(record.resolution, Resolution::LocalWins);
    assert_eq!(std::fs::read(&record.preserved).unwrap(), local);
    assert_eq!(
        std::fs::read(record.preserved.with_extension("remote")).unwrap(),
        theirs,
        "the version we replaced is on disk, byte for byte"
    );
    assert!(
        !staging(&h, &file).exists(),
        "a landed commit drops staging"
    );
    let report = h.engine.recover().await.unwrap();
    assert!(report.is_clean(), "{report:?}");
}

/// A second writer landing between our look and our conditional overwrite is
/// not silently clobbered: both versions are already on disk, so the record
/// goes back to parked and the file waits for a person.
#[tokio::test]
async fn a_second_move_before_the_put_parks_instead_of_overwriting() {
    let h = Harness::with_conflict_policy(ConflictPolicy::LocalWins).await;
    let (file, theirs, local, writer, _) = contested(&h).await;
    // put 1 was the base commit, put 2 is the retry that the bucket refuses on
    // its revision; put 3 is the one that finds yet another writer
    h.store.lose_put_number(3);

    let error = writer.flush().await.unwrap_err();
    assert!(
        matches!(
            error,
            FsError::Conflict {
                copies: Some(_),
                ..
            }
        ),
        "got {error:?}"
    );

    assert_eq!(
        h.object(&file).unwrap(),
        Bytes::from(theirs),
        "the retry that lost its condition overwrote nothing"
    );
    let open = resolver(&h).open_conflicts().await.unwrap();
    assert_eq!(open.len(), 1, "the conflict is waiting again: {open:?}");
    assert_eq!(std::fs::read(&open[0].preserved).unwrap(), local);
    assert!(
        open[0].preserved.with_extension("remote").is_file(),
        "the bucket's version was copied before the attempt"
    );
}

/// `conflicts resolve --keep remote`: adopt what the bucket holds now, drop
/// the staging copy, keep the record's bytes as history.
#[tokio::test]
async fn resolving_remote_adopts_the_bucket_and_releases_staging() {
    let h = Harness::new().await;
    let (file, theirs, local, writer, their_etag) = contested(&h).await;
    assert!(writer.flush().await.is_err());
    drop(writer);

    let record: ConflictRecord = resolver(&h).open_conflicts().await.unwrap().remove(0);
    let adopted = h
        .engine
        .resolve_conflict(&record, ConflictSide::Remote)
        .await
        .unwrap();

    assert_eq!(
        adopted.revision.etag.as_deref(),
        Some(their_etag.trim_matches('"'))
    );
    assert_eq!(adopted.size, BLOCK);
    assert_eq!(
        h.engine.getattr_by_id(file.id).await.unwrap(),
        adopted,
        "the index moved, not just the answer"
    );
    assert_eq!(h.object(&file).unwrap(), Bytes::from(theirs));
    assert!(!staging(&h, &file).exists());
    assert_eq!(
        std::fs::read(&record.preserved).unwrap(),
        local,
        "deciding a conflict never deletes the record's bytes"
    );
    let report = h.engine.recover().await.unwrap();
    assert!(report.is_clean(), "{report:?}");

    // the record itself is closed by the caller, after the change landed
    resolver(&h)
        .mark_decided(&resolver(&h).record_path(record.id), Resolution::RemoteWins)
        .await
        .unwrap();
    assert!(resolver(&h).open_conflicts().await.unwrap().is_empty());
}

/// `conflicts resolve --keep local`: upload the preserved bytes over the
/// object under the revision the bucket reports, and land the entry.
#[tokio::test]
async fn resolving_local_commits_the_preserved_bytes() {
    let h = Harness::new().await;
    let (file, theirs, local, writer, _) = contested(&h).await;
    assert!(writer.flush().await.is_err());
    drop(writer);

    let record: ConflictRecord = resolver(&h).open_conflicts().await.unwrap().remove(0);
    let committed = h
        .engine
        .resolve_conflict(&record, ConflictSide::Local)
        .await
        .unwrap();

    assert_eq!(h.object(&file).unwrap(), Bytes::from(local.clone()));
    assert_eq!(committed.size, BLOCK);
    assert_eq!(
        h.engine.getattr_by_id(file.id).await.unwrap(),
        committed,
        "the index knows the new revision"
    );
    assert_eq!(
        std::fs::read(record.preserved.with_extension("remote")).unwrap(),
        theirs,
        "the version we replaced was copied before the overwrite"
    );
    assert_eq!(std::fs::read(&record.preserved).unwrap(), local);
    assert!(!staging(&h, &file).exists());
    let report = h.engine.recover().await.unwrap();
    assert!(report.is_clean(), "{report:?}");
}
