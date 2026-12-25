//! What an application sees when somebody else touched the object: an open
//! is the point where the index catches up with the bucket, so a stale size
//! or a vanished object does not reach the caller as if it were current.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::time::{Duration, SystemTime};

use bytes::Bytes;
use s3drive_fs::{Access, FsError};
use support::Harness;

/// An open re-reads the object's metadata: a file somebody else replaced is
/// reported at the new size and revision, and its bytes are the new ones.
#[tokio::test]
async fn an_external_change_is_visible_after_open() {
    let h = Harness::tuned(|config| config.with_revalidate_ttl(Duration::ZERO)).await;
    let file = h.create_file("a.txt").await;
    {
        let writer = h.engine.open("a.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"the version we know").await.unwrap();
        writer.close().await.unwrap();
    }

    let theirs = b"a completely different, longer body";
    let etag = h.store.external_put(&file.object_key, theirs);

    let reader = h.engine.open("a.txt", Access::Read).await.unwrap();
    let attr = h.engine.getattr("a.txt").await.unwrap();
    assert_eq!(
        attr.size,
        theirs.len() as u64,
        "the open adopted the new size"
    );
    assert_eq!(
        attr.revision.etag.as_deref(),
        Some(etag.trim_matches('"')),
        "the open adopted the new revision"
    );
    assert_eq!(
        reader.read_at(0, theirs.len()).await.unwrap(),
        Bytes::copy_from_slice(theirs),
        "and the bytes behind it are the new ones"
    );
    reader.close().await.unwrap();
}

/// The ttl is the price cap: inside it, a second look at the same entry costs
/// no store call at all. `0` means "every time", and that is what it does.
#[tokio::test]
async fn the_ttl_suppresses_a_repeated_head() {
    for (ttl, expected) in [(Duration::from_secs(60), 1_usize), (Duration::ZERO, 3)] {
        let h = Harness::tuned(move |config| config.with_revalidate_ttl(ttl)).await;
        h.create_file("t.txt").await;
        {
            let writer = h.engine.open("t.txt", Access::ReadWrite).await.unwrap();
            writer.write_at(0, b"bytes").await.unwrap();
            writer.close().await.unwrap();
        }
        assert_eq!(h.store.head_count(), 0, "a commit never heads");

        h.engine
            .open("t.txt", Access::Read)
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        h.engine.getattr("t.txt").await.unwrap();
        h.engine
            .open("t.txt", Access::Read)
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        assert_eq!(h.store.head_count(), expected, "three looks, ttl {ttl:?}");
    }
}

/// A change somebody else made carries *their* time, not the moment this mount
/// noticed it: the bucket's `LastModified` is what the file reports as written.
#[tokio::test]
async fn an_external_change_adopts_the_buckets_time() {
    let h = Harness::tuned(|config| config.with_revalidate_ttl(Duration::ZERO)).await;
    let file = h.create_file("theirs.txt").await;
    {
        let writer = h
            .engine
            .open("theirs.txt", Access::ReadWrite)
            .await
            .unwrap();
        writer.write_at(0, b"ours").await.unwrap();
        writer.close().await.unwrap();
    }

    // a time no clock on this machine would produce for "just now"
    let theirs = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    h.store
        .external_put_at(&file.object_key, b"theirs, and longer", theirs);

    let attr = h.engine.getattr("theirs.txt").await.unwrap();
    assert_eq!(attr.size, 18, "the new size was adopted");
    assert_eq!(
        attr.modified_at, theirs,
        "the index took the bucket's time, not the moment we looked"
    );
}

/// An object that is gone from the bucket is not an empty file: the open
/// refuses with a typed not-found instead of serving zero bytes.
#[tokio::test]
async fn a_vanished_object_is_not_an_empty_file() {
    let h = Harness::tuned(|config| config.with_revalidate_ttl(Duration::ZERO)).await;
    let file = h.create_file("gone.txt").await;
    {
        let writer = h.engine.open("gone.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"here for now").await.unwrap();
        writer.close().await.unwrap();
    }

    h.store.external_delete(&file.object_key);

    let error = h
        .engine
        .open("gone.txt", Access::Read)
        .await
        .err()
        .expect("a vanished object must not open");
    assert!(
        matches!(error, FsError::NotFound { id } if id == file.id),
        "expected a typed not-found, got {error:?}"
    );
    let error = h.engine.getattr("gone.txt").await.unwrap_err();
    assert!(matches!(error, FsError::NotFound { .. }), "{error:?}");
}

/// A write that starts after somebody else's change is based on *their*
/// revision: the first commit must land, not bounce off a base nobody holds
/// any more.
#[tokio::test]
async fn a_write_after_an_external_change_is_not_a_conflict() {
    let h = Harness::tuned(|config| config.with_revalidate_ttl(Duration::ZERO)).await;
    let file = h.create_file("w.txt").await;
    {
        let writer = h.engine.open("w.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"what we wrote first").await.unwrap();
        writer.close().await.unwrap();
    }
    h.store
        .external_put(&file.object_key, b"what they wrote after us");

    let writer = h.engine.open("w.txt", Access::ReadWrite).await.unwrap();
    writer.write_at(0, b"mine").await.unwrap();
    // the file is theirs at *their* length: cutting it back is the caller's
    // decision, and it starts from the size the open adopted
    writer.truncate(4).await.unwrap();
    writer
        .flush()
        .await
        .expect("a fresh base is not a conflict");

    assert_eq!(h.object(&file).unwrap(), Bytes::from_static(b"mine"));
    let attr = h.engine.getattr("w.txt").await.unwrap();
    assert_eq!(attr.size, 4);
    writer.close().await.unwrap();
}

/// A writer that already holds staged bytes keeps its own base: revalidation
/// must not adopt somebody else's revision under a write that is in progress,
/// or the commit would overwrite them without a conflict ever being raised.
#[tokio::test]
async fn a_live_write_keeps_its_base() {
    let h = Harness::tuned(|config| config.with_revalidate_ttl(Duration::ZERO)).await;
    let file = h.create_file("live.txt").await;
    {
        let writer = h.engine.open("live.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"base").await.unwrap();
        writer.close().await.unwrap();
    }

    let writer = h.engine.open("live.txt", Access::ReadWrite).await.unwrap();
    writer.write_at(0, b"mine").await.unwrap();
    h.store
        .external_put(&file.object_key, b"theirs, and longer");

    let attr = h.engine.getattr("live.txt").await.unwrap();
    assert_eq!(attr.size, 4, "the writer's pending size, not theirs");
    let error = writer.flush().await.unwrap_err();
    assert!(
        matches!(error, FsError::Conflict { .. }),
        "a live write keeps its base, got {error:?}"
    );
    assert_eq!(
        writer.read_at(0, 4).await.unwrap(),
        Bytes::from_static(b"mine"),
        "the local bytes survive the conflict"
    );
}

/// Turning the check off costs nothing: no store call, no behaviour change.
#[tokio::test]
async fn revalidate_off_costs_no_store_call() {
    let h = Harness::tuned(|config| config.with_revalidate_on_open(false)).await;
    let file = h.create_file("off.txt").await;
    {
        let writer = h.engine.open("off.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"small").await.unwrap();
        writer.close().await.unwrap();
    }
    let before = h.engine.getattr("off.txt").await.unwrap();

    h.store
        .external_put(&file.object_key, b"a much longer external body");

    let reader = h.engine.open("off.txt", Access::Read).await.unwrap();
    assert_eq!(
        h.store.head_count(),
        0,
        "the check is off, nothing was asked"
    );
    assert_eq!(h.engine.getattr("off.txt").await.unwrap(), before);
    reader.close().await.unwrap();
}

/// A bucket that does not answer must not cost an open: the index is the
/// answer, and the read path fails later if the bucket is still down.
#[tokio::test]
async fn a_dead_bucket_still_opens_from_the_index() {
    let h = Harness::tuned(|config| config.with_revalidate_ttl(Duration::ZERO)).await;
    h.create_file("dead.txt").await;
    {
        let writer = h.engine.open("dead.txt", Access::ReadWrite).await.unwrap();
        writer.write_at(0, b"still known").await.unwrap();
        writer.close().await.unwrap();
    }
    let before = h.engine.getattr("dead.txt").await.unwrap();
    h.store.set_head_broken(true);

    let reader = h
        .engine
        .open("dead.txt", Access::Read)
        .await
        .expect("a dead bucket is not a dead volume");
    assert_eq!(
        h.engine.getattr("dead.txt").await.unwrap(),
        before,
        "the index is what an unreachable bucket leaves us with"
    );
    reader.close().await.unwrap();
}
