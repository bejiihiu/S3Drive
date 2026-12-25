//! The shape of a commit: one conditional put for a small file, the multipart
//! lifecycle for a large one. What matters is not which calls happen but what
//! they guarantee -- the write condition is evaluated either way, a failed
//! upload leaves nothing behind, and a provider that verifies checksums gets
//! one to verify.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::sync::Arc;

use bytes::Bytes;
use s3drive_core::ChecksumAlgorithm;
use s3drive_fs::{Access, FsError};
use support::{BLOCK, FakeStore, Harness};

/// A file a person would call small: one `PutObject`, no multipart call, and
/// the bytes land.
#[tokio::test]
async fn a_small_file_commits_as_one_put() {
    let h = Harness::new().await;
    let file = h.create_file("small.bin").await;
    let handle = h.engine.open("small.bin", Access::ReadWrite).await.unwrap();
    handle.write_at(0, b"tiny").await.unwrap();
    handle.close().await.unwrap();

    assert_eq!(h.object(&file).as_deref(), Some(&b"tiny"[..]));
    assert_eq!(h.store.put_count(), 1, "one put");
    assert_eq!(h.store.multipart_count(), 0, "no multipart was started");
    assert_eq!(h.store.upload_count(), 0, "nothing to sweep");
}

/// The threshold is a number, not a hope: past it the same bytes take the
/// multipart lifecycle.
#[tokio::test]
async fn a_file_past_the_threshold_goes_multipart() {
    let h = Harness::tuned(|config| config.with_put_threshold(0)).await;
    let file = h.create_file("big.bin").await;
    let payload = vec![0x7eu8; BLOCK as usize];
    let handle = h.engine.open("big.bin", Access::ReadWrite).await.unwrap();
    handle.write_at(0, &payload).await.unwrap();
    handle.close().await.unwrap();

    assert_eq!(h.object(&file), Some(Bytes::from(payload)));
    assert_eq!(h.store.put_count(), 0, "no single put");
    assert_eq!(h.store.multipart_count(), 1, "one upload");
    assert_eq!(h.store.part_count(), 1, "one part carried the file");
}

/// An empty file is always one put, threshold or not: a multipart upload with
/// no parts is rejected by every provider, so `0` cannot mean "always
/// multipart" for a file that ends up with no bytes.
#[tokio::test]
async fn an_empty_file_is_one_put_even_with_no_threshold() {
    let h = Harness::tuned(|config| config.with_put_threshold(0)).await;
    let file = h.create_file("empty.bin").await;
    let handle = h.engine.open("empty.bin", Access::ReadWrite).await.unwrap();
    handle.write_at(0, b"x").await.unwrap();
    handle.close().await.unwrap();
    assert_eq!(h.object(&file).as_deref(), Some(&b"x"[..]), "first commit");
    assert_eq!(
        h.store.multipart_count(),
        1,
        "with no threshold the one-byte commit goes multipart"
    );
    // truncating back to nothing is a commit of zero bytes: no parts to send,
    // so this one is a put whatever the threshold says
    let shrink = h.engine.open("empty.bin", Access::ReadWrite).await.unwrap();
    shrink.truncate(0).await.unwrap();
    shrink.close().await.unwrap();

    assert_eq!(h.object(&file), Some(Bytes::new()));
    assert_eq!(h.store.put_count(), 1, "the zero-byte commit is one put");
    assert_eq!(h.store.multipart_count(), 1, "and no second multipart");
}

/// The condition travels with the single put exactly as it did with the
/// complete: somebody else's newer revision is a conflict, not an overwrite.
#[tokio::test]
async fn a_single_put_still_refuses_a_moved_object() {
    let h = Harness::new().await;
    let file = h.create_file("moved.txt").await;
    let first = h.engine.open("moved.txt", Access::ReadWrite).await.unwrap();
    first.write_at(0, b"ours").await.unwrap();
    first.close().await.unwrap();

    // the writer opens on the revision we just committed, and the object
    // moves *while it holds the file*: an open never adopts a revision under a
    // write that is already in progress, so the base is stale by commit time
    // and the condition is what catches it
    let writer = h.engine.open("moved.txt", Access::ReadWrite).await.unwrap();
    h.store.external_put(&file.object_key, b"theirs");
    writer.write_at(0, b"local").await.unwrap();
    let error = writer.flush().await.unwrap_err();

    assert!(
        matches!(error, FsError::Conflict { .. }),
        "expected a conflict, got {error:?}"
    );
    assert_eq!(
        h.object(&file).as_deref(),
        Some(&b"theirs"[..]),
        "the other writer's bytes are untouched"
    );
    assert_eq!(
        h.store.multipart_count(),
        0,
        "a small commit never went multipart"
    );
}

/// A provider that confirmed SHA-256 gets one, computed over the bytes being
/// sent: an endpoint that verifies the body has something to verify against.
#[tokio::test]
async fn a_single_put_sends_the_sha256_a_provider_advertises() {
    let store = std::sync::Arc::new(FakeStore::with_checksums(vec![ChecksumAlgorithm::Sha256]));
    let h = Harness::with_store(std::sync::Arc::clone(&store)).await;
    h.create_file("summed.txt").await;
    let handle = h
        .engine
        .open("summed.txt", Access::ReadWrite)
        .await
        .unwrap();
    handle.write_at(0, b"hello world").await.unwrap();
    handle.close().await.unwrap();

    let sent = store.put_checksums();
    assert_eq!(sent.len(), 1, "one put, one checksum");
    let checksum = sent[0]
        .clone()
        .expect("a confirmed provider gets a checksum");
    assert_eq!(checksum.clone().algorithm(), ChecksumAlgorithm::Sha256);
    // sha256("hello world") in the provider's own spelling
    assert_eq!(
        checksum.value(),
        "uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek="
    );
}

/// A provider that never confirmed checksums gets none: sending a value it
/// silently ignores is worse than sending nothing.
#[tokio::test]
async fn a_single_put_sends_nothing_when_the_provider_never_confirmed() {
    let h = Harness::new().await;
    h.create_file("plain.txt").await;
    let handle = h.engine.open("plain.txt", Access::ReadWrite).await.unwrap();
    handle.write_at(0, b"hello world").await.unwrap();
    handle.close().await.unwrap();

    assert_eq!(h.store.put_checksums(), vec![None]);
}

/// `multipart.max_concurrency` is the window: four parts under a limit of two
/// are sent two at a time, never more, and the object still assembles in part
/// order. The store's per-call delay is what makes the window observable at
/// all -- without it a part finishes before the next one is read.
#[tokio::test]
async fn parts_upload_two_at_a_time() {
    let part = 5 << 20; // the provider minimum for non-final parts
    let payload_len = 3 * part + 1; // four parts, the last one a single byte
    let h = Harness::tuned(|config| {
        config
            .with_part_size(part)
            .with_part_concurrency(2)
            .with_put_threshold(0)
    })
    .await;
    let file = h.create_file("parts.bin").await;
    let payload = vec![0x11u8; payload_len as usize];
    let handle = h.engine.open("parts.bin", Access::ReadWrite).await.unwrap();
    handle.write_at(0, &payload).await.unwrap();
    h.store.set_delay(std::time::Duration::from_millis(20));
    handle.close().await.unwrap();

    assert_eq!(
        h.object(&file).map(|bytes| bytes.len()),
        Some(payload.len()),
        "every part landed in order"
    );
    assert_eq!(h.store.part_count(), 4);
    assert_eq!(
        h.store.parts_peak(),
        2,
        "the configured window, and nothing beyond it"
    );
}

/// A part the provider refuses is not the end of the upload. The error reaches
/// the caller and nothing lands in the bucket -- but the parts that *did* land
/// stay where they are, and the journal names them, so the next attempt
/// continues that upload instead of creating a second one and sending the whole
/// object again.
#[tokio::test]
async fn a_failed_part_is_finished_by_the_next_attempt() {
    let part = 5 << 20; // the provider minimum for non-final parts
    let h = Harness::tuned(|config| {
        config
            .with_part_size(part)
            .with_part_concurrency(1)
            .with_put_threshold(0)
    })
    .await;
    let file = h.create_file("boom.bin").await;
    let payload = vec![0x22u8; (2 * part) as usize];
    let handle = h.engine.open("boom.bin", Access::ReadWrite).await.unwrap();
    handle.write_at(0, &payload).await.unwrap();

    h.store.fail_part(2);
    let error = handle.flush().await.unwrap_err();
    assert!(matches!(error, FsError::Storage(_)), "got {error:?}");
    assert!(h.object(&file).is_none(), "one part of two is not a file");
    assert_eq!(
        h.store.upload_count(),
        1,
        "the upload survives: it holds the part that landed"
    );
    assert_eq!(h.store.part_count(), 2, "part 1 landed, part 2 was refused");

    // the provider is healthy again: the same handle flushes the rest
    h.store.fail_part(0);
    handle.flush().await.unwrap();
    assert_eq!(
        h.store.multipart_count(),
        1,
        "the retry continues the upload instead of starting a second one"
    );
    assert_eq!(
        h.store.part_count(),
        3,
        "only the part the provider never accepted was sent again"
    );
    assert_eq!(
        h.object(&file).map(|bytes| bytes.len()),
        Some(payload.len())
    );
    handle.close().await.unwrap();
}

/// The provider's etag becomes the entry's revision, whichever shape the
/// commit took.
#[tokio::test]
async fn the_put_revision_lands_on_the_entry() {
    let h = Harness::new().await;
    let file = h.create_file("rev.txt").await;
    let handle = h.engine.open("rev.txt", Access::ReadWrite).await.unwrap();
    handle.write_at(0, b"bytes").await.unwrap();
    handle.close().await.unwrap();

    let committed = h.engine.getattr_by_id(file.id).await.unwrap();
    assert!(
        committed.revision.etag.is_some(),
        "the put's etag is the entry's revision"
    );
    assert_eq!(committed.size, 5);
}

/// A provider with no multipart lifecycle cannot be asked to take a file that
/// only a multipart upload can carry. The refusal is typed and it comes before
/// `create_multipart`, so the operator is not charged for the whole transfer
/// before learning the endpoint cannot finish it.
#[tokio::test]
async fn a_commit_that_needs_multipart_is_refused_when_the_provider_has_none() {
    let limit = 4 * BLOCK;
    let h = Harness::with_store_tuned(Arc::new(FakeStore::without_multipart()), |config| {
        config.with_put_threshold(limit)
    })
    .await;
    let file = h.create_file("large.bin").await;
    let payload = vec![0x5au8; (limit * 2) as usize];
    let writer = h.engine.open("large.bin", Access::ReadWrite).await.unwrap();
    writer.write_at(0, &payload).await.unwrap();
    let error = writer.flush().await.unwrap_err();

    match error {
        FsError::MultipartUnavailable {
            size,
            threshold: said,
        } => {
            assert_eq!(size, limit * 2);
            assert_eq!(said, limit, "the message names the limit it hit");
        }
        other => panic!("expected a typed multipart refusal, got {other:?}"),
    }
    // nothing went on the wire: no upload, no part, no put pretending to be one
    assert_eq!(h.store.multipart_count(), 0, "no upload was started");
    assert_eq!(h.store.part_count(), 0, "no part was sent");
    assert_eq!(h.store.put_count(), 0, "the file was not forced into a put");
    assert!(h.object(&file).is_none(), "nothing landed");
    // and the local bytes are still with the handle that holds them
    assert_eq!(
        writer.read_at(0, payload.len()).await.unwrap(),
        Bytes::from(payload)
    );
}

/// The gate is about the part count, not about size: a file that fits the
/// numbering still takes the ordinary multipart path.
#[tokio::test]
async fn a_file_that_fits_the_part_count_still_commits() {
    let part = 5 << 20;
    let h = Harness::tuned(|config| {
        config
            .with_part_size(part)
            .with_part_concurrency(2)
            .with_put_threshold(0)
    })
    .await;
    let file = h.create_file("fits.bin").await;
    let handle = h.engine.open("fits.bin", Access::ReadWrite).await.unwrap();
    handle.write_at(0, &[0x42u8; 3]).await.unwrap();
    handle.close().await.unwrap();
    assert_eq!(
        h.object(&file).map(|bytes| bytes.len()),
        Some(3),
        "a small file is one part of a multipart upload"
    );
    assert_eq!(h.store.multipart_count(), 1);
}

/// The gate is about the multipart path, not about writing: the same endpoint
/// still takes a file that fits one put.
#[tokio::test]
async fn a_small_file_still_commits_when_the_provider_has_no_multipart() {
    let h = Harness::with_store(Arc::new(FakeStore::without_multipart())).await;
    let file = h.create_file("small.bin").await;
    let handle = h.engine.open("small.bin", Access::ReadWrite).await.unwrap();
    handle.write_at(0, b"small").await.unwrap();
    handle.close().await.unwrap();

    assert_eq!(h.object(&file).as_deref(), Some(&b"small"[..]));
    assert_eq!(h.store.put_count(), 1, "one put carried it");
    assert_eq!(h.store.multipart_count(), 0, "and no upload was needed");
}

/// A provider that confirmed SHA-256 gets the composite value on the complete:
/// SHA-256 over the raw digests of the parts, which is the only object checksum
/// S3 defines for a multipart upload with that algorithm -- and the one an
/// endpoint that verifies it will compare against what it assembled.
#[tokio::test]
async fn a_multipart_complete_carries_the_composite_sha256() {
    use sha2::Digest as _;

    let store = std::sync::Arc::new(FakeStore::with_checksums(vec![ChecksumAlgorithm::Sha256]));
    let part = 5 << 20;
    let h = Harness::with_store_tuned(std::sync::Arc::clone(&store), |config| {
        config.with_part_size(part).with_put_threshold(0)
    })
    .await;
    let file = h.create_file("summed.bin").await;
    let payload = vec![0x5au8; (part + 7) as usize];
    let handle = h
        .engine
        .open("summed.bin", Access::ReadWrite)
        .await
        .unwrap();
    handle.write_at(0, &payload).await.unwrap();
    handle.close().await.unwrap();
    assert_eq!(
        h.object(&file).map(|bytes| bytes.len()),
        Some(payload.len())
    );

    // what S3 calls the checksum of checksums: one digest per part, in part
    // order, hashed as one buffer
    let mut cat = sha2::Sha256::new();
    for chunk in payload.chunks(part as usize) {
        cat.update(sha2::Sha256::digest(chunk));
    }
    let expected = s3drive_utils::base64_encode(&cat.finalize());

    let sent = store.complete_checksums();
    assert_eq!(sent.len(), 1, "one complete, one checksum");
    let checksum = sent[0]
        .clone()
        .expect("a confirmed provider gets a checksum");
    assert_eq!(checksum.clone().algorithm(), ChecksumAlgorithm::Sha256);
    assert_eq!(checksum.value(), expected);
}
