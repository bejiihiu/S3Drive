//! Conditional-write contract against a real endpoint: does this provider
//! actually honour `If-None-Match: *` and `If-Match`, and does the engine
//! refuse to send a condition the endpoint never confirmed?
//!
//! What this file is for: the adapter is otherwise covered by unit tests and
//! by a fake store, neither of which can tell whether a provider honours a
//! conditional header. That is a wire fact, and faking it would test our own
//! stub. Every scenario here talks to a real bucket through the public
//! `ObjectStore` interface only, so it survives refactoring inside the
//! adapter and fails when the provider (or our use of it) stops doing what
//! the engine relies on.
//!
//! Run it against anything S3-compatible; `tests/support` reads the
//! `S3DRIVE_IT_*` environment and skips -- green, with a line saying so --
//! when no endpoint is configured. `docs/testing-providers.md` has the
//! recipes, what a SKIP means, and which endpoints this has actually run
//! against. The other scenario files next to this one cover single objects,
//! listing and the multipart lifecycle.
//!
//! Two rules for whoever maintains these files:
//!
//! 1. Do not weaken an assertion to make an endpoint pass. A provider that
//!    ignores a conditional header must not be papered over: the conditional
//!    scenarios skip *on a probe result* and say why, and the engine's
//!    refusal path is asserted instead.
//! 2. Do not add a sleep-and-retry around a read-after-write. Every endpoint
//!    we target documents read-after-write consistency, and a sleep would
//!    hide exactly the inconsistency the suite exists to catch.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use support::*;
// -- capability probe -------------------------------------------------------

/// Prints what this endpoint actually supports and proves the adapter's gate
/// agrees with the verdict.
///
/// The point of the test is the printed line: it is the per-provider fact the
/// capability matrix needs and the docs record. The assertion it makes is
/// about the engine, not the provider: a profile that did not pass the probe
/// must be *refused* before a request goes out.
#[tokio::test]
async fn probe_reports_conditional_support_and_the_gate_agrees() {
    let Some(it) = It::new("probe") else {
        return;
    };
    let put = probe_conditional_put(&it).await;
    let complete = probe_conditional_complete(&it).await;

    println!(
        "PROBE [provider={} endpoint={} bucket={}]",
        it.env.provider, it.env.endpoint, it.env.bucket
    );
    println!(
        "PROBE   conditional PutObject:            {}",
        put.describe()
    );
    println!(
        "PROBE   conditional CompleteMultipartUpload: {}",
        complete.describe()
    );

    if !put.is_confirmed() {
        // the engine's obligation for an endpoint that ignores the header:
        // refuse, never send a header the provider would silently drop.
        let gated = it.env.store(ConditionalWriteSupport::Unavailable);
        let key = it.key("probe/gated.txt");
        let mut create = PutRequest::new(key.clone(), Bytes::from_static(b"gated"));
        create.condition = WriteCondition::CreateNew;
        let err = gated
            .put(create, it.token.clone())
            .await
            .expect_err("a profile without confirmed conditional writes must refuse the write");
        assert!(
            matches!(err, StorageError::InvalidRequest(_)),
            "expected a pre-flight refusal, got {err:?}"
        );
        // and nothing may have been written under that key
        let err = gated
            .head(HeadRequest::new(key), it.token.clone())
            .await
            .expect_err("a refused conditional write must not create the object");
        assert!(matches!(err, StorageError::NotFound { .. }), "got {err:?}");

        println!(
            "SKIP conditional-write scenarios on this endpoint: it does not honour \
             If-None-Match:*, which is expected on B2/Wasabi. The engine refuses conditional \
             writes for such a profile (asserted above), so nothing is lost silently."
        );
    }

    it.cleanup().await;
}

// -- conditional writes -----------------------------------------------------

/// `If-None-Match: *` on an absent key wins (200), the same request a moment
/// later loses (412), and the loser did not overwrite the winner's bytes.
#[tokio::test]
async fn conditional_create_wins_then_fails_with_precondition_failed() {
    let Some(it) = It::new("conditional-create") else {
        return;
    };
    let probe = probe_conditional_put(&it).await;
    if !probe.is_confirmed() {
        println!(
            "SKIP conditional_create_wins_then_fails_with_precondition_failed: {}",
            probe.describe()
        );
        return;
    }

    let key = it.key("create.txt");
    let first = Bytes::from_static(b"first writer wins");
    let mut create = PutRequest::new(key.clone(), first.clone());
    create.condition = WriteCondition::CreateNew;
    let won = it
        .store
        .put(create.clone(), it.token.clone())
        .await
        .expect("the first conditional create must succeed");
    assert_eq!(won.size, first.len() as u64);
    assert!(won.revision.etag.is_some(), "a create must return an etag");

    create.data = Bytes::from_static(b"second writer must not land");
    let err = it
        .store
        .put(create, it.token.clone())
        .await
        .expect_err("the second conditional create over an existing key must fail");
    assert!(
        matches!(err, StorageError::PreconditionFailed),
        "expected 412 classified as PreconditionFailed, got {err:?}"
    );

    // the losing write must not have replaced the winner's bytes
    let read_back = it
        .store
        .get_range(
            GetRangeRequest::new(key, ByteRange::open_ended(0)),
            it.token.clone(),
        )
        .await
        .expect("read back the winning object");
    assert_eq!(read_back.data, first, "the loser overwrote the winner");

    it.cleanup().await;
}

/// `If-Match` with the current etag overwrites, with the superseded etag it
/// is a 412 and the newer bytes stay.
#[tokio::test]
async fn conditional_overwrite_accepts_current_etag_and_rejects_stale_one() {
    let Some(it) = It::new("conditional-overwrite") else {
        return;
    };
    let probe = probe_conditional_put(&it).await;
    if !probe.is_confirmed() {
        println!(
            "SKIP conditional_overwrite_accepts_current_etag_and_rejects_stale_one: {}",
            probe.describe()
        );
        return;
    }

    let key = it.key("overwrite.txt");
    let v1 = it
        .store
        .put(
            PutRequest::new(key.clone(), Bytes::from_static(b"version one")),
            it.token.clone(),
        )
        .await
        .expect("seed version one");
    let etag_v1 = v1.revision.etag.clone().expect("v1 carries an etag");

    let mut overwrite = PutRequest::new(key.clone(), Bytes::from_static(b"version two"));
    overwrite.condition = WriteCondition::MatchEtag(etag_v1.clone());
    let v2 = it
        .store
        .put(overwrite, it.token.clone())
        .await
        .expect("an overwrite guarded by the current etag must succeed");
    let etag_v2 = v2.revision.etag.clone().expect("v2 carries an etag");
    assert_ne!(
        etag_v1, etag_v2,
        "different bytes must be a different revision"
    );

    let mut stale = PutRequest::new(key.clone(), Bytes::from_static(b"stale writer"));
    stale.condition = WriteCondition::MatchEtag(etag_v1);
    let err = it
        .store
        .put(stale, it.token.clone())
        .await
        .expect_err("an overwrite guarded by a superseded etag must fail");
    assert!(
        matches!(err, StorageError::PreconditionFailed),
        "expected 412 classified as PreconditionFailed, got {err:?}"
    );

    let read_back = it
        .store
        .get_range(
            GetRangeRequest::new(key, ByteRange::open_ended(0)),
            it.token.clone(),
        )
        .await
        .expect("read back the surviving version");
    assert_eq!(&read_back.data[..], b"version two");

    it.cleanup().await;
}

/// A create-only copy onto an existing destination is a 412 and the
/// destination keeps its bytes.
#[tokio::test]
async fn conditional_copy_refuses_an_existing_destination() {
    let Some(it) = It::new("conditional-copy") else {
        return;
    };
    let probe = probe_conditional_put(&it).await;
    if !probe.is_confirmed() {
        println!(
            "SKIP conditional_copy_refuses_an_existing_destination: {}",
            probe.describe()
        );
        return;
    }

    let source = it.key("copy-source.bin");
    let destination = it.key("copy-destination.bin");
    let source_bytes = payload(2048, 41);
    it.store
        .put(
            PutRequest::new(source.clone(), source_bytes),
            it.token.clone(),
        )
        .await
        .expect("write the copy source");
    let destination_bytes = Bytes::from_static(b"destination was here first");
    it.store
        .put(
            PutRequest::new(destination.clone(), destination_bytes.clone()),
            it.token.clone(),
        )
        .await
        .expect("write the copy destination");

    let mut copy = CopyRequest::new(source, destination.clone());
    copy.condition = WriteCondition::CreateNew;
    let err = it
        .store
        .copy(copy, it.token.clone())
        .await
        .expect_err("a create-only copy onto an existing destination must fail");
    assert!(
        matches!(err, StorageError::PreconditionFailed),
        "expected 412 classified as PreconditionFailed, got {err:?}"
    );

    let read_back = it
        .store
        .get_range(
            GetRangeRequest::new(destination, ByteRange::open_ended(0)),
            it.token.clone(),
        )
        .await
        .expect("read back the destination");
    assert_eq!(read_back.data, destination_bytes);

    it.cleanup().await;
}

/// A conditional `CompleteMultipartUpload` over an existing key is a 412 and
/// the existing object is untouched. Probed separately from the put case:
/// MinIO documents conditionals on create but not on complete, so the two
/// can disagree on the same endpoint.
#[tokio::test]
async fn conditional_multipart_complete_refuses_an_existing_key() {
    let Some(it) = It::new("conditional-complete") else {
        return;
    };
    let probe = probe_conditional_complete(&it).await;
    if !probe.is_confirmed() {
        println!(
            "SKIP conditional_multipart_complete_refuses_an_existing_key: {}",
            probe.describe()
        );
        return;
    }

    let key = it.key("complete.bin");
    let existing = Bytes::from_static(b"already committed");
    it.store
        .put(
            PutRequest::new(key.clone(), existing.clone()),
            it.token.clone(),
        )
        .await
        .expect("seed the existing object");

    let created = it
        .store
        .create_multipart(CreateMultipartRequest::new(key.clone()), it.token.clone())
        .await
        .expect("create the upload");
    let upload_id = created.upload_id.clone();
    let part = it
        .store
        .upload_part(
            UploadPartRequest::new(
                key.clone(),
                upload_id.clone(),
                PartNumber::new(1).expect("part 1 is valid"),
                payload(64, 43),
            ),
            it.token.clone(),
        )
        .await
        .expect("upload the single part");

    let mut complete = CompleteMultipartRequest::new(
        key.clone(),
        upload_id.clone(),
        vec![CompletedPart::new(
            PartNumber::new(1).expect("part 1 is valid"),
            part.etag,
        )],
    );
    complete.condition = WriteCondition::CreateNew;
    let err = it
        .store
        .complete_multipart(complete, it.token.clone())
        .await
        .expect_err("a conditional complete over an existing key must fail");
    assert!(
        matches!(err, StorageError::PreconditionFailed),
        "expected 412 classified as PreconditionFailed, got {err:?}"
    );

    let read_back = it
        .store
        .get_range(
            GetRangeRequest::new(key.clone(), ByteRange::open_ended(0)),
            it.token.clone(),
        )
        .await
        .expect("read back the surviving object");
    assert_eq!(read_back.data, existing);

    let _ = it
        .store
        .abort_multipart(AbortMultipartRequest { key, upload_id }, it.token.clone())
        .await;
    it.cleanup().await;
}
