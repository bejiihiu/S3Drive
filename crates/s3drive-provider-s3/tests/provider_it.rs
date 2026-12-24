//! Contract suite against a real S3-compatible endpoint.
//!
//! What this file is for: the adapter is otherwise covered by unit tests and
//! by a fake store, neither of which can tell whether a provider honours
//! `If-None-Match: *`, returns the *asked-for* slice, paginates a listing, or
//! makes a multipart upload visible through `list_uploads`. Those are wire
//! facts. Every scenario here talks to a real bucket through the public
//! `ObjectStore` interface only -- no stubs, no private functions -- so it
//! survives refactoring inside the adapter and fails when the provider (or
//! our use of it) stops doing what the engine relies on.
//!
//! Run it against anything S3-compatible; `tests/support` reads the
//! `S3DRIVE_IT_*` environment and skips -- green, with a line saying so --
//! when no endpoint is configured. `docs/testing-providers.md` has the
//! recipes, what a SKIP means, and which endpoints this has actually run
//! against.
//!
//! Two rules for whoever maintains this file:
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

use bytes::Bytes;
use s3drive_core::{
    ByteRange, Checksum, ChecksumAlgorithm, CompletedPart, ObjectKey, PartNumber, WriteCondition,
};
use s3drive_storage::{
    AbortMultipartRequest, CompleteMultipartRequest, ConditionalWriteSupport, CopyRequest,
    CreateMultipartRequest, DeleteRequest, GetRangeRequest, HeadRequest, ListPartsRequest,
    ListRequest, ListUploadsRequest, ObjectStore, PutRequest, StorageError, UploadPartRequest,
};
use support::{It, payload, probe_conditional_complete, probe_conditional_put, sha256_hex};

const MIB: usize = 1024 * 1024;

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

// -- single object ----------------------------------------------------------

/// An empty object is a legal object: it writes, it heads as zero bytes, and
/// it reads back as zero bytes.
#[tokio::test]
async fn empty_object_roundtrips_as_zero_bytes() {
    let Some(it) = It::new("empty-object") else {
        return;
    };
    let key = it.key("empty.bin");

    let put = it
        .store
        .put(PutRequest::new(key.clone(), Bytes::new()), it.token.clone())
        .await
        .expect("write an empty object");
    assert_eq!(put.size, 0);

    let head = it
        .store
        .head(HeadRequest::new(key.clone()), it.token.clone())
        .await
        .expect("head the empty object");
    assert_eq!(head.size, 0, "an empty object must report zero bytes");

    let read_back = it
        .store
        .get_range(
            GetRangeRequest::new(key, ByteRange::open_ended(0)),
            it.token.clone(),
        )
        .await
        .expect("read the empty object back");
    assert!(
        read_back.data.is_empty(),
        "expected no bytes, got {}",
        read_back.data.len()
    );

    it.cleanup().await;
}

/// A one-byte object is not a special case of zero or of many.
#[tokio::test]
async fn single_byte_object_roundtrips() {
    let Some(it) = It::new("one-byte") else {
        return;
    };
    let key = it.key("one.bin");
    let data = Bytes::from_static(b"\x7f");

    let put = it
        .store
        .put(PutRequest::new(key.clone(), data.clone()), it.token.clone())
        .await
        .expect("write a one-byte object");
    assert_eq!(put.size, 1);

    let read_back = it
        .store
        .get_range(
            GetRangeRequest::new(key, ByteRange::open_ended(0)),
            it.token.clone(),
        )
        .await
        .expect("read the one-byte object");
    assert_eq!(read_back.data, data);
    assert_eq!(read_back.total_size, Some(1));

    it.cleanup().await;
}

/// Eight mebibytes survive a single put and a full read unchanged. Hashes,
/// not lengths: a shifted or zeroed body keeps the length.
#[tokio::test]
async fn eight_mebibyte_object_roundtrips_byte_for_byte() {
    let Some(it) = It::new("eight-mib") else {
        return;
    };
    let key = it.key("big.bin");
    let data = payload(8 * MIB, 7);
    let expected = sha256_hex(&data);

    let put = it
        .store
        .put(PutRequest::new(key.clone(), data), it.token.clone())
        .await
        .expect("write 8 MiB in one put");
    assert_eq!(put.size, (8 * MIB) as u64);

    let read_back = it
        .store
        .get_range(
            GetRangeRequest::new(key, ByteRange::open_ended(0)),
            it.token.clone(),
        )
        .await
        .expect("read 8 MiB back");
    assert_eq!(read_back.data.len(), 8 * MIB);
    assert_eq!(read_back.total_size, Some((8 * MIB) as u64));
    assert_eq!(
        sha256_hex(&read_back.data),
        expected,
        "the bytes that came back are not the bytes that went in"
    );

    it.cleanup().await;
}

/// Ranged reads return exactly the requested span, from the middle, from an
/// offset to EOF, and from the tail counted back from the object size.
///
/// The trait has no suffix-range form (`ByteRange` is start-based, so
/// `bytes=-N` is not expressible), which is why the tail case is asked for as
/// an explicit `[size-N, size-1]` span. Whether a provider even implements
/// the wire suffix form is open in the capability matrix.
#[tokio::test]
async fn range_get_returns_exactly_the_requested_span() {
    let Some(it) = It::new("range") else {
        return;
    };
    let key = it.key("range.bin");
    let data = payload(MIB, 13);
    let size = data.len() as u64;
    it.store
        .put(PutRequest::new(key.clone(), data.clone()), it.token.clone())
        .await
        .expect("write the range fixture");

    let middle = ByteRange::from_start_len(1000, 500).expect("a valid range");
    let middle_read = it
        .store
        .get_range(GetRangeRequest::new(key.clone(), middle), it.token.clone())
        .await
        .expect("read from the middle");
    assert_eq!(
        &middle_read.data[..],
        &data[1000..1500],
        "the middle slice is not the bytes at that offset"
    );
    assert_eq!(
        middle_read.total_size,
        Some(size),
        "a ranged read must still report the whole object size"
    );

    let tail = ByteRange::open_ended(size - 100);
    let tail_read = it
        .store
        .get_range(GetRangeRequest::new(key.clone(), tail), it.token.clone())
        .await
        .expect("read to EOF");
    assert_eq!(&tail_read.data[..], &data[(size - 100) as usize..]);
    assert_eq!(tail_read.total_size, Some(size));

    let last_bytes = ByteRange::from_start_len(size - 64, 64).expect("a valid range");
    let last_read = it
        .store
        .get_range(GetRangeRequest::new(key, last_bytes), it.token.clone())
        .await
        .expect("read the last 64 bytes");
    assert_eq!(&last_read.data[..], &data[(size - 64) as usize..]);

    it.cleanup().await;
}

/// `head` reports the size and the revision the write handed out, and the key
/// it was asked about.
#[tokio::test]
async fn head_reports_size_key_and_the_written_etag() {
    let Some(it) = It::new("head") else {
        return;
    };
    let key = it.key("head.bin");
    let data = payload(4096, 17);
    let put = it
        .store
        .put(PutRequest::new(key.clone(), data.clone()), it.token.clone())
        .await
        .expect("write the head fixture");
    let written_etag = put.revision.etag.clone().expect("a put returns an etag");

    let head = it
        .store
        .head(HeadRequest::new(key.clone()), it.token.clone())
        .await
        .expect("head the object just written");
    assert_eq!(head.key, key);
    assert_eq!(head.size, data.len() as u64);
    assert_eq!(
        head.revision.etag.as_ref(),
        Some(&written_etag),
        "head reports a different revision than the write returned"
    );

    it.cleanup().await;
}

/// A read guarded by the current etag goes through; a read guarded by a
/// superseded one is a 412, not fresh bytes under a stale condition.
#[tokio::test]
async fn conditional_get_honours_the_etag_it_is_guarded_by() {
    let Some(it) = It::new("conditional-get") else {
        return;
    };
    let probe = probe_conditional_put(&it).await;
    if !probe.is_confirmed() {
        println!(
            "SKIP conditional_get_honours_the_etag_it_is_guarded_by: {}",
            probe.describe()
        );
        return;
    }

    let key = it.key("guarded.bin");
    let etag_v1 = it
        .store
        .put(
            PutRequest::new(key.clone(), Bytes::from_static(b"v1")),
            it.token.clone(),
        )
        .await
        .expect("seed v1")
        .revision
        .etag
        .expect("v1 has an etag");
    it.store
        .put(
            PutRequest::new(key.clone(), Bytes::from_static(b"v2")),
            it.token.clone(),
        )
        .await
        .expect("overwrite as v2");

    // `If-Match` is the "only this version" guard: a superseded etag must be
    // a 412, not fresh bytes served under a stale condition. (`If-None-Match`
    // would be a different question -- "unless this version" -- and a matching
    // etag there is a 304 by definition, not a precondition failure.)
    let mut guarded = GetRangeRequest::new(key.clone(), ByteRange::open_ended(0));
    guarded.condition = s3drive_core::ReadCondition::new(Some(etag_v1), None);
    let err = it
        .store
        .get_range(guarded, it.token.clone())
        .await
        .expect_err("a read guarded by a superseded etag must fail");
    assert!(
        matches!(err, StorageError::PreconditionFailed),
        "expected 412 classified as PreconditionFailed, got {err:?}"
    );

    let head = it
        .store
        .head(HeadRequest::new(key.clone()), it.token.clone())
        .await
        .expect("head the current version");
    let mut fresh = GetRangeRequest::new(key, ByteRange::open_ended(0));
    fresh.condition = s3drive_core::ReadCondition::new(head.revision.etag.clone(), None);
    let read = it
        .store
        .get_range(fresh, it.token.clone())
        .await
        .expect("a read guarded by the current etag must succeed");
    assert_eq!(&read.data[..], b"v2");

    it.cleanup().await;
}

/// Reading a key that was never written is `NotFound` carrying the key, not a
/// provider-code soup the filesystem layer has to re-parse.
#[tokio::test]
async fn missing_object_is_not_found() {
    let Some(it) = It::new("missing") else {
        return;
    };
    let key = it.key("never-written.bin");

    let err = it
        .store
        .get_range(
            GetRangeRequest::new(key.clone(), ByteRange::open_ended(0)),
            it.token.clone(),
        )
        .await
        .expect_err("reading an absent object must fail");
    assert!(
        matches!(&err, StorageError::NotFound { key: missing } if missing == &key),
        "expected NotFound for {key}, got {err:?}"
    );

    let err = it
        .store
        .head(HeadRequest::new(key.clone()), it.token.clone())
        .await
        .expect_err("heading an absent object must fail");
    assert!(
        matches!(&err, StorageError::NotFound { key: missing } if missing == &key),
        "expected NotFound for {key}, got {err:?}"
    );

    it.cleanup().await;
}

/// Deleting removes that object and nothing next to it.
#[tokio::test]
async fn delete_removes_only_the_named_object() {
    let Some(it) = It::new("delete") else {
        return;
    };
    let doomed = it.key("doomed.bin");
    let neighbour = it.key("neighbour.bin");
    it.store
        .put(
            PutRequest::new(doomed.clone(), Bytes::from_static(b"bye")),
            it.token.clone(),
        )
        .await
        .expect("write the object to delete");
    it.store
        .put(
            PutRequest::new(neighbour.clone(), Bytes::from_static(b"stay")),
            it.token.clone(),
        )
        .await
        .expect("write the neighbour");

    it.store
        .delete(DeleteRequest::new(doomed.clone()), it.token.clone())
        .await
        .expect("delete one object");

    let err = it
        .store
        .head(HeadRequest::new(doomed), it.token.clone())
        .await
        .expect_err("the deleted object must be gone");
    assert!(matches!(err, StorageError::NotFound { .. }), "got {err:?}");

    let survivor = it
        .store
        .head(HeadRequest::new(neighbour), it.token.clone())
        .await
        .expect("the neighbour must survive");
    assert_eq!(survivor.size, 4);

    it.cleanup().await;
}

/// Server-side copy produces an independent object with the same bytes.
#[tokio::test]
async fn copy_duplicates_the_bytes() {
    let Some(it) = It::new("copy") else {
        return;
    };
    let source = it.key("source.bin");
    let destination = it.key("destination.bin");
    let data = payload(64 * 1024, 19);
    it.store
        .put(
            PutRequest::new(source.clone(), data.clone()),
            it.token.clone(),
        )
        .await
        .expect("write the copy source");

    let copied = it
        .store
        .copy(
            CopyRequest::new(source.clone(), destination.clone()),
            it.token.clone(),
        )
        .await
        .expect("copy the object");
    assert_eq!(copied.key, destination);
    assert!(
        copied.revision.etag.is_some(),
        "a copy returns the destination revision"
    );

    let read_back = it
        .store
        .get_range(
            GetRangeRequest::new(destination.clone(), ByteRange::open_ended(0)),
            it.token.clone(),
        )
        .await
        .expect("read the copy");
    assert_eq!(sha256_hex(&read_back.data), sha256_hex(&data));

    // deleting the source must not take the copy with it
    it.store
        .delete(DeleteRequest::new(source), it.token.clone())
        .await
        .expect("delete the source");
    let copy_head = it
        .store
        .head(HeadRequest::new(destination), it.token.clone())
        .await
        .expect("the copy outlives its source");
    assert_eq!(copy_head.size, data.len() as u64);

    it.cleanup().await;
}

/// A checksum requested for a read is verified over the returned bytes: a
/// matching one is echoed back, a wrong one is a typed mismatch and never
/// hands the caller bytes it cannot trust.
#[tokio::test]
async fn read_verifies_an_expected_checksum() {
    let Some(it) = It::new("checksum") else {
        return;
    };
    let key = it.key("checksum.bin");
    let data = payload(4096, 23);
    it.store
        .put(PutRequest::new(key.clone(), data.clone()), it.token.clone())
        .await
        .expect("write the checksum fixture");
    let slice = ByteRange::from_start_len(100, 200).expect("a valid range");
    let expected_slice = &data[100..300];

    let mut matching = GetRangeRequest::new(key.clone(), slice);
    matching.expected_checksum = Some(
        Checksum::new(ChecksumAlgorithm::Sha256, sha256_hex(expected_slice))
            .expect("a valid checksum value"),
    );
    let verified = it
        .store
        .get_range(matching, it.token.clone())
        .await
        .expect("a read whose checksum matches must succeed");
    assert_eq!(&verified.data[..], expected_slice);
    assert!(
        verified.checksum.is_some(),
        "a verified checksum must be reported on the outcome"
    );

    let mut wrong = GetRangeRequest::new(key, slice);
    wrong.expected_checksum = Some(
        Checksum::new(ChecksumAlgorithm::Sha256, sha256_hex(b"not these bytes"))
            .expect("a valid checksum value"),
    );
    let err = it
        .store
        .get_range(wrong, it.token.clone())
        .await
        .expect_err("a checksum mismatch must fail the read");
    assert!(
        matches!(err, StorageError::ChecksumMismatch { .. }),
        "expected ChecksumMismatch, got {err:?}"
    );

    it.cleanup().await;
}

// -- listing ----------------------------------------------------------------

/// Five objects are reachable across pages of two, each exactly once, with
/// the truncation flag and the continuation token agreeing with the walk.
#[tokio::test]
async fn listing_walks_every_page_of_two() {
    let Some(it) = It::new("list-pages") else {
        return;
    };
    let names = ["a.bin", "b.bin", "c.bin", "d.bin", "e.bin"];
    for name in names {
        it.store
            .put(
                PutRequest::new(it.key(name), Bytes::from(name.as_bytes())),
                it.token.clone(),
            )
            .await
            .expect("write a listing fixture");
    }

    let prefix = format!("{}/", it.prefix());
    let mut seen: Vec<ObjectKey> = Vec::new();
    let mut page_sizes: Vec<usize> = Vec::new();
    let mut continuation: Option<String> = None;
    let mut pages = 0usize;

    loop {
        let request = ListRequest {
            prefix: prefix.clone(),
            delimiter: None,
            max_keys: 2,
            continuation_token: continuation.clone(),
        };
        let page = it
            .store
            .list_page(request, it.token.clone())
            .await
            .expect("list one page");
        pages += 1;
        page_sizes.push(page.entries.len());
        seen.extend(page.entries.into_iter().map(|entry| entry.key));

        if page.is_truncated {
            let next = page.next_continuation_token.clone().unwrap_or_else(|| {
                panic!("page {pages} says it is truncated but hands out no continuation token")
            });
            assert_ne!(
                continuation.as_deref(),
                Some(next.as_str()),
                "page {pages} returned the continuation token it was given, so the walk cannot end"
            );
            continuation = Some(next);
        } else {
            assert!(
                page.next_continuation_token.is_none(),
                "a final page must not carry a continuation token"
            );
            break;
        }
        assert!(pages < 10, "listing did not terminate after {pages} pages");
    }

    assert_eq!(
        page_sizes,
        vec![2, 2, 1],
        "expected pages of two, two and one, got {page_sizes:?}"
    );

    let mut keys: Vec<String> = seen.iter().map(|key| key.as_str().to_owned()).collect();
    keys.sort();
    keys.dedup();
    assert_eq!(
        keys.len(),
        names.len(),
        "expected each object exactly once, walked {keys:?}"
    );
    for name in names {
        let expected = it.key(name);
        assert!(
            seen.contains(&expected),
            "listing never returned {expected}, got {:?}",
            seen.iter().map(|key| key.as_str()).collect::<Vec<_>>()
        );
    }

    it.cleanup().await;
}

// -- multipart --------------------------------------------------------------

/// Two five-mebibyte parts assemble into one object whose bytes hash to the
/// concatenation of the parts.
#[tokio::test]
async fn multipart_two_parts_assemble_into_the_same_bytes() {
    let Some(it) = It::new("multipart") else {
        return;
    };
    let key = it.key("multipart.bin");
    let part_one = payload(5 * MIB, 29);
    let part_two = payload(5 * MIB, 31);
    let mut expected = Vec::with_capacity(10 * MIB);
    expected.extend_from_slice(&part_one);
    expected.extend_from_slice(&part_two);
    let expected_hash = sha256_hex(&expected);

    let created = it
        .store
        .create_multipart(CreateMultipartRequest::new(key.clone()), it.token.clone())
        .await
        .expect("create the multipart upload");
    let upload_id = created.upload_id.clone();

    let first = it
        .store
        .upload_part(
            UploadPartRequest::new(
                key.clone(),
                upload_id.clone(),
                PartNumber::new(1).expect("part 1 is valid"),
                part_one,
            ),
            it.token.clone(),
        )
        .await
        .expect("upload part 1");
    let second = it
        .store
        .upload_part(
            UploadPartRequest::new(
                key.clone(),
                upload_id.clone(),
                PartNumber::new(2).expect("part 2 is valid"),
                part_two,
            ),
            it.token.clone(),
        )
        .await
        .expect("upload part 2");

    let completed = it
        .store
        .complete_multipart(
            CompleteMultipartRequest::new(
                key.clone(),
                upload_id,
                vec![
                    CompletedPart::new(PartNumber::new(1).expect("part 1 is valid"), first.etag),
                    CompletedPart::new(PartNumber::new(2).expect("part 2 is valid"), second.etag),
                ],
            ),
            it.token.clone(),
        )
        .await
        .expect("complete the multipart upload");
    assert!(
        completed.revision.etag.is_some(),
        "a completed upload returns a revision"
    );
    if let Some(size) = completed.size {
        assert_eq!(size, (10 * MIB) as u64);
    }

    let head = it
        .store
        .head(HeadRequest::new(key.clone()), it.token.clone())
        .await
        .expect("head the assembled object");
    assert_eq!(head.size, (10 * MIB) as u64);

    let read_back = it
        .store
        .get_range(
            GetRangeRequest::new(key, ByteRange::open_ended(0)),
            it.token.clone(),
        )
        .await
        .expect("read the assembled object");
    assert_eq!(read_back.data.len(), 10 * MIB);
    assert_eq!(
        sha256_hex(&read_back.data),
        expected_hash,
        "the assembled object is not the concatenation of its parts"
    );

    it.cleanup().await;
}

/// An aborted upload disappears: `list_uploads` sees it before the abort and
/// not after, and `list_parts` answers `NoSuchUpload` for its id. That is the
/// path recovery uses to clean up after a crashed writer.
#[tokio::test]
async fn aborted_multipart_disappears_from_list_uploads() {
    let Some(it) = It::new("multipart-abort") else {
        return;
    };
    let key = it.key("abandoned.bin");
    let created = it
        .store
        .create_multipart(CreateMultipartRequest::new(key.clone()), it.token.clone())
        .await
        .expect("create the upload");
    let upload_id = created.upload_id.clone();
    it.store
        .upload_part(
            UploadPartRequest::new(
                key.clone(),
                upload_id.clone(),
                PartNumber::new(1).expect("part 1 is valid"),
                payload(1024, 37),
            ),
            it.token.clone(),
        )
        .await
        .expect("upload one part so the upload is real");

    // the exact key as prefix: MinIO documents that its ListMultipartUploads
    // only matches the full object name, and a full name is a valid prefix
    // everywhere else.
    let uploads_for_key = || ListUploadsRequest {
        prefix: Some(key.as_str().to_owned()),
        ..ListUploadsRequest::default()
    };
    let before = it
        .store
        .list_uploads(uploads_for_key(), it.token.clone())
        .await
        .expect("list uploads before the abort");
    assert!(
        before
            .uploads
            .iter()
            .any(|upload| upload.upload_id == upload_id),
        "list_uploads did not see the in-progress upload {}",
        upload_id.as_str()
    );

    it.store
        .abort_multipart(
            AbortMultipartRequest {
                key: key.clone(),
                upload_id: upload_id.clone(),
            },
            it.token.clone(),
        )
        .await
        .expect("abort the upload");

    let after = it
        .store
        .list_uploads(uploads_for_key(), it.token.clone())
        .await
        .expect("list uploads after the abort");
    assert!(
        after.uploads.is_empty(),
        "the aborted upload is still listed: {:?}",
        after
            .uploads
            .iter()
            .map(|upload| upload.upload_id.as_str())
            .collect::<Vec<_>>()
    );

    let err = it
        .store
        .list_parts(ListPartsRequest::new(key, upload_id), it.token.clone())
        .await
        .expect_err("list_parts on an aborted upload must fail");
    assert!(
        matches!(err, StorageError::NoSuchUpload(_)),
        "expected NoSuchUpload, got {err:?}"
    );

    it.cleanup().await;
}
