//! Single-object contract against a real endpoint: bytes in, bytes out, at the
//! edges. Zero bytes, one byte and eight mebibytes have to survive a write and
//! a read unchanged; a ranged read has to return the span it was asked for; head
//! has to agree with the write; a missing key has to be `NotFound`; delete and
//! copy have to touch one object and not their neighbours.
//!
//! Same rules as the rest of the suite (`provider_it.rs` states them in full):
//! public `ObjectStore` only, skipped when `S3DRIVE_IT_ENDPOINT` is unset, no
//! weakened assertion and no sleep-and-retry.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use support::*;

const MIB: usize = 1024 * 1024;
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
        Checksum::new(ChecksumAlgorithm::Sha256, sha256_wire(expected_slice))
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
        Checksum::new(ChecksumAlgorithm::Sha256, sha256_wire(b"not these bytes"))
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
