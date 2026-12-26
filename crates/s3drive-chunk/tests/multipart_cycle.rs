//! Full multipart cycles through the real `ChunkStore`: small files, parts
//! crossing chunk boundaries, out-of-order parts, part replacement, consumed
//! part idempotency, composite checksums and CoW reuse on complete.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod multipart_support;
mod store_support;

use multipart_support::{
    abort, complete_etags, composite_checksum, create_upload, sha256_checksum, upload_part,
    upload_part_raw,
};
use s3drive_core::{ByteRange, WriteCondition};
use s3drive_storage::{ListPartsRequest, ObjectStore, UploadPartRequest};
use store_support::{CHUNK_SIZE, MIB, StoreFixture, content, small_chunk_policy, storage_key};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn small_file_roundtrips_create_upload_and_complete() {
    let fixture = StoreFixture::new("mp-small", &[("a", "d1")]);
    let key = "s3drive/data/small";
    let upload_id = create_upload(&fixture, key).await;
    assert!(upload_id.as_str().starts_with("chk1:"), "{upload_id}");

    let data = content(7, 10_000);
    let part = upload_part(&fixture, key, &upload_id, 1, data.clone()).await;
    assert!(part.etag.as_str().starts_with("p-"), "{}", part.etag);
    assert_eq!(part.checksum, Some(sha256_checksum(&data)));

    // list_parts reports the part with the same etag, size and checksum
    let listed = fixture
        .store
        .list_parts(
            ListPartsRequest::new(storage_key(key), upload_id.clone()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(listed.parts.len(), 1);
    assert!(!listed.is_truncated);
    assert!(listed.next_part_number_marker.is_none());
    assert_eq!(listed.parts[0].part_number.get(), 1);
    assert_eq!(listed.parts[0].size, 10_000);
    assert_eq!(listed.parts[0].etag.as_ref(), Some(&part.etag));
    assert_eq!(listed.parts[0].checksum, Some(sha256_checksum(&data)));

    // upload row and transaction are open before complete
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_uploads WHERE state = 'open'"),
        1
    );
    assert_eq!(
        fixture.sql_count(
            "SELECT COUNT(*) FROM chunk_transactions WHERE kind = 'multipart' AND state = 'prepare'"
        ),
        1
    );

    let composite = composite_checksum(&[data.as_slice()]);
    let outcome = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, part.etag.as_str().to_owned())],
        WriteCondition::CreateNew,
        Some(composite),
    )
    .await
    .unwrap();
    let revision = outcome.revision.etag.clone().unwrap();
    assert!(revision.as_str().starts_with("\"c1-"), "{revision}");
    assert!(revision.as_str().ends_with('"'));
    assert_eq!(outcome.size, Some(10_000));
    assert!(outcome.checksum.is_none());

    // the file is readable through the normal read path
    let head = fixture.head(key).await.unwrap();
    assert_eq!(head.size, 10_000);
    assert_eq!(head.revision, outcome.revision);
    let full = fixture.get_full(key).await.unwrap();
    assert_eq!(full.data.as_ref(), data.as_slice());
    assert_eq!(full.revision, outcome.revision);
    let slice = fixture
        .get_range(key, ByteRange::new(100, 999).unwrap())
        .await
        .unwrap();
    assert_eq!(slice.data.as_ref(), &data[100..=999]);

    // catalog: one generation, one chunk ref, one piece object, journal record
    let row = fixture.file_row(key).unwrap();
    assert_eq!(row.generation, 1);
    assert!(!row.is_deleted());
    assert_eq!(fixture.refs(key, 1).len(), 1);
    assert_eq!(fixture.piece_object_count("a"), 1);
    assert_eq!(fixture.journal_records().await.len(), 1);
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_uploads WHERE state = 'completed'"),
        1
    );
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_upload_chunks"),
        1
    );
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_txn_chunks WHERE state = 'verified'"),
        1
    );
    // spool directory removed on success
    assert!(!fixture.store.spool_dir().join("chk1_test").exists());
    let spool_entries: Vec<_> = std::fs::read_dir(fixture.store.spool_dir())
        .map(|entries| entries.flatten().collect())
        .unwrap_or_default();
    assert!(
        spool_entries.is_empty(),
        "spool left behind: {spool_entries:?}"
    );

    // the control plane has the head and a complete transaction record
    let (head_record, _) = fixture.control_head(key).await.unwrap();
    assert_eq!(head_record.generation, 1);
    assert_eq!(head_record.size, 10_000);
}

#[tokio::test]
async fn parts_out_of_order_and_across_chunk_boundaries_assemble_exactly() {
    let fixture = StoreFixture::with_policy("mp-boundaries", &[("a", "d1")], small_chunk_policy());
    let key = "s3drive/data/big";
    let upload_id = create_upload(&fixture, key).await;

    // two chunks: one full 4 MiB chunk and a short tail of 1 MiB + 7 bytes;
    // parts of 1.5 MB each cross the chunk boundary at 4 MiB
    let total = CHUNK_SIZE as usize + MIB + 7;
    let data = content(11, total);
    let cuts = [0_usize, 1_500_000, 3_000_000, 4_500_000, total];
    let mut parts = Vec::new();
    for index in 0..4 {
        parts.push(data[cuts[index]..cuts[index + 1]].to_vec());
    }
    // arrive out of order: 4, 2, 1, then 3 (3 completes both chunks)
    let mut etags: Vec<(u32, String)> = vec![(0, String::new()); 4];
    for number in [4_u32, 2, 1, 3] {
        let outcome = upload_part(
            &fixture,
            key,
            &upload_id,
            number,
            parts[(number - 1) as usize].clone(),
        )
        .await;
        etags[(number - 1) as usize] = (number, outcome.etag.as_str().to_owned());
    }

    // the full chunk is finalized as soon as part 3 fills it; the short tail
    // chunk waits for complete
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_upload_chunks"),
        1
    );
    assert_eq!(
        fixture.sql_count("SELECT chunks_finalized FROM chunk_uploads"),
        1
    );
    let listed = fixture
        .store
        .list_parts(
            ListPartsRequest::new(storage_key(key), upload_id.clone()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(listed.parts.len(), 4);
    assert_eq!(
        listed
            .parts
            .iter()
            .map(|part| part.part_number.get())
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );

    let slices: Vec<&[u8]> = parts.iter().map(Vec::as_slice).collect();
    let composite = composite_checksum(&slices);
    let outcome = complete_etags(
        &fixture,
        key,
        &upload_id,
        &etags,
        WriteCondition::CreateNew,
        Some(composite),
    )
    .await
    .unwrap();
    assert_eq!(outcome.size, Some(total as u64));

    let full = fixture.get_full(key).await.unwrap();
    assert_eq!(full.data.as_ref(), data.as_slice());
    assert_eq!(full.total_size, Some(total as u64));

    // chunk geometry: [chunk0 = 4 MiB][chunk1 = 1 MiB + 7]
    let refs = fixture.refs(key, 1);
    assert_eq!(refs.len(), 2);
    assert_eq!(refs[0].size, CHUNK_SIZE);
    assert_eq!(refs[1].size, (MIB + 7) as u64);
    // a range straddling the chunk boundary
    let across = fixture
        .get_range(
            key,
            ByteRange::new(CHUNK_SIZE - 10, CHUNK_SIZE + 10).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        across.data.as_ref(),
        &data[(CHUNK_SIZE as usize - 10)..(CHUNK_SIZE as usize + 11)]
    );
    assert_eq!(fixture.piece_object_count("a"), 2);
}

#[tokio::test]
async fn a_pending_part_is_replaced_by_a_resend() {
    let fixture = StoreFixture::with_policy("mp-replace", &[("a", "d1")], small_chunk_policy());
    let key = "s3drive/data/replace";
    let upload_id = create_upload(&fixture, key).await;

    // a part past a gap stays pending in the spool and can be replaced before
    // the prefix folds it in: upload part 2, replace it, then part 1 arrives
    let first = upload_part(&fixture, key, &upload_id, 2, b"old!".to_vec()).await;
    let second = upload_part(&fixture, key, &upload_id, 2, b"bbbb".to_vec()).await;
    assert_ne!(first.etag, second.etag);
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_upload_parts"),
        1
    );
    assert_eq!(
        fixture.sql_count("SELECT bytes_received FROM chunk_uploads"),
        4
    );
    let part_one = upload_part(&fixture, key, &upload_id, 1, b"aaaa".to_vec()).await;
    // now the prefix folded both parts in: the stored part 2 is the second one
    let listed = fixture
        .store
        .list_parts(
            ListPartsRequest::new(storage_key(key), upload_id.clone()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(listed.parts[1].etag.as_ref(), Some(&second.etag));

    // complete publishes part 1 followed by the replaced part 2
    let outcome = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[
            (1, part_one.etag.as_str().to_owned()),
            (2, second.etag.as_str().to_owned()),
        ],
        WriteCondition::CreateNew,
        Some(composite_checksum(&[b"aaaa", b"bbbb"])),
    )
    .await
    .unwrap();
    assert_eq!(outcome.size, Some(8));
    assert_eq!(
        fixture.get_full(key).await.unwrap().data.as_ref(),
        b"aaaabbbb"
    );
}

#[tokio::test]
async fn consumed_part_resend_keeps_the_finalized_chunk() {
    let fixture = StoreFixture::with_policy("mp-consumed", &[("a", "d1")], small_chunk_policy());
    let key = "s3drive/data/consumed";
    let upload_id = create_upload(&fixture, key).await;

    // one full chunk = 4 MiB consumes part 1 immediately
    let data = content(5, CHUNK_SIZE as usize);
    let first = upload_part(&fixture, key, &upload_id, 1, data.clone()).await;
    assert_eq!(
        fixture.sql_count("SELECT chunks_finalized FROM chunk_uploads"),
        1
    );
    // a resume re-sending part 1 with different bytes gets the recorded facts
    // and changes nothing
    let again = upload_part(&fixture, key, &upload_id, 1, b"other".to_vec()).await;
    assert_eq!(again.etag, first.etag);
    assert_eq!(again.checksum, Some(sha256_checksum(&data)));
    assert_eq!(
        fixture.sql_count("SELECT chunks_finalized FROM chunk_uploads"),
        1
    );
    assert_eq!(fixture.sql_count("SELECT COUNT(*) FROM chunks"), 1);

    let outcome = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[(1, first.etag.as_str().to_owned())],
        WriteCondition::CreateNew,
        None,
    )
    .await
    .unwrap();
    assert_eq!(outcome.size, Some(CHUNK_SIZE));
    assert_eq!(
        fixture.get_full(key).await.unwrap().data.as_ref(),
        data.as_slice()
    );
}

#[tokio::test]
async fn complete_reuses_the_base_generation_chunks_under_match_etag() {
    let fixture = StoreFixture::with_policy("mp-cow", &[("a", "d1")], small_chunk_policy());
    let key = "s3drive/data/cow";
    let base = content(9, CHUNK_SIZE as usize + MIB);
    let first = fixture.put_new(key, base.clone()).await;
    let rev1 = first.revision.etag.clone().unwrap();
    let base_refs = fixture.refs(key, 1);
    assert_eq!(base_refs.len(), 2);

    // chunk 0 unchanged, chunk 1 changed
    let mut next = base.clone();
    for byte in next[CHUNK_SIZE as usize..].iter_mut() {
        *byte = byte.wrapping_add(1);
    }
    let upload_id = create_upload(&fixture, key).await;
    let parts = [
        (1_u32, 0_usize, CHUNK_SIZE as usize),
        (2, CHUNK_SIZE as usize, next.len()),
    ];
    let mut etags = Vec::new();
    for (number, start, end) in parts {
        let outcome =
            upload_part(&fixture, key, &upload_id, number, next[start..end].to_vec()).await;
        etags.push((number, outcome.etag.as_str().to_owned()));
    }
    let outcome = complete_etags(
        &fixture,
        key,
        &upload_id,
        &etags,
        WriteCondition::MatchEtag(rev1.clone()),
        None,
    )
    .await
    .unwrap();
    assert!(outcome.revision.etag.unwrap().as_str().starts_with("\"c2-"));

    let next_refs = fixture.refs(key, 2);
    assert_eq!(
        next_refs[0].chunk_id, base_refs[0].chunk_id,
        "chunk 0 reused"
    );
    assert_ne!(next_refs[1].chunk_id, base_refs[1].chunk_id, "chunk 1 new");
    // one new piece object on the member (the reused chunk wrote nothing)
    assert_eq!(fixture.piece_object_count("a"), 3);
    assert_eq!(
        fixture.get_full(key).await.unwrap().data.as_ref(),
        next.as_slice()
    );
}

#[tokio::test]
async fn abort_cleans_upload_spool_and_rows() {
    let fixture = StoreFixture::new("mp-abort", &[("a", "d1")]);
    let key = "s3drive/data/aborted";
    let upload_id = create_upload(&fixture, key).await;
    upload_part(&fixture, key, &upload_id, 1, b"data".to_vec()).await;
    let dir = fixture.store.spool_dir().join(
        ("chk1_".to_owned() + upload_id.as_str().strip_prefix("chk1:").unwrap()).replace('-', ""),
    );
    assert!(
        dir.is_dir(),
        "spool dir exists before abort: {}",
        dir.display()
    );

    abort(&fixture, key, &upload_id).await.unwrap();
    assert!(!dir.exists(), "abort removes the spool directory");
    assert_eq!(fixture.sql_count("SELECT COUNT(*) FROM chunk_uploads"), 0);
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_upload_parts"),
        0
    );
    assert_eq!(
        fixture.sql_count(
            "SELECT COUNT(*) FROM chunk_transactions WHERE kind = 'multipart' AND state = 'aborted'"
        ),
        1
    );

    // abort is idempotent and unknown uploads are a no-op
    abort(&fixture, key, &upload_id).await.unwrap();
    let ghost = multipart_support::upload_id_from("chk1:0190a5b2-0000-7000-8000-000000000000");
    abort(&fixture, key, &ghost).await.unwrap();
    // upload_part on a gone upload is NoSuchUpload
    let error = upload_part_raw(&fixture, key, &upload_id, 1, b"x".to_vec(), false)
        .await
        .unwrap_err();
    assert!(
        matches!(error, s3drive_storage::StorageError::NoSuchUpload(_)),
        "{error:?}"
    );
}

#[tokio::test]
async fn upload_part_checksum_and_limits_are_enforced() {
    let fixture = StoreFixture::new("mp-part-limits", &[("a", "d1")]);
    let key = "s3drive/data/limits";
    let upload_id = create_upload(&fixture, key).await;

    // a wrong checksum is refused before anything is written
    let mut request = UploadPartRequest::new(
        storage_key(key),
        upload_id.clone(),
        s3drive_core::PartNumber::new(1).unwrap(),
        bytes::Bytes::from_static(b"hello"),
    );
    request.checksum = Some(sha256_checksum(b"world"));
    let error = fixture
        .store
        .upload_part(request, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            s3drive_storage::StorageError::ChecksumMismatch { .. }
        ),
        "{error:?}"
    );
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_upload_parts"),
        0
    );

    // an empty part is refused
    let error = upload_part_raw(&fixture, key, &upload_id, 1, Vec::new(), false)
        .await
        .unwrap_err();
    assert!(
        matches!(error, s3drive_storage::StorageError::InvalidRequest(_)),
        "{error:?}"
    );

    // a non-SHA-256 algorithm is refused up front
    let error = multipart_support::create_with_algorithm(
        &fixture,
        "s3drive/data/other",
        Some(s3drive_core::ChecksumAlgorithm::Crc32),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, s3drive_storage::StorageError::InvalidRequest(_)),
        "{error:?}"
    );
}
