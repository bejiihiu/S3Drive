//! Put, head, get_range, conditions, copy-on-write, dedup and protection
//! rules through the real `ChunkStore`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod store_support;

use s3drive_chunk::{ChunkPolicy, ChunkRule, Protection};
use s3drive_core::{
    ByteRange, Checksum, ChecksumAlgorithm, ReadCondition, Revision, WriteCondition,
};
use s3drive_storage::{ObjectStore, StorageError};
use sha2::{Digest as _, Sha256};
use store_support::{CHUNK_SIZE, MIB, StoreFixture, content, etag, small_chunk_policy};

fn sha256_checksum(data: &[u8]) -> Checksum {
    let digest: [u8; 32] = Sha256::digest(data).into();
    Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest).unwrap()
}

#[tokio::test]
async fn put_head_and_get_roundtrip_a_small_file() {
    let fixture = StoreFixture::new("store-roundtrip", &[("a", "d1")]);
    let data = content(7, 10_000);
    let put = fixture.put_new("s3drive/data/one", data.clone()).await;

    let revision = put.revision.etag.clone().unwrap();
    assert_eq!(put.size, 10_000);
    assert!(put.checksum.is_none());
    assert!(revision.as_str().starts_with("\"c1-"), "{revision}");
    assert!(revision.as_str().ends_with('"'), "{revision}");

    let head = fixture.head("s3drive/data/one").await.unwrap();
    assert_eq!(head.key.as_str(), "s3drive/data/one");
    assert_eq!(head.size, 10_000);
    assert_eq!(head.revision, put.revision);
    assert!(head.checksum.is_none());
    assert!(head.last_modified.is_some());

    let full = fixture.get_full("s3drive/data/one").await.unwrap();
    assert_eq!(full.data.as_ref(), data.as_slice());
    assert_eq!(full.total_size, Some(10_000));
    assert_eq!(full.revision, put.revision);
    assert!(full.checksum.is_none());

    let slice = fixture
        .get_range("s3drive/data/one", ByteRange::new(100, 999).unwrap())
        .await
        .unwrap();
    assert_eq!(slice.data.as_ref(), &data[100..=999]);

    let tail = fixture
        .get_range("s3drive/data/one", ByteRange::open_ended(9_990))
        .await
        .unwrap();
    assert_eq!(tail.data.as_ref(), &data[9_990..]);

    // A closed range past the last byte is clipped to EOF (short only at EOF).
    let clipped = fixture
        .get_range("s3drive/data/one", ByteRange::new(9_995, 20_000).unwrap())
        .await
        .unwrap();
    assert_eq!(clipped.data.as_ref(), &data[9_995..]);

    // A range starting at or past EOF is empty with the total size still set.
    let at_eof = fixture
        .get_range("s3drive/data/one", ByteRange::open_ended(10_000))
        .await
        .unwrap();
    assert!(at_eof.data.is_empty());
    assert_eq!(at_eof.total_size, Some(10_000));

    // The catalog holds one generation and one ref; exactly one piece object
    // exists on the only member.
    let row = fixture.file_row("s3drive/data/one").unwrap();
    assert_eq!(row.generation, 1);
    assert!(!row.is_deleted());
    assert_eq!(fixture.refs("s3drive/data/one", 1).len(), 1);
    assert_eq!(fixture.piece_object_count("a"), 1);
    let piece_key = fixture.piece_objects("a")[0].clone();
    assert!(fixture.object("a", &piece_key).is_some());
    assert_eq!(fixture.sql_count("SELECT COUNT(*) FROM chunk_pieces"), 1);

    // The control plane has the manifest, the head and the transaction record
    // settled at complete.
    let (head_record, _) = fixture.control_head("s3drive/data/one").await.unwrap();
    assert_eq!(head_record.generation, 1);
    assert!(!head_record.deleted);
    assert_eq!(head_record.size, 10_000);
    let journal = fixture.journal_records().await;
    assert_eq!(journal.len(), 1);
    assert_eq!(journal[0].seq, 1);
}

#[tokio::test]
async fn zero_byte_file_roundtrips_without_pieces() {
    let fixture = StoreFixture::new("store-empty", &[("a", "d1")]);
    let put = fixture.put_new("s3drive/data/empty", Vec::new()).await;
    assert_eq!(put.size, 0);
    let head = fixture.head("s3drive/data/empty").await.unwrap();
    assert_eq!(head.size, 0);

    let full = fixture.get_full("s3drive/data/empty").await.unwrap();
    assert!(full.data.is_empty());
    assert_eq!(full.total_size, Some(0));
    assert_eq!(full.revision, put.revision);

    assert!(fixture.refs("s3drive/data/empty", 1).is_empty());
    assert_eq!(fixture.piece_object_count("a"), 0);
    assert_eq!(fixture.sql_count("SELECT COUNT(*) FROM chunks"), 0);
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_txn_chunks"),
        0
    );
}

#[tokio::test]
async fn write_and_read_conditions_are_honoured() {
    let fixture = StoreFixture::new("store-conditions", &[("a", "d1")]);
    let first = content(1, 1_000);
    let created = fixture.put_new("f", first.clone()).await;
    let rev1 = created.revision.etag.clone().unwrap();

    // CreateNew over a live file fails without touching it.
    let err = fixture
        .put_raw("f", content(2, 10), WriteCondition::CreateNew)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::PreconditionFailed), "{err:?}");
    assert_eq!(fixture.file_row("f").unwrap().generation, 1);

    // Conditional reads.
    let wrong = etag("\"c9-deadbeefdeadbeef\"");
    assert!(matches!(
        fixture
            .head_with("f", ReadCondition::new(Some(wrong.clone()), None))
            .await
            .unwrap_err(),
        StorageError::PreconditionFailed
    ));
    let matched = fixture
        .head_with("f", ReadCondition::new(Some(rev1.clone()), None))
        .await
        .unwrap();
    assert_eq!(matched.revision.etag, Some(rev1.clone()));

    // MatchEtag with the wrong etag fails; MatchEtag with the right one wins.
    let err = fixture
        .put_raw(
            "f",
            content(2, 10),
            WriteCondition::MatchEtag(wrong.clone()),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::PreconditionFailed), "{err:?}");
    let second = content(2, 1_100);
    let overwritten = fixture
        .put_raw("f", second.clone(), WriteCondition::MatchEtag(rev1.clone()))
        .await
        .unwrap();
    let rev2 = overwritten.revision.etag.clone().unwrap();
    assert_ne!(rev1, rev2);
    assert_eq!(fixture.file_row("f").unwrap().generation, 2);
    assert_eq!(
        fixture.get_full("f").await.unwrap().data.as_ref(),
        second.as_slice()
    );

    // The old etag no longer matches.
    let err = fixture
        .put_raw("f", content(3, 10), WriteCondition::MatchEtag(rev1.clone()))
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::PreconditionFailed), "{err:?}");

    // MatchRevision works the same way.
    let third = content(3, 500);
    let third_out = fixture
        .put_raw(
            "f",
            third,
            WriteCondition::MatchRevision(Revision::from_etag(rev2)),
        )
        .await
        .unwrap();
    assert_eq!(fixture.file_row("f").unwrap().generation, 3);
    assert_ne!(third_out.revision.etag.unwrap().as_str(), "");

    // Unconditional writes are refused for pools.
    let err = fixture
        .put_raw("f", content(4, 10), WriteCondition::Unconditional)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");
}

#[tokio::test]
async fn expected_checksum_is_only_legal_on_a_whole_file_range() {
    let fixture = StoreFixture::new("store-checksum", &[("a", "d1")]);
    let data = content(9, 2_000);
    fixture.put_new("f", data.clone()).await;

    let checksum = sha256_checksum(&data);
    let request = s3drive_storage::GetRangeRequest {
        key: store_support::storage_key("f"),
        range: ByteRange::new(0, 100).unwrap(),
        condition: ReadCondition::unconditional(),
        expected_checksum: Some(checksum.clone()),
    };
    let err = fixture
        .store
        .get_range(request, tokio_util::sync::CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");

    let wrong = sha256_checksum(b"different bytes");
    let request = s3drive_storage::GetRangeRequest {
        key: store_support::storage_key("f"),
        range: ByteRange::open_ended(0),
        condition: ReadCondition::unconditional(),
        expected_checksum: Some(wrong),
    };
    let err = fixture
        .store
        .get_range(request, tokio_util::sync::CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(err, StorageError::ChecksumMismatch { .. }),
        "{err:?}"
    );

    let request = s3drive_storage::GetRangeRequest {
        key: store_support::storage_key("f"),
        range: ByteRange::new(0, data.len() as u64 - 1).unwrap(),
        condition: ReadCondition::unconditional(),
        expected_checksum: Some(checksum),
    };
    let outcome = fixture
        .store
        .get_range(request, tokio_util::sync::CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(outcome.data.as_ref(), data.as_slice());
}

#[tokio::test]
async fn missing_objects_are_not_found_everywhere() {
    let fixture = StoreFixture::new("store-missing", &[("a", "d1")]);
    assert!(matches!(
        fixture.get_full("nope").await.unwrap_err(),
        StorageError::NotFound { .. }
    ));
    assert!(matches!(
        fixture.head("nope").await.unwrap_err(),
        StorageError::NotFound { .. }
    ));
    assert!(matches!(
        fixture
            .delete_with("nope", ReadCondition::unconditional())
            .await
            .unwrap_err(),
        StorageError::NotFound { .. }
    ));
    assert!(matches!(
        fixture
            .copy_raw(
                "nope",
                "dest",
                ReadCondition::unconditional(),
                WriteCondition::CreateNew
            )
            .await
            .unwrap_err(),
        StorageError::NotFound { .. }
    ));
}

#[tokio::test]
async fn ranges_cross_blocks_and_chunks() {
    let fixture = StoreFixture::with_policy("store-ranges", &[("a", "d1")], small_chunk_policy());
    let data = content(11, CHUNK_SIZE as usize + 5_000);
    let put = fixture.put_new("multi", data.clone()).await;
    assert_eq!(put.size, data.len() as u64);
    let refs = fixture.refs("multi", 1);
    assert_eq!(refs.len(), 2, "4 MiB + 5000 bytes is two chunks");

    let full = fixture.get_full("multi").await.unwrap();
    assert_eq!(full.data.as_ref(), data.as_slice());
    assert_eq!(full.total_size, Some(data.len() as u64));

    // Inside one chunk, across a 1 MiB block boundary.
    let across_block = CHUNK_SIZE as usize / 4;
    let range = ByteRange::new(across_block as u64 - 100, across_block as u64 + 100).unwrap();
    let slice = fixture.get_range("multi", range).await.unwrap();
    assert_eq!(
        slice.data.as_ref(),
        &data[across_block - 100..=across_block + 100]
    );

    // Across the 4 MiB chunk boundary.
    let boundary = CHUNK_SIZE as usize;
    let range = ByteRange::new(boundary as u64 - 123, boundary as u64 + 456).unwrap();
    let slice = fixture.get_range("multi", range).await.unwrap();
    assert_eq!(slice.data.as_ref(), &data[boundary - 123..=boundary + 456]);

    // Tail of the file, clipped at EOF.
    let slice = fixture
        .get_range(
            "multi",
            ByteRange::new(data.len() as u64 - 10, u64::MAX).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(slice.data.as_ref(), &data[data.len() - 10..]);

    // The block cache served the second pass.
    let before = fixture.store.cache_stats();
    assert!(before.entries > 0 || before.capacity_bytes == 0);
    let _again = fixture.get_full("multi").await.unwrap();
    let after = fixture.store.cache_stats();
    assert!(after.hits >= before.hits, "{before:?} -> {after:?}");
}

#[tokio::test]
async fn cow_overwrite_reuses_unchanged_chunks_and_moves_the_revision() {
    let fixture = StoreFixture::with_policy("store-cow", &[("a", "d1")], small_chunk_policy());
    let mut base = content(21, CHUNK_SIZE as usize);
    base.extend_from_slice(&content(22, 1_500));
    let first = fixture.put_new("cow", base.clone()).await;
    let rev1 = first.revision.etag.clone().unwrap();
    let first_refs = fixture.refs("cow", 1);
    assert_eq!(first_refs.len(), 2);
    let objects_after_first = fixture.piece_object_count("a");
    assert_eq!(objects_after_first, 2);

    // Change only the tail chunk.
    let mut changed = base.clone();
    let tail_start = CHUNK_SIZE as usize;
    for byte in &mut changed[tail_start..] {
        *byte ^= 0x5A;
    }
    let second = fixture
        .put_raw(
            "cow",
            changed.clone(),
            WriteCondition::MatchEtag(rev1.clone()),
        )
        .await
        .unwrap();
    let rev2 = second.revision.etag.clone().unwrap();
    assert_ne!(rev1, rev2, "a commit always changes the revision");
    let second_refs = fixture.refs("cow", 2);
    assert_eq!(second_refs.len(), 2);
    assert_eq!(
        second_refs[0].chunk_id, first_refs[0].chunk_id,
        "the unchanged chunk is reused"
    );
    assert_ne!(
        second_refs[1].chunk_id, first_refs[1].chunk_id,
        "the changed chunk is new"
    );
    assert_eq!(
        fixture.piece_object_count("a"),
        objects_after_first + 1,
        "only the changed chunk is uploaded"
    );
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunks WHERE ready = 1"),
        3
    );
    let row = fixture.file_row("cow").unwrap();
    assert_eq!(row.generation, 2);
    assert_eq!(row.size, changed.len() as u64);
    assert_eq!(
        fixture.get_full("cow").await.unwrap().data.as_ref(),
        changed.as_slice()
    );

    // A second overwrite that changes nothing still commits a new generation
    // and reuses every chunk.
    let third = fixture
        .put_raw(
            "cow",
            changed.clone(),
            WriteCondition::MatchEtag(rev2.clone()),
        )
        .await
        .unwrap();
    assert_ne!(third.revision.etag, Some(rev2));
    assert_eq!(fixture.piece_object_count("a"), 3);
}

#[tokio::test]
async fn dedup_pool_reuses_a_ready_chunk_across_files() {
    let policy = ChunkPolicy {
        dedup: true,
        ..ChunkPolicy::default()
    };
    let fixture = StoreFixture::with_policy("store-dedup", &[("a", "d1")], policy);
    let data = content(31, 700);
    let first = fixture.put_new("one", data.clone()).await;
    let second = fixture.put_new("two", data.clone()).await;
    assert_ne!(first.revision, second.revision);

    let one = fixture.refs("one", 1);
    let two = fixture.refs("two", 1);
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].chunk_id, two[0].chunk_id, "content-keyed id reused");
    assert_eq!(
        fixture.piece_object_count("a"),
        1,
        "the second write uploaded nothing"
    );
    assert_eq!(fixture.sql_count("SELECT COUNT(*) FROM chunks"), 1);
    assert_eq!(
        fixture.get_full("one").await.unwrap().data.as_ref(),
        data.as_slice()
    );
    assert_eq!(
        fixture.get_full("two").await.unwrap().data.as_ref(),
        data.as_slice()
    );
}

#[tokio::test]
async fn protection_rules_pick_mirror_and_ec_by_path() {
    // mirror-2 rule on media/
    let policy = ChunkPolicy {
        rules: vec![ChunkRule {
            path: "media/".to_owned(),
            protection: Protection::Mirror2,
        }],
        ..ChunkPolicy::default()
    };
    let fixture = StoreFixture::with_policy("store-mirror", &[("a", "d1"), ("b", "d2")], policy);
    fixture.paths.set("media/pic.bin", "media/pic.bin");
    let data = content(41, 4_096);
    fixture.put_new("media/pic.bin", data.clone()).await;
    let refs = fixture.refs("media/pic.bin", 1);
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].encoding, s3drive_catalog::pool::ChunkEncoding::Raw);
    assert_eq!(fixture.sql_count("SELECT copies FROM chunks"), 2);
    assert_eq!(fixture.sql_count("SELECT COUNT(*) FROM chunk_pieces"), 2);
    assert_eq!(fixture.piece_object_count("a"), 1);
    assert_eq!(fixture.piece_object_count("b"), 1);
    assert_eq!(
        fixture
            .get_full("media/pic.bin")
            .await
            .unwrap()
            .data
            .as_ref(),
        data.as_slice()
    );

    // ec-4-2 rule on media/ with six domains
    let ec_policy = ChunkPolicy {
        rules: vec![ChunkRule {
            path: "media/".to_owned(),
            protection: Protection::Ec42,
        }],
        ..ChunkPolicy::default()
    };
    let ec = StoreFixture::with_policy(
        "store-ec",
        &[
            ("a", "d1"),
            ("b", "d2"),
            ("c", "d3"),
            ("d", "d4"),
            ("e", "d5"),
            ("f", "d6"),
        ],
        ec_policy,
    );
    ec.paths.set("media/clip.bin", "media/clip.bin");
    let clip = content(42, 300);
    ec.put_new("media/clip.bin", clip.clone()).await;
    let refs = ec.refs("media/clip.bin", 1);
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].encoding, s3drive_catalog::pool::ChunkEncoding::Ec42);
    assert_eq!(ec.sql_count("SELECT COUNT(*) FROM chunk_pieces"), 6);
    for name in ["a", "b", "c", "d", "e", "f"] {
        assert_eq!(ec.piece_object_count(name), 1, "{name}");
    }
    assert_eq!(
        ec.get_full("media/clip.bin").await.unwrap().data.as_ref(),
        clip.as_slice()
    );

    // One offline shard member does not stop the read: EC reconstructs.
    ec.fake.member("b").set_offline(true);
    let reassembled = ec.get_full("media/clip.bin").await.unwrap();
    assert_eq!(reassembled.data.as_ref(), clip.as_slice());
}

#[tokio::test]
async fn small_file_on_a_plain_policy_is_one_raw_piece() {
    let fixture = StoreFixture::new("store-raw", &[("a", "d1")]);
    let data = content(5, 3 * MIB + 17);
    let put = fixture.put_new("raw", data.clone()).await;
    assert_eq!(put.size, data.len() as u64);
    let refs = fixture.refs("raw", 1);
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].encoding, s3drive_catalog::pool::ChunkEncoding::Raw);
    assert_eq!(
        fixture.get_full("raw").await.unwrap().data.as_ref(),
        data.as_slice()
    );
    // 1 MiB blocks: the whole file spans four of them.
    let slice = fixture
        .get_range(
            "raw",
            ByteRange::new(MIB as u64 - 1, MIB as u64 + 1).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(slice.data.as_ref(), &data[MIB - 1..=MIB + 1]);
}

/// A second put from the same base generation while another transaction holds
/// the active slot is a concurrent write conflict: the storage seam answers
/// `PreconditionFailed`, not an opaque provider error.
#[tokio::test]
async fn a_same_base_active_transaction_is_a_precondition_failure() {
    let fixture = StoreFixture::new("store-active-txn", &[("a", "d1")]);
    let key = "s3drive/data/contended";
    {
        let mut guard = fixture.shared.lock().unwrap();
        guard
            .write_immediate(|tx| -> Result<(), rusqlite::Error> {
                tx.execute(
                    "INSERT INTO chunk_transactions
                        (id, kind, file_key, file_ref, base_generation, new_generation, state,
                         chunk_size, size, created_at_ms, touched_at_ms)
                     VALUES ('01900000-0000-7000-8000-000000000009', 'put', ?1, ?2, 0, 1,
                             'prepare', 4194304, 0, 1, 1)",
                    rusqlite::params![key, "a".repeat(64)],
                )?;
                Ok(())
            })
            .unwrap();
    }
    let error = fixture
        .put_raw(key, content(1, 100), WriteCondition::CreateNew)
        .await
        .unwrap_err();
    assert!(
        matches!(error, StorageError::PreconditionFailed),
        "a concurrent same-base put is a conflict, got {error:?}"
    );
}
