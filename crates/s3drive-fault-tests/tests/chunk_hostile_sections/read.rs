//! C2: hostile reads, integrity failures, fallback and cache hygiene.

use s3drive_catalog::pool;
use s3drive_chunk::ChunkPolicy;
use s3drive_core::{ByteRange, Checksum, ChecksumAlgorithm};
use s3drive_manifest::Protection;
use s3drive_storage::{GetRangeRequest, ObjectStore, StorageError};
use sha2::{Digest as _, Sha256};
use tokio_util::sync::CancellationToken;

use super::support::*;

fn sha_checksum(data: &[u8]) -> Checksum {
    let digest: [u8; 32] = Sha256::digest(data).into();
    Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest).unwrap()
}

fn chunk_id_of(fixture: &Fixture, key: &str) -> String {
    fixture
        .refs(key)
        .first()
        .expect("chunk ref")
        .chunk_id
        .to_string()
}

#[tokio::test]
async fn wrong_bytes_same_length_on_a_slice_and_full_read_fails_closed_without_cache() {
    let fx = Fixture::new("chunk-hostile-read-wrong-bytes", &[("only", "d1")]);
    let data = content(3, 4096);
    fx.put_new("data/raw.bin", data.clone()).await;
    let chunk_id = chunk_id_of(&fx, "data/raw.bin");
    assert_eq!(fx.try_piece_rows(&chunk_id).unwrap().len(), 1);
    assert_eq!(fx.store.cache_stats().entries, 0);

    fx.set_read("only", ReadMode::WrongBytesSameLength);
    // a slice inside the block: wrong bytes of the right length
    let err = fx
        .get_range("data/raw.bin", ByteRange::from_start_len(10, 64).unwrap())
        .await
        .unwrap_err();
    assert!(
        matches!(err, StorageError::ChecksumMismatch { .. }),
        "{err:?}"
    );
    assert_eq!(fx.store.cache_stats().entries, 0);
    assert_eq!(fx.store.cache_stats().bytes, 0);

    // the whole object too
    let err = fx.get_full("data/raw.bin").await.unwrap_err();
    assert!(
        matches!(err, StorageError::ChecksumMismatch { .. }),
        "{err:?}"
    );
    assert_eq!(fx.store.cache_stats().entries, 0);
    assert!(fx.hostile("only").get_range_calls() >= 2);

    // once the member tells the truth again the same read succeeds and caches
    fx.set_read("only", ReadMode::Pass);
    let outcome = fx.get_full("data/raw.bin").await.unwrap();
    assert_eq!(outcome.data.as_ref(), data.as_slice());
    assert_eq!(outcome.total_size, Some(data.len() as u64));
    assert_eq!(fx.store.cache_stats().entries, 1);
}

#[tokio::test]
async fn mirror_falls_back_to_the_replica_on_corrupt_and_offline_primary() {
    let fx = Fixture::with_policy(
        "chunk-hostile-read-mirror",
        &[("m1", "d1"), ("m2", "d2")],
        policy_with(Protection::Mirror2, false),
    );
    let data = content(7, 2048);
    fx.put_new("data/mirror.bin", data.clone()).await;
    let chunk_id = chunk_id_of(&fx, "data/mirror.bin");
    let pieces = fx.piece_rows(&chunk_id);
    assert_eq!(pieces.len(), 2);
    let primary = pieces
        .iter()
        .find(|row| row.role == pool::PieceRole::Primary)
        .unwrap();
    let replica = pieces
        .iter()
        .find(|row| row.role == pool::PieceRole::Replica)
        .unwrap();
    assert_ne!(primary.member_id, replica.member_id);

    // corrupt the primary copy: the replica must serve the verified bytes
    fx.set_read(&primary.member_id, ReadMode::WrongBytesSameLength);
    let outcome = fx.get_full("data/mirror.bin").await.unwrap();
    assert_eq!(outcome.data.as_ref(), data.as_slice());
    assert!(fx.hostile(&primary.member_id).get_range_calls() >= 1);
    assert!(fx.hostile(&replica.member_id).get_range_calls() >= 1);
    fx.reset_modes(&primary.member_id);

    // offline primary (404) is unavailable and the replica still serves
    let other = content(9, 1500);
    fx.put_new("data/mirror2.bin", other.clone()).await;
    let chunk2 = chunk_id_of(&fx, "data/mirror2.bin");
    let pieces2 = fx.piece_rows(&chunk2);
    let primary2 = pieces2
        .iter()
        .find(|row| row.role == pool::PieceRole::Primary)
        .unwrap();
    let replica2 = pieces2
        .iter()
        .find(|row| row.role == pool::PieceRole::Replica)
        .unwrap();
    fx.set_read(&primary2.member_id, ReadMode::NotFound);
    let outcome = fx.get_full("data/mirror2.bin").await.unwrap();
    assert_eq!(outcome.data.as_ref(), other.as_slice());
    assert!(fx.hostile(&replica2.member_id).get_range_calls() >= 1);
    fx.reset_modes(&primary.member_id);
    fx.reset_modes(&primary2.member_id);
}

#[tokio::test]
async fn mirror_with_every_copy_corrupt_is_checksum_mismatch_and_never_cached() {
    let fx = Fixture::with_policy(
        "chunk-hostile-read-mirror-bad",
        &[("m1", "d1"), ("m2", "d2")],
        policy_with(Protection::Mirror2, false),
    );
    let data = content(11, 1024);
    fx.put_new("data/mirror-bad.bin", data).await;
    fx.set_read("m1", ReadMode::WrongBytesSameLength);
    fx.set_read("m2", ReadMode::WrongBytesSameLength);
    let err = fx.get_full("data/mirror-bad.bin").await.unwrap_err();
    assert!(
        matches!(err, StorageError::ChecksumMismatch { .. }),
        "{err:?}"
    );
    assert_eq!(fx.store.cache_stats().entries, 0);
    assert_eq!(fx.store.cache_stats().bytes, 0);
}

#[tokio::test]
async fn corrupt_replica_is_marked_degraded_after_fallback() {
    let fx = Fixture::with_policy(
        "chunk-hostile-read-mirror-mark",
        &[("m1", "d1"), ("m2", "d2")],
        policy_with(Protection::Mirror2, false),
    );
    let data = content(13, 512);
    fx.put_new("data/mark.bin", data.clone()).await;
    let chunk_id = chunk_id_of(&fx, "data/mark.bin");
    let pieces = fx.piece_rows(&chunk_id);
    let primary = pieces
        .iter()
        .find(|row| row.role == pool::PieceRole::Primary)
        .unwrap();
    let replica = pieces
        .iter()
        .find(|row| row.role == pool::PieceRole::Replica)
        .unwrap();
    let primary_used_before = fx.sql_i64(&format!(
        "SELECT indexed_used FROM capacity WHERE member_id = '{}'",
        primary.member_id
    ));
    fx.set_read(&primary.member_id, ReadMode::WrongBytesSameLength);
    let outcome = fx.get_full("data/mark.bin").await.unwrap();
    assert_eq!(outcome.data.as_ref(), data.as_slice());
    let after = fx.piece_rows(&chunk_id);
    let same = after
        .iter()
        .find(|row| row.member_id == primary.member_id)
        .unwrap();
    assert_eq!(
        same.state,
        pool::PieceState::Stale,
        "the corrupt copy stayed {:?} after the read detected bad bytes",
        same.state
    );
    let healthy = after
        .iter()
        .find(|row| row.member_id == replica.member_id)
        .unwrap();
    assert_eq!(healthy.state, pool::PieceState::Present);
    // the stale mark changes no bytes counted on the member
    assert_eq!(
        fx.sql_i64(&format!(
            "SELECT indexed_used FROM capacity WHERE member_id = '{}'",
            primary.member_id
        )),
        primary_used_before
    );
    // once the member tells the truth again the healthy copy still serves
    fx.set_read(&primary.member_id, ReadMode::Pass);
    let again = fx.get_full("data/mark.bin").await.unwrap();
    assert_eq!(again.data.as_ref(), data.as_slice());
}

#[tokio::test]
async fn failure_modes_of_a_read_are_typed_refusals_with_no_cache() {
    let fx = Fixture::with_policy(
        "chunk-hostile-read-modes",
        &[("only", "d1")],
        ChunkPolicy {
            block_cache_bytes: 0,
            ..small_policy()
        },
    );
    let cases: Vec<(u8, ReadMode, &str)> = vec![
        (1, ReadMode::ShortBody, "checksum"),
        (2, ReadMode::LongBody, "checksum"),
        (3, ReadMode::WrongTotalBig, "checksum"),
        (4, ReadMode::WrongTotalZero, "checksum"),
        (5, ReadMode::RangeHeaderMismatch, "unavailable"),
        (6, ReadMode::Redirect, "unavailable"),
    ];
    for (seed, mode, kind) in cases {
        let key = format!("data/case-{seed}.bin");
        let data = content(seed, 300);
        fx.put_new(&key, data).await;
        fx.set_read("only", mode);
        let err = fx.get_full(&key).await.unwrap_err();
        match kind {
            "checksum" => assert!(
                matches!(err, StorageError::ChecksumMismatch { .. }),
                "{mode:?}: {err:?}"
            ),
            _ => assert!(
                matches!(err, StorageError::Unavailable { .. }),
                "{mode:?}: {err:?}"
            ),
        }
        fx.reset_modes("only");
        let calls = fx.hostile("only").get_range_calls();
        let outcome = fx.get_full(&key).await.unwrap();
        assert_eq!(outcome.data.as_ref(), content(seed, 300).as_slice());
        assert_eq!(fx.hostile("only").get_range_calls(), calls + 1);
    }
    assert_eq!(fx.store.cache_stats().entries, 0);
    // a redirect answer never led to a second host/key being requested
    assert!(
        fx.hostile("only")
            .logs()
            .iter()
            .all(|entry| !entry.key.contains("evil.invalid"))
    );
}

#[tokio::test]
async fn offline_404_is_unavailable_not_not_found_and_leaves_the_row_intact() {
    let fx = Fixture::new("chunk-hostile-read-offline", &[("only", "d1")]);
    let data = content(17, 256);
    fx.put_new("data/offline.bin", data.clone()).await;
    fx.set_read("only", ReadMode::NotFound);
    let err = fx.get_full("data/offline.bin").await.unwrap_err();
    assert!(
        matches!(err, StorageError::Unavailable { .. }),
        "an offline 404 must not become NotFound: {err:?}"
    );
    // the file row and its head are still there
    assert!(fx.file_row("data/offline.bin").is_some());
    assert!(fx.head("data/offline.bin").await.is_ok());

    fx.set_read("only", ReadMode::Unavailable);
    let err = fx.get_full("data/offline.bin").await.unwrap_err();
    assert!(matches!(err, StorageError::Unavailable { .. }), "{err:?}");

    fx.set_read("only", ReadMode::Pass);
    assert_eq!(
        fx.get_full("data/offline.bin").await.unwrap().data.as_ref(),
        data.as_slice()
    );
}

#[tokio::test]
async fn ec_rejects_corrupt_shards_before_decode_and_fails_closed_when_too_few_verify() {
    let fx = Fixture::with_policy(
        "chunk-hostile-read-ec",
        &[
            ("m0", "d0"),
            ("m1", "d1"),
            ("m2", "d2"),
            ("m3", "d3"),
            ("m4", "d4"),
            ("m5", "d5"),
        ],
        ChunkPolicy {
            block_cache_bytes: 0,
            ..policy_with(Protection::Ec42, false)
        },
    );
    let data = content(19, 1000);
    fx.put_new("data/ec.bin", data.clone()).await;
    let chunk_id = chunk_id_of(&fx, "data/ec.bin");
    let pieces = fx.piece_rows(&chunk_id);
    assert_eq!(pieces.len(), 6);
    let member_of = |shard: u8| -> String {
        pieces
            .iter()
            .find(|row| row.piece_index == shard)
            .unwrap()
            .member_id
            .clone()
    };

    // two corrupt shards: four verified shards remain, reconstruction succeeds
    fx.set_read(&member_of(0), ReadMode::WrongBytesSameLength);
    fx.set_read(&member_of(1), ReadMode::WrongBytesSameLength);
    let outcome = fx.get_full("data/ec.bin").await.unwrap();
    assert_eq!(outcome.data.as_ref(), data.as_slice());
    assert_eq!(outcome.total_size, Some(data.len() as u64));

    // three corrupt shards: only three verified, the decoder must not see them
    fx.set_read(&member_of(2), ReadMode::WrongBytesSameLength);
    let err = fx.get_full("data/ec.bin").await.unwrap_err();
    assert!(
        matches!(err, StorageError::ChecksumMismatch { .. }),
        "with 3 verified shards the read must fail closed: {err:?}"
    );
    fx.reset_modes(&member_of(0));
    fx.reset_modes(&member_of(1));
    fx.reset_modes(&member_of(2));

    // an offline shard is not corruption: the other shards reconstruct
    fx.set_read(&member_of(0), ReadMode::NotFound);
    let outcome = fx.get_full("data/ec.bin").await.unwrap();
    assert_eq!(outcome.data.as_ref(), data.as_slice());
    fx.reset_modes(&member_of(0));
    assert_eq!(fx.store.cache_stats().entries, 0);
}

#[tokio::test]
async fn zero_byte_file_is_valid_and_never_touches_a_member() {
    let fx = Fixture::new("chunk-hostile-read-zero", &[("only", "d1")]);
    let outcome = fx.put_new("data/empty.bin", Vec::new()).await;
    assert_eq!(outcome.size, 0);
    let baseline_get_ranges: u64 = fx.hostile.values().map(|s| s.get_range_calls()).sum();
    let baseline_heads: u64 = fx.hostile.values().map(|s| s.head_calls()).sum();

    let full = fx.get_full("data/empty.bin").await.unwrap();
    assert!(full.data.is_empty());
    assert_eq!(full.total_size, Some(0));
    assert!(full.revision.etag.is_some());

    let head = fx.head("data/empty.bin").await.unwrap();
    assert_eq!(head.size, 0);

    let slice = fx
        .get_range("data/empty.bin", ByteRange::from_start_len(0, 100).unwrap())
        .await
        .unwrap();
    assert!(slice.data.is_empty());
    assert_eq!(slice.total_size, Some(0));

    let past = fx
        .get_range("data/empty.bin", ByteRange::open_ended(1))
        .await
        .unwrap();
    assert!(past.data.is_empty());
    assert_eq!(past.total_size, Some(0));

    let after_get_ranges: u64 = fx.hostile.values().map(|s| s.get_range_calls()).sum();
    let after_heads: u64 = fx.hostile.values().map(|s| s.head_calls()).sum();
    assert_eq!(after_get_ranges, baseline_get_ranges);
    assert_eq!(after_heads, baseline_heads);

    let row = fx.file_row("data/empty.bin").unwrap();
    let sha = row.manifest_sha256.unwrap();
    let file_ref = s3drive_manifest::FileRef::of_key("data/empty.bin");
    let manifest = fx
        .plane
        .get_manifest(&file_ref, 1, &sha, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(manifest.size, 0);
    assert!(manifest.chunks.is_empty());
    assert!(fx.refs("data/empty.bin").is_empty());
}

#[tokio::test]
async fn expected_checksum_shapes_and_overflowing_ranges() {
    let fx = Fixture::with_policy(
        "chunk-hostile-read-checksum",
        &[("only", "d1")],
        ChunkPolicy {
            block_cache_bytes: 0,
            ..small_policy()
        },
    );
    let data = content(23, 400);
    fx.put_new("data/ck.bin", data.clone()).await;

    let good = sha_checksum(&data);
    let mut request = GetRangeRequest::new(storage_key("data/ck.bin"), ByteRange::open_ended(0));
    request.expected_checksum = Some(good.clone());
    let outcome = fx
        .store
        .get_range(request, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(outcome.data.as_ref(), data.as_slice());

    // a wrong sha256 on the whole range is a mismatch
    let wrong = sha_checksum(b"different bytes");
    let mut request = GetRangeRequest::new(storage_key("data/ck.bin"), ByteRange::open_ended(0));
    request.expected_checksum = Some(wrong);
    let err = fx
        .store
        .get_range(request, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(err, StorageError::ChecksumMismatch { .. }),
        "{err:?}"
    );

    // a partial range with an expected checksum is refused before any member call
    let calls = fx.hostile("only").get_range_calls();
    let mut request = GetRangeRequest::new(
        storage_key("data/ck.bin"),
        ByteRange::from_start_len(0, 10).unwrap(),
    );
    request.expected_checksum = Some(good);
    let err = fx
        .store
        .get_range(request, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");
    assert_eq!(fx.hostile("only").get_range_calls(), calls);

    // a non-SHA256 expected checksum is refused (the no-network guarantee is
    // pinned separately in the ignored test below)
    let crc = Checksum::from_digest(ChecksumAlgorithm::Crc32, &[0_u8; 4]).unwrap();
    let mut request = GetRangeRequest::new(storage_key("data/ck.bin"), ByteRange::open_ended(0));
    request.expected_checksum = Some(crc);
    let err = fx
        .store
        .get_range(request, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");

    // overflowing / past-EOF ranges do not panic and return empty at EOF
    assert!(ByteRange::from_start_len(u64::MAX, 2).is_err());
    let calls = fx.hostile("only").get_range_calls();
    let empty = fx
        .get_range("data/ck.bin", ByteRange::open_ended(u64::MAX))
        .await
        .unwrap();
    assert!(empty.data.is_empty());
    assert_eq!(empty.total_size, Some(data.len() as u64));
    assert_eq!(fx.hostile("only").get_range_calls(), calls);
}

#[tokio::test]
async fn non_sha256_expected_checksum_is_refused_before_any_member_call() {
    let fx = Fixture::with_policy(
        "chunk-hostile-read-checksum-algo",
        &[("only", "d1")],
        ChunkPolicy {
            block_cache_bytes: 0,
            ..small_policy()
        },
    );
    fx.put_new("data/ck2.bin", content(29, 400)).await;
    let calls = fx.hostile("only").get_range_calls();
    let crc = Checksum::from_digest(ChecksumAlgorithm::Crc32, &[0_u8; 4]).unwrap();
    let mut request = GetRangeRequest::new(storage_key("data/ck2.bin"), ByteRange::open_ended(0));
    request.expected_checksum = Some(crc);
    let err = fx
        .store
        .get_range(request, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidRequest(_)), "{err:?}");
    assert_eq!(
        fx.hostile("only").get_range_calls(),
        calls,
        "the unsupported checksum algorithm was rejected only after reading from the member"
    );
}
