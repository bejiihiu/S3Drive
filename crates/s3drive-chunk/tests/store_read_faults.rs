//! Read-path failures, fallback, concurrency bounds and cancellation through
//! the real `ChunkStore`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod store_support;

use std::time::Duration;

use s3drive_chunk::ChunkPolicy;
use s3drive_core::ByteRange;
use s3drive_storage::{GetRangeRequest, ObjectStore, StorageError};
use store_support::{CHUNK_SIZE, MIB, StoreFixture, content, small_chunk_policy, storage_key};
use tokio_util::sync::CancellationToken;

fn mirror_policy() -> ChunkPolicy {
    ChunkPolicy {
        protection: s3drive_chunk::Protection::Mirror2,
        ..ChunkPolicy::default()
    }
}

#[tokio::test]
async fn corrupt_primary_falls_back_to_the_mirror_replica() {
    let fixture = StoreFixture::with_policy(
        "store-read-mirror",
        &[("a", "d1"), ("b", "d2")],
        mirror_policy(),
    );
    let data = content(81, 3_000);
    fixture.put_new("f", data.clone()).await;
    let chunk_id = fixture.refs("f", 1)[0].chunk_id.to_string();
    let primary = fixture.primary_member(&chunk_id);
    fixture.fake.member(&primary).set_corrupt_reads(true);
    let outcome = fixture.get_full("f").await.unwrap();
    assert_eq!(outcome.data.as_ref(), data.as_slice());
}

#[tokio::test]
async fn unreachable_primary_falls_back_to_the_mirror_replica() {
    let fixture = StoreFixture::with_policy(
        "store-read-mirror-offline",
        &[("a", "d1"), ("b", "d2")],
        mirror_policy(),
    );
    let data = content(82, 2_500);
    fixture.put_new("f", data.clone()).await;
    let chunk_id = fixture.refs("f", 1)[0].chunk_id.to_string();
    let primary = fixture.primary_member(&chunk_id);
    fixture.fake.member(&primary).set_offline(true);
    let outcome = fixture.get_full("f").await.unwrap();
    assert_eq!(outcome.data.as_ref(), data.as_slice());
}

#[tokio::test]
async fn corrupt_bytes_never_get_served() {
    let fixture = StoreFixture::new("store-read-corrupt", &[("a", "d1")]);
    let data = content(83, 3_000);
    fixture.put_new("f", data).await;
    fixture.fake.member("a").set_corrupt_reads(true);
    let error = fixture.get_full("f").await.unwrap_err();
    assert!(
        matches!(error, StorageError::ChecksumMismatch { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn short_body_is_a_typed_failure() {
    let fixture = StoreFixture::new("store-read-short", &[("a", "d1")]);
    fixture.put_new("f", content(84, 3_000)).await;
    fixture.fake.member("a").set_short_reads(true);
    let error = fixture.get_full("f").await.unwrap_err();
    assert!(
        matches!(error, StorageError::ChecksumMismatch { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn offline_member_makes_the_read_unavailable() {
    let fixture = StoreFixture::new("store-read-offline", &[("a", "d1")]);
    fixture.put_new("f", content(85, 3_000)).await;
    fixture.fake.member("a").set_offline(true);
    let error = fixture.get_full("f").await.unwrap_err();
    assert!(
        matches!(error, StorageError::Unavailable { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn parallel_chunk_reads_stay_within_read_concurrency() {
    let policy = ChunkPolicy {
        read_concurrency: 2,
        ..small_chunk_policy()
    };
    let fixture = StoreFixture::with_read_delay(
        "store-read-concurrency",
        &[("a", "d1")],
        policy,
        Duration::from_millis(20),
    );
    let data = content(86, CHUNK_SIZE as usize + 5_000);
    fixture.put_new("multi", data.clone()).await;
    fixture.meter.reset();

    let outcome = fixture.get_full("multi").await.unwrap();
    assert_eq!(outcome.data.as_ref(), data.as_slice());
    let peak = fixture.meter.max_active();
    assert!(peak >= 1, "reads started");
    assert!(
        peak <= 2,
        "the read concurrency budget is 2, saw {peak} reads in flight"
    );
    assert_eq!(peak, 2, "both overlapping chunks read in parallel");
}

#[tokio::test]
async fn single_chunk_block_reads_use_the_budget() {
    let policy = ChunkPolicy {
        read_concurrency: 2,
        ..small_chunk_policy()
    };
    let fixture = StoreFixture::with_read_delay(
        "store-read-blocks",
        &[("a", "d1")],
        policy,
        Duration::from_millis(20),
    );
    let data = content(87, 3 * MIB + 100);
    fixture.put_new("one-chunk", data.clone()).await;
    fixture.meter.reset();
    let outcome = fixture.get_full("one-chunk").await.unwrap();
    assert_eq!(outcome.data.as_ref(), data.as_slice());
    let peak = fixture.meter.max_active();
    assert!(peak <= 2, "saw {peak} reads in flight");
    assert_eq!(peak, 2, "blocks of one chunk read in parallel");
}

#[tokio::test]
async fn cancelled_reads_and_heads_stop_before_work() {
    let fixture = StoreFixture::new("store-read-cancel", &[("a", "d1")]);
    fixture.put_new("f", content(88, 500)).await;
    let token = CancellationToken::new();
    token.cancel();
    let error = fixture
        .store
        .get_range(
            GetRangeRequest::new(storage_key("f"), ByteRange::open_ended(0)),
            token.clone(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StorageError::Cancelled), "{error:?}");
    let error = fixture
        .store
        .head(s3drive_storage::HeadRequest::new(storage_key("f")), token)
        .await
        .unwrap_err();
    assert!(matches!(error, StorageError::Cancelled), "{error:?}");
}
