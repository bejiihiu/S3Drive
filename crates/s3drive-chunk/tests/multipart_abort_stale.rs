//! Abort semantics, stale upload sweeps, orphan spool cleanup and concurrent
//! parts on one upload.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod multipart_support;
mod store_support;

use std::time::{SystemTime, UNIX_EPOCH};

use multipart_support::{abort, complete_etags, create_upload, upload_part_raw};
use s3drive_chunk::ChunkError;
use s3drive_core::{UploadId, WriteCondition};
use s3drive_storage::{ListUploadsRequest, ObjectStore, StorageError};
use store_support::StoreFixture;
use tokio_util::sync::CancellationToken;

fn real_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

fn dir_name(upload_id: &UploadId) -> String {
    let hex: String = upload_id
        .as_str()
        .strip_prefix("chk1:")
        .unwrap()
        .chars()
        .filter(|ch| *ch != '-')
        .collect();
    format!("chk1_{hex}")
}

async fn open_upload_ids(fixture: &StoreFixture) -> Vec<String> {
    fixture
        .store
        .list_uploads(ListUploadsRequest::default(), CancellationToken::new())
        .await
        .unwrap()
        .uploads
        .into_iter()
        .map(|upload| upload.key.as_str().to_owned())
        .collect()
}

#[tokio::test]
async fn stale_sweep_aborts_only_uploads_outside_the_window() {
    let fixture = StoreFixture::new("mp-stale", &[("a", "d1")]);
    let old = create_upload(&fixture, "s3drive/data/old").await;
    let fresh = create_upload(&fixture, "s3drive/data/fresh").await;
    let old_dir = fixture.store.spool_dir().join(dir_name(&old));
    let fresh_dir = fixture.store.spool_dir().join(dir_name(&fresh));
    assert!(old_dir.is_dir() && fresh_dir.is_dir());

    // anchor the window between the two rows: old is a few seconds in the past,
    // fresh sits at its real creation stamp inside the window
    let fresh_touched: i64 = fixture
        .shared
        .lock()
        .unwrap()
        .read_with(|conn| {
            conn.query_row(
                "SELECT touched_at_ms FROM chunk_uploads WHERE upload_id = ?1",
                rusqlite::params![fresh.as_str()],
                |row| row.get(0),
            )
            .map_err(s3drive_catalog::pool::FederationError::from)
        })
        .unwrap();
    fixture
        .shared
        .lock()
        .unwrap()
        .write_immediate(|tx| -> Result<(), s3drive_catalog::pool::FederationError> {
            tx.execute(
                "UPDATE chunk_uploads SET touched_at_ms = ?2 WHERE upload_id = ?1",
                rusqlite::params![old.as_str(), fresh_touched - 10_000],
            )?;
            Ok(())
        })
        .unwrap();
    let now = u64::try_from(fresh_touched).unwrap() + 10_000;
    let stale_before = u64::try_from(fresh_touched).unwrap() - 5_000;

    let report = fixture
        .store
        .sweep_stale_uploads(now, stale_before, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(report.examined, 1);
    assert_eq!(report.aborted, 1);
    assert!(!old_dir.exists(), "stale upload spool removed");
    assert!(fresh_dir.is_dir(), "fresh upload spool kept");
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_uploads WHERE state = 'open'"),
        1
    );
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_transactions WHERE state = 'aborted'"),
        1
    );
    assert_eq!(open_upload_ids(&fixture).await, vec!["s3drive/data/fresh"]);

    // idempotent: a second sweep finds nothing stale
    let again = fixture
        .store
        .sweep_stale_uploads(now, stale_before, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(again.examined, 0);
    assert_eq!(again.aborted, 0);
    assert!(fresh_dir.is_dir());
}

#[tokio::test]
async fn stale_sweep_treats_a_future_stamp_as_stale() {
    let fixture = StoreFixture::new("mp-stale-future", &[("a", "d1")]);
    let now = real_now_ms();
    let upload_id = create_upload(&fixture, "s3drive/data/future").await;
    fixture
        .shared
        .lock()
        .unwrap()
        .write_immediate(|tx| -> Result<(), s3drive_catalog::pool::FederationError> {
            tx.execute(
                "UPDATE chunk_uploads SET touched_at_ms = ?2 WHERE upload_id = ?1",
                rusqlite::params![upload_id.as_str(), (now + 10_000_000) as i64],
            )?;
            Ok(())
        })
        .unwrap();
    let report = fixture
        .store
        .sweep_stale_uploads(now, now.saturating_sub(1_000), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(report.aborted, 1);
    assert_eq!(fixture.sql_count("SELECT COUNT(*) FROM chunk_uploads"), 0);
}

#[tokio::test]
async fn recover_sweeps_stale_uploads_before_the_transaction_matrix() {
    let fixture = StoreFixture::new("mp-stale-recover", &[("a", "d1")]);
    let now = real_now_ms();
    let upload_id = create_upload(&fixture, "s3drive/data/stale-recover").await;
    fixture
        .shared
        .lock()
        .unwrap()
        .write_immediate(|tx| -> Result<(), s3drive_catalog::pool::FederationError> {
            tx.execute(
                "UPDATE chunk_uploads SET touched_at_ms = ?2 WHERE upload_id = ?1",
                rusqlite::params![upload_id.as_str(), (now.max(2_000) - 1_000) as i64],
            )?;
            Ok(())
        })
        .unwrap();
    let dir = fixture.store.spool_dir().join(dir_name(&upload_id));

    let report = fixture
        .store
        .recover(now, now.saturating_sub(500), CancellationToken::new())
        .await
        .unwrap();
    // the sweep aborted the upload and its transaction, so the matrix has
    // nothing left for fs recovery
    assert!(report.txns.is_empty(), "{:?}", report.txns);
    assert_eq!(fixture.sql_count("SELECT COUNT(*) FROM chunk_uploads"), 0);
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_transactions WHERE state = 'aborted'"),
        1
    );
    assert!(!dir.exists());
}

#[tokio::test]
async fn sweep_removes_orphan_spool_directories_and_leaves_foreign_ones() {
    let fixture = StoreFixture::new("mp-stale-orphans", &[("a", "d1")]);
    let now = real_now_ms();
    let fresh = create_upload(&fixture, "s3drive/data/fresh").await;
    let fresh_dir = fixture.store.spool_dir().join(dir_name(&fresh));

    // an orphan directory for an upload the catalog does not know
    let orphan_dir = fixture
        .store
        .spool_dir()
        .join("chk1_0190a5b2000070008000000000000123");
    std::fs::create_dir_all(&orphan_dir).unwrap();
    std::fs::write(orphan_dir.join("00001.part"), b"junk").unwrap();
    // a directory that is not named like one of our upload dirs is left alone
    let foreign = fixture.store.spool_dir().join("keep-me");
    std::fs::create_dir_all(&foreign).unwrap();
    std::fs::write(foreign.join("note.txt"), b"mine").unwrap();

    let report = fixture
        .store
        .sweep_stale_uploads(now, now.saturating_sub(1_000), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(report.aborted, 0);
    assert_eq!(report.spool_removed, 1);
    assert!(!orphan_dir.exists());
    assert!(fresh_dir.is_dir());
    assert!(foreign.join("note.txt").exists());

    // clean up the foreign directory before the temp guard drops
    std::fs::remove_dir_all(&foreign).unwrap();
}

#[tokio::test]
async fn sweep_honours_cancellation() {
    let fixture = StoreFixture::new("mp-stale-cancel", &[("a", "d1")]);
    let token = CancellationToken::new();
    token.cancel();
    let error = fixture
        .store
        .sweep_stale_uploads(real_now_ms(), 0, token.clone())
        .await
        .unwrap_err();
    assert!(matches!(error, ChunkError::Cancelled), "{error:?}");
    let error = fixture
        .store
        .recover(real_now_ms(), 0, token)
        .await
        .unwrap_err();
    assert!(matches!(error, ChunkError::Cancelled), "{error:?}");
}

#[tokio::test]
async fn abort_refuses_another_keys_upload_and_keeps_it_open() {
    let fixture = StoreFixture::new("mp-abort-key", &[("a", "d1")]);
    let upload_id = create_upload(&fixture, "s3drive/data/mine").await;
    let error = abort(&fixture, "s3drive/data/not-mine", &upload_id)
        .await
        .unwrap_err();
    assert!(
        matches!(error, StorageError::InvalidRequest(_)),
        "{error:?}"
    );
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_uploads WHERE state = 'open'"),
        1
    );
    // unknown upload with a valid id is a no-op
    let ghost = multipart_support::upload_id_from("chk1:0190a5b2-0000-7000-8000-000000000000");
    abort(&fixture, "s3drive/data/mine", &ghost).await.unwrap();
    // invalid id is refused before touching anything
    let bad = UploadId::new("chk1:../escape").unwrap();
    let error = abort(&fixture, "s3drive/data/mine", &bad)
        .await
        .unwrap_err();
    assert!(
        matches!(error, StorageError::InvalidRequest(_)),
        "{error:?}"
    );
}

#[tokio::test]
async fn concurrent_parts_on_one_upload_both_land_and_complete() {
    let fixture = StoreFixture::new("mp-concurrent", &[("a", "d1")]);
    let key = "s3drive/data/concurrent";
    let upload_id = create_upload(&fixture, key).await;
    let one = b"part-one-".to_vec();
    let two = b"part-two".to_vec();
    let (first, second) = tokio::join!(
        upload_part_raw(&fixture, key, &upload_id, 1, one.clone(), true),
        upload_part_raw(&fixture, key, &upload_id, 2, two.clone(), true),
    );
    let first = first.unwrap();
    let second = second.unwrap();
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_upload_parts"),
        2
    );
    assert_eq!(
        fixture.sql_count("SELECT bytes_received FROM chunk_uploads"),
        (one.len() + two.len()) as i64
    );
    let outcome = complete_etags(
        &fixture,
        key,
        &upload_id,
        &[
            (1, first.etag.as_str().to_owned()),
            (2, second.etag.as_str().to_owned()),
        ],
        WriteCondition::CreateNew,
        Some(multipart_support::composite_checksum(&[
            one.as_slice(),
            two.as_slice(),
        ])),
    )
    .await
    .unwrap();
    assert_eq!(outcome.size, Some((one.len() + two.len()) as u64));
    let mut expected = one.clone();
    expected.extend_from_slice(&two);
    assert_eq!(
        fixture.get_full(key).await.unwrap().data.as_ref(),
        expected.as_slice()
    );
}
