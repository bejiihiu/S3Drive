//! Builder refusals, capabilities, recover, close/snapshot and the piece
//! deleter.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod store_support;

use std::sync::Arc;
use std::sync::Mutex;

use s3drive_catalog::federation::control::MacKey;
use s3drive_catalog::pool::{FederationError, PoolCatalog, PoolMeta};
use s3drive_chunk::{ChunkError, ChunkStoreBuilder, DeferReason, DeletePieceOutcome};
use s3drive_core::{ChecksumAlgorithm, ReadCondition};
use s3drive_fleet::MemberHealth;
use s3drive_gc::{PieceDeleteOutcome as GcOutcome, PieceDeleteRequest};
use s3drive_storage::{ObjectStore, StorageError};
use store_support::{CHAIN_KEY, NOW, StoreFixture, content, member};

fn build_error(builder: ChunkStoreBuilder) -> ChunkError {
    match builder.build() {
        Ok(_) => panic!("the builder accepted what it should refuse"),
        Err(error) => error,
    }
}

#[tokio::test]
async fn builder_refuses_missing_chain_key_and_invalid_policy() {
    let fixture = StoreFixture::new("store-builder-key", &[("a", "d1")]);
    let without_key = ChunkStoreBuilder::new(
        Arc::clone(&fixture.fleet),
        Arc::clone(&fixture.shared),
        Arc::clone(&fixture.plane),
        Arc::clone(&fixture.placement),
        fixture.limits.clone(),
        fixture.policy.clone(),
        fixture.dir.join("spool"),
        NOW,
    )
    .with_paths(fixture.paths.clone());
    let error = build_error(without_key);
    assert!(
        matches!(&error, ChunkError::Config(message) if message.contains("chain key")),
        "{error}"
    );

    let mut bad_policy = fixture.policy.clone();
    bad_policy.chunk_size = 12345;
    let builder = ChunkStoreBuilder::new(
        Arc::clone(&fixture.fleet),
        Arc::clone(&fixture.shared),
        Arc::clone(&fixture.plane),
        Arc::clone(&fixture.placement),
        fixture.limits.clone(),
        bad_policy,
        fixture.dir.join("spool"),
        NOW,
    )
    .with_chain_key(CHAIN_KEY)
    .with_paths(fixture.paths.clone());
    let error = build_error(builder);
    assert!(matches!(error, ChunkError::InvalidPolicy(_)), "{error}");
}

#[tokio::test]
async fn builder_refuses_epoch_and_pool_name_mismatches() {
    let fixture = StoreFixture::new("store-builder-epoch", &[("a", "d1")]);
    let control = fixture.fleet.control_store().unwrap();
    let foreign_epoch = Arc::new(
        s3drive_transaction::ChunkControlPlane::new(
            control,
            ".s3drive",
            "another-epoch",
            MacKey::new(CHAIN_KEY),
        )
        .unwrap(),
    );
    let builder = ChunkStoreBuilder::new(
        Arc::clone(&fixture.fleet),
        Arc::clone(&fixture.shared),
        foreign_epoch,
        Arc::clone(&fixture.placement),
        fixture.limits.clone(),
        fixture.policy.clone(),
        fixture.dir.join("spool"),
        NOW,
    )
    .with_chain_key(CHAIN_KEY);
    let error = build_error(builder);
    assert!(
        matches!(&error, ChunkError::Config(message) if message.contains("epoch")),
        "{error}"
    );

    // A catalog opened for another pool name (with the control plane's epoch
    // so the name is the refusal under test).
    let other_path = fixture.dir.join("other.db");
    let other = PoolCatalog::open(&other_path, PoolMeta::new("another-pool"), NOW).unwrap();
    let other_epoch = other.epoch().to_owned();
    let other_plane = Arc::new(
        s3drive_transaction::ChunkControlPlane::new(
            fixture.fleet.control_store().unwrap(),
            ".s3drive",
            other_epoch,
            MacKey::new(CHAIN_KEY),
        )
        .unwrap(),
    );
    let builder = ChunkStoreBuilder::new(
        Arc::clone(&fixture.fleet),
        Arc::new(Mutex::new(other)),
        other_plane,
        Arc::clone(&fixture.placement),
        fixture.limits.clone(),
        fixture.policy.clone(),
        fixture.dir.join("spool"),
        NOW,
    )
    .with_chain_key(CHAIN_KEY);
    let error = build_error(builder);
    assert!(
        matches!(&error, ChunkError::Config(message) if message.contains("belongs to pool")),
        "{error}"
    );
}

#[tokio::test]
async fn builder_refuses_a_fleet_with_no_conditional_writer() {
    let fixture = StoreFixture::new("store-builder-writer", &[("a", "d1")]);
    fixture
        .fleet
        .member(&member("a"))
        .unwrap()
        .set_health(MemberHealth::Offline);
    let error = build_error(fixture.builder());
    assert!(
        matches!(&error, ChunkError::Config(message) if message.contains("conditional writes")),
        "{error}"
    );
}

#[tokio::test]
async fn capabilities_are_the_chunk_stores_own_promise() {
    let fixture = StoreFixture::new("store-caps", &[("a", "d1")]);
    let caps = fixture.store.capabilities();
    assert!(caps.conditional_writes.is_confirmed());
    assert!(caps.conditional_complete.is_confirmed());
    assert!(caps.multipart);
    assert_eq!(caps.checksums, vec![ChecksumAlgorithm::Sha256]);
    assert!(caps.range_reads);
    assert!(!caps.copy);
    assert!(!caps.versioning);
    assert!(!caps.path_style);
}

#[tokio::test]
async fn multipart_listings_start_empty_and_refuse_bad_ids() {
    use s3drive_storage::{ListPartsRequest, ListUploadsRequest};
    let fixture = StoreFixture::new("store-multipart-empty", &[("a", "d1")]);
    let token = || tokio_util::sync::CancellationToken::new();
    let empty = fixture
        .store
        .list_uploads(ListUploadsRequest::default(), token())
        .await
        .unwrap();
    assert!(empty.uploads.is_empty());
    assert!(empty.common_prefixes.is_empty());
    assert!(!empty.is_truncated);
    assert!(empty.next_key_marker.is_none());
    assert!(empty.next_upload_id_marker.is_none());

    let bad_upload = s3drive_core::UploadId::new("not-a-chk1-id").unwrap();
    let request = ListPartsRequest::new(store_support::storage_key("f"), bad_upload);
    let error = fixture
        .store
        .list_parts(request, token())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, StorageError::InvalidRequest(message) if message.contains("upload id")),
        "{error:?}"
    );
}

#[tokio::test]
async fn recover_on_a_clean_store_changes_nothing_and_is_idempotent() {
    let fixture = StoreFixture::new("store-recover-clean", &[("a", "d1")]);
    fixture.put_new("f", content(1, 500)).await;
    let first = fixture
        .store
        .recover(
            NOW,
            NOW - 60_000,
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(first.changes, 0);
    assert!(first.intents.is_empty());
    assert!(first.txns.is_empty());
    let second = fixture
        .store
        .recover(
            NOW,
            NOW - 60_000,
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(second, first);
}

#[tokio::test]
async fn recover_rolls_back_a_stale_open_transaction_row() {
    let fixture = StoreFixture::new("store-recover-txn", &[("a", "d1")]);
    let file_ref = s3drive_manifest::FileRef::of_key("ghost");
    let touched = NOW - 120_000;
    fixture
        .shared
        .lock()
        .unwrap()
        .write_immediate(|tx| -> Result<(), FederationError> {
            tx.execute(
                "INSERT INTO chunk_transactions
                    (id, kind, file_key, file_ref, upload_id, base_generation, new_generation,
                     state, chunk_size, size, manifest_key, manifest_sha256, control_etag,
                     detail, created_at_ms, touched_at_ms)
                 VALUES (?1, 'put', 'ghost', ?2, NULL, 0, 1, 'prepare', 4194304, 0,
                         NULL, NULL, NULL, NULL, ?3, ?3)",
                rusqlite::params!["txn-stale-1", file_ref.as_str(), touched as i64],
            )?;
            Ok(())
        })
        .unwrap();
    let report = fixture
        .store
        .recover(
            NOW,
            NOW - 60_000,
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(report.txns.len(), 1);
    assert_eq!(report.rolled_back, 1);
    assert_eq!(report.changes, 1);
    assert_eq!(
        fixture.sql_count("SELECT COUNT(*) FROM chunk_transactions WHERE state = 'aborted'"),
        1
    );
    let again = fixture
        .store
        .recover(
            NOW,
            NOW - 60_000,
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(again.changes, 0);
    assert!(again.txns.is_empty());
}

#[tokio::test]
async fn close_writes_a_signed_catalog_snapshot() {
    let fixture = StoreFixture::with_policy(
        "store-close",
        &[("a", "d1")],
        store_support::small_chunk_policy(),
    );
    fixture.put_new("f", content(2, 100)).await;
    let token = tokio_util::sync::CancellationToken::new();
    assert!(
        fixture
            .plane
            .read_catalog_snapshot(token.clone())
            .await
            .unwrap()
            .is_none()
    );
    fixture.store.close(NOW, token.clone()).await.unwrap();
    let snapshot = fixture
        .plane
        .read_catalog_snapshot(token)
        .await
        .unwrap()
        .expect("close wrote the catalog snapshot");
    assert_eq!(snapshot.seq, 1);
    assert_eq!(snapshot.epoch, fixture.plane.epoch());
    assert!(!snapshot.body.is_empty());
    assert_eq!(fixture.store.journal_behind(), 0);
}

#[tokio::test]
async fn commit_threshold_writes_a_catalog_snapshot_without_close() {
    let fixture = StoreFixture::with_snapshot_interval(
        "store-threshold",
        &[("a", "d1")],
        store_support::small_chunk_policy(),
        2,
    );
    let token = tokio_util::sync::CancellationToken::new();
    fixture.put_new("one", content(3, 50)).await;
    assert!(
        fixture
            .plane
            .read_catalog_snapshot(token.clone())
            .await
            .unwrap()
            .is_none()
    );
    fixture.put_new("two", content(4, 50)).await;
    let snapshot = fixture
        .plane
        .read_catalog_snapshot(token)
        .await
        .unwrap()
        .expect("the second commit crossed the snapshot threshold");
    assert_eq!(snapshot.seq, 2);
}

#[tokio::test]
async fn piece_deleter_deletes_under_etag_and_never_blinds() {
    let fixture = StoreFixture::new("store-deleter", &[("a", "d1")]);
    fixture.put_new("f", content(5, 800)).await;
    let cat_id = fixture.refs("f", 1)[0].chunk_id.clone();
    let manifest_id = s3drive_manifest::ChunkId::parse(&cat_id.to_string()).unwrap();
    let piece_key = fixture.piece_objects("a")[0].clone();
    let deleter = fixture.store.piece_deleter();

    // With the recorded etag the object is deleted.
    let outcome = deleter
        .delete_piece(&manifest_id, 0, tokio_util::sync::CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(outcome, DeletePieceOutcome::Deleted);
    assert!(fixture.object("a", &piece_key).is_none());

    // A second delete finds the object already gone (a 404 or an S3-style
    // empty success on a missing key are both success).
    let outcome = deleter
        .delete_piece(&manifest_id, 0, tokio_util::sync::CancellationToken::new())
        .await
        .unwrap();
    assert!(
        matches!(
            outcome,
            DeletePieceOutcome::Deleted | DeletePieceOutcome::NotFound
        ),
        "{outcome:?}"
    );

    // Unknown chunk/index is NotFound.
    let other = s3drive_manifest::ChunkId::parse(&format!("{:064x}", 99)).unwrap();
    let outcome = deleter
        .delete_piece(&other, 0, tokio_util::sync::CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(outcome, DeletePieceOutcome::NotFound);

    // A member whose object moved under a different etag answers Changed and
    // the object is not touched.
    fixture.put_new("g", content(6, 800)).await;
    let cat_id = fixture.refs("g", 1)[0].chunk_id.clone();
    let manifest_id = s3drive_manifest::ChunkId::parse(&cat_id.to_string()).unwrap();
    let piece_key = fixture.piece_key(&cat_id.to_string(), "a");
    fixture
        .fake
        .member("a")
        .put_external(&piece_key, b"someone else");
    let outcome = deleter
        .delete_piece(&manifest_id, 0, tokio_util::sync::CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(outcome, DeletePieceOutcome::Changed);
    assert_eq!(
        fixture.object("a", &piece_key).as_deref(),
        Some(&b"someone else"[..])
    );

    // No recorded etag: deferred, never an unconditional delete.
    fixture
        .shared
        .lock()
        .unwrap()
        .write_immediate(|tx| -> Result<(), FederationError> {
            tx.execute(
                "UPDATE chunk_pieces SET member_etag = NULL WHERE chunk_id = ?1",
                rusqlite::params![cat_id.to_string()],
            )?;
            Ok(())
        })
        .unwrap();
    let outcome = deleter
        .delete_piece(&manifest_id, 0, tokio_util::sync::CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        outcome,
        DeletePieceOutcome::Deferred(DeferReason::NoConditionalDelete)
    );
    assert!(fixture.object("a", &piece_key).is_some());
}

#[tokio::test]
async fn gc_piece_deleter_maps_outcomes() {
    let fixture = StoreFixture::new("store-gc-deleter", &[("a", "d1")]);
    fixture.put_new("f", content(7, 400)).await;
    let cat_id = fixture.refs("f", 1)[0].chunk_id.clone();
    let piece_key = fixture.piece_objects("a")[0].clone();
    let etag = fixture.fake.member("a").object_etag(&piece_key).unwrap();
    let deleter = fixture.store.gc_piece_deleter();
    let request = PieceDeleteRequest {
        chunk_id: cat_id,
        piece_index: 0,
        member_id: "a".to_owned(),
        physical_key: piece_key.clone(),
        etag: "\"stale-etag\"".to_owned(),
    };
    let outcome = s3drive_gc::PieceDeleter::delete_piece(
        deleter.as_ref(),
        &request,
        tokio_util::sync::CancellationToken::new(),
    )
    .await;
    assert_eq!(outcome, GcOutcome::Changed);

    let request = PieceDeleteRequest { etag, ..request };
    let outcome = s3drive_gc::PieceDeleter::delete_piece(
        deleter.as_ref(),
        &request,
        tokio_util::sync::CancellationToken::new(),
    )
    .await;
    assert_eq!(outcome, GcOutcome::Deleted);
    assert!(fixture.object("a", &piece_key).is_none());
    // delete accepts an unconditional condition on a live file.
    fixture
        .delete_with("f", ReadCondition::unconditional())
        .await
        .unwrap();
}
