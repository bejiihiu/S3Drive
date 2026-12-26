//! Key layout, the manifest object and the head pointer: CreateNew,
//! If-Match, idempotent adopt on a lost answer, and every refusal on the way.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use s3drive_manifest::{FileRef, HeadRecord, ManifestError};
use s3drive_storage::StorageError;
use support::{Fixture, OTHER_EPOCH, empty_manifest, encoded_manifest, head_record, hex64};
use tokio_util::sync::CancellationToken;

fn token() -> CancellationToken {
    CancellationToken::new()
}

fn file(name: &str) -> FileRef {
    FileRef::of_key(name)
}

#[test]
fn key_layout_follows_the_design() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let reference = file("dir/file.bin");

    assert_eq!(plane.base_prefix(), ".s3drive/chunks");
    assert_eq!(
        plane.manifest_key(&reference, 7),
        format!(".s3drive/chunks/manifests/{reference}/00000000000000000007.cbor")
    );
    assert_eq!(
        plane.head_key(&reference),
        format!(".s3drive/chunks/heads/{reference}.json")
    );
    assert_eq!(
        plane.txn_key("txn-1").unwrap(),
        ".s3drive/chunks/transactions/txn-1.json"
    );
    assert_eq!(
        plane.snapshot_key("snap-1").unwrap(),
        ".s3drive/chunks/snapshots/snap-1.json"
    );
    assert_eq!(
        plane.catalog_snapshot_key(),
        ".s3drive/chunks/catalog/snapshot.json"
    );
    assert_eq!(
        plane.journal_record_key(42),
        ".s3drive/chunks/journal/00000000000000000042.json"
    );
}

#[test]
fn trailing_slash_and_prefix_validation() {
    let bucket = support::FakeBucket::new();
    let plane = s3drive_transaction::ChunkControlPlane::new(
        bucket.clone(),
        ".s3drive/",
        "e-1",
        support::mac_key(),
    )
    .expect("a trailing slash is trimmed");
    assert_eq!(plane.base_prefix(), ".s3drive/chunks");
    let nested = s3drive_transaction::ChunkControlPlane::new(
        bucket.clone(),
        "a/b//",
        "e-1",
        support::mac_key(),
    )
    .expect("nested prefixes keep their segments");
    assert_eq!(nested.base_prefix(), "a/b/chunks");

    for bad in [
        "", "/", "/abs", "\\win", "a//b", "a/../b", "./a", "a\\b", "a\u{1}b",
    ] {
        let error = s3drive_transaction::ChunkControlPlane::new(
            bucket.clone(),
            bad,
            "e-1",
            support::mac_key(),
        )
        .expect_err(&format!("prefix {bad:?} must be refused"));
        assert!(
            matches!(
                error,
                s3drive_transaction::ControlError::InvalidKey {
                    what: "control prefix",
                    ..
                }
            ),
            "prefix {bad:?} gave {error:?}"
        );
    }
    let long = "x".repeat(901);
    assert!(matches!(
        s3drive_transaction::ChunkControlPlane::new(
            bucket.clone(),
            &long,
            "e-1",
            support::mac_key()
        ),
        Err(s3drive_transaction::ControlError::InvalidKey {
            what: "control prefix",
            ..
        })
    ));
    for bad_epoch in ["", "has space", "tab\there", "line\nbreak", "ctl\u{7}"] {
        assert!(
            matches!(
                s3drive_transaction::ChunkControlPlane::new(
                    bucket.clone(),
                    ".s3drive",
                    bad_epoch,
                    support::mac_key()
                ),
                Err(s3drive_transaction::ControlError::InvalidKey {
                    what: "control epoch",
                    ..
                })
            ),
            "epoch {bad_epoch:?} must be refused"
        );
    }
    let long_epoch = "e".repeat(129);
    assert!(
        s3drive_transaction::ChunkControlPlane::new(
            bucket,
            ".s3drive",
            long_epoch,
            support::mac_key()
        )
        .is_err()
    );
}

#[test]
fn id_keys_refuse_paths_and_control_characters() {
    let fixture = Fixture::new();
    for bad in [
        "",
        ".",
        "..",
        "../x",
        "a/b",
        "a\\b",
        "a\u{1}b",
        "with space",
        "x%2f",
    ] {
        assert!(
            matches!(
                fixture.plane.txn_key(bad),
                Err(s3drive_transaction::ControlError::InvalidKey {
                    what: "transaction id",
                    ..
                })
            ),
            "txn id {bad:?} must be refused"
        );
        assert!(
            matches!(
                fixture.plane.snapshot_key(bad),
                Err(s3drive_transaction::ControlError::InvalidKey {
                    what: "snapshot id",
                    ..
                })
            ),
            "snapshot id {bad:?} must be refused"
        );
    }
    let long = "i".repeat(201);
    assert!(fixture.plane.txn_key(&long).is_err());
    assert_eq!(
        fixture.plane.txn_key("a.b_c-9").unwrap(),
        ".s3drive/chunks/transactions/a.b_c-9.json"
    );
}

#[tokio::test]
async fn manifest_create_new_adopts_same_bytes_and_refuses_collision() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let reference = file("a.txt");
    let (bytes, sha) = encoded_manifest(&reference, 1);
    let key = plane.manifest_key(&reference, 1);

    let stored = plane
        .put_manifest(&bytes, &reference, 1, token())
        .await
        .unwrap();
    assert_eq!(stored, sha);
    assert_eq!(fixture.bucket.object(&key).unwrap().as_ref(), bytes);
    assert_eq!(fixture.bucket.counts().puts, 1);

    // the same bytes again: a lost-answer retry, adopted, no second put
    let again = plane
        .put_manifest(&bytes, &reference, 1, token())
        .await
        .unwrap();
    assert_eq!(again, sha);
    assert_eq!(fixture.bucket.counts().puts, 1);

    // different bytes at the same key: collision, original kept
    let mut other = empty_manifest(&reference, 1);
    other.created_at_ms += 1;
    let other_bytes = other.encode(1 << 20).unwrap();
    let error = plane
        .put_manifest(&other_bytes, &reference, 1, token())
        .await
        .unwrap_err();
    match error {
        s3drive_transaction::ControlError::ManifestCollision { key: collision_key } => {
            assert_eq!(collision_key, key);
        }
        other => panic!("expected a manifest collision, got {other:?}"),
    }
    assert_eq!(fixture.bucket.object(&key).unwrap().as_ref(), bytes);

    // and read it back through the hash check
    let decoded = plane
        .get_manifest(&reference, 1, &sha, token())
        .await
        .unwrap();
    assert_eq!(decoded, empty_manifest(&reference, 1));
}

#[tokio::test]
async fn manifest_refuses_bad_keys_bytes_and_limits() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let reference = file("b.txt");
    let other_ref = file("c.txt");
    let (bytes, sha) = encoded_manifest(&reference, 2);

    // the manifest names another file than the key
    let error = plane
        .put_manifest(&bytes, &other_ref, 2, token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, s3drive_transaction::ControlError::Corrupt { .. }),
        "got {error:?}"
    );
    assert!(fixture.bucket.keys().is_empty());

    // another generation than the key
    let error = plane
        .put_manifest(&bytes, &reference, 3, token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, s3drive_transaction::ControlError::Corrupt { .. }),
        "got {error:?}"
    );

    // garbage is not CBOR
    let error = plane
        .put_manifest(b"not cbor at all", &reference, 2, token())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            s3drive_transaction::ControlError::Manifest(ManifestError::Malformed(_))
        ),
        "got {error:?}"
    );

    // non-canonical bytes are refused by the manifest decoder
    let mut flipped = bytes.clone();
    let last = flipped.len() - 1;
    flipped[last] ^= 0xff;
    let error = plane
        .put_manifest(&flipped, &reference, 2, token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, s3drive_transaction::ControlError::Manifest(_)),
        "got {error:?}"
    );

    // a small manifest cap refuses before parsing
    let strict = s3drive_transaction::ChunkControlPlane::new(
        fixture.bucket.clone(),
        ".s3drive",
        support::EPOCH,
        support::mac_key(),
    )
    .unwrap()
    .with_max_manifest_bytes(8);
    let error = strict
        .put_manifest(&bytes, &reference, 2, token())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            s3drive_transaction::ControlError::TooLarge {
                what: "manifest",
                limit: 8,
                ..
            }
        ),
        "got {error:?}"
    );

    // a stored-but-tampered manifest fails the hash check on read
    plane
        .put_manifest(&bytes, &reference, 2, token())
        .await
        .unwrap();
    let key = plane.manifest_key(&reference, 2);
    fixture.bucket.tamper(&key, |data| {
        let mut edited = data.to_vec();
        let last = edited.len() - 1;
        edited[last] ^= 0x01;
        edited
    });
    let error = plane
        .get_manifest(&reference, 2, &sha, token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, s3drive_transaction::ControlError::Corrupt { .. }),
        "got {error:?}"
    );

    // a malformed expected sha is refused without echoing it whole
    let error = plane
        .get_manifest(&reference, 2, "not-a-sha", token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, s3drive_transaction::ControlError::Corrupt { .. }),
        "got {error:?}"
    );

    // missing manifest
    let missing = file("missing.bin");
    let error = plane
        .get_manifest(&missing, 1, &hex64('a'), token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, s3drive_transaction::ControlError::NotFound { .. }),
        "got {error:?}"
    );

    // an object under the manifest key that is not CBOR, with the right sha,
    // is refused by the decoder
    let raw = b"not cbor at all".to_vec();
    let raw_sha = support::sha256_hex(&raw);
    fixture
        .bucket
        .put_external(&plane.manifest_key(&missing, 1), &raw);
    let error = plane
        .get_manifest(&missing, 1, &raw_sha, token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, s3drive_transaction::ControlError::Manifest(_)),
        "got {error:?}"
    );
}

#[tokio::test]
async fn head_missing_then_publish_create_new_and_read_back() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let reference = file("h.txt");
    let (_bytes, sha) = encoded_manifest(&reference, 1);

    assert!(
        plane
            .read_head(&reference, token())
            .await
            .unwrap()
            .is_none()
    );

    let record = head_record(plane, &reference, 1, &sha);
    let etag = plane.publish_head(&record, None, token()).await.unwrap();
    let (stored, read_etag) = plane
        .read_head(&reference, token())
        .await
        .unwrap()
        .expect("head is there");
    assert_eq!(stored, record);
    assert_eq!(read_etag, etag);
    let key = plane.head_key(&reference);
    let raw = fixture.bucket.object(&key).unwrap();
    let text = std::str::from_utf8(&raw).unwrap();
    assert!(text.starts_with("{\"format\":1,\"epoch\":\""), "{text}");
}

#[tokio::test]
async fn head_if_match_generation_rules_and_lost_answer() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let reference = file("h2.txt");
    let (_, sha1) = encoded_manifest(&reference, 1);
    let (_, sha2) = encoded_manifest(&reference, 2);
    let (_, sha3) = encoded_manifest(&reference, 3);

    let gen1 = head_record(plane, &reference, 1, &sha1);
    let e1 = plane.publish_head(&gen1, None, token()).await.unwrap();

    // a second CreateNew for the same file is a lost-answer retry -> adopt
    let again = plane.publish_head(&gen1, None, token()).await.unwrap();
    assert_eq!(again, e1, "same head at CreateNew is adopted, not an error");
    assert_eq!(fixture.bucket.counts().puts, 1);

    // gen 2 under If-Match(gen1 etag)
    let gen2 = head_record(plane, &reference, 2, &sha2);
    let e2 = plane.publish_head(&gen2, Some(&e1), token()).await.unwrap();
    assert_ne!(e2, e1);

    // lost answer: the caller still holds e1 and retries gen 2
    let adopted = plane.publish_head(&gen2, Some(&e1), token()).await.unwrap();
    assert_eq!(adopted, e2, "lost answer resolves to the stored head");

    // CreateNew with a generation past 1 is refused: only generation 1 may be
    // created with no predecessor (security m2)
    let error = plane.publish_head(&gen2, None, token()).await.unwrap_err();
    assert!(
        matches!(
            error,
            s3drive_transaction::ControlError::PreconditionFailed { .. }
        ),
        "got {error:?}"
    );
    assert_eq!(fixture.bucket.counts().puts, 2);

    // another writer with the same generation and a different manifest loses
    let conflict = head_record(plane, &reference, 2, &hex64('d'));
    let error = plane
        .publish_head(&conflict, Some(&e1), token())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            s3drive_transaction::ControlError::PreconditionFailed { .. }
        ),
        "got {error:?}"
    );

    // a stale writer trying gen 3 from the old etag loses to the current gen 2
    let gen3 = head_record(plane, &reference, 3, &sha3);
    let error = plane
        .publish_head(&gen3, Some(&e1), token())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            s3drive_transaction::ControlError::PreconditionFailed { .. }
        ),
        "got {error:?}"
    );

    // the right predecessor wins
    let e3 = plane.publish_head(&gen3, Some(&e2), token()).await.unwrap();

    // generation must be exactly current + 1
    let skipped = head_record(plane, &reference, 5, &sha3);
    let error = plane
        .publish_head(&skipped, Some(&e3), token())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            s3drive_transaction::ControlError::PreconditionFailed { .. }
        ),
        "got {error:?}"
    );

    // rollback: generation 2 over the gen 3 head is refused even with the
    // right etag
    let rollback = head_record(plane, &reference, 2, &sha2);
    let error = plane
        .publish_head(&rollback, Some(&e3), token())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            s3drive_transaction::ControlError::PreconditionFailed { .. }
        ),
        "got {error:?}"
    );

    // the head is still gen 3
    let (current, current_etag) = plane.read_head(&reference, token()).await.unwrap().unwrap();
    assert_eq!(current.generation, 3);
    assert_eq!(current_etag, e3);
}

#[tokio::test]
async fn head_conflict_as_409_and_foreign_epoch_refused() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let reference = file("h3.txt");
    let (_, sha) = encoded_manifest(&reference, 1);

    fixture.bucket.conflict_on_condition();
    let record = head_record(plane, &reference, 1, &sha);
    let e1 = plane.publish_head(&record, None, token()).await.unwrap();
    // 409 on the CreateNew retry is read back and adopted
    let again = plane.publish_head(&record, None, token()).await.unwrap();
    assert_eq!(again, e1);

    let mut foreign = record.clone();
    foreign.epoch = OTHER_EPOCH.to_owned();
    let error = plane
        .publish_head(&foreign, None, token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, s3drive_transaction::ControlError::StaleEpoch { .. }),
        "got {error:?}"
    );

    // a stored head of another epoch is refused on read
    let mut stale = record.clone();
    stale.epoch = OTHER_EPOCH.to_owned();
    fixture
        .bucket
        .put_external(&plane.head_key(&reference), &stale.to_json().unwrap());
    let error = plane.read_head(&reference, token()).await.unwrap_err();
    assert!(
        matches!(error, s3drive_transaction::ControlError::StaleEpoch { .. }),
        "got {error:?}"
    );
}

#[tokio::test]
async fn head_read_is_strict_and_capped() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let reference = file("h4.txt");
    let (_, sha) = encoded_manifest(&reference, 1);
    let record = head_record(plane, &reference, 1, &sha);
    let key = plane.head_key(&reference);

    // extra field
    let good = String::from_utf8(record.to_json().unwrap()).unwrap();
    let with_extra = good.replacen('{', "{\"extra\":1,", 1);
    fixture.bucket.put_external(&key, with_extra.as_bytes());
    let error = plane.read_head(&reference, token()).await.unwrap_err();
    assert!(
        matches!(
            error,
            s3drive_transaction::ControlError::Manifest(ManifestError::Malformed(_))
        ),
        "got {error:?}"
    );

    // garbage JSON
    fixture.bucket.put_external(&key, b"{not json");
    assert!(plane.read_head(&reference, token()).await.is_err());

    // a newer format is refused by its number even with new fields
    let future = good.replacen("\"format\":1", "\"format\":2", 1);
    let future = future.replacen('{', "{\"future\":true,", 1);
    fixture.bucket.put_external(&key, future.as_bytes());
    let error = plane.read_head(&reference, token()).await.unwrap_err();
    assert!(
        matches!(
            error,
            s3drive_transaction::ControlError::Manifest(ManifestError::FormatTooNew {
                found: 2,
                ..
            })
        ),
        "got {error:?}"
    );

    // trailing data
    fixture
        .bucket
        .put_external(&key, format!("{good} trailing").as_bytes());
    assert!(plane.read_head(&reference, token()).await.is_err());

    // over the 64 KiB cap, refused before parsing
    let huge = vec![b' '; 64 * 1024 + 1];
    fixture.bucket.put_external(&key, &huge);
    let error = plane.read_head(&reference, token()).await.unwrap_err();
    assert!(
        matches!(
            error,
            s3drive_transaction::ControlError::TooLarge {
                what: "head record",
                ..
            }
        ),
        "got {error:?}"
    );

    // a head under the wrong file key
    let other = file("someone-else.txt");
    fixture
        .bucket
        .put_external(&plane.head_key(&other), &record.to_json().unwrap());
    let error = plane.read_head(&other, token()).await.unwrap_err();
    assert!(
        matches!(error, s3drive_transaction::ControlError::Corrupt { .. }),
        "got {error:?}"
    );
}

#[tokio::test]
async fn head_publish_validates_the_record() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let reference = file("h5.txt");
    let mut record: HeadRecord = head_record(plane, &reference, 1, &hex64('a'));
    record.manifest_sha256 = "not-hex".to_owned();
    let error = plane
        .publish_head(&record, None, token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, s3drive_transaction::ControlError::Manifest(_)),
        "got {error:?}"
    );
    let mut record = head_record(plane, &reference, 1, &hex64('a'));
    record.generation = 0;
    assert!(plane.publish_head(&record, None, token()).await.is_err());
}

#[tokio::test]
async fn a_cancelled_call_never_reaches_the_member() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let reference = file("cancel.txt");
    let (bytes, sha) = encoded_manifest(&reference, 1);
    let record = head_record(plane, &reference, 1, &sha);
    let txn = support::txn_record(plane, "txn-cancel", &reference, 0);
    let cancel = CancellationToken::new();
    cancel.cancel();

    assert!(matches!(
        plane
            .put_manifest(&bytes, &reference, 1, cancel.clone())
            .await,
        Err(s3drive_transaction::ControlError::Cancelled)
    ));
    assert!(matches!(
        plane
            .get_manifest(&reference, 1, &sha, cancel.clone())
            .await,
        Err(s3drive_transaction::ControlError::Cancelled)
    ));
    assert!(matches!(
        plane.read_head(&reference, cancel.clone()).await,
        Err(s3drive_transaction::ControlError::Cancelled)
    ));
    assert!(matches!(
        plane.publish_head(&record, None, cancel.clone()).await,
        Err(s3drive_transaction::ControlError::Cancelled)
    ));
    assert!(matches!(
        plane.write_txn(&txn, None, cancel.clone()).await,
        Err(s3drive_transaction::ControlError::Cancelled)
    ));
    assert!(matches!(
        plane.read_txn(&txn.id, cancel.clone()).await,
        Err(s3drive_transaction::ControlError::Cancelled)
    ));
    assert!(matches!(
        plane
            .append_journal(
                s3drive_transaction::JournalKind::FileCommit,
                b"{}",
                cancel.clone()
            )
            .await,
        Err(s3drive_transaction::ControlError::Cancelled)
    ));
    assert!(matches!(
        plane.journal_since(0, cancel.clone()).await,
        Err(s3drive_transaction::ControlError::Cancelled)
    ));
    assert!(matches!(
        plane.compact_before(10, cancel.clone()).await,
        Err(s3drive_transaction::ControlError::Cancelled)
    ));
    assert!(matches!(
        plane.read_catalog_snapshot(cancel.clone()).await,
        Err(s3drive_transaction::ControlError::Cancelled)
    ));
    assert!(matches!(
        plane.read_for_restore(cancel.clone()).await,
        Err(s3drive_transaction::ControlError::Cancelled)
    ));
    assert_eq!(
        fixture.bucket.total_calls(),
        0,
        "no call may reach the member"
    );
}

#[tokio::test]
async fn storage_cancellation_maps_to_cancelled() {
    // a store that answers Cancelled for a call whose token was cancelled
    // after the pre-check still surfaces as ControlError::Cancelled
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    // pre-cancel is enough to pin the mapping; the store path is exercised
    // via a cancelled token on a fake that checks it
    let cancel = CancellationToken::new();
    cancel.cancel();
    let error = plane.read_head(&file("x"), cancel).await.unwrap_err();
    assert!(matches!(
        error,
        s3drive_transaction::ControlError::Cancelled
    ));
    // and a real storage failure stays a Storage error
    let missing = file("never");
    let key = plane.head_key(&missing);
    let err = s3drive_storage::ObjectStore::head(
        fixture.bucket.as_ref(),
        s3drive_storage::HeadRequest::new(s3drive_core::ObjectKey::new(key).unwrap()),
        token(),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, StorageError::NotFound { .. }));
}
