//! File snapshot records, the signed catalog snapshot envelope and the
//! restore reading that starts from it.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use s3drive_manifest::FileRef;
use s3drive_transaction::{
    CATALOG_SNAPSHOT_FORMAT_VERSION, ControlError, SNAPSHOT_FORMAT_VERSION, SnapshotRecord,
    SnapshotRef, TxnKind, TxnRecord, TxnState,
};
use support::{Fixture, OTHER_EPOCH, hex64};
use tokio_util::sync::CancellationToken;

fn token() -> CancellationToken {
    CancellationToken::new()
}

fn file(name: &str) -> FileRef {
    FileRef::of_key(name)
}

fn snapshot(plane: &s3drive_transaction::ChunkControlPlane, id: &str) -> SnapshotRecord {
    SnapshotRecord {
        format: SNAPSHOT_FORMAT_VERSION,
        epoch: plane.epoch().to_owned(),
        id: id.to_owned(),
        name: "before upgrade".to_owned(),
        created_at_ms: 1_700_000_000_000,
        refs: vec![SnapshotRef {
            file_ref: file("a.bin"),
            generation: 3,
            manifest_sha256: hex64('a'),
        }],
    }
}

#[tokio::test]
async fn snapshot_put_get_idempotent_and_conflict() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let snap = snapshot(plane, "snap-1");
    let key = plane.snapshot_key("snap-1").unwrap();

    assert!(
        plane
            .get_snapshot("snap-1", token())
            .await
            .unwrap()
            .is_none()
    );

    plane.put_snapshot(&snap, token()).await.unwrap();
    let stored = plane
        .get_snapshot("snap-1", token())
        .await
        .unwrap()
        .expect("snapshot is there");
    assert_eq!(stored, snap);
    assert_eq!(fixture.bucket.counts().puts, 1);

    // same record again is a lost-answer adopt
    plane.put_snapshot(&snap, token()).await.unwrap();
    assert_eq!(fixture.bucket.counts().puts, 1);

    // a different record under the same id is refused and the first stays
    let mut other = snap.clone();
    other.name = "changed".to_owned();
    let error = plane.put_snapshot(&other, token()).await.unwrap_err();
    match error {
        ControlError::AlreadyExists { key: k } => assert_eq!(k, key),
        other => panic!("expected AlreadyExists, got {other:?}"),
    }
    let kept = plane
        .get_snapshot("snap-1", token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kept, snap);

    // the wire is the design's field order
    let raw = fixture.bucket.object(&key).unwrap();
    let text = std::str::from_utf8(&raw).unwrap();
    assert!(
        text.starts_with("{\"format\":1,\"epoch\":\""),
        "unexpected wire: {text}"
    );
    assert!(text.contains("\"refs\":[{\"file_ref\":\""), "{text}");
}

#[tokio::test]
async fn snapshot_validation_epoch_and_format() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;

    // duplicate file pin
    let mut bad = snapshot(plane, "snap-dup");
    bad.refs.push(bad.refs[0].clone());
    assert!(matches!(
        plane.put_snapshot(&bad, token()).await.unwrap_err(),
        ControlError::Corrupt { .. }
    ));

    // generation 0 and a bad sha
    let mut bad = snapshot(plane, "snap-gen0");
    bad.refs[0].generation = 0;
    assert!(matches!(
        plane.put_snapshot(&bad, token()).await.unwrap_err(),
        ControlError::Corrupt { .. }
    ));
    let mut bad = snapshot(plane, "snap-sha");
    bad.refs[0].manifest_sha256 = "ABCD".to_owned();
    assert!(matches!(
        plane.put_snapshot(&bad, token()).await.unwrap_err(),
        ControlError::Corrupt { .. }
    ));

    // a bad id is refused before any key is built
    let mut bad = snapshot(plane, "../snap");
    bad.id = "../snap".to_owned();
    assert!(matches!(
        plane.put_snapshot(&bad, token()).await.unwrap_err(),
        ControlError::InvalidKey {
            what: "snapshot id",
            ..
        }
    ));

    // another epoch is refused on write
    let mut foreign = snapshot(plane, "snap-epoch");
    foreign.epoch = OTHER_EPOCH.to_owned();
    assert!(matches!(
        plane.put_snapshot(&foreign, token()).await.unwrap_err(),
        ControlError::StaleEpoch { .. }
    ));

    // a stored snapshot of another epoch is refused on read
    let mut stale = snapshot(plane, "snap-stale");
    stale.epoch = OTHER_EPOCH.to_owned();
    fixture.bucket.put_external(
        &plane.snapshot_key("snap-stale").unwrap(),
        &stale.to_json().unwrap(),
    );
    assert!(matches!(
        plane.get_snapshot("snap-stale", token()).await.unwrap_err(),
        ControlError::StaleEpoch { .. }
    ));

    // a record under another id than the key
    let misplaced = snapshot(plane, "snap-other");
    fixture.bucket.put_external(
        &plane.snapshot_key("snap-looked-up").unwrap(),
        &misplaced.to_json().unwrap(),
    );
    assert!(matches!(
        plane
            .get_snapshot("snap-looked-up", token())
            .await
            .unwrap_err(),
        ControlError::Corrupt { .. }
    ));

    // extra field, trailing data and a newer format
    let good = snapshot(plane, "snap-wire");
    let good_text = String::from_utf8(good.to_json().unwrap()).unwrap();
    let key = plane.snapshot_key("snap-wire").unwrap();
    let with_extra = good_text.replacen('{', "{\"extra\":1,", 1);
    fixture.bucket.put_external(&key, with_extra.as_bytes());
    assert!(matches!(
        plane.get_snapshot("snap-wire", token()).await.unwrap_err(),
        ControlError::Corrupt { .. }
    ));
    let future = good_text.replacen("\"format\":1", "\"format\":2", 1);
    let future = future.replacen('{', "{\"new\":true,", 1);
    fixture.bucket.put_external(&key, future.as_bytes());
    assert!(matches!(
        plane.get_snapshot("snap-wire", token()).await.unwrap_err(),
        ControlError::FormatTooNew {
            found: 2,
            supported: 1
        }
    ));
    fixture
        .bucket
        .put_external(&key, format!("{good_text}[]").as_bytes());
    assert!(matches!(
        plane.get_snapshot("snap-wire", token()).await.unwrap_err(),
        ControlError::Corrupt { .. }
    ));
}

#[tokio::test]
async fn catalog_snapshot_envelope_roundtrips_and_verifies() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let body = br#"{"files":[],"chunks":[{"id":"00"}]}"#;

    assert!(
        plane
            .read_catalog_snapshot(token())
            .await
            .unwrap()
            .is_none()
    );

    plane
        .write_catalog_snapshot(7, body, token())
        .await
        .unwrap();
    let key = plane.catalog_snapshot_key();
    let raw = fixture.bucket.object(&key).unwrap();
    let text = std::str::from_utf8(&raw).unwrap();
    assert!(
        text.contains("\"body\":{\"files\":[],\"chunks\":[{\"id\":\"00\"}]}"),
        "body is embedded raw: {text}"
    );

    let snapshot = plane
        .read_catalog_snapshot(token())
        .await
        .unwrap()
        .expect("envelope is there");
    assert_eq!(snapshot.format, CATALOG_SNAPSHOT_FORMAT_VERSION);
    assert_eq!(snapshot.epoch, plane.epoch());
    assert_eq!(snapshot.seq, 7);
    assert_eq!(snapshot.body, body);
    assert_eq!(snapshot.sha256, support::sha256_hex(body));
    assert_eq!(snapshot.mac.len(), 64);

    // last writer wins: a newer envelope replaces the old one
    let body2 = br#"{"files":[1]}"#;
    plane
        .write_catalog_snapshot(8, body2, token())
        .await
        .unwrap();
    let snapshot = plane.read_catalog_snapshot(token()).await.unwrap().unwrap();
    assert_eq!(snapshot.seq, 8);
    assert_eq!(snapshot.body, body2);
    assert_eq!(snapshot.sha256, support::sha256_hex(body2));

    // body tampered: sha does not match
    let original = fixture.bucket.object(&key).unwrap();
    fixture.bucket.tamper(&key, |data| {
        String::from_utf8(data.to_vec())
            .unwrap()
            .replace("\"files\":[1]", "\"files\":[2]")
            .into_bytes()
    });
    let error = plane.read_catalog_snapshot(token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::Corrupt { .. }),
        "got {error:?}"
    );
    fixture.bucket.put_external(&key, &original);

    // MAC tampered: the keyed MAC does not verify
    fixture.bucket.tamper(&key, |data| {
        let mut bytes = data.to_vec();
        let marker = b"\"mac\":\"";
        let at = bytes
            .windows(marker.len())
            .position(|window| window == marker)
            .expect("mac field");
        let first = at + marker.len();
        bytes[first] = if bytes[first] == b'a' { b'b' } else { b'a' };
        bytes
    });
    let error = plane.read_catalog_snapshot(token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::Corrupt { .. }),
        "got {error:?}"
    );
    fixture.bucket.put_external(&key, &original);

    // a foreign epoch is StaleEpoch (format is checked first)
    fixture.bucket.tamper(&key, |data| {
        String::from_utf8(data.to_vec())
            .unwrap()
            .replace(plane.epoch(), OTHER_EPOCH)
            .into_bytes()
    });
    let error = plane.read_catalog_snapshot(token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::StaleEpoch { seq: 8, .. }),
        "got {error:?}"
    );
    fixture.bucket.put_external(&key, &original);

    // an extra envelope field and a future format
    let text = String::from_utf8(original.to_vec()).unwrap();
    fixture
        .bucket
        .put_external(&key, text.replacen('{', "{\"extra\":1,", 1).as_bytes());
    assert!(matches!(
        plane.read_catalog_snapshot(token()).await.unwrap_err(),
        ControlError::Corrupt { .. }
    ));
    fixture.bucket.put_external(
        &key,
        text.replacen("\"format\":1", "\"format\":2", 1).as_bytes(),
    );
    assert!(matches!(
        plane.read_catalog_snapshot(token()).await.unwrap_err(),
        ControlError::FormatTooNew {
            found: 2,
            supported: 1
        }
    ));
}

#[tokio::test]
async fn catalog_snapshot_body_rules() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;

    for bad in [
        b"not json".as_slice(),
        b"[1,2,3]".as_slice(),
        b" { \"files\": [] }".as_slice(),
        b"{\"files\":[]} trailing".as_slice(),
        &[0xff, 0xfe],
    ] {
        let error = plane
            .write_catalog_snapshot(1, bad, token())
            .await
            .unwrap_err();
        assert!(
            matches!(error, ControlError::Corrupt { .. }),
            "body {:?} gave {error:?}",
            String::from_utf8_lossy(bad)
        );
        assert!(
            fixture
                .bucket
                .object(&plane.catalog_snapshot_key())
                .is_none()
        );
    }
}

#[tokio::test]
async fn read_for_restore_snapshot_plus_records() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;

    // nothing in an empty bucket
    assert!(plane.read_for_restore(token()).await.unwrap().is_none());

    // the old whole-object snapshot is refused instead of ignored
    fixture
        .bucket
        .put_external(".s3drive/snapshot.json", b"{\"format_version\":1}");
    let error = plane.read_for_restore(token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::LegacySnapshotUnsupported),
        "got {error:?}"
    );
    fixture.bucket.remove(".s3drive/snapshot.json");

    // journal records 1..3, snapshot at watermark 2
    for n in [1u8, 2, 3] {
        plane
            .append_journal(s3drive_transaction::JournalKind::FileCommit, &[n], token())
            .await
            .unwrap();
    }
    let body = br#"{"files":[{"file_key":"a.bin"}]}"#;
    plane
        .write_catalog_snapshot(2, body, token())
        .await
        .unwrap();

    let reading = plane
        .read_for_restore(token())
        .await
        .unwrap()
        .expect("snapshot + tail");
    assert_eq!(reading.snapshot.seq, 2);
    assert_eq!(reading.snapshot.body, body);
    assert_eq!(reading.records.len(), 1, "only records above the watermark");
    assert_eq!(reading.records[0].seq, 3);
    assert_eq!(reading.records[0].payload, vec![3u8]);

    // a tampered record above the watermark breaks the restore reading
    let key3 = plane.journal_record_key(3);
    fixture.bucket.tamper(&key3, |data| {
        String::from_utf8(data.to_vec())
            .unwrap()
            .replace("file-commit", "file-delete")
            .into_bytes()
    });
    let error = plane.read_for_restore(token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::ChainBroken { seq: 3 }),
        "got {error:?}"
    );

    // a tampered snapshot body breaks it before any record is read
    let record3 = fixture.bucket.object(&key3).unwrap();
    let _ = record3;
    fixture
        .bucket
        .tamper(&plane.catalog_snapshot_key(), |data| {
            String::from_utf8(data.to_vec())
                .unwrap()
                .replace("a.bin", "b.bin")
                .into_bytes()
        });
    let error = plane.read_for_restore(token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::Corrupt { .. }),
        "got {error:?}"
    );
}

#[tokio::test]
async fn txn_types_spell_the_catalog_vocabulary() {
    // the wire spellings match the catalog's own enum spellings, so a record
    // read from the bucket round-trips into the row types without a decoder
    let record = TxnRecord {
        format: s3drive_transaction::TXN_FORMAT_VERSION,
        id: "txn-wire".to_owned(),
        kind: TxnKind::Multipart,
        file_ref: file("w.bin"),
        file_key: "w.bin".to_owned(),
        base_generation: 4,
        new_generation: 5,
        state: TxnState::Verify,
        manifest_sha256: Some(hex64('c')),
        size: 123,
        updated_at_ms: -1,
    };
    let bytes = record.to_json().unwrap();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.contains("\"kind\":\"multipart\""), "{text}");
    assert!(text.contains("\"state\":\"verify\""), "{text}");
    assert_eq!(TxnRecord::from_json(&bytes).unwrap(), record);
    assert!(!TxnState::Verify.is_terminal());
    assert!(TxnState::Complete.is_terminal() && TxnState::Aborted.is_terminal());
}
