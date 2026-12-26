//! Transaction records and the keyed journal chain: conditions, lost answers,
//! forks, tamper, gaps, compaction and bounded listings.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use s3drive_catalog::federation::control::{MacKey, chain_mac};
use s3drive_core::encoding::base64_decode;
use s3drive_manifest::FileRef;
use s3drive_transaction::{ControlError, JournalKind, JournalRecord, TxnState};
use support::{Fixture, OTHER_EPOCH, hex64, mac_key, txn_record};
use tokio_util::sync::CancellationToken;

fn token() -> CancellationToken {
    CancellationToken::new()
}

fn file(name: &str) -> FileRef {
    FileRef::of_key(name)
}

#[tokio::test]
async fn txn_create_if_match_and_lost_answer() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let reference = file("t.bin");
    let mut record = txn_record(plane, "txn-1", &reference, 0);
    let key = plane.txn_key("txn-1").unwrap();

    assert!(plane.read_txn("txn-1", token()).await.unwrap().is_none());

    let e1 = plane.write_txn(&record, None, token()).await.unwrap();
    let (stored, read_etag) = plane
        .read_txn("txn-1", token())
        .await
        .unwrap()
        .expect("record is there");
    assert_eq!(stored, record);
    assert_eq!(read_etag, e1);
    assert_eq!(fixture.bucket.counts().puts, 1);

    // CreateNew retry with the identical record is the lost answer -> adopt
    let again = plane.write_txn(&record, None, token()).await.unwrap();
    assert_eq!(again, e1);
    assert_eq!(fixture.bucket.counts().puts, 1);

    // advance the state with If-Match
    record.state = TxnState::Upload;
    record.updated_at_ms += 10;
    let e2 = plane.write_txn(&record, Some(&e1), token()).await.unwrap();
    assert_ne!(e2, e1);

    // lost answer on the update: retry with the old etag adopts the stored one
    let adopted = plane.write_txn(&record, Some(&e1), token()).await.unwrap();
    assert_eq!(adopted, e2);

    // a different record with the stale etag is a conflict, not an overwrite
    let mut other = record.clone();
    other.state = TxnState::Aborted;
    let error = plane
        .write_txn(&other, Some(&e1), token())
        .await
        .unwrap_err();
    match error {
        ControlError::PreconditionFailed { key: k, .. } => assert_eq!(k, key),
        other => panic!("expected a precondition failure, got {other:?}"),
    }
    let (stored, _) = plane.read_txn("txn-1", token()).await.unwrap().unwrap();
    assert_eq!(stored.state, TxnState::Upload);

    // and a CreateNew for the same id rejects the different record too
    let error = plane.write_txn(&other, None, token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::PreconditionFailed { .. }),
        "got {error:?}"
    );
}

#[tokio::test]
async fn txn_record_validation_strict_json_and_limits() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let reference = file("t2.bin");

    // new_generation must be base + 1
    let mut bad = txn_record(plane, "txn-bad", &reference, 1);
    bad.new_generation = 5;
    let error = plane.write_txn(&bad, None, token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::Corrupt { .. }),
        "got {error:?}"
    );

    // a bad transaction id is refused before any key is built
    let mut bad = txn_record(plane, "txn-bad", &reference, 0);
    bad.id = "../escape".to_owned();
    let error = plane.write_txn(&bad, None, token()).await.unwrap_err();
    assert!(
        matches!(
            error,
            ControlError::InvalidKey {
                what: "transaction id",
                ..
            }
        ),
        "got {error:?}"
    );

    // a bad manifest digest
    let mut bad = txn_record(plane, "txn-bad", &reference, 0);
    bad.manifest_sha256 = Some("xyz".to_owned());
    assert!(matches!(
        plane.write_txn(&bad, None, token()).await.unwrap_err(),
        ControlError::Corrupt { .. }
    ));

    // format 2 is refused by its number
    let mut future = txn_record(plane, "txn-future", &reference, 0);
    future.format = 2;
    let json = {
        let bytes = serde_json::to_vec(&serde_json::json!({
            "format": future.format,
            "id": future.id,
            "kind": "put",
            "file_ref": future.file_ref.as_str(),
            "file_key": future.file_key,
            "base_generation": future.base_generation,
            "new_generation": future.new_generation,
            "state": "prepare",
            "manifest_sha256": null,
            "size": 0,
            "updated_at_ms": 1,
            "future_field": true
        }))
        .unwrap();
        String::from_utf8(bytes).unwrap()
    };
    fixture
        .bucket
        .put_external(&plane.txn_key("txn-future").unwrap(), json.as_bytes());
    let error = plane.read_txn("txn-future", token()).await.unwrap_err();
    assert!(
        matches!(
            error,
            ControlError::FormatTooNew {
                found: 2,
                supported: 1
            }
        ),
        "got {error:?}"
    );

    // extra/unknown fields and trailing data are refused
    let good = txn_record(plane, "txn-extra", &reference, 0);
    let good_bytes = good.to_json().unwrap();
    let good_text = String::from_utf8(good_bytes.clone()).unwrap();
    let key = plane.txn_key("txn-extra").unwrap();
    let with_extra = good_text.replacen('{', "{\"unknown\":1,", 1);
    fixture.bucket.put_external(&key, with_extra.as_bytes());
    assert!(matches!(
        plane.read_txn("txn-extra", token()).await.unwrap_err(),
        ControlError::Corrupt { .. }
    ));
    fixture
        .bucket
        .put_external(&key, format!("{good_text}{{}}").as_bytes());
    assert!(matches!(
        plane.read_txn("txn-extra", token()).await.unwrap_err(),
        ControlError::Corrupt { .. }
    ));

    // over the 64 KiB cap, refused before parsing
    let huge = vec![b' '; 64 * 1024 + 1];
    fixture.bucket.put_external(&key, &huge);
    let error = plane.read_txn("txn-extra", token()).await.unwrap_err();
    assert!(
        matches!(
            error,
            ControlError::TooLarge {
                what: "transaction record",
                ..
            }
        ),
        "got {error:?}"
    );

    // a record under another id than the key is corrupt
    let misplaced = txn_record(plane, "someone-else", &reference, 0);
    fixture
        .bucket
        .put_external(&key, &misplaced.to_json().unwrap());
    let error = plane.read_txn("txn-extra", token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::Corrupt { .. }),
        "got {error:?}"
    );
}

#[tokio::test]
async fn journal_chain_append_read_and_link() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;

    let s1 = plane
        .append_journal(JournalKind::FileCommit, br#"{"n":1}"#, token())
        .await
        .unwrap();
    let s2 = plane
        .append_journal(JournalKind::FileDelete, br#"{"n":2}"#, token())
        .await
        .unwrap();
    let s3 = plane
        .append_journal(JournalKind::SnapshotCreated, b"raw bytes \x00\xff", token())
        .await
        .unwrap();
    assert_eq!((s1, s2, s3), (1, 2, 3));

    let one = plane
        .read_journal_record(1, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(one.kind, JournalKind::FileCommit);
    assert_eq!(one.payload, br#"{"n":1}"#);
    assert_eq!(one.prev_mac, "");
    assert_eq!(one.epoch, plane.epoch());
    assert_eq!(one.mac.len(), 64);

    let two = plane
        .read_journal_record(2, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(two.prev_mac, one.mac, "record 2 links to record 1");
    let three = plane
        .read_journal_record(3, token())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(three.prev_mac, two.mac, "record 3 links to record 2");
    assert_eq!(three.payload, b"raw bytes \x00\xff");

    let all = plane.journal_since(0, token()).await.unwrap();
    assert_eq!(all.len(), 3);
    assert_eq!(all[0].seq, 1);
    assert_eq!(all[2].seq, 3);

    // above a watermark the first record is exempt from the link check only
    let tail = plane.journal_since(1, token()).await.unwrap();
    assert_eq!(tail.len(), 2);
    assert_eq!(tail[0].seq, 2);

    // a missing record is None, a missing seq in the middle breaks the link
    assert!(
        plane
            .read_journal_record(9, token())
            .await
            .unwrap()
            .is_none()
    );

    // bas64 of the payload is what travels
    let key = plane.journal_record_key(3);
    let wire: serde_json::Value =
        serde_json::from_slice(&fixture.bucket.object(&key).unwrap()).unwrap();
    assert_eq!(wire["kind"], "snapshot-created");
    let payload = base64_decode(wire["payload"].as_str().unwrap()).unwrap();
    assert_eq!(payload, b"raw bytes \x00\xff");
}

#[tokio::test]
async fn journal_mac_matches_the_catalog_chain_formula() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    let payload = br#"{"file":"a.bin"}"#;

    plane
        .append_journal(JournalKind::FileCommit, payload, token())
        .await
        .unwrap();
    plane
        .append_journal(JournalKind::FileCommit, br#"{"file":"b.bin"}"#, token())
        .await
        .unwrap();

    let key = plane.journal_record_key(2);
    let wire: serde_json::Value =
        serde_json::from_slice(&fixture.bucket.object(&key).unwrap()).unwrap();
    let seq = wire["seq"].as_u64().unwrap();
    let prev_mac = wire["prev_mac"].as_str().unwrap().to_owned();
    let payload_b64 = wire["payload"].as_str().unwrap().to_owned();
    let stored_mac = wire["mac"].as_str().unwrap().to_owned();

    // the signed payload is canonical JSON of {epoch, kind, payload}; the
    // macro's map sorts keys, which is the same order the struct declares
    let signed = serde_json::to_vec(&serde_json::json!({
        "epoch": plane.epoch(),
        "kind": "file-commit",
        "payload": payload_b64,
    }))
    .unwrap();

    let by_catalog = chain_mac(&mac_key(), &prev_mac, seq, &signed);
    assert_eq!(stored_mac, by_catalog, "same recipe as the catalog chain");

    // and that recipe is exactly keyed_hash(key, prev || seq_be || payload)
    let mut concat = Vec::new();
    concat.extend_from_slice(prev_mac.as_bytes());
    concat.extend_from_slice(&seq.to_be_bytes());
    concat.extend_from_slice(&signed);
    let by_blake3 = blake3::keyed_hash(&[7u8; 32], &concat).to_hex().to_string();
    assert_eq!(by_catalog, by_blake3);

    // the key derivation is the catalog's too
    let derived = MacKey::derive(b"control-member-secret");
    let manual = MacKey::new(blake3::derive_key(
        "s3drive pool control chain v1",
        b"control-member-secret",
    ));
    assert_eq!(
        derived.mac(&[b"same", b" inputs"]),
        manual.mac(&[b"same", b" inputs"])
    );
}

#[tokio::test]
async fn journal_tamper_foreign_epoch_and_gap() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;

    plane
        .append_journal(JournalKind::FileCommit, b"one", token())
        .await
        .unwrap();
    plane
        .append_journal(JournalKind::FileCommit, b"two", token())
        .await
        .unwrap();
    plane
        .append_journal(JournalKind::FileCommit, b"three", token())
        .await
        .unwrap();

    // tamper record 2's kind: the MAC no longer verifies
    let key2 = plane.journal_record_key(2);
    let original2 = fixture.bucket.object(&key2).unwrap();
    fixture.bucket.tamper(&key2, |data| {
        let text = String::from_utf8(data.to_vec()).unwrap();
        text.replace("file-commit", "file-delete").into_bytes()
    });
    let error = plane.read_journal_record(2, token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::ChainBroken { seq: 2 }),
        "got {error:?}"
    );
    let error = plane.journal_since(0, token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::ChainBroken { seq: 2 }),
        "got {error:?}"
    );
    fixture.bucket.put_external(&key2, &original2);

    // the chain is fine again
    assert_eq!(plane.journal_since(0, token()).await.unwrap().len(), 3);

    // a removed record in the middle breaks the link at the next one
    fixture.bucket.remove(&key2);
    let error = plane.journal_since(0, token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::ChainBroken { seq: 3 }),
        "got {error:?}"
    );
    fixture.bucket.put_external(&key2, &original2);

    // a record with the key's seq but another seq in the body
    fixture.bucket.tamper(&key2, |data| {
        let text = String::from_utf8(data.to_vec()).unwrap();
        text.replace("\"seq\":2", "\"seq\":3").into_bytes()
    });
    let error = plane.read_journal_record(2, token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::ChainBroken { seq: 2 }),
        "got {error:?}"
    );
    fixture.bucket.put_external(&key2, &original2);

    // a record of another epoch is StaleEpoch before the MAC is even tried
    let mut foreign = JournalRecord {
        epoch: OTHER_EPOCH.to_owned(),
        seq: 4,
        kind: JournalKind::FileCommit,
        payload: b"foreign".to_vec(),
        prev_mac: String::new(),
        mac: hex64('a'),
    };
    foreign.mac = hex64('b');
    let foreign_bytes = serde_json::to_vec(&serde_json::json!({
        "epoch": foreign.epoch,
        "seq": foreign.seq,
        "kind": "file-commit",
        "payload": "Zm9yZWlnbg==",
        "prev_mac": foreign.prev_mac,
        "mac": foreign.mac,
    }))
    .unwrap();
    fixture
        .bucket
        .put_external(&plane.journal_record_key(4), &foreign_bytes);
    let error = plane.journal_since(0, token()).await.unwrap_err();
    assert!(
        matches!(
            error,
            ControlError::StaleEpoch { seq: 4, ref found, .. } if found == OTHER_EPOCH
        ),
        "got {error:?}"
    );
}

#[tokio::test]
async fn journal_fork_is_refused_and_append_at_is_retry_safe() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;

    // an append computes the seq past the tip and verifies the tip first: a
    // forged record at seq 1 is a broken chain, and nothing grows on it
    let forged = serde_json::to_vec(&serde_json::json!({
        "epoch": plane.epoch(),
        "seq": 1,
        "kind": "file-commit",
        "payload": "Zm9yZ2Vk",
        "prev_mac": "",
        "mac": hex64('f'),
    }))
    .unwrap();
    fixture
        .bucket
        .put_external(&plane.journal_record_key(1), &forged);
    let error = plane
        .append_journal(JournalKind::FileCommit, b"mine", token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::ChainBroken { seq: 1 }),
        "got {error:?}"
    );
    assert_eq!(
        fixture
            .bucket
            .object(&plane.journal_record_key(1))
            .unwrap()
            .as_ref(),
        forged.as_slice(),
        "the forged record is never overwritten"
    );
    assert!(
        fixture
            .bucket
            .object(&plane.journal_record_key(2))
            .is_none()
    );

    // start clean: append at the local seq and retry it
    let clean = Fixture::new();
    let plane = &clean.plane;
    assert_eq!(
        plane
            .append_journal_at(1, JournalKind::FileCommit, b"first", token())
            .await
            .unwrap(),
        1
    );
    // lost answer: the same call again adopts the record at seq 1
    assert_eq!(
        plane
            .append_journal_at(1, JournalKind::FileCommit, b"first", token())
            .await
            .unwrap(),
        1
    );
    // same seq, different contents -> fork refused
    let error = plane
        .append_journal_at(1, JournalKind::FileDelete, b"first", token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::RecordExists { .. }),
        "got {error:?}"
    );
    // skipping ahead is refused
    let error = plane
        .append_journal_at(3, JournalKind::FileCommit, b"third", token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::PreconditionFailed { .. }),
        "got {error:?}"
    );
    // behind the tip is refused
    let error = plane
        .append_journal_at(1, JournalKind::FileDelete, b"other", token())
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        ControlError::RecordExists { .. } | ControlError::PreconditionFailed { .. }
    ));
    // seq 0 is not a journal seq
    let error = plane
        .append_journal_at(0, JournalKind::FileCommit, b"zero", token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::PreconditionFailed { .. }),
        "got {error:?}"
    );
    // the next one chains
    assert_eq!(
        plane
            .append_journal_at(2, JournalKind::FileDelete, b"second", token())
            .await
            .unwrap(),
        2
    );
    assert_eq!(plane.journal_since(0, token()).await.unwrap().len(), 2);
}

#[tokio::test]
async fn journal_bounded_listings_stop_hostile_listers() {
    // a lister handing back the token it was given stops on the second page
    let fixture = Fixture::new();
    fixture.bucket.repeat_tokens();
    let prefix = format!("{}/journal/", fixture.plane.base_prefix());
    let error = fixture
        .plane
        .list_prefix(&prefix, token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::ListingUnbounded { .. }),
        "got {error:?}"
    );
    assert_eq!(fixture.bucket.counts().lists, 2);

    // fresh tokens forever stop at the page bound
    let fixture = Fixture::new();
    fixture.bucket.fresh_tokens();
    let error = fixture
        .plane
        .append_journal(JournalKind::FileCommit, b"x", token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::ListingUnbounded { limit: 64 }),
        "got {error:?}"
    );
    assert_eq!(fixture.bucket.counts().lists, 65);

    // a prefix outside the plane's chunks root is refused without a call
    let fixture = Fixture::new();
    let error = fixture
        .plane
        .list_prefix(".s3drive/other/", token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::InvalidKey { .. }),
        "got {error:?}"
    );
    assert_eq!(fixture.bucket.counts().lists, 0);

    // normal listing returns keys sorted
    let fixture = Fixture::new();
    fixture
        .plane
        .append_journal(JournalKind::FileCommit, b"1", token())
        .await
        .unwrap();
    fixture
        .plane
        .append_journal(JournalKind::FileCommit, b"2", token())
        .await
        .unwrap();
    let keys = fixture.plane.list_prefix(&prefix, token()).await.unwrap();
    assert_eq!(
        keys,
        vec![
            fixture.plane.journal_record_key(1),
            fixture.plane.journal_record_key(2)
        ]
    );

    // a key under the journal prefix that is not ours is an UnexpectedKey
    let fixture = Fixture::new();
    fixture
        .bucket
        .put_external(&format!("{prefix}not-a-record.json"), b"{}");
    let error = fixture.plane.journal_since(0, token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::UnexpectedKey { .. }),
        "got {error:?}"
    );
}

#[tokio::test]
async fn compaction_removes_only_below_the_watermark() {
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    for n in 0..4u8 {
        plane
            .append_journal(JournalKind::FileCommit, &[n], token())
            .await
            .unwrap();
    }
    // compaction runs against a snapshot watermark; records below it are gone
    plane
        .write_catalog_snapshot(2, br#"{"files":[]}"#, token())
        .await
        .unwrap();
    let removed = plane.compact_before(3, token()).await.unwrap();
    assert_eq!(removed, 2, "records 1 and 2 go, 3 and 4 stay");
    assert!(
        fixture
            .bucket
            .object(&plane.journal_record_key(1))
            .is_none()
    );
    assert!(
        fixture
            .bucket
            .object(&plane.journal_record_key(2))
            .is_none()
    );
    assert!(
        fixture
            .bucket
            .object(&plane.journal_record_key(3))
            .is_some()
    );
    assert!(
        fixture
            .bucket
            .object(&plane.journal_record_key(4))
            .is_some()
    );
    let left: Vec<u64> = plane
        .journal_since(2, token())
        .await
        .unwrap()
        .into_iter()
        .map(|record| record.seq)
        .collect();
    assert_eq!(left, vec![3, 4]);
    // a reader asking below the compacted gap still sees the hole
    let error = plane.journal_since(0, token()).await.unwrap_err();
    assert!(
        matches!(error, ControlError::ChainBroken { seq: 3 }),
        "got {error:?}"
    );
    // the first record above the watermark is exempt from the link check
    assert_eq!(plane.compact_before(3, token()).await.unwrap(), 0);
    // and the chain keeps growing from the tip
    let next = plane
        .append_journal(JournalKind::FileCommit, b"five", token())
        .await
        .unwrap();
    assert_eq!(next, 5);

    // after the journal is compacted empty, seq continues above the catalog
    // snapshot watermark
    let fixture = Fixture::new();
    let plane = &fixture.plane;
    plane
        .write_catalog_snapshot(10, br#"{"files":[]}"#, token())
        .await
        .unwrap();
    let next = plane
        .append_journal(JournalKind::FileCommit, b"eleven", token())
        .await
        .unwrap();
    assert_eq!(next, 11, "never reuses a seq at or below the watermark");
    // the explicit seq door agrees with the watermark
    let error = plane
        .append_journal_at(10, JournalKind::FileCommit, b"ten", token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::PreconditionFailed { .. }),
        "got {error:?}"
    );
}
