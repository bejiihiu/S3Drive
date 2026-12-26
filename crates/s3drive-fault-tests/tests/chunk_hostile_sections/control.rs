//! C1/C7: tampered manifests, heads, journal chain, transaction and snapshot
//! records on the control member.

use s3drive_manifest::{HEAD_FORMAT_VERSION, HeadRecord, Manifest, ManifestError};
use s3drive_transaction::{
    ControlError, JournalKind, SnapshotRecord, TXN_FORMAT_VERSION, TxnKind, TxnRecord, TxnState,
};
use tokio_util::sync::CancellationToken;

use super::support::*;

fn head_keys(fx: &Fixture, key: &str) -> (s3drive_manifest::FileRef, String, String) {
    let file_ref = s3drive_manifest::FileRef::of_key(key);
    let head_key = fx.plane.head_key(&file_ref);
    let row = fx.file_row(key).unwrap();
    let manifest_key = fx.plane.manifest_key(&file_ref, row.generation);
    (file_ref, head_key, manifest_key)
}

#[tokio::test]
async fn tampered_manifest_is_refused_on_read_publish_and_copy() {
    let fx = Fixture::new("chunk-hostile-control-manifest", &[("only", "d1")]);
    let data = content(1, 300);
    let out = fx.put_new("data/m.bin", data.clone()).await;
    let revision = revision_etag(&out.revision);
    let (file_ref, _head_key, manifest_key) = head_keys(&fx, "data/m.bin");
    let row = fx.file_row("data/m.bin").unwrap();
    let sha = row.manifest_sha256.clone().unwrap();
    let original = fx.control_object(&manifest_key).unwrap();
    let cancel = CancellationToken::new();

    // 1. a single flipped byte no longer hashes to the head's sha
    let mut flipped = original.clone();
    let middle = flipped.len() / 2;
    flipped[middle] ^= 0x55;
    fx.control_put(&manifest_key, &flipped);
    let err = fx
        .plane
        .get_manifest(&file_ref, 1, &sha, cancel.clone())
        .await
        .unwrap_err();
    assert!(matches!(err, ControlError::Corrupt { .. }), "{err:?}");

    // a tampered manifest blocks CoW publish and copy, leaving nothing applied
    let err = fx
        .put(
            "data/m.bin",
            data.clone(),
            s3drive_core::WriteCondition::MatchEtag(revision.clone()),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, s3drive_storage::StorageError::Provider { .. }),
        "{err:?}"
    );
    assert_eq!(fx.file_row("data/m.bin").unwrap().generation, 1);
    assert_eq!(
        fx.get_full("data/m.bin").await.unwrap().data.as_ref(),
        data.as_slice()
    );

    let err = fx
        .copy(
            "data/m.bin",
            "data/copy.bin",
            s3drive_core::ReadCondition::unconditional(),
            s3drive_core::WriteCondition::CreateNew,
        )
        .await
        .unwrap_err();
    assert!(err_is_refusal(&err), "{err:?}");
    assert!(fx.file_row("data/copy.bin").is_none());
    fx.control_put(&manifest_key, &original);

    // 2. non-canonical bytes with a matching sha still fail the decode
    let mut noncanonical = original.clone();
    noncanonical.push(0x00);
    let noncanonical_sha = sha256_hex(&noncanonical);
    fx.control_put(&manifest_key, &noncanonical);
    let err = fx
        .plane
        .get_manifest(&file_ref, 1, &noncanonical_sha, cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::Manifest(ManifestError::NonCanonical)),
        "{err:?}"
    );
    fx.control_put(&manifest_key, &original);

    // 3. a future format is refused by its number even when the sha matches
    //    (CBOR map {"format": 2})
    let future = [0xa1_u8, 0x66, b'f', b'o', b'r', b'm', b'a', b't', 0x02];
    let future_sha = sha256_hex(&future);
    fx.control_put(&manifest_key, &future);
    let err = fx
        .plane
        .get_manifest(&file_ref, 1, &future_sha, cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            ControlError::Manifest(ManifestError::FormatTooNew {
                found: 2,
                supported: 1
            })
        ),
        "{err:?}"
    );
    fx.control_put(&manifest_key, &original);

    // 4. CreateNew on the same manifest key: identical bytes adopt, different
    //    bytes are a collision, and the stored bytes stay the original
    let minted = fx
        .plane
        .put_manifest(&original, &file_ref, 1, cancel.clone())
        .await
        .unwrap();
    assert_eq!(minted, sha);
    let mut other = Manifest::decode(&original, 1 << 20).unwrap();
    other.created_at_ms += 1;
    let other_bytes = other.encode(1 << 20).unwrap();
    let err = fx
        .plane
        .put_manifest(&other_bytes, &file_ref, 1, cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::ManifestCollision { .. }),
        "{err:?}"
    );
    assert_eq!(fx.control_object(&manifest_key).unwrap(), original);

    // 5. bytes naming another file or generation are refused before any write
    let mut foreign = Manifest::decode(&original, 1 << 20).unwrap();
    foreign.file_ref = s3drive_manifest::FileRef::of_key("data/elsewhere.bin");
    foreign.generation = 2;
    let foreign_bytes = foreign.encode(1 << 20).unwrap();
    let err = fx
        .plane
        .put_manifest(&foreign_bytes, &file_ref, 2, cancel)
        .await
        .unwrap_err();
    assert!(matches!(err, ControlError::Corrupt { .. }), "{err:?}");
    assert!(
        fx.control_object(&fx.plane.manifest_key(&file_ref, 2))
            .is_none()
    );
}

fn err_is_refusal(error: &s3drive_storage::StorageError) -> bool {
    !matches!(error, s3drive_storage::StorageError::Cancelled)
}

#[tokio::test]
#[ignore = "bug: publish can leave a head pointing at a generation whose refs name a missing chunk"]
async fn forged_base_manifest_with_a_foreign_chunk_cannot_publish_an_unreadable_head() {
    let fx = Fixture::new("chunk-hostile-control-forged-base", &[("only", "d1")]);
    let data = content(2, 300);
    let out = fx.put_new("data/f.bin", data.clone()).await;
    let (file_ref, head_key, manifest_key) = head_keys(&fx, "data/f.bin");
    let original = fx.control_object(&manifest_key).unwrap();
    let original_head = fx.control_object(&head_key).unwrap();
    let cancel = CancellationToken::new();

    // attacker with control-bucket access (and local catalog write) swaps the
    // base manifest's chunk id for one that has no chunks row at all
    let mut forged = Manifest::decode(&original, 1 << 20).unwrap();
    let foreign_id = s3drive_manifest::ChunkId::parse(&"ee".repeat(32)).unwrap();
    forged.chunks[0].id = foreign_id;
    let forged_bytes = forged.encode(1 << 20).unwrap();
    let forged_sha = sha256_hex(&forged_bytes);
    fx.control_put(&manifest_key, &forged_bytes);
    fx.sql_exec(&format!(
        "UPDATE chunk_files SET manifest_sha256 = '{forged_sha}' WHERE file_key = 'data/f.bin'"
    ));
    let mut head_json = serde_json::from_slice::<serde_json::Value>(&original_head).unwrap();
    head_json["manifest_sha256"] = serde_json::Value::String(forged_sha.clone());
    let head_bytes = serde_json::to_vec(&head_json).unwrap();
    fx.control_put(&head_key, &head_bytes);

    let revision = fx.head("data/f.bin").await.unwrap().revision.etag.unwrap();
    let result = fx
        .put(
            "data/f.bin",
            data.clone(),
            s3drive_core::WriteCondition::MatchEtag(revision),
        )
        .await;
    assert!(
        result.is_err(),
        "a manifest naming a missing chunk must not commit: {result:?}"
    );

    // the invariant: after a refusal the control head still names generation 1
    let (_head, _) = fx
        .plane
        .read_head(&file_ref, cancel)
        .await
        .unwrap()
        .expect("head still there");
    assert_eq!(
        _head.generation, 1,
        "the control head moved to generation {} while the local commit was refused",
        _head.generation
    );
    assert_eq!(fx.file_row("data/f.bin").unwrap().generation, 1);
    assert_eq!(
        fx.get_full("data/f.bin").await.unwrap().data.as_ref(),
        data.as_slice()
    );
    let _ = out;
}

#[tokio::test]
async fn tampered_head_records_are_typed_refusals() {
    let fx = Fixture::new("chunk-hostile-control-head", &[("only", "d1")]);
    fx.put_new("data/h.bin", content(3, 200)).await;
    let (file_ref, head_key, _) = head_keys(&fx, "data/h.bin");
    let original = fx.control_object(&head_key).unwrap();
    let original_text = String::from_utf8(original.clone()).unwrap();
    let cancel = CancellationToken::new();

    // foreign file_ref
    let other_ref = s3drive_manifest::FileRef::of_key("data/other.bin");
    let foreign = original_text.replace(
        &format!("\"file_ref\":\"{}\"", file_ref.as_str()),
        &format!("\"file_ref\":\"{}\"", other_ref.as_str()),
    );
    fx.control_put(&head_key, foreign.as_bytes());
    assert!(matches!(
        fx.plane
            .read_head(&file_ref, cancel.clone())
            .await
            .unwrap_err(),
        ControlError::Corrupt { .. }
    ));
    fx.control_put(&head_key, &original);

    // manifest_key not derived from (file_ref, generation)
    let shifted = fx.plane.manifest_key(&file_ref, 2);
    let foreign_key = original_text.replace(
        &format!(
            "\"manifest_key\":\"{}\"",
            fx.plane.manifest_key(&file_ref, 1)
        ),
        &format!("\"manifest_key\":\"{shifted}\""),
    );
    fx.control_put(&head_key, foreign_key.as_bytes());
    assert!(matches!(
        fx.plane
            .read_head(&file_ref, cancel.clone())
            .await
            .unwrap_err(),
        ControlError::Corrupt { .. }
    ));
    fx.control_put(&head_key, &original);

    // another epoch
    let epoch = fx.plane.epoch().to_owned();
    let other_epoch = "0194f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5c";
    assert_ne!(epoch, other_epoch);
    let foreign_epoch = original_text.replace(
        &format!("\"epoch\":\"{epoch}\""),
        &format!("\"epoch\":\"{other_epoch}\""),
    );
    fx.control_put(&head_key, foreign_epoch.as_bytes());
    assert!(matches!(
        fx.plane
            .read_head(&file_ref, cancel.clone())
            .await
            .unwrap_err(),
        ControlError::StaleEpoch { .. }
    ));
    fx.control_put(&head_key, &original);

    // generation 0, extra field, format 2 with a future field, malformed JSON
    let zero = original_text.replace("\"generation\":1", "\"generation\":0");
    let extra = format!(
        "{},\"extra\":1}}",
        &original_text[..original_text.len() - 1]
    );
    let future_base = original_text.replace("\"format\":1", "\"format\":2");
    let future = format!(
        "{},\"future\":true}}",
        &future_base[..future_base.len() - 1]
    );
    let mut missing_value = serde_json::from_str::<serde_json::Value>(&original_text).unwrap();
    missing_value
        .as_object_mut()
        .unwrap()
        .remove("manifest_sha256");
    let missing = serde_json::to_vec(&missing_value).unwrap();
    for (label, bytes) in [
        ("generation zero", zero.into_bytes()),
        ("extra field", extra.into_bytes()),
        ("future format", future.into_bytes()),
        ("garbage", b"{not json".to_vec()),
        ("missing field", missing),
    ] {
        fx.control_put(&head_key, &bytes);
        let err = fx
            .plane
            .read_head(&file_ref, cancel.clone())
            .await
            .unwrap_err();
        match label {
            "future format" => assert!(
                matches!(
                    err,
                    ControlError::Manifest(ManifestError::FormatTooNew {
                        found: 2,
                        supported: 1
                    })
                ),
                "{label}: {err:?}"
            ),
            _ => assert!(
                matches!(
                    err,
                    ControlError::Manifest(_) | ControlError::Corrupt { .. }
                ),
                "{label}: {err:?}"
            ),
        }
    }
    fx.control_put(&head_key, &original);

    // oversized head (> 64 KiB) is refused before parsing
    let mut huge = original.clone();
    huge.resize(64 * 1024 + 1, b' ');
    fx.control_put(&head_key, &huge);
    let err = fx
        .plane
        .read_head(&file_ref, cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::TooLarge { limit, .. } if limit == 64 * 1024),
        "{err:?}"
    );
    fx.control_put(&head_key, &original);
    assert!(
        fx.plane
            .read_head(&file_ref, cancel)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn publish_head_enforces_generation_rules_and_lost_answer_adoption() {
    let fx = Fixture::new("chunk-hostile-control-head-rules", &[("only", "d1")]);
    let cancel = CancellationToken::new();
    let file_ref = s3drive_manifest::FileRef::of_key("data/rules.bin");
    let head_key = fx.plane.head_key(&file_ref);
    let sha = "a".repeat(64);
    let make_head = |generation: u64, manifest_sha: &str| HeadRecord {
        format: HEAD_FORMAT_VERSION,
        epoch: fx.plane.epoch().to_owned(),
        file_ref: file_ref.clone(),
        generation,
        manifest_key: fx.plane.manifest_key(&file_ref, generation),
        manifest_sha256: manifest_sha.to_owned(),
        size: 10,
        chunk_size: CHUNK_SIZE,
        deleted: false,
        committed_at_ms: NOW as i64,
    };

    // CreateNew with generation > 1 is refused before the write
    let err = fx
        .plane
        .publish_head(&make_head(2, &sha), None, cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::PreconditionFailed { .. }),
        "{err:?}"
    );
    assert!(fx.control_object(&head_key).is_none());

    // first publish creates gen 1; the same record again is the lost answer
    let rec1 = make_head(1, &sha);
    let etag1 = fx
        .plane
        .publish_head(&rec1, None, cancel.clone())
        .await
        .unwrap();
    let etag1_again = fx
        .plane
        .publish_head(&rec1, None, cancel.clone())
        .await
        .unwrap();
    assert_eq!(etag1, etag1_again);
    let (stored, _) = fx
        .plane
        .read_head(&file_ref, cancel.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.generation, 1);

    // a different gen 1 create-new is a conflict, not a rewrite
    let other_sha = "b".repeat(64);
    let err = fx
        .plane
        .publish_head(&make_head(1, &other_sha), None, cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::PreconditionFailed { .. }),
        "{err:?}"
    );
    let (stored, _) = fx
        .plane
        .read_head(&file_ref, cancel.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.manifest_sha256, sha);

    // gen 2 with the current etag advances, then a stale etag is a conflict
    let rec2 = make_head(2, &other_sha);
    let etag2 = fx
        .plane
        .publish_head(&rec2, Some(&etag1), cancel.clone())
        .await
        .unwrap();
    assert_eq!(
        fx.plane
            .read_head(&file_ref, cancel.clone())
            .await
            .unwrap()
            .unwrap()
            .0
            .generation,
        2
    );
    let err = fx
        .plane
        .publish_head(&make_head(2, &"c".repeat(64)), Some(&etag1), cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::PreconditionFailed { .. }),
        "{err:?}"
    );

    // rollback to gen 1 (or skip to gen 4) under the current etag is refused
    let err = fx
        .plane
        .publish_head(&make_head(1, &sha), Some(&etag2), cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::PreconditionFailed { .. }),
        "{err:?}"
    );
    let err = fx
        .plane
        .publish_head(&make_head(4, &sha), Some(&etag2), cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::PreconditionFailed { .. }),
        "{err:?}"
    );

    // vanished head with a previous etag is a precondition failure
    fx.control_delete(&head_key).await;
    let err = fx
        .plane
        .publish_head(&make_head(2, &sha), Some(&etag2), cancel)
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::PreconditionFailed { .. }),
        "{err:?}"
    );
}

#[tokio::test]
async fn tampered_journal_chain_and_watermark_gap_are_refused() {
    let fx = Fixture::new("chunk-hostile-control-journal", &[("only", "d1")]);
    let cancel = CancellationToken::new();
    for seq in 1..=3_u64 {
        fx.plane
            .append_journal_at(
                seq,
                JournalKind::FileCommit,
                format!("p{seq}").as_bytes(),
                cancel.clone(),
            )
            .await
            .unwrap();
    }
    assert_eq!(
        fx.plane
            .journal_since(0, cancel.clone())
            .await
            .unwrap()
            .len(),
        3
    );
    let key2 = fx.plane.journal_record_key(2);
    let original2 = fx.control_object(&key2).unwrap();

    // payload edit breaks ring 2
    let edited = String::from_utf8(original2.clone())
        .unwrap()
        .replace("\"payload\":\"cDI=\"", "\"payload\":\"eA==\"");
    assert_ne!(edited.as_bytes(), original2.as_slice());
    fx.control_put(&key2, edited.as_bytes());
    assert!(matches!(
        fx.plane
            .read_journal_record(2, cancel.clone())
            .await
            .unwrap_err(),
        ControlError::ChainBroken { seq: 2 }
    ));
    assert!(matches!(
        fx.plane.journal_since(0, cancel.clone()).await.unwrap_err(),
        ControlError::ChainBroken { .. }
    ));
    fx.control_put(&key2, &original2);

    // a hole in the middle breaks the link at 3
    fx.control_delete(&key2).await;
    assert!(matches!(
        fx.plane.journal_since(0, cancel.clone()).await.unwrap_err(),
        ControlError::ChainBroken { seq: 3 }
    ));
    fx.control_put(&key2, &original2);

    // a record moved under another seq / another epoch is refused
    let key3 = fx.plane.journal_record_key(3);
    let original3 = fx.control_object(&key3).unwrap();
    fx.control_put(&key3, &original2);
    let err = fx
        .plane
        .read_journal_record(3, cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            ControlError::ChainBroken { seq: 3 }
                | ControlError::Manifest(_)
                | ControlError::Corrupt { .. }
        ),
        "{err:?}"
    );
    fx.control_put(&key3, &original3);
    let epoch = fx.plane.epoch().to_owned();
    let foreign_epoch = String::from_utf8(original3.clone()).unwrap().replace(
        &format!("\"epoch\":\"{epoch}\""),
        "\"epoch\":\"0194f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5c\"",
    );
    fx.control_put(&key3, foreign_epoch.as_bytes());
    assert!(matches!(
        fx.plane
            .read_journal_record(3, cancel.clone())
            .await
            .unwrap_err(),
        ControlError::StaleEpoch { .. }
    ));
    fx.control_put(&key3, &original3);

    // fork: re-appending the same seq with different payload is a refused fork,
    // the same payload is a retry-safe adopt; jumps and seq 0 are refused
    let fork = Fixture::new("chunk-hostile-control-journal-fork", &[("only", "d1")]);
    let cancel = CancellationToken::new();
    fork.plane
        .append_journal_at(1, JournalKind::FileCommit, b"A", cancel.clone())
        .await
        .unwrap();
    assert_eq!(
        fork.plane
            .append_journal_at(1, JournalKind::FileCommit, b"A", cancel.clone())
            .await
            .unwrap(),
        1
    );
    assert!(matches!(
        fork.plane
            .append_journal_at(1, JournalKind::FileCommit, b"B", cancel.clone())
            .await
            .unwrap_err(),
        ControlError::RecordExists { .. }
    ));
    assert!(matches!(
        fork.plane
            .append_journal_at(5, JournalKind::FileCommit, b"C", cancel.clone())
            .await
            .unwrap_err(),
        ControlError::PreconditionFailed { .. }
    ));
    assert!(matches!(
        fork.plane
            .append_journal_at(0, JournalKind::FileCommit, b"C", cancel.clone())
            .await
            .unwrap_err(),
        ControlError::PreconditionFailed { .. }
    ));

    // M2: a gap immediately above the snapshot watermark is a ChainBroken,
    // not a silently skipped commit
    let gap = Fixture::new("chunk-hostile-control-journal-gap", &[("only", "d1")]);
    let key1 = gap.plane.journal_record_key(1);
    let cancel = CancellationToken::new();
    gap.plane
        .write_catalog_snapshot(1, br#"{"files":[]}"#, cancel.clone())
        .await
        .unwrap();
    for seq in 2..=3_u64 {
        gap.plane
            .append_journal_at(
                seq,
                JournalKind::FileCommit,
                format!("p{seq}").as_bytes(),
                cancel.clone(),
            )
            .await
            .unwrap();
    }
    let key2 = gap.plane.journal_record_key(2);
    gap.control_delete(&key2).await;
    assert!(matches!(
        gap.plane
            .journal_since(1, cancel.clone())
            .await
            .unwrap_err(),
        ControlError::ChainBroken { .. }
    ));
    assert!(matches!(
        gap.plane
            .read_for_restore(cancel.clone())
            .await
            .unwrap_err(),
        ControlError::ChainBroken { .. }
    ));
    let _ = key1;
}

#[tokio::test]
async fn tampered_txn_snapshot_and_catalog_snapshot_records_are_refused() {
    let fx = Fixture::new("chunk-hostile-control-records", &[("only", "d1")]);
    let cancel = CancellationToken::new();
    let file_ref = s3drive_manifest::FileRef::of_key("data/x.bin");
    let rec = TxnRecord {
        format: TXN_FORMAT_VERSION,
        id: "txn-hostile-1".to_owned(),
        kind: TxnKind::Put,
        file_ref: file_ref.clone(),
        file_key: "data/x.bin".to_owned(),
        base_generation: 0,
        new_generation: 1,
        state: TxnState::Prepare,
        manifest_sha256: None,
        size: 0,
        updated_at_ms: NOW as i64,
    };
    let etag = fx
        .plane
        .write_txn(&rec, None, cancel.clone())
        .await
        .unwrap();
    let (read, read_etag) = fx
        .plane
        .read_txn(&rec.id, cancel.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read, rec);
    assert_eq!(read_etag, etag);
    // retry same record is the lost answer; a different record is a conflict
    assert_eq!(
        fx.plane
            .write_txn(&rec, None, cancel.clone())
            .await
            .unwrap(),
        etag
    );
    let mut different = rec.clone();
    different.size = 1;
    assert!(matches!(
        fx.plane
            .write_txn(&different, None, cancel.clone())
            .await
            .unwrap_err(),
        ControlError::PreconditionFailed { .. }
    ));

    let txn_key = fx.plane.txn_key(&rec.id).unwrap();
    let original = fx.control_object(&txn_key).unwrap();
    let text = String::from_utf8(original.clone()).unwrap();
    let cases: Vec<(&str, Vec<u8>, &str)> = vec![
        (
            "extra field",
            format!("{},\"extra\":1}}", &text[..text.len() - 1]).into_bytes(),
            "corrupt",
        ),
        (
            "format too new",
            text.replace("\"format\":1", "\"format\":2").into_bytes(),
            "format",
        ),
        (
            "foreign id",
            text.replace("txn-hostile-1", "txn-other").into_bytes(),
            "corrupt",
        ),
        ("garbage", b"{nope".to_vec(), "corrupt"),
        (
            "oversized",
            {
                let mut bytes = original.clone();
                bytes.resize(64 * 1024 + 1, b' ');
                bytes
            },
            "large",
        ),
    ];
    for (label, bytes, kind) in cases {
        fx.control_put(&txn_key, &bytes);
        let err = fx
            .plane
            .read_txn(&rec.id, cancel.clone())
            .await
            .unwrap_err();
        match kind {
            "format" => assert!(
                matches!(err, ControlError::FormatTooNew { found: 2, .. }),
                "{label}: {err:?}"
            ),
            "large" => assert!(
                matches!(err, ControlError::TooLarge { limit, .. } if limit == 64 * 1024),
                "{label}: {err:?}"
            ),
            _ => assert!(
                matches!(err, ControlError::Corrupt { .. }),
                "{label}: {err:?}"
            ),
        }
    }
    fx.control_put(&txn_key, &original);

    // snapshot record strictness
    let snap = SnapshotRecord {
        format: 1,
        epoch: fx.plane.epoch().to_owned(),
        id: "snap-1".to_owned(),
        name: "demo".to_owned(),
        created_at_ms: NOW as i64,
        refs: Vec::new(),
    };
    fx.plane.put_snapshot(&snap, cancel.clone()).await.unwrap();
    assert_eq!(
        fx.plane
            .get_snapshot("snap-1", cancel.clone())
            .await
            .unwrap(),
        Some(snap.clone())
    );
    let snap_key = fx.plane.snapshot_key("snap-1").unwrap();
    let snap_original = fx.control_object(&snap_key).unwrap();
    let snap_text = String::from_utf8(snap_original.clone()).unwrap();
    for (label, bytes, kind) in [
        (
            "extra",
            format!("{},\"extra\":1}}", &snap_text[..snap_text.len() - 1]).into_bytes(),
            "corrupt",
        ),
        (
            "format",
            snap_text
                .replace("\"format\":1", "\"format\":2")
                .into_bytes(),
            "format",
        ),
        (
            "id",
            snap_text.replace("snap-1", "snap-other").into_bytes(),
            "corrupt",
        ),
    ] {
        fx.control_put(&snap_key, &bytes);
        let err = fx
            .plane
            .get_snapshot("snap-1", cancel.clone())
            .await
            .unwrap_err();
        match kind {
            "format" => assert!(
                matches!(err, ControlError::FormatTooNew { found: 2, .. }),
                "{label}: {err:?}"
            ),
            _ => assert!(
                matches!(err, ControlError::Corrupt { .. }),
                "{label}: {err:?}"
            ),
        }
    }
    fx.control_put(&snap_key, &snap_original);

    // catalog snapshot envelope: body sha, MAC, epoch, format and unknown field
    let body = br#"{"files":[]}"#;
    fx.plane
        .write_catalog_snapshot(1, body, cancel.clone())
        .await
        .unwrap();
    let envelope_key = fx.plane.catalog_snapshot_key();
    let envelope = fx.control_object(&envelope_key).unwrap();
    let envelope_text = String::from_utf8(envelope.clone()).unwrap();
    let read = fx
        .plane
        .read_catalog_snapshot(cancel.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.seq, 1);
    assert_eq!(read.body, body.to_vec());

    let cases: Vec<(&str, Vec<u8>, &str)> = vec![
        (
            "body",
            envelope_text
                .replace(r#"{"files":[]}"#, r#"{"files":[1]}"#)
                .into_bytes(),
            "corrupt",
        ),
        (
            "extra",
            format!(
                "{},\"extra\":1}}",
                &envelope_text[..envelope_text.len() - 1]
            )
            .into_bytes(),
            "corrupt",
        ),
        (
            "format",
            envelope_text
                .replace("\"format\":1", "\"format\":2")
                .into_bytes(),
            "format",
        ),
        (
            "epoch",
            envelope_text
                .replace(
                    &format!("\"epoch\":\"{}\"", fx.plane.epoch()),
                    "\"epoch\":\"0194f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5c\"",
                )
                .into_bytes(),
            "epoch",
        ),
    ];
    for (label, bytes, kind) in cases {
        assert_ne!(bytes, envelope, "{label}: replacement did not apply");
        fx.control_put(&envelope_key, &bytes);
        let err = fx
            .plane
            .read_catalog_snapshot(cancel.clone())
            .await
            .unwrap_err();
        match kind {
            "format" => assert!(
                matches!(err, ControlError::FormatTooNew { found: 2, .. }),
                "{label}: {err:?}"
            ),
            "epoch" => assert!(
                matches!(err, ControlError::StaleEpoch { .. }),
                "{label}: {err:?}"
            ),
            _ => assert!(
                matches!(err, ControlError::Corrupt { .. }),
                "{label}: {err:?}"
            ),
        }
    }
    fx.control_put(&envelope_key, &envelope);

    // legacy federation snapshot is refused, not silently ignored
    let legacy = Fixture::new("chunk-hostile-control-legacy", &[("only", "d1")]);
    legacy.control_put(".s3drive/snapshot.json", b"{}");
    assert!(matches!(
        legacy
            .plane
            .read_for_restore(CancellationToken::new())
            .await
            .unwrap_err(),
        ControlError::LegacySnapshotUnsupported
    ));
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest as _, Sha256};
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}
