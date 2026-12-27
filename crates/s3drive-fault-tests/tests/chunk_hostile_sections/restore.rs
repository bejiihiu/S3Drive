//! C7: catalog restore from the control plane refuses forged snapshots,
//! tampered manifests, head-ahead rollbacks and writes nothing on failure.

use std::sync::Arc;

use s3drive_catalog::pool::{PoolCatalog, PoolMeta, file_get};
use s3drive_core::WriteCondition;
use s3drive_transaction::{ControlError, RestoreOptions, TxnError, catalog_snapshot_body, restore};
use tokio_util::sync::CancellationToken;

use super::support::*;

fn options(fx: &Fixture, dry_run: bool) -> RestoreOptions {
    let mut opts = RestoreOptions::new("test-pool", NOW);
    for member in fx.fleet.members() {
        opts = opts.with_member(member.id().as_str(), Arc::clone(member.store()));
    }
    if dry_run {
        opts = opts.dry_run();
    }
    opts
}

#[tokio::test]
async fn restore_honours_dry_run_target_exists_force_and_expected_epoch() {
    let fx = Fixture::new("chunk-hostile-restore-happy", &[("only", "d1")]);
    let data = content(1, 300);
    fx.put_new("data/r.bin", data.clone()).await;
    fx.close(NOW).await.unwrap();
    let cancel = CancellationToken::new();
    let reading = fx
        .plane
        .read_for_restore(cancel.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reading.records.len(), 0);

    // dry run: validated, nothing written and no temp file left behind
    let dry = fx.dir.join("restore/dry.db");
    let report = restore(&dry, &fx.plane, &options(&fx, true), cancel.clone())
        .await
        .unwrap();
    assert!(report.dry_run);
    assert_eq!(report.files, 1);
    assert!(report.chunks >= 1);
    assert!(!dry.exists());
    assert!(!dry.parent().unwrap().exists());
    assert!(
        std::fs::read_dir(fx.dir.path())
            .unwrap()
            .flatten()
            .all(|entry| !entry.file_name().to_string_lossy().contains(".restore-"))
    );

    // wrong expected epoch is refused before touching the target
    let bad = fx.dir.join("restore/bad-epoch.db");
    let err = restore(
        &bad,
        &fx.plane,
        &options(&fx, false).with_expected_epoch("some-other-epoch"),
        cancel.clone(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, TxnError::Control(ControlError::StaleEpoch { .. })),
        "{err:?}"
    );
    assert!(!bad.exists());

    // real restore creates a readable catalog with the committed file row
    let target = fx.dir.join("restore/ok.db");
    let report = restore(&target, &fx.plane, &options(&fx, false), cancel.clone())
        .await
        .unwrap();
    assert!(target.exists());
    assert!(!report.forced);
    let catalog = PoolCatalog::open(&target, PoolMeta::new("test-pool"), NOW).unwrap();
    let row = catalog
        .read_with(|conn| file_get(conn, "data/r.bin"))
        .unwrap()
        .unwrap();
    assert_eq!(row.generation, 1);
    assert_eq!(row.size, data.len() as u64);
    assert_eq!(
        row.manifest_sha256,
        fx.file_row("data/r.bin").unwrap().manifest_sha256
    );
    drop(catalog);

    // existing target without force is TargetExists and unchanged
    let before = std::fs::read(&target).unwrap();
    let err = restore(&target, &fx.plane, &options(&fx, false), cancel.clone())
        .await
        .unwrap_err();
    assert!(matches!(err, TxnError::TargetExists { .. }), "{err:?}");
    assert_eq!(std::fs::read(&target).unwrap(), before);

    // force replaces it and keeps the old file as .bak
    let forced = restore(
        &target,
        &fx.plane,
        &options(&fx, false).force(),
        cancel.clone(),
    )
    .await
    .unwrap();
    assert!(forced.forced);
    let backup = forced.backup.expect("backup path");
    assert!(backup.exists());
    assert_eq!(backup.file_name().unwrap(), "ok.db.bak");
    assert!(
        restore(
            &target,
            &fx.plane,
            &options(&fx, false).force(),
            cancel.clone()
        )
        .await
        .unwrap()
        .forced
    );

    // no snapshot at all and a legacy federation snapshot are typed refusals
    let none = Fixture::new("chunk-hostile-restore-none", &[("only", "d1")]);
    let target = none.dir.join("restore/none.db");
    let err = restore(&target, &none.plane, &options(&none, false), cancel.clone())
        .await
        .unwrap_err();
    assert!(matches!(err, TxnError::NoCatalogSnapshot), "{err:?}");
    assert!(!target.exists());

    let legacy = Fixture::new("chunk-hostile-restore-legacy", &[("only", "d1")]);
    legacy.control_put(".s3drive/snapshot.json", b"{}");
    let target = legacy.dir.join("restore/legacy.db");
    let err = restore(&target, &legacy.plane, &options(&legacy, false), cancel)
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            TxnError::Control(ControlError::LegacySnapshotUnsupported)
        ),
        "{err:?}"
    );
    assert!(!target.exists());
}

#[tokio::test]
async fn restore_refuses_forged_snapshot_envelopes_and_signed_semantic_tampering() {
    let fx = Fixture::new("chunk-hostile-restore-forged", &[("only", "d1")]);
    fx.put_new("data/r.bin", content(2, 300)).await;
    fx.close(NOW).await.unwrap();
    let cancel = CancellationToken::new();
    let envelope_key = fx.plane.catalog_snapshot_key();
    let original_envelope = fx.control_object(&envelope_key).unwrap();
    let snapshot = fx.engine_snapshot().await;
    let body = String::from_utf8(snapshot.0.clone()).unwrap();
    let epoch = fx.plane.epoch().to_owned();
    let seq = snapshot.1;
    let mut counter = 0_u32;
    let mut next_target = || {
        counter += 1;
        fx.dir.join(format!("forged-{counter}/catalog.db"))
    };

    // a body changed without updating sha/MAC is Corrupt, and no target exists
    let wrong_body = body.replace("\"generation\":1", "\"generation\":2");
    assert_ne!(wrong_body, body);
    let mut envelope = String::from_utf8(original_envelope.clone()).unwrap();
    let body_start = envelope.find("\"body\":").unwrap();
    envelope.replace_range(body_start.., &format!("\"body\":{wrong_body}}}"));
    fx.control_put(&envelope_key, envelope.as_bytes());
    let target = next_target();
    let err = restore(&target, &fx.plane, &options(&fx, false), cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, TxnError::Control(ControlError::Corrupt { .. })),
        "{err:?}"
    );
    assert!(!target.exists());
    fx.control_put(&envelope_key, &original_envelope);

    // correct body sha but a MAC from another chain key is Corrupt
    let forged_mac = forge_snapshot_envelope(&epoch, seq, &body, &[0x99; 32]);
    fx.control_put(&envelope_key, &forged_mac);
    let target = next_target();
    let err = restore(&target, &fx.plane, &options(&fx, false), cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, TxnError::Control(ControlError::Corrupt { .. })),
        "{err:?}"
    );
    assert!(!target.exists());
    fx.control_put(&envelope_key, &original_envelope);

    // another epoch is StaleEpoch; a future format is FormatTooNew
    let other_epoch = "0194f1c2-3d4e-7f60-8a9b-0c1d2e3f4a5c";
    let forged_epoch = forge_snapshot_envelope(other_epoch, seq, &body, &fx.chain_key);
    fx.control_put(&envelope_key, &forged_epoch);
    let target = next_target();
    let err = restore(&target, &fx.plane, &options(&fx, false), cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, TxnError::Control(ControlError::StaleEpoch { .. })),
        "{err:?}"
    );
    assert!(!target.exists());

    let future = String::from_utf8(original_envelope.clone())
        .unwrap()
        .replace("\"format\":1", "\"format\":2");
    fx.control_put(&envelope_key, future.as_bytes());
    let target = next_target();
    let err = restore(&target, &fx.plane, &options(&fx, false), cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            TxnError::Control(ControlError::FormatTooNew { found: 2, .. })
        ),
        "{err:?}"
    );
    assert!(!target.exists());
    fx.control_put(&envelope_key, &original_envelope);

    // a properly signed body whose piece provenance is tampered is refused
    let mut value: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(
        value["pieces"]
            .as_array()
            .is_some_and(|pieces| !pieces.is_empty()),
        "the snapshot body should carry pieces: {body}"
    );
    value["pieces"][0]["physical_key"] =
        serde_json::Value::String(".s3drive/chunks/evil".to_owned());
    let tampered_body = serde_json::to_string(&value).unwrap();
    let signed = forge_snapshot_envelope(&epoch, seq, &tampered_body, &fx.chain_key);
    fx.control_put(&envelope_key, &signed);
    let target = next_target();
    let err = restore(&target, &fx.plane, &options(&fx, false), cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            TxnError::SnapshotDisagrees { .. }
                | TxnError::Catalog(_)
                | TxnError::Files(_)
                | TxnError::Control(_)
        ),
        "a signed body with a redirected piece key must be refused: {err:?}"
    );
    assert!(!target.exists());

    // a signed body whose file_ref is not blake3(file_key) is refused
    let mut value: serde_json::Value = serde_json::from_str(&body).unwrap();
    value["files"][0]["file_ref"] = serde_json::Value::String("aa".repeat(32));
    let bad_ref_body = serde_json::to_string(&value).unwrap();
    let signed = forge_snapshot_envelope(&epoch, seq, &bad_ref_body, &fx.chain_key);
    fx.control_put(&envelope_key, &signed);
    let target = next_target();
    let err = restore(&target, &fx.plane, &options(&fx, false), cancel.clone())
        .await
        .unwrap_err();
    assert!(err_is_restore_refusal(&err), "{err:?}");
    assert!(!target.exists());

    // a tampered manifest object makes restore disagree even with the original
    // envelope; nothing is written
    fx.control_put(&envelope_key, &original_envelope);
    let file_ref = s3drive_manifest::FileRef::of_key("data/r.bin");
    let manifest_key = fx.plane.manifest_key(&file_ref, 1);
    let mut manifest = fx.control_object(&manifest_key).unwrap();
    let last = manifest.len() - 1;
    manifest[last] ^= 0xff;
    fx.control_put(&manifest_key, &manifest);
    let target = next_target();
    let err = restore(&target, &fx.plane, &options(&fx, false), cancel)
        .await
        .unwrap_err();
    assert!(err_is_restore_refusal(&err), "{err:?}");
    assert!(!target.exists());
}

fn err_is_restore_refusal(error: &TxnError) -> bool {
    !matches!(error, TxnError::NoCatalogSnapshot)
}

#[tokio::test]
async fn restore_refuses_a_head_ahead_of_the_snapshot_and_a_journal_gap() {
    let fx = Fixture::new("chunk-hostile-restore-ahead", &[("only", "d1")]);
    let data1 = content(3, 200);
    let out = fx.put_new("data/a.bin", data1).await;
    let rev1 = revision_etag(&out.revision);
    fx.close(NOW).await.unwrap();
    // generation 2 is published after the snapshot; its journal record is
    // removed so the snapshot + journal alone describe generation 1
    fx.put(
        "data/a.bin",
        content(4, 200),
        WriteCondition::MatchEtag(rev1),
    )
    .await
    .unwrap();
    let cancel = CancellationToken::new();
    fx.control_delete(&fx.plane.journal_record_key(2)).await;
    let reading = fx
        .plane
        .read_for_restore(cancel.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reading.snapshot.seq, 1);
    assert!(reading.records.is_empty());

    let target = fx.dir.join("restore/ahead/catalog.db");
    let err = restore(&target, &fx.plane, &options(&fx, false), cancel)
        .await
        .unwrap_err();
    assert!(
        matches!(err, TxnError::SnapshotDisagrees { .. }),
        "a head ahead of the snapshot must be refused: {err:?}"
    );
    assert!(!target.exists());

    // restore must not have created the parent directory either
    assert!(!target.parent().unwrap().exists());
}

trait EngineSnapshot {
    async fn engine_snapshot(&self) -> (Vec<u8>, u64);
}

impl EngineSnapshot for Fixture {
    async fn engine_snapshot(&self) -> (Vec<u8>, u64) {
        let snapshot = self
            .plane
            .read_catalog_snapshot(CancellationToken::new())
            .await
            .unwrap()
            .unwrap();
        let body = {
            let guard = self.shared.lock().unwrap();
            catalog_snapshot_body(&guard).unwrap()
        };
        assert_eq!(snapshot.body, body);
        (body, snapshot.seq)
    }
}
