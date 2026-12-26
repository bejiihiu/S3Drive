//! C9-C12: secrets/PII, resource caps, hostile endpoints/members and supply
//! boundary behaviours observable from the chunk stack.

use s3drive_catalog::pool::control::MacKey;
use s3drive_chunk::ChunkPolicy;
use s3drive_core::WriteCondition;
use s3drive_manifest::Protection;
use s3drive_pool::{Endpoint, HostPolicy};
use s3drive_storage::StorageError;
use s3drive_transaction::{ChunkControlPlane, ControlError, JournalKind, SnapshotRecord};
use tokio_util::sync::CancellationToken;

use super::support::*;

const CANARY: &[u8; 32] = b"CANARY_SECRET_TOKEN_0123456789AB";

fn hex32(bytes: &[u8; 32]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn assert_no_canary(label: &str, bytes: &[u8]) {
    let text = String::from_utf8_lossy(bytes);
    assert!(
        !text.contains("CANARY_SECRET"),
        "{label} leaked the canary text: {}",
        &text[..text.len().min(200)]
    );
    let hex = hex32(CANARY);
    assert!(!text.contains(&hex), "{label} leaked the canary hex");
    assert!(
        bytes.windows(8).all(|w| w != b"CANARY_S".as_slice()),
        "{label} leaked raw canary bytes"
    );
}

#[tokio::test]
async fn canary_chain_key_never_reaches_debug_errors_or_control_objects() {
    // MacKey's own Debug is redacted
    let key = MacKey::new(*CANARY);
    let key_debug = format!("{key:?}");
    assert!(!key_debug.to_ascii_lowercase().contains("canary"));
    assert!(!key_debug.contains(&hex32(CANARY)));

    let fx = Fixture::with_plans(
        "chunk-hostile-secrets-canary",
        vec![MemberPlan::new("only", "d1")],
        small_policy(),
        *CANARY,
    );
    let plane_debug = format!("{:?}", fx.plane);
    assert!(!plane_debug.contains("CANARY_SECRET"), "{plane_debug}");
    assert!(!plane_debug.contains(&hex32(CANARY)), "{plane_debug}");

    // write a file and close: controls get manifest/head/journal/txn/snapshot
    fx.put_new("data/secret.bin", content(1, 200)).await;
    fx.close(NOW).await.unwrap();

    // every control object under the reserved chunks prefix is canary-free
    let cancel = CancellationToken::new();
    let base = fx.plane.base_prefix().to_owned();
    let mut keys = Vec::new();
    for sub in [
        "manifests/",
        "heads/",
        "transactions/",
        "journal/",
        "snapshots/",
        "catalog/",
    ] {
        keys.extend(
            fx.plane
                .list_prefix(&format!("{base}/{sub}"), cancel.clone())
                .await
                .unwrap(),
        );
    }
    assert!(keys.iter().any(|key| key.contains("/manifests/")));
    assert!(keys.iter().any(|key| key.contains("/heads/")));
    assert!(keys.iter().any(|key| key.contains("/journal/")));
    for key in &keys {
        let bytes = fx.control_object(key).expect("object exists");
        assert_no_canary(key, &bytes);
    }

    // the local catalog file itself does not carry the chain key either
    let catalog_bytes = std::fs::read(fx.dir.join("catalog.db")).unwrap();
    assert_no_canary("catalog.db", &catalog_bytes);

    // a hostile endpoint carrying credentials in userinfo is refused without
    // echoing the userinfo in its error
    let hostile = "https://user:CANARY_SECRET_TOKEN@example.com";
    let err = Endpoint::parse(hostile, &HostPolicy::strict()).unwrap_err();
    let rendered = err.to_string();
    assert!(!rendered.contains("CANARY_SECRET"), "{rendered}");
    assert!(!rendered.contains(hostile), "{rendered}");
}

#[tokio::test]
async fn control_caps_fire_before_parsing_or_storing() {
    let fx = Fixture::new("chunk-hostile-limits-caps", &[("only", "d1")]);
    let cancel = CancellationToken::new();
    fx.put_new("data/l.bin", content(2, 300)).await;
    let file_ref = s3drive_manifest::FileRef::of_key("data/l.bin");
    let row = fx.file_row("data/l.bin").unwrap();
    let sha = row.manifest_sha256.unwrap();

    // a lowered manifest cap refuses both put and get
    let capped = ChunkControlPlane::new(
        fx.fleet.control_store().unwrap(),
        ".s3drive",
        fx.plane.epoch(),
        MacKey::new(fx.chain_key),
    )
    .unwrap()
    .with_max_manifest_bytes(64);
    let err = capped
        .put_manifest(&[0_u8; 65], &file_ref, 2, cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::TooLarge { limit: 64, .. }),
        "{err:?}"
    );
    let err = capped
        .get_manifest(&file_ref, 1, &sha, cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::TooLarge { limit: 64, .. }),
        "{err:?}"
    );

    // journal payload cap
    let too_big = vec![0_u8; (8 << 20) + 1];
    let err = fx
        .plane
        .append_journal_at(1, JournalKind::FileCommit, &too_big, cancel.clone())
        .await
        .unwrap_err();
    assert!(matches!(err, ControlError::TooLarge { .. }), "{err:?}");

    // snapshot record cap is checked before parsing
    let huge = vec![b' '; (16 << 20) + 1];
    let err = SnapshotRecord::from_json(&huge).unwrap_err();
    assert!(
        matches!(err, ControlError::TooLarge { limit, .. } if limit == 16 << 20),
        "{err:?}"
    );

    // bounded control listing: a repeating token stops after two calls
    fx.set_list("only", ListMode::RepeatToken);
    let before = fx.hostile("only").list_calls();
    let err = fx
        .plane
        .list_prefix(".s3drive/chunks/manifests/", cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::ListingUnbounded { .. }),
        "{err:?}"
    );
    assert_eq!(fx.hostile("only").list_calls() - before, 2);

    // fresh tokens forever stop at the page bound, not by running out of disk
    fx.set_list("only", ListMode::FreshTokens);
    let before = fx.hostile("only").list_calls();
    let err = fx
        .plane
        .list_prefix(".s3drive/chunks/manifests/", cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::ListingUnbounded { .. }),
        "{err:?}"
    );
    let calls = fx.hostile("only").list_calls() - before;
    assert!((64..=66).contains(&calls), "fresh token pages: {calls}");
    fx.reset_modes("only");

    // a prefix outside the plane or carrying control characters is refused
    // before any listing call
    let before = fx.hostile("only").list_calls();
    for bad in ["other/prefix/", ".s3drive/chunks/manifests/\u{0001}"] {
        let err = fx.plane.list_prefix(bad, cancel.clone()).await.unwrap_err();
        assert!(
            matches!(err, ControlError::InvalidKey { .. }),
            "{bad:?}: {err:?}"
        );
    }
    assert_eq!(fx.hostile("only").list_calls(), before);
}

#[tokio::test]
async fn hostile_endpoints_are_refused_by_the_one_policy() {
    for bad in [
        "",
        "UPPER",
        "has space",
        "a/b",
        "a\\b",
        "a\u{0001}",
        &"a".repeat(33),
    ] {
        assert!(
            s3drive_pool::MemberId::new(bad).is_err(),
            "MemberId accepted {bad:?}"
        );
    }
    assert!(s3drive_pool::MemberId::new("m_1.a-b").is_ok());
    let strict = HostPolicy::strict();
    let refused = [
        "",
        "s3.example.com",
        "ftp://s3.example.com",
        "http://s3.example.com",
        "https://user:pass@example.com",
        "https://example.com/?q=1",
        "https://example.com/#frag",
        "https://metadata.google.internal",
        "https://metadata",
        "https://169.254.169.254",
        "https://10.0.0.1",
        "https://192.168.1.20",
        "https://[fe80::1]",
        "https://example.com/../admin",
        "https://example.com/a/./b",
        "https://example.com/\u{0000}",
        "https://example.com:0",
        "https://example.com:99999",
        "https://",
    ];
    for raw in refused {
        assert!(
            Endpoint::parse(raw, &strict).is_err(),
            "strict policy accepted {raw:?}"
        );
    }
    let good = Endpoint::parse("https://s3.example.com/bucket", &strict).unwrap();
    assert_eq!(good.as_str(), "https://s3.example.com/bucket");

    let insecure = HostPolicy::strict().with_insecure();
    assert!(Endpoint::parse("http://127.0.0.1:9000", &insecure).is_ok());
    assert!(Endpoint::parse("http://192.168.1.20:9000", &insecure).is_err());
    let private = HostPolicy::strict().with_private_addresses();
    assert!(Endpoint::parse("https://192.168.1.20", &private).is_ok());
    assert!(Endpoint::parse("https://169.254.169.254", &private).is_err());
}

#[tokio::test]
async fn redirects_on_write_are_refused_and_no_location_is_followed() {
    let fx = Fixture::new("chunk-hostile-redirect", &[("only", "d1")]);
    let data = content(3, 200);
    let out = fx.put_new("data/r.bin", data.clone()).await;
    let revision = revision_etag(&out.revision);
    fx.set_write("only", WriteMode::Redirect);
    let err = fx
        .put(
            "data/r.bin",
            content(4, 200),
            WriteCondition::MatchEtag(revision),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            StorageError::Provider { .. } | StorageError::Unavailable { .. }
        ),
        "{err:?}"
    );
    assert_eq!(fx.file_row("data/r.bin").unwrap().generation, 1);
    assert_eq!(
        fx.get_full("data/r.bin").await.unwrap().data.as_ref(),
        data.as_slice()
    );
    assert!(
        fx.hostile("only")
            .logs()
            .iter()
            .all(|entry| !entry.key.contains("evil.invalid")),
        "a redirect target was requested"
    );
    fx.reset_modes("only");
}

#[tokio::test]
async fn mirror_without_distinct_domains_refuses_before_uploading_a_piece() {
    let plans = vec![
        MemberPlan::new("m1", "same-domain"),
        MemberPlan::new("m2", "same-domain"),
    ];
    let fx = Fixture::with_plans(
        "chunk-hostile-domains",
        plans,
        policy_with(Protection::Mirror2, false),
        CHAIN_KEY,
    );
    let err = fx
        .put(
            "data/mirror.bin",
            content(5, 100),
            WriteCondition::CreateNew,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            StorageError::Provider { .. } | StorageError::InvalidRequest(_)
        ),
        "{err:?}"
    );
    assert_eq!(fx.sql_i64("SELECT COUNT(*) FROM chunks"), 0);
    assert_eq!(fx.sql_i64("SELECT COUNT(*) FROM chunk_pieces"), 0);
    assert_eq!(fx.sql_i64("SELECT COUNT(*) FROM chunk_files"), 0);
    assert!(fx.file_row("data/mirror.bin").is_none());
    for store in fx.hostile.values() {
        assert!(
            store
                .logs()
                .iter()
                .all(|entry| !entry.key.starts_with("s3drive/chunks/")),
            "a piece PUT escaped domain placement"
        );
    }
}

#[tokio::test]
async fn rotating_the_control_secret_breaks_the_old_chain_with_a_typed_error() {
    let fx = Fixture::new("chunk-hostile-rotation", &[("only", "d1")]);
    let cancel = CancellationToken::new();
    fx.plane
        .append_journal_at(1, JournalKind::FileCommit, b"payload", cancel.clone())
        .await
        .unwrap();
    fx.plane
        .write_catalog_snapshot(7, br#"{"files":[]}"#, cancel.clone())
        .await
        .unwrap();

    let rotated = ChunkControlPlane::new(
        fx.fleet.control_store().unwrap(),
        ".s3drive",
        fx.plane.epoch(),
        MacKey::new([0x77; 32]),
    )
    .unwrap();
    let err = rotated
        .read_journal_record(1, cancel.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ControlError::ChainBroken { seq: 1 }),
        "{err:?}"
    );
    let err = rotated.read_catalog_snapshot(cancel).await.unwrap_err();
    assert!(matches!(err, ControlError::Corrupt { .. }), "{err:?}");
}

#[tokio::test]
async fn capped_store_policy_and_limits_are_honoured() {
    // an invalid policy is refused by the store builder before any network
    let bad_policy = ChunkPolicy {
        chunk_size: 3 << 20,
        ..small_policy()
    };
    let plans = vec![MemberPlan::new("only", "d1")];
    let fx = Fixture::with_plans("chunk-hostile-policy", plans, small_policy(), CHAIN_KEY);
    let result = s3drive_chunk::ChunkStoreBuilder::new(
        std::sync::Arc::clone(&fx.fleet),
        std::sync::Arc::clone(&fx.shared),
        std::sync::Arc::clone(&fx.plane),
        std::sync::Arc::clone(&fx.placement),
        fx.limits.clone(),
        bad_policy,
        fx.dir.join("spool2"),
        NOW,
    )
    .with_chain_key(fx.chain_key)
    .build();
    assert!(result.is_err(), "a non-profile chunk size must be refused");
}
