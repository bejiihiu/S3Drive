//! The `pool` verbs against a real chunk catalog and a fake member fleet: no
//! mount, no network.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};

use sha2::{Digest as _, Sha256};

use super::command::{CatalogCommand, ManifestArgs, NewMember, PoolCommand, RefArgs};
use super::fixtures::*;
use super::{Context, PoolError, run_report, run_report_with};
use crate::error::CliError;

fn status(context: &Context, json: bool, verbose: bool) -> String {
    let report = run_report(
        context,
        PoolCommand::Status {
            name: None,
            json,
            verbose,
        },
    )
    .unwrap();
    report.text
}

// ---------------------------------------------------------------------------
// status / capacity / members on the chunk model
// ---------------------------------------------------------------------------

#[test]
fn status_without_a_catalog_prints_words_not_zeroes() {
    let fixture = Fixture::new("status-bare");
    let context = fixture.document(&pool_document());
    let text = status(&context, false, false);
    assert!(text.contains("not created yet"), "{text}");
    assert!(text.contains("total 200.0 GiB"), "{text}");
    assert!(text.contains("not measured"), "{text}");
    assert!(text.contains("usage:    not measured"), "{text}");
    assert!(
        !text.contains("0 B"),
        "a zero would read as a measurement: {text}"
    );
}

#[test]
fn status_reports_chunk_numbers_domains_and_rules() {
    let document = chunk_document("single", "4MiB").replace(
        "[pool.metadata]",
        "[[pool.chunks.rules]]\npath = \"media/\"\nprotection = \"mirror-2\"\n\n[pool.metadata]",
    );
    let mut world = World::new(
        "status",
        &document,
        &[("s3drive/data/a", 1 << 20), ("s3drive/data/b", 2 << 20)],
    );
    let text = status(&world.context, false, true);
    assert!(
        text.contains("chunks:   4.0 MiB chunks, single protection, dedup off; 1 rule(s)"),
        "{text}"
    );
    assert!(
        text.contains("usage:    logical 3.0 MiB, unique 3.0 MiB"),
        "{text}"
    );
    assert!(
        text.contains("2 files, 2 chunks, 2 pieces, 2 generations"),
        "{text}"
    );
    assert!(text.contains("alloc:"), "{text}");
    assert!(
        text.contains("domains:  provider:aws (aws); provider:r2 (r2)"),
        "{text}"
    );
    assert!(text.contains("media/ -> mirror-2"), "{text}");
    assert!(text.contains("healthy/attached"), "{text}");
    assert!(
        !text.contains("live objects") && !text.contains("copies"),
        "no whole-object stats: {text}"
    );

    let text = status(&world.context, true, false);
    let json: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(json["schema"], 2);
    assert_eq!(json["pool"]["name"], "prod");
    assert_eq!(json["pool"]["chunk_size"], 4 << 20);
    assert_eq!(json["pool"]["default_protection"], "single");
    assert_eq!(json["catalog"]["schema_version"], 3);
    assert_eq!(json["catalog"]["format_version"], 3);
    assert_eq!(json["usage"]["logical"], 3 << 20);
    assert_eq!(json["usage"]["unique"], 3 << 20);
    assert_eq!(json["usage"]["physical"], 3 << 20);
    assert_eq!(json["usage"]["data_stored"], 3 << 20);
    assert_eq!(json["usage"]["parity_stored"], 0);
    assert_eq!(json["usage"]["files"], 2);
    assert_eq!(json["usage"]["chunks"], 2);
    assert_eq!(json["usage"]["pieces"], 2);
    assert_eq!(json["usage"]["generations"], 2);
    assert_eq!(json["usage"]["open_transactions"], 0);
    assert_eq!(json["usage"]["gc_candidates"], 0);
    assert_eq!(json["allocation"]["protection"], "single");
    assert_eq!(json["allocation"]["declared_domains"], 2);
    assert_eq!(json["allocation"]["total"], 200 * GIB);
    assert_eq!(json["allocation"]["free"], 200 * GIB - (3 << 20));
    assert_eq!(json["domains"].as_array().unwrap().len(), 2);
    assert_eq!(json["rules"][0]["path"], "media/");
    assert_eq!(json["rules"][0]["protection"], "mirror-2");
    let members = json["members"].as_array().unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(members[0]["health"], "healthy");
    assert_eq!(members[0]["lifecycle"], "attached");
    assert!(json.get("replication").is_none(), "no whole-object block");
    world.close_and_drop();
}

#[test]
fn status_of_a_v2_catalog_names_the_migration() {
    let fixture = Fixture::new("status-v2");
    let context = fixture.document(&pool_document());
    let path = context.catalog_path("prod");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.pragma_update(None, "user_version", 2).unwrap();
    drop(conn);
    let error = run_report(
        &context,
        PoolCommand::Status {
            name: None,
            json: false,
            verbose: false,
        },
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 26, "{error}");
    assert!(error.to_string().contains("pool migrate"), "{error}");
}

#[test]
fn capacity_shows_chunk_ledger_numbers_and_allocation_formulas() {
    // mirror-2 over two declared domains: 1 MiB file -> two 1 MiB pieces
    let world = World::new(
        "capacity",
        &chunk_document("mirror-2", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let text = run_report(
        &world.context,
        PoolCommand::Capacity {
            name: None,
            refresh: false,
            json: false,
        },
    )
    .unwrap()
    .text;
    assert!(text.contains("total:    200.0 GiB"), "{text}");
    assert!(text.contains("used:     2.0 MiB"), "{text}");
    assert!(
        text.contains(
            "allocation: usable total 100.0 GiB (mirror-2 protection, 2 declared domain(s))"
        ),
        "{text}"
    );
    assert!(
        text.contains("formula: single = free; mirror-2 = free / 2; ec-4-2 = free * 4 / 6"),
        "{text}"
    );

    let json: serde_json::Value = serde_json::from_str(
        &run_report(
            &world.context,
            PoolCommand::Capacity {
                name: None,
                refresh: true,
                json: true,
            },
        )
        .unwrap()
        .text,
    )
    .unwrap();
    assert_eq!(json["schema"], 2);
    assert_eq!(json["pool_total"], 200 * GIB);
    assert_eq!(json["pool_used"], 2 << 20);
    assert_eq!(json["allocation"]["protection"], "mirror-2");
    assert_eq!(json["allocation"]["total"], 100 * GIB);
    assert_eq!(json["allocation"]["free"], (200 * GIB - (2 << 20)) / 2);
    assert!(
        json["allocation"]["formula_free"]
            .as_str()
            .unwrap()
            .contains("mirror-2")
    );
    assert_eq!(json["members"][0]["limit"], 100 * GIB);
    assert_eq!(json["members"].as_array().unwrap().len(), 2);
}

#[test]
fn provider_mode_without_a_total_is_exit_22_and_names_the_member() {
    let document = pool_document()
        .replace(
            "capacity = { mode = \"quota\" }",
            "capacity = { mode = \"provider\" }",
        )
        .replace("provider = \"s3\"", "provider = \"minio\"")
        .replace("provider = \"r2\"", "provider = \"minio\"");
    let world = World::new("capacity-provider", &document, &[]);
    let error = run_report(
        &world.context,
        PoolCommand::Capacity {
            name: None,
            refresh: false,
            json: false,
        },
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 22, "{error}");
    assert!(error.to_string().contains("aws"), "{error}");
    assert!(error.to_string().contains("r2"), "{error}");
}

#[test]
fn members_list_pieces_health_lifecycle_domain_and_capacity() {
    let world = World::new(
        "members",
        &chunk_document("mirror-2", "4MiB"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let report = run_report(
        &world.context,
        PoolCommand::Members {
            name: Some("prod".to_owned()),
            json: false,
        },
    )
    .unwrap();
    let text = report.text;
    assert!(text.contains("2 members"), "{text}");
    assert!(text.contains("healthy/attached"), "{text}");
    assert!(text.contains("holds 1 piece (1.0 MiB)"), "{text}");
    assert!(text.contains("keys missing at"), "{text}");
    assert!(text.contains("domain derived from the provider"), "{text}");

    let json: serde_json::Value = serde_json::from_str(
        &run_report(
            &world.context,
            PoolCommand::Members {
                name: None,
                json: true,
            },
        )
        .unwrap()
        .text,
    )
    .unwrap();
    assert_eq!(json["schema"], 2);
    let members = json["members"].as_array().unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(members[0]["documented"], true);
    assert_eq!(members[0]["pieces"], 1);
    assert_eq!(members[0]["bytes"], 1 << 20);
    assert_eq!(members[0]["used"], 1 << 20);
}

/// The document is invalid and the message has to name the key a person edits.
#[test]
fn a_refused_pool_key_is_exit_20_and_names_the_key() {
    let fixture = Fixture::new("status-badkey");
    let document = pool_document().replace(
        "consistency = \"exclusive\"",
        "consistency = \"exclusive\"\nvolume_size = \"1TB\"",
    );
    let context = fixture.document(&document);
    let error = run_report(
        &context,
        PoolCommand::Status {
            name: None,
            json: false,
            verbose: false,
        },
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 20);
    assert!(error.to_string().contains("pool.volume_size"), "{error}");
}

// ---------------------------------------------------------------------------
// head / manifest
// ---------------------------------------------------------------------------

fn ref_args(rest: &[&str]) -> RefArgs {
    match PoolCommand::try_head(rest) {
        Some(args) => args,
        None => panic!("expected head args"),
    }
}

/// Tiny helper so the tests can build `RefArgs` from the same two positional
/// forms the command line accepts.
trait TryHead {
    fn try_head(rest: &[&str]) -> Option<RefArgs>;
}

impl TryHead for PoolCommand {
    fn try_head(rest: &[&str]) -> Option<RefArgs> {
        let mut full = vec!["s3drive", "pool", "head"];
        full.extend_from_slice(rest);
        match <crate::Cli as clap::Parser>::try_parse_from(full)
            .ok()?
            .command
        {
            crate::Command::Pool(PoolCommand::Head(args)) => Some(args),
            _ => None,
        }
    }
}

#[test]
fn head_prints_the_control_record_and_catalog_row() {
    let world = World::new(
        "head",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 4096)],
    );
    let args = ref_args(&["s3drive/data/a"]);
    let report = run_report_with(
        &world.context,
        PoolCommand::Head(args),
        world.adapters.as_ref(),
    )
    .unwrap();
    assert!(
        report.text.contains("head:     generation 1"),
        "{}",
        report.text
    );
    assert!(
        report.text.contains(".s3drive/chunks/manifests/"),
        "{}",
        report.text
    );
    assert!(report.text.contains("agree:"), "{}", report.text);

    let args = ref_args(&["prod", "s3drive/data/a", "--json"]);
    let json: serde_json::Value = serde_json::from_str(
        &run_report_with(
            &world.context,
            PoolCommand::Head(args),
            world.adapters.as_ref(),
        )
        .unwrap()
        .text,
    )
    .unwrap();
    assert_eq!(json["key"], "s3drive/data/a");
    assert_eq!(json["generation"], 1);
    assert_eq!(json["state"], "live");
    assert_eq!(json["deleted"], false);
    assert_eq!(json["consistent"], true);
    assert_eq!(json["manifest_sha256"].as_str().unwrap().len(), 64);
    assert!(json["etag"].as_str().unwrap().starts_with('"'));
    assert_eq!(json["file_ref"].as_str().unwrap().len(), 64);
    assert!(
        json["manifest_key"]
            .as_str()
            .unwrap()
            .contains("/manifests/")
    );

    let args = ref_args(&["s3drive/data/unknown"]);
    let error = run_report_with(
        &world.context,
        PoolCommand::Head(args),
        world.adapters.as_ref(),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 1, "{error}");
    assert!(error.to_string().contains("knows no file"), "{error}");
}

fn manifest_args(rest: &[&str]) -> ManifestArgs {
    let mut full = vec!["s3drive", "pool", "manifest"];
    full.extend_from_slice(rest);
    match <crate::Cli as clap::Parser>::try_parse_from(full)
        .ok()
        .map(|cli| cli.command)
    {
        Some(crate::Command::Pool(PoolCommand::Manifest(args))) => args,
        other => panic!("expected manifest args, got {other:?}"),
    }
}

#[test]
fn manifest_decodes_the_chunk_table_for_current_and_given_generation() {
    let world = World::new(
        "manifest",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 4 * 1024 * 1024 + 10)],
    );
    let args = manifest_args(&["s3drive/data/a"]);
    let report = run_report_with(
        &world.context,
        PoolCommand::Manifest(args),
        world.adapters.as_ref(),
    )
    .unwrap();
    assert!(report.text.contains("generation: 1"), "{}", report.text);
    assert!(report.text.contains("2 chunk(s)"), "{}", report.text);

    let args = manifest_args(&["prod", "s3drive/data/a", "--generation", "1", "--json"]);
    let json: serde_json::Value = serde_json::from_str(
        &run_report_with(
            &world.context,
            PoolCommand::Manifest(args),
            world.adapters.as_ref(),
        )
        .unwrap()
        .text,
    )
    .unwrap();
    assert_eq!(json["generation"], 1);
    assert_eq!(json["size"], 4 * 1024 * 1024 + 10);
    assert_eq!(json["chunk_size"], 4 << 20);
    assert_eq!(json["chunk_count"], 2);
    assert_eq!(json["chunks"].as_array().unwrap().len(), 2);
    assert_eq!(json["chunks"][0]["size"], 4 << 20);
    assert_eq!(json["chunks"][1]["size"], 10);
    assert_eq!(json["chunks"][0]["encoding"], "raw");
    assert_eq!(json["chunks"][0]["id"].as_str().unwrap().len(), 64);
    assert_eq!(json["manifest_sha256"].as_str().unwrap().len(), 64);

    let args = manifest_args(&["s3drive/data/a", "--generation", "99"]);
    let error = run_report_with(
        &world.context,
        PoolCommand::Manifest(args),
        world.adapters.as_ref(),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 1, "{error}");
    assert!(error.to_string().contains("no generation 99"), "{error}");
}

#[test]
fn manifest_refuses_a_digest_mismatch_as_integrity() {
    let world = World::new(
        "manifest-sha",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 4096)],
    );
    // tamper the digest the catalog records for the generation
    let conn = rusqlite::Connection::open(world.catalog_path()).unwrap();
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    conn.execute(
        "UPDATE chunk_generations SET manifest_sha256 = ?1",
        rusqlite::params!["0".repeat(64)],
    )
    .unwrap();
    drop(conn);
    let args = manifest_args(&["s3drive/data/a"]);
    let error = run_report_with(
        &world.context,
        PoolCommand::Manifest(args),
        world.adapters.as_ref(),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 25, "{error}");
    assert!(error.to_string().contains("sha256"), "{error}");
}

// ---------------------------------------------------------------------------
// catalog snapshot / restore
// ---------------------------------------------------------------------------

#[test]
fn catalog_snapshot_writes_the_signed_chunk_envelope() {
    let world = World::new(
        "snapshot",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 4096)],
    );
    let out = world.context.data_dir.join("snap.json");
    let report = run_report_with(
        &world.context,
        PoolCommand::Catalog(CatalogCommand::Snapshot {
            name: "prod".to_owned(),
            out: Some(out.clone()),
        }),
        world.adapters.as_ref(),
    )
    .unwrap();
    assert!(report.text.contains("1 files"), "{}", report.text);
    let raw = std::fs::read_to_string(&out).unwrap();
    assert!(raw.ends_with('\n'));
    let envelope: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(envelope["format"], 1);
    let epoch = envelope["epoch"].as_str().unwrap();
    let seq = envelope["seq"].as_u64().unwrap();
    let sha = envelope["sha256"].as_str().unwrap();
    let mac = envelope["mac"].as_str().unwrap();
    assert_eq!(sha.len(), 64);
    assert_eq!(mac.len(), 64);
    assert!(envelope["body"]["files"].is_array());
    assert!(envelope["body"]["chunks"].is_array());
    assert!(envelope["body"]["pieces"].is_array());
    assert!(envelope["body"]["members"].is_array());

    // the envelope's mac is recomputable from the control secret and the body;
    // the sha256 covers the exact raw body bytes embedded in the envelope
    let secret = b"test-control-secret".to_vec();
    let key = blake3::derive_key("s3drive pool control chain v1", &secret);
    let expected_mac = s3drive_catalog::federation::control::MacKey::new(key).mac(&[
        b"s3drive chunk catalog snapshot v1",
        epoch.as_bytes(),
        &seq.to_be_bytes(),
        sha.as_bytes(),
    ]);
    assert_eq!(mac, expected_mac);
    #[derive(serde::Deserialize)]
    struct RawEnvelope {
        sha256: String,
        body: Box<serde_json::value::RawValue>,
    }
    let raw: RawEnvelope = serde_json::from_str(&std::fs::read_to_string(&out).unwrap()).unwrap();
    let digest: [u8; 32] = Sha256::digest(raw.body.get().as_bytes()).into();
    assert_eq!(raw.sha256, hex(&digest));
}

fn hex(bytes: &[u8; 32]) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[test]
fn catalog_restore_rebuilds_from_the_control_plane_and_keeps_a_backup() {
    let mut world = World::new(
        "restore",
        &chunk_document("single", "4MiB"),
        &[("s3drive/data/a", 4096)],
    );
    world.close_and_drop();
    let target = world.context.data_dir.join("restored/catalog.db");
    let args = CatalogCommand::Restore {
        name: "prod".to_owned(),
        from: None,
        from_bucket: true,
        into: Some(target.clone()),
        dry_run: true,
        force: false,
    };
    let dry = run_report_with(
        &world.context,
        PoolCommand::Catalog(args),
        world.adapters.as_ref(),
    )
    .unwrap();
    assert!(dry.text.contains("dry run"), "{}", dry.text);
    assert!(!target.exists(), "dry run writes nothing");

    let args = CatalogCommand::Restore {
        name: "prod".to_owned(),
        from: None,
        from_bucket: true,
        into: Some(target.clone()),
        dry_run: false,
        force: false,
    };
    let report = run_report_with(
        &world.context,
        PoolCommand::Catalog(args),
        world.adapters.as_ref(),
    )
    .unwrap();
    assert!(report.text.contains("restored:"), "{}", report.text);
    assert!(target.is_file());
    let catalog = s3drive_catalog::federation::PoolCatalog::open(
        &target,
        s3drive_catalog::federation::PoolMeta {
            name: "prod".to_owned(),
            format_version: 3,
        },
        NOW,
    )
    .unwrap();
    let files: i64 = catalog
        .read(|conn| {
            Ok::<_, s3drive_catalog::federation::FederationError>(conn.query_row(
                "SELECT COUNT(*) FROM chunk_files WHERE state = 'live'",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(files, 1, "the restored catalog holds the live file");
    drop(catalog);

    // restore again onto the existing target without --force is a plain refusal
    let args = CatalogCommand::Restore {
        name: "prod".to_owned(),
        from: None,
        from_bucket: true,
        into: Some(target.clone()),
        dry_run: false,
        force: false,
    };
    let error = run_report_with(
        &world.context,
        PoolCommand::Catalog(args),
        world.adapters.as_ref(),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 1, "{error}");
    assert!(error.to_string().contains("--force"), "{error}");

    // with --force the old file is kept as .bak
    let args = CatalogCommand::Restore {
        name: "prod".to_owned(),
        from: None,
        from_bucket: true,
        into: Some(target.clone()),
        dry_run: false,
        force: true,
    };
    let forced = run_report_with(
        &world.context,
        PoolCommand::Catalog(args),
        world.adapters.as_ref(),
    )
    .unwrap();
    assert!(forced.text.contains("kept at"), "{}", forced.text);
    assert!(target.with_file_name("catalog.db.bak").is_file());
}

#[test]
fn catalog_restore_refuses_a_local_envelope_file_by_name() {
    let fixture = Fixture::new("restore-local");
    let context = fixture.document(&pool_document());
    let error = run_report(
        &context,
        PoolCommand::Catalog(CatalogCommand::Restore {
            name: "prod".to_owned(),
            from: Some(fixture.dir.join("snap.json")),
            from_bucket: false,
            into: None,
            dry_run: false,
            force: false,
        }),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 26, "{error}");
    assert!(error.to_string().contains("--from-bucket"), "{error}");
}

// ---------------------------------------------------------------------------
// create
// ---------------------------------------------------------------------------

#[test]
fn create_writes_chunk_flags_and_a_fresh_v3_catalog() {
    let fixture = Fixture::new("create-chunks");
    let context = fixture.document(EMPTY_DOCUMENT);
    let report = run_report(
        &context,
        PoolCommand::Create(Box::new(super::command::CreateArgs {
            name: "prod".to_owned(),
            drive_letter: "S:".to_owned(),
            consistency: "exclusive".to_owned(),
            control_member: None,
            chunk_size: Some("8MiB".to_owned()),
            protection: "single".to_owned(),
            dedup: "pool".to_owned(),
            member: NewMember {
                failure_domain: Some("named:one".to_owned()),
                ..new_member("aws")
            },
        })),
    )
    .unwrap();
    assert!(
        report.text.contains("fresh chunk catalog"),
        "{}",
        report.text
    );
    let written = fixture.text();
    assert!(written.contains("chunk_size = \"8388608B\""), "{written}");
    assert!(written.contains("dedup = \"pool\""), "{written}");

    let path = context.catalog_path("prod");
    assert!(path.is_file(), "create writes the fresh v3 catalog");
    let catalog = s3drive_catalog::federation::PoolCatalog::open(
        &path,
        s3drive_catalog::federation::PoolMeta {
            name: "prod".to_owned(),
            format_version: 3,
        },
        NOW,
    )
    .unwrap();
    assert_eq!(catalog.schema_version(), 3);
    let state = catalog.pool_state().unwrap();
    assert_eq!(state.name, "prod");
    assert_eq!(state.format_version, 3);
    assert_eq!(catalog.members().unwrap().len(), 1);
}

#[test]
fn create_refuses_a_protection_the_domains_cannot_place() {
    let fixture = Fixture::new("create-domains");
    let context = fixture.document(EMPTY_DOCUMENT);
    let error = run_report(
        &context,
        PoolCommand::Create(Box::new(super::command::CreateArgs {
            name: "prod".to_owned(),
            drive_letter: "S:".to_owned(),
            consistency: "exclusive".to_owned(),
            control_member: None,
            chunk_size: None,
            protection: "mirror-2".to_owned(),
            dedup: "off".to_owned(),
            member: new_member("aws"),
        })),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 26, "{error}");
    assert!(error.to_string().contains("domain"), "{error}");
    assert_eq!(fixture.text(), EMPTY_DOCUMENT, "nothing was written");
    assert!(!context.catalog_path("prod").exists());
}

#[test]
fn create_refuses_an_unknown_chunk_size_by_key() {
    let fixture = Fixture::new("create-size");
    let context = fixture.document(EMPTY_DOCUMENT);
    let error = run_report(
        &context,
        PoolCommand::Create(Box::new(super::command::CreateArgs {
            name: "prod".to_owned(),
            drive_letter: "S:".to_owned(),
            consistency: "exclusive".to_owned(),
            control_member: None,
            chunk_size: Some("5MiB".to_owned()),
            protection: "single".to_owned(),
            dedup: "off".to_owned(),
            member: new_member("aws"),
        })),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 20, "{error}");
    assert!(
        error.to_string().contains("pool.chunks.chunk_size"),
        "{error}"
    );
}

// ---------------------------------------------------------------------------
// every verb runs on the chunk model
// ---------------------------------------------------------------------------

/// The store verbs converted in this step reach the real chunk assembly; the
/// ones still on the old path keep their explicit 26 refusal.
#[test]
fn converted_verbs_reach_the_chunk_assembly_others_stay_pending() {
    let fixture = Fixture::new("pending");
    let context = fixture.document(&pool_document());
    let commands = vec![
        PoolCommand::Verify(super::command::VerifyArgs {
            name: "prod".to_owned(),
            deep: false,
            sample: None,
            chunk: None,
            member: None,
            json: false,
        }),
        PoolCommand::Gc(super::command::GcArgs {
            name: "prod".to_owned(),
            dry_run: true,
            grace: None,
            max_bytes: None,
            json: false,
        }),
        PoolCommand::Migrate(super::command::MigrateArgs {
            name: "prod".to_owned(),
            dry_run: true,
            max_bytes: None,
            resume: false,
        }),
        PoolCommand::Rebalance(super::command::RebalanceArgs {
            name: "prod".to_owned(),
            dry_run: true,
            resume: false,
            max_bytes: None,
            max_moves: None,
            max_bandwidth: None,
            max_concurrency: None,
        }),
        PoolCommand::Repair(super::command::RepairArgs {
            name: "prod".to_owned(),
            dry_run: true,
            chunk: None,
            max_bytes: None,
            max_moves: None,
            max_bandwidth: None,
            max_concurrency: None,
            json: false,
        }),
    ];
    for command in commands {
        let error = run_report(&context, command).unwrap_err();
        let text = error.to_string();
        assert!(
            !text.contains("has not been converted to the chunk storage model"),
            "a converted verb fell back to the removed pending refusal: {text}"
        );
        assert!(
            text.contains("control member")
                || text.contains("sealed")
                || text.contains("pool catalog"),
            "the verb did not reach the chunk assembly's real precondition: {text}"
        );
    }
    let pending = vec![
        PoolCommand::Import(super::command::ImportArgs {
            pool: "prod".to_owned(),
            member: "r2".to_owned(),
            prefix: None,
            remove_source: false,
            dry_run: true,
            json: false,
        }),
        PoolCommand::RebuildIndex(super::command::RebuildIndexArgs {
            name: "prod".to_owned(),
        }),
        PoolCommand::Analytics {
            name: Some("prod".to_owned()),
            days: 7,
            json: false,
        },
        PoolCommand::Snapshot(super::command::SnapshotCommand::List(
            super::command::SnapshotListArgs {
                pool: "prod".to_owned(),
                json: false,
            },
        )),
        PoolCommand::Member(super::command::MemberCommand::Detach(
            super::command::DetachArgs {
                pool: "prod".to_owned(),
                id: "aws".to_owned(),
            },
        )),
    ];
    for command in pending {
        let error = run_report(&context, command).unwrap_err();
        assert_eq!(error.exit_code(), 26, "{error}");
        assert!(error.to_string().contains("nothing was changed"), "{error}");
    }
}

// ---------------------------------------------------------------------------
// tree / names / codes
// ---------------------------------------------------------------------------

/// Nothing in this tree resolves a mount: `pool status` on a document with no
/// pool says so and exits 1, and a name that is not the document's is refused.
#[test]
fn a_name_the_document_does_not_hold_is_refused() {
    let fixture = Fixture::new("names");
    let context = fixture.document(&pool_document());
    let error = run_report(
        &context,
        PoolCommand::Status {
            name: Some("archive".to_owned()),
            json: false,
            verbose: false,
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("prod"), "{error}");
    assert!(error.to_string().contains("archive"), "{error}");

    let bare = Fixture::new("names-bare");
    let context = bare.document(EMPTY_DOCUMENT);
    let error = run_report(
        &context,
        PoolCommand::Members {
            name: None,
            json: false,
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("no [pool] table"), "{error}");
}

/// The path a test writes to must be the one the verbs read.
#[test]
fn the_catalog_path_is_under_the_data_directory() {
    let context = Context {
        config_path: PathBuf::from("c.toml"),
        data_dir: PathBuf::from("d:/data"),
        now_ms: NOW,
    };
    assert_eq!(
        context.catalog_path("prod"),
        Path::new("d:/data")
            .join("pools")
            .join("prod")
            .join("catalog.db")
    );
}

/// Every refusal code is its own and none collides with an older outcome.
#[test]
fn the_pool_codes_are_their_own() {
    let mut seen = std::collections::HashSet::new();
    for code in [
        super::error::EXIT_POOL_DOCUMENT,
        super::error::EXIT_MEMBER_UNREACHABLE,
        super::error::EXIT_REFUSED_CAPACITY,
        super::error::EXIT_MEMBER_HOLDS_LOCATIONS,
        super::error::EXIT_CATALOG_DISAGREES,
        super::error::EXIT_INTEGRITY,
        super::error::EXIT_CHUNK_REFUSAL,
    ] {
        assert!(seen.insert(code), "{code} is claimed twice");
        assert!(
            ![
                crate::EXIT_FAILURE,
                crate::EXIT_ENGINE_NOT_LINKED,
                crate::EXIT_INCOMPLETE_STEPS,
                crate::probe::EXIT_PROFILE_UNPROVEN,
                2,
                0,
            ]
            .contains(&code),
            "{code} collides with an older outcome"
        );
    }
    for (error, code) in [
        (PoolError::Document("d".to_owned()), 20),
        (PoolError::MemberUnreachable("m".to_owned()), 21),
        (PoolError::RefusedForCapacity("c".to_owned()), 22),
        (PoolError::MemberHoldsLocations("l".to_owned()), 23),
        (PoolError::CatalogDisagrees("j".to_owned()), 24),
        (PoolError::Integrity("i".to_owned()), 25),
        (PoolError::ChunkRefusal("r".to_owned()), 26),
    ] {
        assert_eq!(error.exit_code(), code);
        assert_eq!(crate::error::CliError::from(error).exit_code(), code);
    }
}

#[allow(dead_code)]
fn unused_cli_error() -> CliError {
    CliError::integrity("probe")
}
