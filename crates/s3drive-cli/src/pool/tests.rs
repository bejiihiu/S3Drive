//! The `pool` verbs against a fixture document and a fixture catalog: no mount,
//! no network.
//!
//! The catalog is built the way a real one is, in `fixtures`: a snapshot document
//! the crate itself wrote, restored into a scratch data directory.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};

use s3drive_catalog::federation::snapshot::SnapshotDoc;

use super::catalog::Catalog;
use super::command::{CatalogCommand, PoolCommand};
use super::fixtures::*;
use super::{Context, PoolError, run_report};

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
// status
// ---------------------------------------------------------------------------

#[test]
fn status_without_a_catalog_prints_words_not_zeroes() {
    let fixture = Fixture::new("status-bare");
    let context = fixture.document(&pool_document());
    let text = status(&context, false, false);
    assert!(text.contains("not created yet"), "{text}");
    assert!(text.contains("total 200.0 GiB"), "{text}");
    assert!(text.contains("not measured"), "{text}");
    assert!(
        text.contains("used not measured") || text.contains("not measured"),
        "{text}"
    );
    assert!(
        !text.contains("0 B"),
        "a zero would read as a measurement: {text}"
    );
}

#[test]
fn status_reports_every_member_and_the_pool_formula() {
    let fixture = Fixture::new("status-full");
    let context = fixture.document(&pool_document());
    seed_catalog(&context, &fixture_doc());
    let text = status(&context, false, true);
    // the members, with the health and lifecycle the catalog recorded
    assert!(text.contains("aws"), "{text}");
    assert!(text.contains("healthy/attached"), "{text}");
    assert!(text.contains("degraded/attached"), "{text}");
    // the pool numbers, with the formula that produced them
    assert!(
        text.contains("total 200.0 GiB (quota mode: the sum of the members' capacity_limit)"),
        "{text}"
    );
    assert!(
        text.contains("computed as total - max(indexed, reported) - reserved - reserve"),
        "{text}"
    );
    assert!(text.contains("confidence"), "{text}");
    // the journal: one open row of two, seq 7
    assert!(text.contains("1 open row of 2 (seq 7)"), "{text}");
    // b.bin promised two copies and holds one
    assert!(
        text.contains("1 object holds fewer copies than promised"),
        "{text}"
    );
    // 3 MiB in, 4 MiB held (a.bin twice, b.bin once)
    assert!(
        text.contains("used 4.0 MiB"),
        "the pool sums what every member holds: {text}"
    );
}

#[test]
fn status_json_carries_the_schema_and_the_source() {
    let fixture = Fixture::new("status-json");
    let context = fixture.document(&pool_document());
    seed_catalog(&context, &fixture_doc());

    let text = status(&context, true, false);
    let json: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(json["schema"], 1);
    assert_eq!(json["pool"]["name"], "prod");
    assert_eq!(json["pool"]["drive_letter"], "S:");
    assert_eq!(json["capacity"]["mode"], "quota");
    assert_eq!(json["capacity"]["total"], 200 * GIB);
    assert_eq!(json["capacity"]["confidence"], "indexed");
    assert!(
        json["capacity"]["computed"]
            .as_str()
            .unwrap()
            .contains("total")
    );
    assert_eq!(json["journal"]["open"], 1);
    assert_eq!(json["journal"]["rows"], 2);
    assert_eq!(json["replication"]["objects"], 1);
    assert_eq!(json["replication"]["bytes"], 2 << 20);
    let members = json["members"].as_array().unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(members[0]["id"], "aws");
    assert_eq!(members[0]["health"], "healthy");
    assert_eq!(members[0]["lifecycle"], "attached");
    assert_eq!(members[0]["used"], 3 << 20, "a.bin + b.bin on aws");
    assert_eq!(members[1]["used"], 1 << 20, "a.bin only on r2");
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
// members
// ---------------------------------------------------------------------------

#[test]
fn members_join_the_document_with_the_catalog() {
    let fixture = Fixture::new("members");
    let context = fixture.document(&pool_document());
    seed_catalog(&context, &fixture_doc());

    let report = run_report(
        &context,
        PoolCommand::Members {
            name: Some("prod".to_owned()),
            json: false,
        },
    )
    .unwrap();
    let text = report.text;
    assert!(text.contains("2 members"), "{text}");
    assert!(text.contains("healthy/attached"), "{text}");
    assert!(
        text.contains("holds 2 copies"),
        "a.bin on aws and r2: {text}"
    );
    assert!(
        text.contains("keys missing at"),
        "no sealed file in the fixture: {text}"
    );

    let json: serde_json::Value = serde_json::from_str(
        &run_report(
            &context,
            PoolCommand::Members {
                name: None,
                json: true,
            },
        )
        .unwrap()
        .text,
    )
    .unwrap();
    assert_eq!(json["schema"], 1);
    let members = json["members"].as_array().unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(members[0]["documented"], true);
    assert_eq!(members[0]["copies"], 2);
    assert_eq!(members[1]["copies"], 1);
}

// ---------------------------------------------------------------------------
// capacity
// ---------------------------------------------------------------------------

#[test]
fn capacity_shows_the_four_numbers_per_member_and_for_the_pool() {
    let fixture = Fixture::new("capacity");
    let context = fixture.document(&pool_document());
    seed_catalog(&context, &fixture_doc());

    let report = run_report(
        &context,
        PoolCommand::Capacity {
            name: None,
            refresh: false,
            json: false,
        },
    )
    .unwrap();
    let text = report.text;
    assert!(text.contains("total:    200.0 GiB"), "{text}");
    assert!(
        text.contains("used:     4.0 MiB"),
        "the pool sums what every member holds: {text}"
    );
    assert!(text.contains("free:     "), "{text}");
    assert!(text.contains("our admission budget"), "{text}");
    assert!(
        text.contains("computed: total - max(indexed, reported)"),
        "{text}"
    );
    assert!(text.contains("total 100.0 GiB  used"), "{text}");

    let json: serde_json::Value = serde_json::from_str(
        &run_report(
            &context,
            PoolCommand::Capacity {
                name: None,
                refresh: false,
                json: true,
            },
        )
        .unwrap()
        .text,
    )
    .unwrap();
    assert_eq!(json["schema"], 1);
    assert_eq!(json["pool_total"], 200 * GIB);
    assert_eq!(json["members"][0]["limit"], 100 * GIB);
    assert_eq!(json["members"][0]["free"], 100 * GIB - 3 * (1 << 20));
}

/// The printed total for each mode before a catalog exists: the document's own
/// number where the mode states one, and words where it does not.
#[test]
fn a_virtual_pool_states_its_limit_before_it_is_measured() {
    let fixture = Fixture::new("capacity-modes");
    let capacity = |document: &str| {
        let context = fixture.document(document);
        run_report(
            &context,
            PoolCommand::Capacity {
                name: None,
                refresh: false,
                json: false,
            },
        )
        .unwrap()
        .text
    };

    // virtual: the operator's limit is the total, measured or not
    let virtual_doc = pool_document().replace(
        "capacity = { mode = \"quota\" }",
        "capacity = { mode = \"virtual\", limit = \"150GiB\" }",
    );
    let text = capacity(&virtual_doc);
    assert!(text.contains("total:    150.0 GiB"), "{text}");
    assert!(
        text.contains("virtual mode: total is the limit the operator picked"),
        "{text}"
    );
    assert!(!text.contains("not stated by anything"), "{text}");

    // quota: the sum of what the members declare
    let text = capacity(&pool_document());
    assert!(text.contains("total:    200.0 GiB"), "{text}");
    assert!(!text.contains("not stated by anything"), "{text}");

    // provider: nothing is stated until an endpoint answers, and the line says so
    let provider_doc = pool_document()
        .replace(
            "capacity = { mode = \"quota\" }",
            "capacity = { mode = \"provider\" }",
        )
        .replace("provider = \"s3\"", "provider = \"minio\"")
        .replace("provider = \"r2\"", "provider = \"minio\"");
    let text = capacity(&provider_doc);
    assert!(text.contains("total:    not stated by anything"), "{text}");
    assert!(
        text.contains("the document states no total this mode can read"),
        "{text}"
    );
}

/// `--refresh` cannot ask a provider, and says so instead of printing a fresh
/// number.
#[test]
fn refresh_says_what_it_cannot_do() {
    let fixture = Fixture::new("capacity-refresh");
    let context = fixture.document(&pool_document());
    seed_catalog(&context, &fixture_doc());

    let text = run_report(
        &context,
        PoolCommand::Capacity {
            name: None,
            refresh: true,
            json: false,
        },
    )
    .unwrap()
    .text;
    assert!(text.contains("nothing was refreshed"), "{text}");
    assert!(text.contains("no provider usage API is wired in"), "{text}");
}

/// A provider figure is a report with an age, and the line says how old it is.
#[test]
fn a_provider_figure_is_printed_with_its_age() {
    let fixture = Fixture::new("capacity-reported");
    let context = fixture.document(&pool_document());
    seed_catalog(&context, &fixture_doc());
    let catalog = Catalog::open(&context.catalog_path("prod"))
        .unwrap()
        .unwrap();
    catalog
        .connection()
        .execute(
            "UPDATE capacity SET reported_used = ?1, reported_at_ms = ?2, reported_source = ?3 \
             WHERE member_id = ?4",
            rusqlite::params![
                5 * GIB as i64,
                (NOW - 7_200_000) as i64,
                "cloudwatch",
                "aws"
            ],
        )
        .unwrap();

    let text = run_report(
        &context,
        PoolCommand::Capacity {
            name: None,
            refresh: true,
            json: false,
        },
    )
    .unwrap()
    .text;
    assert!(text.contains("provider 5.0 GiB from cloudwatch"), "{text}");
    assert!(text.contains("2h 0m ago"), "{text}");
    assert!(
        text.contains("our ledger says 3.0 MiB"),
        "the larger figure wins the used side: {text}"
    );
}

/// Provider mode with no provider total has no number to print, and that is a
/// capacity refusal (22), not a zero: the document can describe the mode (MinIO
/// is the one provider that states a total), but the catalog holds no figure,
/// because nothing has asked the provider yet.
#[test]
fn provider_mode_without_a_total_is_exit_22_and_names_the_member() {
    let fixture = Fixture::new("capacity-provider");
    let document = pool_document()
        .replace(
            "capacity = { mode = \"quota\" }",
            "capacity = { mode = \"provider\" }",
        )
        .replace("provider = \"s3\"", "provider = \"minio\"")
        .replace("provider = \"r2\"", "provider = \"minio\"");
    let context = fixture.document(&document);
    seed_catalog(&context, &fixture_doc());

    let error = run_report(
        &context,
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

// ---------------------------------------------------------------------------
// analytics
// ---------------------------------------------------------------------------

#[test]
fn analytics_prints_every_figure_with_its_source_and_calls_cost_a_model() {
    let fixture = Fixture::new("analytics");
    let context = fixture.document(&pool_document());
    seed_catalog(&context, &fixture_doc());

    let text = run_report(
        &context,
        PoolCommand::Analytics {
            name: None,
            days: 7,
            json: false,
        },
    )
    .unwrap()
    .text;
    assert!(text.contains("logical:    3.0 MiB (catalog"), "{text}");
    assert!(text.contains("physical:   4.0 MiB (indexed"), "{text}");
    assert!(
        text.contains("reported:   not stated"),
        "no provider figure in the fixture: {text}"
    );
    assert!(text.contains("objects:    2 live, 2 members"), "{text}");
    assert!(text.contains("pending:    0 multipart uploads"), "{text}");
    assert!(
        text.contains("estimate from stated prices, not a bill"),
        "{text}"
    );

    let json: serde_json::Value = serde_json::from_str(
        &run_report(
            &context,
            PoolCommand::Analytics {
                name: None,
                days: 7,
                json: true,
            },
        )
        .unwrap()
        .text,
    )
    .unwrap();
    assert_eq!(json["schema"], 1);
    assert_eq!(
        json["cost_label"],
        "estimate from stated prices, not a bill"
    );
    assert_eq!(json["analytics"]["objects"], 2);
    assert_eq!(json["analytics"]["logical"]["value"], 3 << 20);
    assert_eq!(json["analytics"]["logical"]["source"], "catalog");
    assert_eq!(json["analytics"]["physical_indexed"]["source"], "indexed");
}

// ---------------------------------------------------------------------------
// catalog snapshot / restore
// ---------------------------------------------------------------------------

#[test]
fn a_snapshot_is_a_document_and_a_restore_rebuilds_the_catalog() {
    let fixture = Fixture::new("snapshot");
    let context = fixture.document(&pool_document());
    seed_catalog(&context, &fixture_doc());
    let out = fixture.dir.join("snap.json");

    let report = run_report(
        &context,
        PoolCommand::Catalog(CatalogCommand::Snapshot {
            name: "prod".to_owned(),
            out: Some(out.clone()),
        }),
    )
    .unwrap();
    assert!(report.text.contains("watermark seq 7"), "{}", report.text);
    assert!(report.text.contains("2 live objects"), "{}", report.text);
    let document = std::fs::read(&out).unwrap();
    let doc: SnapshotDoc = serde_json::from_slice(&document).unwrap();
    assert_eq!(doc.seq, 7);
    assert_eq!(doc.objects.len(), 2);

    // restore into a fresh path and read it back with the same verbs
    let fresh = fixture.dir.join("data/pools/copy/catalog.db");
    run_report(
        &context,
        PoolCommand::Catalog(CatalogCommand::Restore {
            name: "prod".to_owned(),
            from: Some(out),
            from_bucket: false,
            into: Some(fresh.clone()),
            dry_run: false,
            force: false,
        }),
    )
    .unwrap();
    let restored = Catalog::open(&fresh).unwrap().unwrap();
    let facts = restored.facts().unwrap();
    assert_eq!(facts.members.len(), 2);
    assert_eq!(facts.live_objects(), 2);
    assert_eq!(facts.journal_open, 1);
}

/// The target exists, and the journal it holds says something the snapshot does
/// not: that is the one disagreement that gets its own code.
#[test]
fn a_restore_onto_a_diverged_journal_is_exit_24() {
    let fixture = Fixture::new("restore-disagree");
    let context = fixture.document(&pool_document());
    seed_catalog(&context, &fixture_doc());
    let out = fixture.dir.join("snap.json");
    run_report(
        &context,
        PoolCommand::Catalog(CatalogCommand::Snapshot {
            name: "prod".to_owned(),
            out: Some(out.clone()),
        }),
    )
    .unwrap();

    // move the live catalog's row 5 under the snapshot's feet
    let catalog = Catalog::open(&context.catalog_path("prod"))
        .unwrap()
        .unwrap();
    catalog
        .connection()
        .execute(
            "UPDATE journal SET object_key = 'other.bin' WHERE seq = 5",
            [],
        )
        .unwrap();

    let error = run_report(
        &context,
        PoolCommand::Catalog(CatalogCommand::Restore {
            name: "prod".to_owned(),
            from: Some(out),
            from_bucket: false,
            into: None,
            dry_run: false,
            force: false,
        }),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 24, "{error}");
    assert!(error.to_string().contains("seq 5"), "{error}");
}

/// A target that exists and agrees with the snapshot is still in the way: a
/// restore only ever writes a fresh file.
#[test]
fn a_restore_onto_an_agreeing_catalog_is_refused_without_destroying_it() {
    let fixture = Fixture::new("restore-existing");
    let context = fixture.document(&pool_document());
    seed_catalog(&context, &fixture_doc());
    let out = fixture.dir.join("snap.json");
    run_report(
        &context,
        PoolCommand::Catalog(CatalogCommand::Snapshot {
            name: "prod".to_owned(),
            out: Some(out.clone()),
        }),
    )
    .unwrap();

    let error = run_report(
        &context,
        PoolCommand::Catalog(CatalogCommand::Restore {
            name: "prod".to_owned(),
            from: Some(out),
            from_bucket: false,
            into: None,
            dry_run: false,
            force: false,
        }),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 1, "{error}");
    assert!(
        error.to_string().contains("only writes a fresh file"),
        "{error}"
    );
    assert!(
        context.catalog_path("prod").is_file(),
        "the catalog it refused to overwrite is still there"
    );
}

// ---------------------------------------------------------------------------
// the tree
// ---------------------------------------------------------------------------

#[test]
fn the_five_pool_codes_are_theirs_and_nobody_else_s() {
    let mut seen = std::collections::HashSet::new();
    for code in [
        super::error::EXIT_POOL_DOCUMENT,
        super::error::EXIT_MEMBER_UNREACHABLE,
        super::error::EXIT_REFUSED_CAPACITY,
        super::error::EXIT_MEMBER_HOLDS_LOCATIONS,
        super::error::EXIT_CATALOG_DISAGREES,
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
    ] {
        assert_eq!(error.exit_code(), code);
        assert_eq!(crate::error::CliError::from(error).exit_code(), code);
    }
}

/// A store that cannot be opened is exit 3 — the code for "the machinery is not
/// available on this machine" — and the line says which member and which file.
/// (What the verbs *do* over a working fleet is covered in `store_tests`.)
#[test]
fn a_store_that_cannot_be_opened_is_exit_3() {
    let fixture = Fixture::new("store");
    let context = fixture.document(
        "\
[pool]
name = \"prod\"
capacity = { mode = \"quota\" }

[pool.metadata]
member = \"aws\"

[[pool.members]]
id = \"aws\"
provider = \"s3\"
endpoint = \"https://aws.example.com\"
bucket = \"assets\"
capacity_limit = \"10GiB\"
use_installer_credentials = true
credentials_file = \"C:/nowhere/aws.dpapi\"

[pool.members.capabilities]
conditional_writes = \"confirmed\"
",
    );
    let report = run_report(
        &context,
        PoolCommand::Verify(super::command::VerifyArgs {
            name: "prod".to_owned(),
            member: None,
            sample: None,
            full: true,
            deep: false,
            json: false,
        }),
    )
    .unwrap();
    assert_eq!(report.outcome.code(), crate::EXIT_ENGINE_NOT_LINKED);
    assert!(
        report
            .text
            .contains("pool member \"aws\" reads its keys from"),
        "the refusal names the member and the file: {}",
        report.text
    );
    assert!(report.text.contains("nowhere"), "{}", report.text);
    assert!(
        !report.text.contains("not wired into this build"),
        "the verb runs now: {}",
        report.text
    );
}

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
