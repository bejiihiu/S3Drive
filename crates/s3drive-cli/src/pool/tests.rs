//! The `pool` verbs against a fixture document and a fixture catalog: no mount,
//! no network.
//!
//! The catalog is built the way a real one is: a snapshot document, restored by
//! the crate that owns the format. That keeps the tests honest about the schema
//! (a rename breaks the compile here) and means every verb reads a catalog a
//! mount could have written.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};

use s3drive_catalog::federation::model::{
    JournalOp, JournalRow, JournalState, LocationRole, LocationRow, LocationState, MemberRow,
    ObjectOrigin, ObjectRow, ObjectState,
};
use s3drive_catalog::federation::schema::FORMAT_VERSION;
use s3drive_catalog::federation::snapshot::{
    RestoreCheck, SnapshotDoc, SnapshotObject, snapshot_restore,
};
use s3drive_provider_s3::probe::{ProbeCheck, ProbeReport, ProbeRequest, ProbeState};

use super::catalog::Catalog;
use super::command::{
    CatalogCommand, CreateArgs, MemberArgs, MemberCommand, NewMember, PoolCommand, ProbeArgs,
    UpdateArgs,
};
use super::{Context, PoolError, run_report};

const NOW: u64 = 1_700_000_000_000;
const GIB: u64 = 1 << 30;

/// A scratch document plus a scratch data directory, both under one guard.
struct Fixture {
    dir: s3drive_testkit::TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        Self {
            dir: s3drive_testkit::TestDir::new(&format!("cli-pool-{tag}")),
        }
    }

    /// Write the document and answer with a context for it.
    fn document(&self, text: &str) -> Context {
        let path = self.dir.join("config.toml");
        std::fs::write(&path, text).unwrap();
        self.context()
    }

    fn context(&self) -> Context {
        Context {
            config_path: self.dir.join("config.toml"),
            data_dir: self.dir.join("data"),
            now_ms: NOW,
        }
    }

    fn text(&self) -> String {
        std::fs::read_to_string(self.dir.join("config.toml")).unwrap()
    }
}

// ---------------------------------------------------------------------------
// the fixture catalog
// ---------------------------------------------------------------------------

fn member_row(id: &str, health: &str, lifecycle: &str, limit: Option<u64>) -> MemberRow {
    MemberRow {
        id: id.to_owned(),
        provider: if id == "r2" { "r2" } else { "s3" }.to_owned(),
        endpoint: format!("https://{id}.example.com"),
        region: "auto".to_owned(),
        bucket: format!("{id}-bucket"),
        prefix: String::new(),
        mode: "managed".to_owned(),
        weight: 1,
        capacity_limit: limit,
        failure_domain: format!("provider:{id}"),
        health: health.to_owned(),
        lifecycle: lifecycle.to_owned(),
        health_at_ms: Some(NOW - 3_600_000),
        added_at_ms: NOW - 86_400_000,
        detached_at_ms: None,
    }
}

fn object(key: &str, size: u64, expected: u8) -> ObjectRow {
    ObjectRow {
        key: key.to_owned(),
        size,
        version: 1,
        checksum: None,
        content_type: None,
        created_at_ms: NOW - 1_000,
        modified_at_ms: NOW - 1_000,
        state: ObjectState::Live,
        deleted_at_ms: None,
        copies_expected: expected,
        origin: ObjectOrigin::Created,
    }
}

fn location(key: &str, member: &str, size: u64, state: LocationState) -> LocationRow {
    LocationRow {
        object_key: key.to_owned(),
        member_id: member.to_owned(),
        physical_key: format!("{member}/{key}"),
        key_digest: None,
        endpoint_fingerprint: None,
        member_etag: Some("etag".to_owned()),
        member_size: Some(size),
        role: LocationRole::Primary,
        state,
        verified_at_ms: None,
        written_at_ms: NOW - 1_000,
    }
}

fn journal(seq: u64, state: JournalState) -> JournalRow {
    JournalRow {
        seq,
        op: JournalOp::Move,
        object_key: "a.bin".to_owned(),
        src_member: Some("aws".to_owned()),
        dst_member: Some("r2".to_owned()),
        src_physical: Some("aws/a.bin".to_owned()),
        dst_physical: Some("r2/a.bin".to_owned()),
        expected_version: Some(1),
        bytes: Some(1 << 20),
        checksum: None,
        state,
        attempts: 0,
        created_at_ms: NOW - 60_000,
        touched_at_ms: NOW - 60_000,
        detail: None,
    }
}

/// Two members, one healthy object with two copies, one object missing its
/// replica, and one open journal row.
fn fixture_doc() -> SnapshotDoc {
    SnapshotDoc {
        format_version: FORMAT_VERSION,
        epoch: "epoch-1".to_owned(),
        pool: "prod".to_owned(),
        membership_epoch: 3,
        seq: 7,
        members: vec![
            member_row("aws", "healthy", "attached", Some(100 * GIB)),
            member_row("r2", "degraded", "attached", Some(100 * GIB)),
        ],
        objects: vec![
            SnapshotObject {
                object: object("a.bin", 1 << 20, 2),
                locations: vec![
                    location("a.bin", "aws", 1 << 20, LocationState::Present),
                    location("a.bin", "r2", 1 << 20, LocationState::Present),
                ],
            },
            SnapshotObject {
                object: object("b.bin", 2 << 20, 2),
                locations: vec![location("b.bin", "aws", 2 << 20, LocationState::Missing)],
            },
        ],
        journal: vec![
            journal(5, JournalState::Committed),
            journal(7, JournalState::Pending),
        ],
    }
}

/// Restore `doc` into the catalog path the context would use.
fn seed_catalog(context: &Context, doc: &SnapshotDoc) {
    let path = context.catalog_path(&doc.pool);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    let json = serde_json::to_vec(doc).unwrap();
    snapshot_restore(&path, json.as_slice(), &RestoreCheck::bare(), NOW).unwrap();
}

/// The document every read verb is run against.
fn pool_document() -> String {
    "\
# my own machine
[global]
log_level = \"info\"

[mounts.work]
endpoint = \"https://s3.example.com\"
bucket = \"assets\"
drive_letter = \"W:\"
namespace = \"native\"

# the pool this machine federates
[pool]
name = \"prod\"
drive_letter = \"S:\"
consistency = \"exclusive\"
capacity = { mode = \"quota\" }

[pool.metadata]
member = \"aws\"

[[pool.members]]
id = \"aws\"
provider = \"s3\"
endpoint = \"https://aws.example.com\"
bucket = \"aws-bucket\"
capacity_limit = \"100GiB\"
use_installer_credentials = false
cost = { storage_per_gib_month = 0.023, currency = \"USD\" }

[pool.members.capabilities]
conditional_writes = \"confirmed\"

[[pool.members]]
id = \"r2\"
provider = \"r2\"
endpoint = \"https://r2.example.com\"
bucket = \"r2-bucket\"
capacity_limit = \"100GiB\"
use_installer_credentials = false
cost = { storage_per_gib_month = 0.015, currency = \"USD\" }
"
    .to_owned()
}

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
// the document half
// ---------------------------------------------------------------------------

const EMPTY_DOCUMENT: &str = "\
# the machine's own document
[global]
log_level = \"info\"

# where the working bucket was mounted
[mounts.work]
endpoint = \"https://s3.example.com\"
bucket = \"assets\"
drive_letter = \"W:\"
namespace = \"native\"
";

fn new_member(id: &str) -> NewMember {
    NewMember {
        id: id.to_owned(),
        provider: "s3".to_owned(),
        endpoint: "https://s3.example.com".to_owned(),
        bucket: "assets".to_owned(),
        prefix: String::new(),
        region: "auto".to_owned(),
        mode: "managed".to_owned(),
        capacity_limit: None,
        weight: 1,
        failure_domain: None,
        allow_insecure: false,
        allow_private_addresses: false,
        conditional_writes: "confirmed".to_owned(),
    }
}

#[test]
fn create_writes_a_valid_pool_and_keeps_the_rest_of_the_document() {
    let fixture = Fixture::new("create");
    let context = fixture.document(EMPTY_DOCUMENT);

    let report = run_report(
        &context,
        PoolCommand::Create(Box::new(CreateArgs {
            name: "prod".to_owned(),
            drive_letter: "S:".to_owned(),
            consistency: "exclusive".to_owned(),
            control_member: None,
            member: new_member("aws"),
        })),
    )
    .unwrap();
    assert!(report.text.contains("previous file is"), "{}", report.text);

    let written = fixture.text();
    assert!(
        written.contains("# the machine's own document"),
        "{written}"
    );
    assert!(
        written.contains("# where the working bucket was mounted"),
        "{written}"
    );
    assert!(written.contains("[pool]"), "{written}");
    // the previous file is next to it, byte for byte
    let backup = std::fs::read_to_string(fixture.dir.join("config.toml.bak")).unwrap();
    assert_eq!(backup, EMPTY_DOCUMENT);

    let parsed = s3drive_config::Config::from_toml_str(&written).unwrap();
    let pool = parsed.pool.unwrap();
    assert_eq!(pool.name, "prod");
    assert_eq!(
        pool.metadata.member, "aws",
        "the control member defaults to the first"
    );
    assert_eq!(pool.members.len(), 1);
    assert_eq!(parsed.mounts["work"].bucket, "assets");

    // and a second create is refused, not merged
    let error = run_report(
        &context,
        PoolCommand::Create(Box::new(CreateArgs {
            name: "other".to_owned(),
            drive_letter: "T:".to_owned(),
            consistency: "exclusive".to_owned(),
            control_member: None,
            member: new_member("r2"),
        })),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("already holds the pool"),
        "{error}"
    );
}

#[test]
fn an_optimistic_pool_is_refused_by_its_key() {
    let fixture = Fixture::new("create-optimistic");
    let context = fixture.document(EMPTY_DOCUMENT);
    let error = run_report(
        &context,
        PoolCommand::Create(Box::new(CreateArgs {
            name: "prod".to_owned(),
            drive_letter: "S:".to_owned(),
            consistency: "optimistic".to_owned(),
            control_member: None,
            member: new_member("aws"),
        })),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 20);
    assert!(error.to_string().contains("pool.consistency"), "{error}");
    assert_eq!(fixture.text(), EMPTY_DOCUMENT, "nothing was written");
}

#[test]
fn member_add_dry_run_touches_nothing_and_write_config_lands_it() {
    let fixture = Fixture::new("member-add");
    let context = fixture.document(&pool_document());
    let args = MemberArgs {
        pool: "prod".to_owned(),
        member: NewMember {
            id: "b2".to_owned(),
            provider: "b2".to_owned(),
            endpoint: "https://b2.example.com".to_owned(),
            bucket: "b2-bucket".to_owned(),
            ..new_member("b2")
        },
        write_config: false,
    };

    let dry = run_report(
        &context,
        PoolCommand::Member(MemberCommand::Add(Box::new(args.clone()))),
    )
    .unwrap()
    .text;
    assert!(dry.contains("nothing was written"), "{dry}");
    assert!(
        dry.contains("[[pool.members]]"),
        "the region it would write: {dry}"
    );
    assert_eq!(fixture.text(), pool_document(), "a dry run writes nothing");

    let written = run_report(
        &context,
        PoolCommand::Member(MemberCommand::Add(Box::new(MemberArgs {
            write_config: true,
            ..args
        }))),
    )
    .unwrap()
    .text;
    assert!(written.contains("+id = \"b2\""), "{written}");

    let parsed = s3drive_config::Config::from_toml_str(&fixture.text()).unwrap();
    let pool = parsed.pool.unwrap();
    assert_eq!(pool.members.len(), 3);
    assert_eq!(pool.members[2].id, "b2");
    // the comment above the pool survived the edit
    assert!(fixture.text().contains("# the pool this machine federates"));
    assert!(fixture.text().contains("# my own machine"));
}

#[test]
fn member_add_refuses_a_duplicate_id_by_its_key() {
    let fixture = Fixture::new("member-dup");
    let context = fixture.document(&pool_document());
    let error = run_report(
        &context,
        PoolCommand::Member(MemberCommand::Add(Box::new(MemberArgs {
            pool: "prod".to_owned(),
            member: new_member("aws"),
            write_config: true,
        }))),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 20);
    assert!(error.to_string().contains("pool.members.aws"), "{error}");
}

#[test]
fn member_update_moves_only_what_it_was_given() {
    let fixture = Fixture::new("member-update");
    let context = fixture.document(&pool_document());
    run_report(
        &context,
        PoolCommand::Member(MemberCommand::Update(Box::new(UpdateArgs {
            pool: "prod".to_owned(),
            id: "r2".to_owned(),
            provider: None,
            endpoint: None,
            bucket: None,
            prefix: None,
            region: None,
            mode: None,
            capacity_limit: Some("250GiB".to_owned()),
            weight: Some(4),
            failure_domain: Some("named:cold".to_owned()),
        }))),
    )
    .unwrap();

    let parsed = s3drive_config::Config::from_toml_str(&fixture.text()).unwrap();
    let r2 = &parsed.pool.unwrap().members[1];
    assert_eq!(r2.id, "r2");
    assert_eq!(r2.bucket, "r2-bucket", "untouched");
    assert_eq!(r2.weight, 4);
    assert_eq!(
        r2.capacity_limit.map(s3drive_config::ByteSize::as_bytes),
        Some(250 * GIB)
    );
    assert_eq!(
        r2.failure_domain.as_ref().map(|domain| domain.key()),
        Some("named:cold".to_owned())
    );
}

/// Removal is refused on the catalog's facts, not the document's opinion.
#[test]
fn removing_a_member_that_holds_copies_is_exit_23() {
    let fixture = Fixture::new("member-remove-held");
    let context = fixture.document(&pool_document());
    seed_catalog(&context, &fixture_doc());

    let error = run_report(
        &context,
        PoolCommand::Member(MemberCommand::Remove {
            pool: "prod".to_owned(),
            id: "r2".to_owned(),
        }),
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 23);
    assert!(error.to_string().contains("still holds 1 copy"), "{error}");
    assert!(error.to_string().contains("drain"), "{error}");
    assert_eq!(
        fixture.text(),
        pool_document(),
        "the document was left alone"
    );
}

#[test]
fn removing_a_member_with_no_copies_rewrites_the_document() {
    let fixture = Fixture::new("member-remove-free");
    let context = fixture.document(&pool_document());
    seed_catalog(&context, &fixture_doc());

    // b2 is in the document and holds nothing in the catalog
    run_report(
        &context,
        PoolCommand::Member(MemberCommand::Add(Box::new(MemberArgs {
            pool: "prod".to_owned(),
            member: NewMember {
                id: "b2".to_owned(),
                provider: "b2".to_owned(),
                endpoint: "https://b2.example.com".to_owned(),
                bucket: "b2-bucket".to_owned(),
                ..new_member("b2")
            },
            write_config: true,
        }))),
    )
    .unwrap();

    let report = run_report(
        &context,
        PoolCommand::Member(MemberCommand::Remove {
            pool: "prod".to_owned(),
            id: "b2".to_owned(),
        }),
    )
    .unwrap();
    assert!(report.text.contains("b2"), "{}", report.text);
    let parsed = s3drive_config::Config::from_toml_str(&fixture.text()).unwrap();
    assert_eq!(parsed.pool.unwrap().members.len(), 2);
}

/// The control member cannot be dropped while the pool still needs one.
#[test]
fn removing_the_only_control_member_is_refused_by_its_key() {
    let fixture = Fixture::new("member-remove-control");
    let context = fixture.document(&pool_document());
    let error = run_report(
        &context,
        PoolCommand::Member(MemberCommand::Remove {
            pool: "prod".to_owned(),
            id: "aws".to_owned(),
        }),
    )
    .unwrap_err();
    // no catalog here, so removal is allowed to try -- and the table refuses it
    assert_eq!(error.exit_code(), 20, "{error}");
    assert!(
        error.to_string().contains("pool.metadata.member") || error.to_string().contains("members"),
        "the key that has to change: {error}"
    );
}

#[test]
fn member_add_seals_the_keys_it_is_given_and_never_prints_them() {
    let fixture = Fixture::new("member-keys");
    let context = fixture.document(&pool_document());
    let keys = s3drive_credentials::Keys::new("AKIAEXAMPLEKEY", "top-secret-value");
    let sealed = super::member::add(
        &context,
        &MemberArgs {
            pool: "prod".to_owned(),
            member: NewMember {
                id: "b2".to_owned(),
                provider: "b2".to_owned(),
                endpoint: "https://b2.example.com".to_owned(),
                bucket: "b2-bucket".to_owned(),
                ..new_member("b2")
            },
            write_config: true,
        },
        Some(keys),
    )
    .unwrap();
    assert!(
        sealed.text.contains("sealed this member's keys"),
        "{}",
        sealed.text
    );
    assert!(
        !sealed.text.contains("top-secret-value"),
        "a secret in a report: {}",
        sealed.text
    );

    let path = s3drive_credentials::member_file_path(&context.data_dir, "b2").unwrap();
    let read =
        s3drive_credentials::read_member_file(&path, "b2", "https://b2.example.com").unwrap();
    assert_eq!(read.access_key(), "AKIAEXAMPLEKEY");
    let document = s3drive_config::Config::from_toml_str(&fixture.text()).unwrap();
    let member = document
        .pool
        .unwrap()
        .members
        .into_iter()
        .find(|member| member.id == "b2")
        .unwrap();
    assert_eq!(member.credentials_file.as_deref(), Some(path.as_path()));
}

// ---------------------------------------------------------------------------
// probe
// ---------------------------------------------------------------------------

fn measured(request: &ProbeRequest) -> Result<ProbeReport, String> {
    Ok(ProbeReport {
        endpoint: request.endpoint.clone(),
        bucket: request.bucket.clone(),
        prefix: request.prefix.clone(),
        conditional_writes: ProbeState::Confirmed,
        conditional_complete: ProbeState::Confirmed,
        multipart: ProbeState::Confirmed,
        checksums: Vec::new(),
        path_style: true,
        range_reads: true,
        checks: vec![ProbeCheck {
            step: "conditional create",
            outcome: s3drive_provider_s3::probe::Outcome::Passed,
            detail: "412 PreconditionFailed".to_owned(),
        }],
    })
}

#[test]
fn probe_records_what_a_member_answered() {
    let fixture = Fixture::new("probe-ok");
    let context = fixture.document(&pool_document());
    let report = super::member::probe(
        &context,
        &ProbeArgs {
            pool: "prod".to_owned(),
            id: Some("aws".to_owned()),
        },
        &measured,
    )
    .unwrap();
    assert!(
        report.text.contains("conditional writes confirmed"),
        "{}",
        report.text
    );
    let document = s3drive_config::Config::from_toml_str(&fixture.text()).unwrap();
    let member = &document.pool.unwrap().members[0];
    assert_eq!(
        member.capabilities.conditional_writes,
        s3drive_config::CapabilityState::Confirmed
    );
}

/// A member that does not answer leaves the document alone and exits 21.
#[test]
fn a_member_that_does_not_answer_is_exit_21() {
    let fixture = Fixture::new("probe-down");
    let context = fixture.document(&pool_document());
    let down = |_: &ProbeRequest| Err("connection refused".to_owned());
    let report = super::member::probe(
        &context,
        &ProbeArgs {
            pool: "prod".to_owned(),
            id: None,
        },
        &down,
    )
    .unwrap();
    assert_eq!(report.outcome.code(), 21);
    assert!(
        report.text.contains("connection refused"),
        "{}",
        report.text
    );
    assert!(
        report.text.contains("nothing was measured"),
        "{}",
        report.text
    );
    assert_eq!(
        fixture.text(),
        pool_document(),
        "no capabilities were recorded"
    );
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
            from: out,
            into: Some(fresh.clone()),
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
/// not: that is the one disagreement the design gives its own code.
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
            from: out,
            into: None,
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
            from: out,
            into: None,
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

/// The verbs that need the store refuse with a sentence, and exit 1: none of the
/// five pool codes means "this build does not do that".
#[test]
fn the_store_verbs_refuse_and_say_why() {
    let fixture = Fixture::new("store");
    let context = fixture.document(&pool_document());
    for command in [
        PoolCommand::Rebalance(super::command::StoreArgs { args: Vec::new() }),
        PoolCommand::Repair(super::command::StoreArgs { args: Vec::new() }),
        PoolCommand::Verify(super::command::StoreArgs { args: Vec::new() }),
        PoolCommand::Import(super::command::StoreArgs { args: Vec::new() }),
        PoolCommand::Member(MemberCommand::Drain(super::command::StoreArgs {
            args: Vec::new(),
        })),
        PoolCommand::Member(MemberCommand::Detach(super::command::StoreArgs {
            args: Vec::new(),
        })),
    ] {
        let error = run_report(&context, command).unwrap_err();
        assert_eq!(error.exit_code(), 1, "{error}");
        assert!(
            error.to_string().contains("not wired into this build"),
            "{error}"
        );
        assert!(
            error.to_string().contains("needs the pool store"),
            "{error}"
        );
    }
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
