#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::*;
use crate::engine_state::{CacheSummary, JournalSummary, MountState, StagingSummary};
use s3drive_metadata::{JournalOpType, JournalStore, MetadataDb, NamespaceStore, StagingStore};
use s3drive_namespace::Revision;
use s3drive_service::{CommandOutput, CommandRunner, ServiceError};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

struct Fixed(CommandOutput);

impl CommandRunner for Fixed {
    fn run(&self, _program: &str, _raw_args: &[String]) -> Result<CommandOutput, ServiceError> {
        Ok(self.0.clone())
    }
}

fn service(success: bool, stdout: &str, stderr: &str, code: Option<i32>) -> ServiceManager {
    ServiceManager::new(
        "S3Drive",
        Arc::new(Fixed(CommandOutput {
            success,
            exit_code: code,
            stdout: stdout.to_owned(),
            stderr: stderr.to_owned(),
        })),
    )
}

fn running() -> ServiceManager {
    service(true, "STATE              : 4  RUNNING", "", Some(0))
}

fn not_installed() -> ServiceManager {
    service(false, "", "[SC] OpenService FAILED 1060:", Some(1060))
}

/// A scratch tree with the config inside it, so the cache directory the
/// document names is a directory no machine has ever written to.
fn tree(tag: &str) -> s3drive_testkit::TestDir {
    s3drive_testkit::TestDir::new(&format!("cli-status-{tag}"))
}

/// The instant every age in a status report is measured against.
const NOW: u64 = 1_700_000_000_000;

/// `%ProgramData%\S3Drive` for a fixture tree: no pool catalog lives there
/// unless a test puts one, which is the state of a machine that never mounted
/// the pool.
fn data_dir(root: &Path) -> PathBuf {
    root.join("data")
}

fn config_with(root: &Path, mounts: &str) -> PathBuf {
    let cache = root.join("cache");
    let text = format!(
        "[cache]\ndirectory = {cache:?}\nmax_size = \"1GiB\"\n{mounts}",
        cache = cache.display().to_string()
    );
    let path = root.join("config.toml");
    std::fs::write(&path, text).unwrap();
    path
}

const ONE_MOUNT: &str = "[mounts.production]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
                         prefix = \"workspace\"\nnamespace = \"native\"\n";

/// The mount the ONE_MOUNT document describes.
fn config_mount() -> s3drive_config::MountConfig {
    s3drive_config::Config::from_toml_str(ONE_MOUNT)
        .unwrap()
        .mounts
        .remove("production")
        .unwrap()
}

#[test]
fn reports_config_mounts_service_and_cache() {
    let root = tree("good");
    let path = config_with(&root, ONE_MOUNT);
    let layout = Layout::under(&root);
    let text = report(&path, &layout, &data_dir(&root), &running(), None, NOW).unwrap();
    assert!(text.contains("1 mounts"), "{text}");
    assert!(text.contains("production"), "{text}");
    assert!(text.contains("service:  running"), "{text}");
    assert!(text.contains("(empty)"), "{text}");
    assert!(
        text.contains("(not mounted)"),
        "the config line says whether the mount is live: {text}"
    );
    assert!(
        text.contains("index:") && text.contains("not created yet"),
        "the engine block is part of the screen: {text}"
    );
}

#[test]
fn missing_config_and_missing_service_are_reported_not_fatal() {
    let root = tree("missing");
    let layout = Layout::under(&root);
    let text = report(
        &root.join("absent.toml"),
        &layout,
        &data_dir(&root),
        &not_installed(),
        None,
        NOW,
    )
    .unwrap();
    assert!(text.contains("not created yet"), "{text}");
    assert!(text.contains("service:  not installed"), "{text}");
    assert!(!text.contains("engine:"), "no config, no mounts: {text}");
}

#[test]
fn an_invalid_config_is_a_failure_with_its_reason() {
    let root = tree("bad");
    let path = config_with(&root, "[mounts.bad]\nendpoint = \"nope\"\nbucket = \"b\"\n");
    let layout = Layout::under(&root);
    let error = report(&path, &layout, &data_dir(&root), &running(), None, NOW).unwrap_err();
    let text = error.to_string();
    assert!(text.contains("invalid configuration"), "{text}");
    assert!(text.contains("endpoint"), "{text}");
    assert_eq!(error.exit_code(), crate::EXIT_FAILURE);
}

#[test]
fn a_name_no_mount_answers_to_is_a_message_not_an_empty_screen() {
    let root = tree("unknown-name");
    let path = config_with(&root, ONE_MOUNT);
    let layout = Layout::under(&root);
    let error = report(
        &path,
        &layout,
        &data_dir(&root),
        &running(),
        Some("staging"),
        NOW,
    )
    .unwrap_err();
    let text = error.to_string();
    assert!(text.contains("no mount named \"staging\""), "{text}");
    assert!(text.contains("production"), "{text}");
}

#[test]
fn one_name_shows_one_mount() {
    let root = tree("one-name");
    let path = config_with(
        &root,
        "[mounts.first]\nendpoint = \"https://a.example.com\"\nbucket = \"a\"\n\
         prefix = \"a\"\ndrive_letter = \"F:\"\nnamespace = \"native\"\n\
         [mounts.second]\nendpoint = \"https://b.example.com\"\nbucket = \"b\"\n\
         prefix = \"b\"\ndrive_letter = \"G:\"\nnamespace = \"native\"\n",
    );
    let layout = Layout::under(&root);
    let text = report(
        &path,
        &layout,
        &data_dir(&root),
        &running(),
        Some("second"),
        NOW,
    )
    .unwrap();
    assert!(text.contains("engine:   second"), "{text}");
    assert!(!text.contains("engine:   first"), "{text}");
}

/// The engine block against a real index: a journal operation and a staged
/// file, exactly what a crash leaves behind.
#[test]
fn the_engine_block_reads_a_live_index() {
    let root = tree("live");
    let path = config_with(&root, ONE_MOUNT);
    let layout = Layout::under(&root);
    std::fs::create_dir_all(layout.mount_dir("production")).unwrap();
    let mut db = MetadataDb::open(
        &layout.index("production"),
        crate::engine::namespace_mode("production", &config_mount()).unwrap(),
        SystemTime::UNIX_EPOCH + Duration::from_secs(1),
    )
    .unwrap();
    let file = db
        .create_file(
            db.root_id(),
            "a.txt",
            0,
            Revision::none(),
            SystemTime::UNIX_EPOCH + Duration::from_secs(1),
        )
        .unwrap()
        .id;
    db.begin_journal(
        file,
        JournalOpType::Put,
        Revision::none(),
        None,
        SystemTime::now() - Duration::from_secs(120),
    )
    .unwrap();
    drop(db);

    let text = report(&path, &layout, &data_dir(&root), &running(), None, NOW).unwrap();
    assert!(text.contains("engine:   production"), "{text}");
    assert!(text.contains("1 open"), "{text}");
    assert!(text.contains("1 pending"), "{text}");
    assert!(text.contains("2 entries"), "{text}");
    assert!(text.contains("no open conflicts"), "{text}");
    assert!(text.contains("no block cache yet"), "{text}");
    assert!(text.contains("no recovery pass recorded"), "{text}");
}

#[test]
fn a_conflict_and_a_staged_file_show_up_in_the_engine_block() {
    let root = tree("debris");
    let path = config_with(&root, ONE_MOUNT);
    let layout = Layout::under(&root);
    std::fs::create_dir_all(layout.staging("production")).unwrap();
    let mut db = MetadataDb::open(
        &layout.index("production"),
        crate::engine::namespace_mode("production", &config_mount()).unwrap(),
        SystemTime::UNIX_EPOCH + Duration::from_secs(1),
    )
    .unwrap();
    let file = db
        .create_file(
            db.root_id(),
            "a.txt",
            0,
            Revision::none(),
            SystemTime::UNIX_EPOCH + Duration::from_secs(1),
        )
        .unwrap()
        .id;
    let staged = layout.staging("production").join("a.part");
    std::fs::write(&staged, vec![3_u8; 2048]).unwrap();
    db.register_staging(
        &staged,
        Some(file),
        2048,
        SystemTime::now() - Duration::from_secs(90),
    )
    .unwrap();
    drop(db);

    let area = layout.conflicts("production");
    std::fs::create_dir_all(&area).unwrap();
    let record = format!(
        r#"{{"id":"0192f7a0-0000-7000-8000-00000000000a",
        "entry":"0192f7a0-0000-7000-8000-000000000001",
        "object_key":"workspace/a.txt",
        "local_revision":{{"etag":"local","version_id":null}},
        "remote_revision":{{"etag":"remote","version_id":null}},
        "preserved":"{preserved}","resolution":"parked","created_ms":{created}}}"#,
        preserved = area
            .join("a.local")
            .display()
            .to_string()
            .replace('\\', "\\\\"),
        created = 1_700_000_000_000_u64
    );
    std::fs::write(
        area.join("0192f7a0-0000-7000-8000-00000000000a.json"),
        record,
    )
    .unwrap();

    let text = report(&path, &layout, &data_dir(&root), &running(), None, NOW).unwrap();
    assert!(text.contains("1 dirty file, 2.0 KiB"), "{text}");
    assert!(text.contains("1 open"), "{text}");
    assert!(
        !text.contains("conflicts: no open conflicts"),
        "a parked conflict is open: {text}"
    );
}

#[test]
fn the_json_document_parses_and_carries_the_same_fields() {
    let root = tree("json");
    let path = config_with(&root, ONE_MOUNT);
    let layout = Layout::under(&root);
    let text = report_json(&path, &layout, &data_dir(&root), &running(), None, NOW).unwrap();
    assert!(text.ends_with("}\n"), "{text}");

    let document: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(document["schema"], serde_json::json!(1));
    assert_eq!(document["config"]["state"], serde_json::json!("ok"));
    assert_eq!(
        document["config"]["mounts"][0]["name"],
        serde_json::json!("production")
    );
    assert_eq!(
        document["config"]["mounts"][0]["drive_letter"],
        serde_json::json!("S:")
    );
    assert_eq!(
        document["config"]["mounts"][0]["presence"],
        serde_json::json!("not mounted")
    );
    assert_eq!(
        document["config"]["mounts"][0]["enabled"],
        serde_json::json!(true)
    );
    assert_eq!(document["service"]["state"], serde_json::json!("running"));
    assert_eq!(document["cache"]["present"], serde_json::json!(false));

    let engine = &document["engine"][0];
    assert_eq!(engine["mount"], serde_json::json!("production"));
    assert_eq!(engine["index"]["present"], serde_json::json!(false));
    assert_eq!(engine["journal"]["open"], serde_json::json!(0));
    assert_eq!(engine["staging"]["dirty_files"], serde_json::json!(0));
    assert_eq!(engine["conflicts"]["open"], serde_json::json!(0));
    assert_eq!(engine["cache"]["l2_available"], serde_json::json!(false));
    assert_eq!(engine["recovery"]["retried"], serde_json::json!(0));
    assert!(
        engine["cache"]["write_failures"].is_null(),
        "only a live engine knows that counter: {engine}"
    );
}

#[test]
fn a_degraded_cache_and_stale_staging_read_the_way_the_doctor_says_them() {
    let state = MountState {
        mount: "production".to_owned(),
        index: crate::engine_state::IndexInfo {
            path: "D:/data/mounts/production/index.db".to_owned(),
            present: true,
            entries: Some(4),
            problem: None,
        },
        journal: JournalSummary {
            open: 2,
            staged: 2,
            oldest_age_seconds: Some(7_200),
            newest_age_seconds: Some(120),
            ..JournalSummary::default()
        },
        recovery: crate::engine_state::RecoverySummary {
            retried: 1,
            max_retries: 2,
            newest_retry_age_seconds: Some(120),
        },
        staging: StagingSummary {
            dirty_files: 2,
            dirty_bytes: 8192,
            pinned_files: 1,
            pinned_bytes: 4096,
            oldest_dirty_age_seconds: Some(7_200),
            ..StagingSummary::default()
        },
        cache: CacheSummary {
            root: "D:/cache/production".to_owned(),
            present: true,
            l2_available: false,
            problem: Some("cache bookkeeping error: access is denied".to_owned()),
            ..CacheSummary::default()
        },
        ..MountState::default()
    };
    let report = StatusReport {
        schema: crate::engine_state::STATUS_SCHEMA,
        config: ConfigLine {
            path: "D:/config.toml".to_owned(),
            state: ConfigState::Ok,
            problem: None,
            mounts: vec![MountLine {
                name: "production".to_owned(),
                endpoint: "https://s3.example.com".to_owned(),
                bucket: "b".to_owned(),
                drive_letter: "S:".to_owned(),
                presence: "not mounted".to_owned(),
                enabled: true,
            }],
        },
        service: ServiceLine {
            state: "stopped".to_owned(),
            problem: None,
        },
        cache: CacheLine {
            root: "D:/cache".to_owned(),
            present: true,
            entries: 3,
            total_bytes: 12_288,
            problem: None,
        },
        engine: vec![state],
        pool: None,
    };

    let text = render(&report);
    assert!(text.contains("2 open, 2 staged"), "{text}");
    assert!(text.contains("oldest 2h 0m"), "{text}");
    assert!(text.contains("2 dirty files, 8.0 KiB"), "{text}");
    assert!(text.contains("1 pinned"), "{text}");
    assert!(text.contains("degraded"), "{text}");
    assert!(text.contains("L1 and the network"), "{text}");
    assert!(
        text.contains("1 operation retried by a pass (up to 2 passes), last 2m"),
        "{text}"
    );
    assert!(text.contains("service:  stopped"), "{text}");
    assert!(
        text.contains("D:/cache (3 blocks, 12.0 KiB)"),
        "the machine-wide cache line stays: {text}"
    );
}

/// What the cache block says about protection: dirty blocks and pinned bytes
/// are why a cache can be over its budget on purpose, so both have to be on the
/// screen a person reads before deleting anything.
#[test]
fn the_cache_line_counts_pinned_bytes() {
    let state = MountState {
        mount: "production".to_owned(),
        cache: CacheSummary {
            root: "D:/cache/production".to_owned(),
            present: true,
            l2_available: true,
            entries: 4,
            total_bytes: 8192,
            dirty_entries: 1,
            pinned_entries: 2,
            pinned_bytes: 4096,
            ..CacheSummary::default()
        },
        ..MountState::default()
    };
    let text = shard_text(&state);
    assert_eq!(
        text, "disk layer ok (4 blocks, 8.0 KiB), 1 dirty, 2 pinned (4.0 KiB)",
        "pinned bytes are part of the cache line"
    );
}

#[test]
fn a_cache_directory_that_cannot_be_read_is_unknown_and_not_fatal() {
    let root = tree("cache-error");
    let path = config_with(&root, ONE_MOUNT);
    let layout = Layout::under(&root);
    // a plain file where the shard should be: the scan finds no block
    // directory, which is the "nothing cached yet" answer, not an error
    std::fs::write(root.join("cache"), b"not a directory").unwrap();
    let text = report(&path, &layout, &data_dir(&root), &running(), None, NOW).unwrap();
    assert!(text.contains("engine:   production"), "{text}");
}

/// The pool block is the other half of `status` when the document describes a
/// pool: the members, the ledger's numbers with their sources, the journal and
/// the copies an object is short of.
#[test]
fn the_pool_block_appears_for_the_pool_the_document_describes() {
    let fixture = crate::status::pool::fixtures::Fixture::new("status-block");
    let path = fixture.document(&crate::status::pool::fixtures::document());
    fixture.seed(&crate::status::pool::fixtures::healthy("prod"));
    let layout = Layout::under(fixture.dir.join("engine"));

    let text = report(
        &path,
        &layout,
        &fixture.data_dir(),
        &running(),
        None,
        crate::status::pool::fixtures::NOW,
    )
    .unwrap();
    assert!(text.contains("and the pool"), "{text}");
    assert!(
        text.contains("pool:     prod (2 members, S:, quota mode"),
        "{text}"
    );
    assert!(text.contains("state:     healthy"), "{text}");
    assert!(text.contains("catalog:"), "{text}");
    assert!(text.contains("aws"), "{text}");
    assert!(text.contains("r2"), "{text}");
    assert!(text.contains("every object holds the copies"), "{text}");
}

/// Asking for the pool by name is a legitimate `status` argument: it shows the
/// pool block and no mount, and it does not read a mount's index to do it.
#[test]
fn a_pool_name_shows_the_pool_and_no_engine_block() {
    let fixture = crate::status::pool::fixtures::Fixture::new("status-name");
    let path = fixture.document(&crate::status::pool::fixtures::document());
    let layout = Layout::under(fixture.dir.join("engine"));

    let text = report(
        &path,
        &layout,
        &fixture.data_dir(),
        &running(),
        Some("prod"),
        crate::status::pool::fixtures::NOW,
    )
    .unwrap();
    assert!(text.contains("pool:     prod"), "{text}");
    assert!(
        !text.contains("engine:"),
        "a pool has no mount index to read: {text}"
    );
}

/// A name that is neither a mount nor the pool names both in the refusal.
#[test]
fn a_name_the_pool_does_not_answer_to_either_is_a_message() {
    let fixture = crate::status::pool::fixtures::Fixture::new("status-noname");
    let path = fixture.document(&crate::status::pool::fixtures::document());
    let layout = Layout::under(fixture.dir.join("engine"));

    let error = report(
        &path,
        &layout,
        &fixture.data_dir(),
        &running(),
        Some("staging"),
        crate::status::pool::fixtures::NOW,
    )
    .unwrap_err();
    let text = error.to_string();
    assert!(text.contains("no mount named \"staging\""), "{text}");
    assert!(text.contains("\"prod\""), "the pool is named too: {text}");
}

/// `--json` round-trips: `schema` is still 1, and the pool block is a document a
/// script can read without parsing prose.
#[test]
fn the_json_document_carries_the_pool_block() {
    let fixture = crate::status::pool::fixtures::Fixture::new("status-json");
    let path = fixture.document(&crate::status::pool::fixtures::document());
    fixture.seed(&crate::status::pool::fixtures::healthy("prod"));
    let layout = Layout::under(fixture.dir.join("engine"));

    let text = report_json(
        &path,
        &layout,
        &fixture.data_dir(),
        &running(),
        None,
        crate::status::pool::fixtures::NOW,
    )
    .unwrap();
    let document: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(document["schema"], serde_json::json!(1));

    let pool = &document["pool"];
    assert_eq!(pool["name"], serde_json::json!("prod"));
    assert_eq!(pool["state"], serde_json::json!("healthy"));
    assert_eq!(pool["catalog"]["present"], serde_json::json!(true));
    assert_eq!(pool["catalog"]["seq"], serde_json::json!(7));
    assert_eq!(pool["capacity"]["source"], serde_json::json!("configured"));
    assert_eq!(
        pool["capacity"]["total"]["bytes"],
        serde_json::json!(200 * crate::status::pool::fixtures::GIB)
    );
    assert_eq!(
        pool["capacity"]["free"]["bytes"],
        serde_json::json!(200 * crate::status::pool::fixtures::GIB - (6 << 20))
    );
    assert_eq!(pool["members"][0]["id"], serde_json::json!("aws"));
    assert_eq!(pool["members"][0]["health"], serde_json::json!("healthy"));
    assert_eq!(
        pool["members"][0]["used"]["source"],
        serde_json::json!("indexed")
    );
    assert_eq!(pool["journal"]["open"], serde_json::json!(0));
    assert_eq!(pool["replication"]["objects"], serde_json::json!(0));

    // a document with no pool says so instead of pretending
    let root = tree("status-json-nopool");
    let plain = config_with(&root, ONE_MOUNT);
    let text = report_json(&plain, &layout, &root.join("data"), &running(), None, NOW).unwrap();
    let document: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert!(document["pool"].is_null(), "{document}");
}
