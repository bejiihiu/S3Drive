#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::*;
use crate::engine_state::{
    CacheSummary, ConflictSummary, IndexInfo, JournalSummary, StagingSummary,
};
use crate::pool::fixtures::{World, chunk_document};
use std::path::PathBuf;
use std::time::Duration;

const ONE_MOUNT: &str = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b"
drive_letter = "S:"
namespace = "native"

[mounts.production.capabilities]
conditional_writes = "confirmed"
conditional_delete = "confirmed"
"#;

/// The same mount with nobody having probed it.
const UNPROVEN_MOUNT: &str = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b"
drive_letter = "S:"
namespace = "native"
"#;

fn temp_config(name: &str, text: &str) -> (s3drive_testkit::TestDir, PathBuf) {
    let dir = s3drive_testkit::TestDir::new(&format!("cli-doctor-{name}"));
    let path = dir.join("config.toml");
    std::fs::write(&path, text).unwrap();
    (dir, path)
}

fn free_letters(_: &str) -> bool {
    true
}

fn taken_letters(_: &str) -> bool {
    false
}

fn reachable(_: &str) -> EndpointProbe {
    EndpointProbe {
        ok: true,
        detail: "reachable".to_owned(),
    }
}

fn unreachable(_: &str) -> EndpointProbe {
    EndpointProbe {
        ok: false,
        detail: "timed out".to_owned(),
    }
}

/// A mount whose index was never created: every engine check passes.
fn untouched(_: &str, _: &MountConfig, _: &Path) -> MountState {
    MountState::default()
}

fn no_legacy(_: &Config, _: &PoolConfig, _: &Path) -> LegacyJournalProbe {
    LegacyJournalProbe::checked(false, "nothing under .s3drive/journal/")
}

fn probes<'a>(
    letters: &'a dyn Fn(&str) -> bool,
    endpoint: &'a dyn Fn(&str) -> EndpointProbe,
    state: &'a dyn Fn(&str, &MountConfig, &Path) -> MountState,
    data_dir: &'a Path,
) -> Probes<'a> {
    Probes {
        drive_letter_free: letters,
        probe_endpoint: endpoint,
        engine_state: state,
        data_dir,
        now_ms: NOW,
        legacy_journal: &no_legacy,
    }
}

/// The instant every age in a doctor report is measured against.
const NOW: u64 = 1_700_000_000_000;

/// A data directory nobody wrote a pool catalog into: the state a document
/// without `[pool]` never even looks at.
fn no_pool_dir() -> &'static Path {
    static DIR: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    DIR.get_or_init(|| PathBuf::from(".")).as_path()
}

/// A mount with a readable index and nothing open.
fn quiet_mount(name: &str) -> MountState {
    MountState {
        mount: name.to_owned(),
        index: IndexInfo {
            path: "D:/data/mounts/x/index.db".to_owned(),
            present: true,
            entries: Some(12),
            problem: None,
        },
        ..MountState::default()
    }
}

fn check_named<'a>(report: &'a Report, prefix: &str) -> &'a Check {
    report
        .checks
        .iter()
        .find(|check| check.name.starts_with(prefix))
        .unwrap_or_else(|| panic!("no check starting with {prefix}, got {:?}", report.checks))
}

#[test]
fn a_healthy_machine_passes_every_check() {
    let (_dir, path) = temp_config("healthy", ONE_MOUNT);
    let report = run(
        &path,
        &probes(&free_letters, &reachable, &untouched, no_pool_dir()),
    );
    assert!(report.all_ok(), "{}", report.render());
    assert_eq!(report.warnings(), 0, "{}", report.render());
    assert_eq!(
        report.checks.len(),
        10,
        "version, config, letter, capabilities, endpoint, 5 engine checks"
    );
    assert!(
        report
            .render()
            .contains("drive letter S: (production): free")
    );
    assert!(report.render().contains("10 checks, 0 failed, 0 warnings"));
}

/// A mount nobody probed is a volume that will mount and refuse to save, so
/// doctor says so -- with the command that settles it. A warning, not a
/// failure: a read-only volume is a legitimate setup.
#[test]
fn an_unproven_profile_is_a_warning_with_the_recipe() {
    let (_dir, path) = temp_config("unproven", UNPROVEN_MOUNT);
    let report = run(
        &path,
        &probes(&free_letters, &reachable, &untouched, no_pool_dir()),
    );
    assert!(report.all_ok(), "{}", report.render());
    assert_eq!(report.warnings(), 1, "{}", report.render());
    let check = check_named(&report, "capabilities");
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(check.detail.contains("refuse to write"), "{check:?}");
    assert!(
        check
            .detail
            .contains("s3drive probe --mount production --write"),
        "{check:?}"
    );
}

#[test]
fn an_unconfirmed_conditional_delete_is_a_warning_with_the_recipe() {
    let (_dir, path) = temp_config(
        "no-cdel",
        "[mounts.production]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
         drive_letter = \"S:\"\nnamespace = \"native\"\n\
         [mounts.production.capabilities]\nconditional_writes = \"confirmed\"\n",
    );
    let report = run(
        &path,
        &probes(&free_letters, &reachable, &untouched, no_pool_dir()),
    );
    assert!(report.all_ok(), "{}", report.render());
    assert_eq!(report.warnings(), 1, "{}", report.render());
    let check = check_named(&report, "capabilities");
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(
        check.detail.contains("conditional delete is unknown"),
        "{check:?}"
    );
    assert!(
        check
            .detail
            .contains("s3drive probe --mount production --write"),
        "{check:?}"
    );

    // a read-only mount never sends a guarded delete, so it is not warned about
    let (_ro_dir, ro_path) = temp_config(
        "no-cdel-readonly",
        "[mounts.production]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
         drive_letter = \"S:\"\nnamespace = \"native\"\nconsistency = \"readonly\"\n\
         [mounts.production.capabilities]\nconditional_writes = \"confirmed\"\n",
    );
    let report = run(
        &ro_path,
        &probes(&free_letters, &reachable, &untouched, no_pool_dir()),
    );
    assert_eq!(report.warnings(), 0, "{}", report.render());
}

#[test]
fn a_read_only_mount_or_an_accepted_trade_is_not_a_warning() {
    let (_readonly_dir, readonly) = temp_config(
        "readonly",
        "[mounts.production]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
         drive_letter = \"S:\"\nnamespace = \"native\"\nconsistency = \"readonly\"\n",
    );
    let report = run(
        &readonly,
        &probes(&free_letters, &reachable, &untouched, no_pool_dir()),
    );
    assert_eq!(report.warnings(), 0, "{}", report.render());

    let (_unguarded_dir, unguarded) = temp_config(
        "unconditional",
        "[mounts.production]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
         drive_letter = \"S:\"\nnamespace = \"native\"\nunconditional_commits = true\n",
    );
    let report = run(
        &unguarded,
        &probes(&free_letters, &reachable, &untouched, no_pool_dir()),
    );
    assert_eq!(report.warnings(), 0, "{}", report.render());
    let check = check_named(&report, "capabilities");
    assert_eq!(check.level, Level::Pass, "{check:?}");
    assert!(check.detail.contains("unguarded"), "{check:?}");
}

#[test]
fn a_taken_letter_and_a_dead_endpoint_are_both_reported() {
    let (_dir, path) = temp_config("taken", ONE_MOUNT);
    let report = run(
        &path,
        &probes(&taken_letters, &unreachable, &untouched, no_pool_dir()),
    );
    assert!(!report.all_ok());
    assert_eq!(report.failures(), 2);
    let text = report.render();
    assert!(text.contains("FAIL drive letter S:"), "{text}");
    assert!(text.contains("timed out"), "{text}");
    assert!(text.contains("10 checks, 2 failed, 0 warnings"), "{text}");
}

#[test]
fn a_broken_config_stops_before_the_mount_checks() {
    let (_dir, path) = temp_config(
        "broken",
        "[mounts.bad]\nendpoint = \"ftp://x\"\nbucket = \"b\"\n",
    );
    let report = run(
        &path,
        &probes(&free_letters, &reachable, &untouched, no_pool_dir()),
    );
    assert!(!report.all_ok());
    assert_eq!(report.failures(), 1);
    assert_eq!(report.checks.len(), 2, "version and config only");
}

#[test]
fn pending_journal_operations_are_a_warning_not_a_failure() {
    let state = MountState {
        journal: JournalSummary {
            open: 3,
            staged: 2,
            uploading: 1,
            oldest_age_seconds: Some(7_500),
            ..JournalSummary::default()
        },
        ..quiet_mount("production")
    };
    let check = engine_checks("production", &state)
        .into_iter()
        .find(|check| check.name.starts_with("journal"))
        .unwrap();
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(check.detail.contains("3 open"), "{check:?}");
    assert!(check.detail.contains("2 staged"), "{check:?}");
    assert!(check.detail.contains("oldest 2h 5m"), "{check:?}");
}

#[test]
fn a_mount_that_never_ran_is_not_a_warning() {
    let checks = engine_checks("production", &MountState::default());
    assert_eq!(checks.len(), 5);
    for check in &checks {
        assert_eq!(check.level, Level::Pass, "{check:?}");
    }
    assert!(checks[0].detail.contains("never run"), "{:?}", checks[0]);
}

/// The five engine checks for one state, wrapped as a report.
fn report_of(state: &MountState) -> Report {
    Report {
        checks: engine_checks("production", state),
    }
}

#[test]
fn staging_older_than_a_day_is_a_warning_and_fresh_staging_is_not() {
    let stale = MountState {
        staging: StagingSummary {
            dirty_files: 2,
            dirty_bytes: 2048,
            oldest_dirty_age_seconds: Some(3 * 86_400),
            ..StagingSummary::default()
        },
        ..quiet_mount("production")
    };
    let stale_report = report_of(&stale);
    let check = check_named(&stale_report, "staging age");
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(check.detail.contains("over 1d"), "{check:?}");

    let fresh = MountState {
        staging: StagingSummary {
            dirty_files: 1,
            dirty_bytes: 512,
            oldest_dirty_age_seconds: Some(60),
            ..StagingSummary::default()
        },
        ..quiet_mount("production")
    };
    let fresh_report = report_of(&fresh);
    let check = check_named(&fresh_report, "staging age");
    assert_eq!(check.level, Level::Pass, "{check:?}");
    assert!(check.detail.contains("oldest 1m"), "{check:?}");
}

#[test]
fn staging_files_that_lost_bytes_fail_the_run() {
    let state = MountState {
        staging: StagingSummary {
            dirty_files: 1,
            dirty_bytes: 4096,
            corrupt: 1,
            corrupt_examples: vec![
                "D:/staging/a.part (registry 4096 bytes, file 4 bytes)".to_owned(),
            ],
            ..StagingSummary::default()
        },
        ..quiet_mount("production")
    };
    let report = Report {
        checks: engine_checks("production", &state),
    };
    let check = check_named(&report, "staging integrity");
    assert_eq!(check.level, Level::Fail, "{check:?}");
    assert!(check.detail.contains("registry 4096 bytes"), "{check:?}");
    assert!(!report.all_ok(), "a lost staging file is exit 1");
    assert_eq!(report.failures(), 1);
}

#[test]
fn a_degraded_block_cache_is_a_warning_the_mount_still_works() {
    let state = MountState {
        cache: CacheSummary {
            root: "D:/cache/production".to_owned(),
            present: true,
            l2_available: false,
            problem: Some("cache bookkeeping error: access is denied".to_owned()),
            ..CacheSummary::default()
        },
        ..quiet_mount("production")
    };
    let report = Report {
        checks: engine_checks("production", &state),
    };
    let check = check_named(&report, "block cache");
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(check.detail.contains("L1"), "{check:?}");
    assert!(report.all_ok(), "losing L2 is not a failed mount");
    assert_eq!(report.warnings(), 1);
}

#[test]
fn malformed_cache_blocks_ask_for_a_look() {
    let state = MountState {
        cache: CacheSummary {
            root: "D:/cache/production".to_owned(),
            present: true,
            l2_available: true,
            entries: 12,
            total_bytes: 4096,
            malformed_entries: 2,
            orphan_data_files: 1,
            ..CacheSummary::default()
        },
        ..quiet_mount("production")
    };
    let report = Report {
        checks: engine_checks("production", &state),
    };
    let check = check_named(&report, "block cache");
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(check.detail.contains("2 malformed"), "{check:?}");
}

#[test]
fn conflicts_waiting_for_a_human_are_a_warning() {
    let state = MountState {
        conflicts: ConflictSummary {
            area: "D:/data/mounts/production/conflicts".to_owned(),
            open: 2,
            total: 5,
            oldest_open_age_seconds: Some(3_600),
            ..ConflictSummary::default()
        },
        ..quiet_mount("production")
    };
    let report = Report {
        checks: engine_checks("production", &state),
    };
    let check = check_named(&report, "conflicts");
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(check.detail.contains("2 waiting"), "{check:?}");
    assert!(check.detail.contains("oldest 1h 0m"), "{check:?}");
    assert!(report.all_ok());
}

#[test]
fn an_unreadable_index_or_conflict_area_fails() {
    let state = MountState {
        index: IndexInfo {
            path: "D:/data/mounts/production/index.db".to_owned(),
            present: true,
            entries: None,
            problem: Some("file is not a database".to_owned()),
        },
        conflicts: ConflictSummary {
            area: "D:/data/mounts/production/conflicts".to_owned(),
            problem: Some("access is denied".to_owned()),
            ..ConflictSummary::default()
        },
        ..MountState::default()
    };
    let report = Report {
        checks: engine_checks("production", &state),
    };
    assert_eq!(check_named(&report, "journal").level, Level::Fail);
    assert_eq!(check_named(&report, "conflicts").level, Level::Fail);
    assert_eq!(report.failures(), 2);
    assert!(!report.all_ok());
}

#[test]
fn the_state_probe_gets_the_mount_and_the_cache_directory() {
    use std::sync::Mutex;
    let seen: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let probe = |name: &str, mount: &MountConfig, cache: &Path| {
        seen.lock()
            .unwrap()
            .push(format!("{name}|{}|{}", mount.bucket, cache.display()));
        MountState::default()
    };
    let (_dir, path) = temp_config(
        "probe",
        "[cache]\ndirectory = \"D:/cache\"\n\
         [mounts.production]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
         namespace = \"native\"\n",
    );
    let report = run(
        &path,
        &probes(&free_letters, &reachable, &probe, no_pool_dir()),
    );
    assert!(report.all_ok(), "{}", report.render());
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert!(seen[0].starts_with("production|b|"), "{seen:?}");
    assert!(seen[0].ends_with("D:/cache"), "{seen:?}");
}

#[test]
fn host_and_port_come_out_of_http_and_https() {
    assert_eq!(
        host_port("https://s3.example.com"),
        Some(("s3.example.com".to_owned(), 443))
    );
    assert_eq!(
        host_port("http://127.0.0.1:9000/base"),
        Some(("127.0.0.1".to_owned(), 9000))
    );
    assert_eq!(
        host_port("https://minio.local:8443"),
        Some(("minio.local".to_owned(), 8443))
    );
    assert_eq!(host_port("ftp://x"), None);
    assert_eq!(host_port("https://"), None);
}

#[test]
fn a_loopback_listener_probes_as_reachable() {
    use std::net::TcpListener;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let probe = probe_endpoint(
        &format!("http://127.0.0.1:{port}"),
        Duration::from_millis(500),
    );
    assert!(probe.ok, "{}", probe.detail);
    assert!(probe.detail.contains("reachable"), "{}", probe.detail);
}

#[test]
fn a_closed_port_probes_as_unreachable() {
    // a port the OS just handed out can be handed to somebody else in the
    // same breath; port 1 is privileged, so nothing on a normal machine
    // listens there and the probe answers "closed" every time
    let probe = probe_endpoint("http://127.0.0.1:1", Duration::from_millis(500));
    assert!(!probe.ok, "{}", probe.detail);
    assert!(!probe.detail.is_empty());
}

// ---------------------------------------------------------------------------
// chunk-aware pool checks
// ---------------------------------------------------------------------------

/// A pool document with no mounts: two members in two derived domains, the
/// control member (`aws`) reading its keys from a sealed file, both stating
/// confirmed conditional writes.
fn pool_doc(protection: &str) -> String {
    format!(
        "[global]\nlog_level = \"info\"\n\
         [pool]\nname = \"prod\"\ndrive_letter = \"S:\"\nconsistency = \"exclusive\"\n\
         capacity = {{ mode = \"quota\" }}\n\
         [pool.chunks]\nprotection = \"{protection}\"\nchunk_size = \"4MiB\"\n\
         [pool.metadata]\nmember = \"aws\"\n\
         [[pool.members]]\nid = \"aws\"\nprovider = \"s3\"\nendpoint = \"https://aws.example.com\"\n\
         bucket = \"aws-bucket\"\ncapacity_limit = \"100GiB\"\nuse_installer_credentials = true\n\
         [pool.members.capabilities]\nconditional_writes = \"confirmed\"\n\
         conditional_delete = \"confirmed\"\n\
         [[pool.members]]\nid = \"r2\"\nprovider = \"r2\"\nendpoint = \"https://r2.example.com\"\n\
         bucket = \"r2-bucket\"\ncapacity_limit = \"100GiB\"\nuse_installer_credentials = false\n\
         [pool.members.capabilities]\nconditional_writes = \"confirmed\"\n\
         conditional_delete = \"confirmed\"\n"
    )
}

/// Seal the control member's keys into the data directory the way setup does.
fn seal_control(data_dir: &Path, id: &str, endpoint: &str) {
    let path = s3drive_credentials::member_file_path(data_dir, id).unwrap();
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let keys = s3drive_credentials::Keys::new("AKIAEXAMPLEKEY", "top-secret-value");
    let blob = s3drive_credentials::encrypt_for_member(
        &keys,
        id,
        endpoint,
        s3drive_credentials::Scope::CurrentUser,
    )
    .unwrap();
    std::fs::write(&path, blob).unwrap();
}

fn pool_probes<'a>(
    data_dir: &'a Path,
    legacy: &'a dyn Fn(&Config, &PoolConfig, &Path) -> LegacyJournalProbe,
) -> Probes<'a> {
    Probes {
        drive_letter_free: &free_letters,
        probe_endpoint: &reachable,
        engine_state: &untouched,
        data_dir,
        now_ms: NOW,
        legacy_journal: legacy,
    }
}

fn write_catalog_version(data_dir: &Path, pool: &str, version: i64) {
    let path = data_dir.join("pools").join(pool).join("catalog.db");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.pragma_update(None, "user_version", version).unwrap();
}

fn pool_checks_only<'a>(report: &'a Report, prefix: &str) -> Vec<&'a Check> {
    report
        .checks
        .iter()
        .filter(|check| check.name.starts_with(prefix))
        .collect()
}

/// `chunk_document` with the control member reading its keys from a sealed
/// file, so the control-key check passes on a world fixture.
fn sealed_world_doc(protection: &str) -> String {
    chunk_document(protection, "4MiB").replacen(
        "use_installer_credentials = false",
        "use_installer_credentials = true",
        1,
    )
}

fn seal_world(world: &World) {
    seal_control(&world.context.data_dir, "aws", "https://aws.example.com");
}

#[test]
fn a_healthy_pool_passes_every_chunk_check() {
    let (dir, path) = temp_config("pool-healthy", &pool_doc("single"));
    let data = dir.join("data");
    seal_control(&data, "aws", "https://aws.example.com");
    let report = run(
        &path,
        &pool_probes(&data, &|_, _, _| {
            LegacyJournalProbe::checked(false, "nothing under .s3drive/journal/")
        }),
    );
    assert!(report.all_ok(), "{}", report.render());
    assert_eq!(report.warnings(), 0, "{}", report.render());
    // version, config, then the eleven pool checks (the document has no mounts)
    assert_eq!(report.checks.len(), 13, "{}", report.render());
    for prefix in [
        "pool catalog",
        "pool registry",
        "pool control key",
        "pool control writes",
        "pool conditional delete",
        "pool domains",
        "pool journal",
        "pool gc",
        "pool ledger",
        "pool refs",
        "pool legacy journal",
    ] {
        let found = pool_checks_only(&report, prefix);
        assert_eq!(found.len(), 1, "{prefix}: {:?}", report.checks);
        assert_eq!(found[0].level, Level::Pass, "{:?}", found[0]);
    }
    let catalog = &pool_checks_only(&report, "pool catalog")[0];
    assert!(catalog.detail.contains("not created yet"), "{catalog:?}");
    let domains = &pool_checks_only(&report, "pool domains")[0];
    assert!(
        domains.detail.contains("2 declared domain(s)"),
        "{domains:?}"
    );
    let key = &pool_checks_only(&report, "pool control key")[0];
    assert!(key.detail.contains("can be derived"), "{key:?}");
    assert!(
        !key.detail.contains("top-secret-value"),
        "the secret never reaches the report: {key:?}"
    );
}

#[test]
fn a_v1_v2_or_future_catalog_fails_naming_the_remedy() {
    for (version, expected) in [
        (1i64, "0.1.0"),
        (2, "pool migrate prod"),
        (4, "newer release"),
    ] {
        let (dir, path) = temp_config(&format!("pool-schema-{version}"), &pool_doc("single"));
        let data = dir.join("data");
        seal_control(&data, "aws", "https://aws.example.com");
        write_catalog_version(&data, "prod", version);
        let report = run(&path, &pool_probes(&data, &no_legacy));
        assert!(!report.all_ok(), "schema v{version}: {}", report.render());
        assert_eq!(report.failures(), 1, "{}", report.render());
        let check = &pool_checks_only(&report, "pool catalog")[0];
        assert_eq!(check.level, Level::Fail, "{check:?}");
        assert!(check.detail.contains(expected), "v{version}: {check:?}");
        if version == 2 {
            assert!(check.detail.contains("pool migrate"), "{check:?}");
        }
    }
}

#[test]
fn a_missing_or_disabled_control_key_fails_with_the_remedy() {
    let (dir, path) = temp_config(
        "pool-key-disabled",
        &pool_doc("single").replace(
            "id = \"aws\"\nprovider = \"s3\"\nendpoint = \"https://aws.example.com\"\n\
             bucket = \"aws-bucket\"\ncapacity_limit = \"100GiB\"\nuse_installer_credentials = true",
            "id = \"aws\"\nprovider = \"s3\"\nendpoint = \"https://aws.example.com\"\n\
             bucket = \"aws-bucket\"\ncapacity_limit = \"100GiB\"\nuse_installer_credentials = false",
        ),
    );
    let data = dir.join("data");
    let report = run(&path, &pool_probes(&data, &no_legacy));
    let check = &pool_checks_only(&report, "pool control key")[0];
    assert_eq!(check.level, Level::Fail, "{check:?}");
    assert!(
        check.detail.contains("use_installer_credentials = true"),
        "{check:?}"
    );
    assert_eq!(report.failures(), 1, "{}", report.render());

    // sealed keys are on by default, and a machine that never sealed them
    let (dir, path) = temp_config("pool-key-missing", &pool_doc("single"));
    let data = dir.join("data");
    let report = run(&path, &pool_probes(&data, &no_legacy));
    let check = &pool_checks_only(&report, "pool control key")[0];
    assert_eq!(check.level, Level::Fail, "{check:?}");
    assert!(
        check
            .detail
            .contains("s3drive pool member add --write-config"),
        "{check:?}"
    );
    assert!(!report.all_ok());
}

#[test]
fn an_unconfirmed_control_write_fails_with_the_probe_recipe() {
    let config = Config::from_toml_str(&pool_doc("single")).expect("the document loads");
    let mut pool = config.pool.clone().unwrap();
    pool.members[0].capabilities.conditional_writes = s3drive_config::CapabilityState::Unknown;
    let data = PathBuf::from(".");
    let checks = pool::checks(&pool, &data, NOW, &no_legacy(&config, &pool, &data));
    let check = checks
        .iter()
        .find(|check| check.name.starts_with("pool control writes"))
        .unwrap();
    assert_eq!(check.level, Level::Fail, "{check:?}");
    assert!(
        check.detail.contains("s3drive pool member probe prod aws"),
        "{check:?}"
    );
    assert!(check.detail.contains("unknown"), "{check:?}");
}

#[test]
fn an_unconfirmed_pool_conditional_delete_warns_with_the_recipe() {
    let config = Config::from_toml_str(&pool_doc("single")).expect("the document loads");
    let mut pool = config.pool.clone().unwrap();
    pool.members[1].capabilities.conditional_delete = s3drive_config::CapabilityState::Unknown;
    let data = PathBuf::from(".");
    let checks = pool::checks(&pool, &data, NOW, &no_legacy(&config, &pool, &data));
    let check = checks
        .iter()
        .find(|check| check.name.starts_with("pool conditional delete"))
        .unwrap();
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(check.detail.contains("r2 (unknown)"), "{check:?}");
    assert!(
        check
            .detail
            .contains("s3drive pool member probe prod r2 --write"),
        "{check:?}"
    );
    assert!(
        check.detail.contains("--conditional-delete confirmed"),
        "{check:?}"
    );
}

#[test]
fn declared_domains_short_of_a_protection_warn() {
    let config = Config::from_toml_str(&pool_doc("mirror-2")).expect("the mirror-2 document loads");
    let mut pool = config.pool.clone().unwrap();
    // a document that got past load (e.g. a member probe cleared a confirmation
    // later) can no longer place ec-4-2 over two declared domains
    pool.chunks.protection = s3drive_config::pool::ChunkProtection::Ec42;
    let data = std::path::PathBuf::from(".");
    let checks = pool::checks(&pool, &data, NOW, &no_legacy(&config, &pool, &data));
    let check = checks
        .iter()
        .find(|check| check.name.starts_with("pool domains"))
        .unwrap();
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(check.detail.contains("ec-4-2"), "{check:?}");
    assert!(check.detail.contains("needs 6"), "{check:?}");
    assert!(check.detail.contains("declares 2"), "{check:?}");
}

#[test]
fn open_piece_intents_and_chunk_transactions_warn_until_recovery() {
    let mut world = World::new(
        "doctor-journal",
        &sealed_world_doc("single"),
        &[("s3drive/data/a", 1 << 20)],
    );
    {
        let conn = rusqlite::Connection::open(world.catalog_path()).unwrap();
        conn.execute(
            "INSERT INTO piece_journal
             (op, chunk_id, piece_index, bytes, checksum, state, attempts, created_at_ms, touched_at_ms)
             VALUES ('write_piece', 'deadbeef', 0, 10, 'sha256:x', 'pending', 0, ?1, ?1)",
            [i64::try_from(NOW - 3_600_000).unwrap()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO chunk_transactions
             (id, kind, file_key, file_ref, base_generation, new_generation, state, chunk_size, size,
              created_at_ms, touched_at_ms)
             VALUES ('txn-1', 'put', 'k', 'ref', 0, 1, 'prepare', 4194304, 10, ?1, ?1)",
            [i64::try_from(NOW - 3_600_000).unwrap()],
        )
        .unwrap();
    }
    seal_world(&world);
    let report = run(
        &world.context.config_path,
        &pool_probes(&world.context.data_dir, &no_legacy),
    );
    let check = &pool_checks_only(&report, "pool journal")[0];
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(
        check.detail.contains("1 open chunk transaction(s)"),
        "{check:?}"
    );
    assert!(check.detail.contains("1 open piece intent(s)"), "{check:?}");
    assert!(check.detail.contains("oldest 1h 0m"), "{check:?}");
    assert!(
        check.detail.contains("2 untouched for over 1m"),
        "{check:?}"
    );
    assert!(
        report.all_ok(),
        "warnings do not fail doctor: {}",
        report.render()
    );
    world.close_and_drop();
}

#[test]
fn gc_candidates_warn_and_name_the_grace() {
    let mut world = World::new(
        "doctor-gc",
        &sealed_world_doc("single"),
        &[("s3drive/data/a", 1 << 20)],
    );
    {
        let conn = rusqlite::Connection::open(world.catalog_path()).unwrap();
        conn.execute(
            "INSERT INTO chunk_gc_candidates (chunk_id, marked_at_ms, attempts, bytes_estimate)
             SELECT id, ?1, 0, size FROM chunks LIMIT 1",
            [i64::try_from(NOW - 2 * 3_600_000).unwrap()],
        )
        .unwrap();
    }
    seal_world(&world);
    let report = run(
        &world.context.config_path,
        &pool_probes(&world.context.data_dir, &no_legacy),
    );
    let check = &pool_checks_only(&report, "pool gc")[0];
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(check.detail.contains("1 candidate(s)"), "{check:?}");
    assert!(check.detail.contains("still inside the grace"), "{check:?}");
    assert!(check.detail.contains("24h"), "{check:?}");

    {
        let conn = rusqlite::Connection::open(world.catalog_path()).unwrap();
        conn.execute(
            "UPDATE chunk_gc_candidates SET marked_at_ms = ?1",
            [i64::try_from(NOW - 25 * 3_600_000).unwrap()],
        )
        .unwrap();
    }
    seal_world(&world);
    let report = run(
        &world.context.config_path,
        &pool_probes(&world.context.data_dir, &no_legacy),
    );
    let check = &pool_checks_only(&report, "pool gc")[0];
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(check.detail.contains("past the grace"), "{check:?}");
    assert!(check.detail.contains("s3drive pool gc prod"), "{check:?}");
    world.close_and_drop();
}

/// `gc_grace_hours = 0` is allowed but doctor warns even when there are no
/// candidates: without a grace, `pool gc` may delete a chunk the moment it
/// becomes unreachable, with no window for a writer about to reference it.
#[test]
fn zero_gc_grace_warns_and_names_the_key() {
    let zero_grace = sealed_world_doc("single").replace(
        "chunk_size = \"4MiB\"",
        "chunk_size = \"4MiB\"\ngc_grace_hours = 0",
    );
    let mut world = World::new("doctor-gc-zero", &zero_grace, &[]);
    seal_world(&world);
    let report = run(
        &world.context.config_path,
        &pool_probes(&world.context.data_dir, &no_legacy),
    );
    let check = &pool_checks_only(&report, "pool gc")[0];
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(check.detail.contains("gc_grace_hours is 0"), "{check:?}");
    assert!(
        check.detail.contains("pool.chunks.gc_grace_hours"),
        "the warning carries the remedy: {check:?}"
    );
    assert!(check.detail.contains("no grace"), "{check:?}");
    assert!(
        report.all_ok(),
        "a warning does not fail doctor: {}",
        report.render()
    );

    world.close_and_drop();
}

#[test]
fn ledger_drift_fails_the_run() {
    let mut world = World::new(
        "doctor-ledger",
        &sealed_world_doc("single"),
        &[("s3drive/data/a", 1 << 20)],
    );
    {
        let conn = rusqlite::Connection::open(world.catalog_path()).unwrap();
        conn.execute("UPDATE capacity SET indexed_used = indexed_used + 5", [])
            .unwrap();
    }
    seal_world(&world);
    let report = run(
        &world.context.config_path,
        &pool_probes(&world.context.data_dir, &no_legacy),
    );
    let check = &pool_checks_only(&report, "pool ledger")[0];
    assert_eq!(check.level, Level::Fail, "{check:?}");
    assert!(check.detail.contains("stores"), "{check:?}");
    assert!(check.detail.contains("piece rows add up to"), "{check:?}");
    assert_eq!(report.failures(), 1, "{}", report.render());
    world.close_and_drop();
}

#[test]
fn a_ref_chain_disagreement_fails_the_run() {
    let mut world = World::new(
        "doctor-refs",
        &sealed_world_doc("single"),
        &[("s3drive/data/a", 1 << 20)],
    );
    {
        let conn = rusqlite::Connection::open(world.catalog_path()).unwrap();
        conn.execute("UPDATE chunk_refs SET size = size + 1", [])
            .unwrap();
    }
    seal_world(&world);
    let report = run(
        &world.context.config_path,
        &pool_probes(&world.context.data_dir, &no_legacy),
    );
    let check = &pool_checks_only(&report, "pool refs")[0];
    assert_eq!(check.level, Level::Fail, "{check:?}");
    assert!(
        check.detail.contains("generation disagrees with its refs"),
        "{check:?}"
    );
    assert!(
        check.detail.contains("size or encoding disagrees"),
        "{check:?}"
    );
    assert_eq!(report.failures(), 1, "{}", report.render());
    world.close_and_drop();
}

#[test]
fn a_member_without_a_registry_row_warns() {
    let mut world = World::new(
        "doctor-registry",
        &sealed_world_doc("single"),
        &[("s3drive/data/a", 1 << 20)],
    );
    let holders: Vec<String> = {
        let conn = rusqlite::Connection::open(world.catalog_path()).unwrap();
        let mut stmt = conn
            .prepare("SELECT DISTINCT member_id FROM chunk_pieces")
            .unwrap();
        stmt.query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .map(|row| row.unwrap())
            .collect()
    };
    let free = ["aws", "r2"]
        .into_iter()
        .find(|id| !holders.iter().any(|held| held == id))
        .expect("one piece leaves one member free");
    {
        let conn = rusqlite::Connection::open(world.catalog_path()).unwrap();
        conn.execute("DELETE FROM capacity WHERE member_id = ?1", [free])
            .unwrap();
        conn.execute(
            "DELETE FROM placement_counters WHERE member_id = ?1",
            [free],
        )
        .unwrap();
        conn.execute("DELETE FROM members WHERE id = ?1", [free])
            .unwrap();
    }
    seal_world(&world);
    let report = run(
        &world.context.config_path,
        &pool_probes(&world.context.data_dir, &no_legacy),
    );
    let check = &pool_checks_only(&report, "pool registry")[0];
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(check.detail.contains(free), "{check:?}");
    assert!(check.detail.contains("no row for"), "{check:?}");
    assert!(report.all_ok());
    world.close_and_drop();
}

#[test]
fn legacy_journal_present_warns_and_unchecked_says_so() {
    let (dir, path) = temp_config("pool-legacy", &pool_doc("single"));
    let data = dir.join("data");
    seal_control(&data, "aws", "https://aws.example.com");
    let present = |_: &Config, _: &PoolConfig, _: &Path| {
        LegacyJournalProbe::checked(true, "a listing returned 1 key(s)")
    };
    let report = run(&path, &pool_probes(&data, &present));
    let check = &pool_checks_only(&report, "pool legacy journal")[0];
    assert_eq!(check.level, Level::Warn, "{check:?}");
    assert!(check.detail.contains("harmless"), "{check:?}");
    assert!(check.detail.contains(".s3drive/journal/"), "{check:?}");
    assert!(report.all_ok(), "a warning does not fail doctor");

    let unchecked = |_: &Config, _: &PoolConfig, _: &Path| {
        LegacyJournalProbe::unchecked("no sealed credentials at C:/keys/aws.dpapi")
    };
    let report = run(&path, &pool_probes(&data, &unchecked));
    let check = &pool_checks_only(&report, "pool legacy journal")[0];
    assert_eq!(check.level, Level::Pass, "{check:?}");
    assert!(check.detail.contains("not checked"), "{check:?}");
    assert!(check.detail.contains("no sealed credentials"), "{check:?}");
}
