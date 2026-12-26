#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::*;
use crate::engine_state::{
    CacheSummary, ConflictSummary, IndexInfo, JournalSummary, StagingSummary,
};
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
