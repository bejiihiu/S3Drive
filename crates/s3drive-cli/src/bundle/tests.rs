#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};

use s3drive_config::MountConfig;
use s3drive_service::ServiceManager;

use super::*;
use crate::doctor::EndpointProbe;
use crate::engine_state::MountState;

/// A mount whose letter is free, whose endpoint answers and whose index was
/// never created: every check the bundle carries passes, so a test that cares
/// about the files is not fighting the report.
const HEALTHY: &str = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b"
drive_letter = "S:"
namespace = "native"

[mounts.production.capabilities]
conditional_writes = "confirmed"
"#;

fn scratch(tag: &str) -> s3drive_testkit::TestDir {
    s3drive_testkit::TestDir::new(&format!("cli-bundle-{tag}"))
}

fn config_at(root: &Path, text: &str) -> PathBuf {
    let path = root.join("config.toml");
    std::fs::write(&path, text).unwrap();
    path
}

fn service() -> ServiceManager {
    struct Answers(s3drive_service::CommandOutput);

    impl s3drive_service::CommandRunner for Answers {
        fn run(
            &self,
            _program: &str,
            _raw_args: &[String],
        ) -> Result<s3drive_service::CommandOutput, s3drive_service::ServiceError> {
            Ok(self.0.clone())
        }
    }

    // the SCM is never asked: `status` reports what the command line answers,
    // and a bundle has to be writable on a machine where it answers nothing
    ServiceManager::new(
        "S3Drive",
        std::sync::Arc::new(Answers(s3drive_service::CommandOutput {
            success: false,
            exit_code: Some(1060),
            stdout: String::new(),
            stderr: "[SC] OpenService FAILED 1060:".to_owned(),
        })),
    )
}

fn free(_: &str) -> bool {
    true
}

fn reachable(_: &str) -> EndpointProbe {
    EndpointProbe {
        ok: true,
        detail: "reachable".to_owned(),
    }
}

fn no_engine(_: &str, _: &MountConfig, _: &Path) -> MountState {
    MountState::default()
}

fn no_legacy(
    _: &s3drive_config::Config,
    _: &s3drive_config::PoolConfig,
    _: &Path,
) -> doctor::LegacyJournalProbe {
    doctor::LegacyJournalProbe::checked(false, "nothing under .s3drive/journal/")
}

fn inputs<'a>(
    config_path: &'a Path,
    data_dir: &'a Path,
    layout: &'a Layout,
    service: &'a ServiceManager,
    endpoint: &'a dyn Fn(&str) -> EndpointProbe,
) -> Inputs<'a> {
    Inputs {
        config_path,
        data_dir,
        layout,
        service,
        drive_letter_free: &free,
        probe_endpoint: endpoint,
        engine_state: &no_engine,
        legacy_journal: &no_legacy,
    }
}

/// Everything the file list promises is there, and nothing in the directory
/// names a key -- the one thing a bundle must never do is leak the keys the
/// whole product keeps out of its document.
#[test]
fn a_bundle_holds_its_files_and_no_secret() {
    let root = scratch("files");
    let config = config_at(&root, HEALTHY);
    let data_dir = root.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::write(
        data_dir.join(s3drive_service::INSTALL_MANIFEST_FILE_NAME),
        "version = \"0.1.0\"\nautostart = \"logon-task\"\n\
         binary = \"C:\\\\ProgramData\\\\S3Drive\\\\bin\\\\s3drive.exe\"\n\
         config = \"C:\\\\ProgramData\\\\S3Drive\\\\config.toml\"\n\
         credentials = \"C:\\\\ProgramData\\\\S3Drive\\\\credentials.dpapi\"\n\
         mount = \"production\"\n",
    )
    .unwrap();
    let layout = Layout::under(root.join("engine"));
    let service = service();
    let out = root.join("report");

    let bundle = write(
        &out,
        &inputs(&config, &data_dir, &layout, &service, &reachable),
    )
    .unwrap();

    for expected in [
        "version.txt",
        "config.toml",
        "status.json",
        "doctor.txt",
        "mounts.txt",
        "logs.txt",
        "metrics.txt",
        "install-manifest.toml",
        "pool.json",
        "bundle.json",
    ] {
        assert!(
            out.join(expected).is_file(),
            "{expected} is missing from {:?}",
            bundle.files
        );
        assert!(
            bundle.files.iter().any(|(name, _)| name == expected),
            "{expected} is not in the index: {:?}",
            bundle.files
        );
    }

    // the document came back through the parser, so it is the whole document
    let text = std::fs::read_to_string(out.join("config.toml")).unwrap();
    assert!(text.contains("namespace = \"native\""), "{text}");
    assert!(text.contains("part_size"), "{text}");
    let status = std::fs::read_to_string(out.join("status.json")).unwrap();
    assert!(status.contains("\"production\""), "{status}");
    assert!(status.contains("\"schema\""), "{status}");
    let doctor = std::fs::read_to_string(out.join("doctor.txt")).unwrap();
    assert!(doctor.contains("ok   version"), "{doctor}");
    let mounts = std::fs::read_to_string(out.join("mounts.txt")).unwrap();
    assert!(mounts.contains("production"), "{mounts}");
    assert!(mounts.contains("not mounted"), "{mounts}");

    // the index names every file the directory holds (it does not list itself:
    // an index that counted its own size would have to be written twice)
    let index: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("bundle.json")).unwrap()).unwrap();
    assert_eq!(index["schema"], BUNDLE_SCHEMA);
    assert_eq!(index["tool"], "s3drive");
    let listed = index["files"].as_array().unwrap().len();
    let on_disk = std::fs::read_dir(&out).unwrap().count();
    assert_eq!(listed + 1, on_disk, "{index}");

    // a document with no [pool] still gets a pool.json, saying so
    let pool_text = std::fs::read_to_string(out.join("pool.json")).unwrap();
    let pool: serde_json::Value = serde_json::from_str(&pool_text).unwrap();
    assert_eq!(pool["schema"], POOL_FILE_SCHEMA);
    assert!(pool["pool"].is_null(), "{pool}");
    let note = pool["notes"]["fields"].as_str().unwrap();
    assert!(note.contains("no [pool] table"), "{note}");

    assert!(!bundle.render().is_empty());
    assert_no_secret(&out);
}

/// A document nobody can parse is a finding, not a reason to give up -- and the
/// parser's own message is not allowed to carry the line it choked on.
#[test]
fn a_broken_document_is_reported_without_its_secret() {
    let root = scratch("broken");
    let config = config_at(
        &root,
        "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
         access_key = \"AKIAIOSFODNN7EXAMPLE\"\nsecret_key = \"shhh-do-not-ship\"\n",
    );
    let data_dir = root.join("data"); // no manifest: a portable machine
    let layout = Layout::under(root.join("engine"));
    let service = service();
    let out = root.join("report");

    write(
        &out,
        &inputs(&config, &data_dir, &layout, &service, &reachable),
    )
    .unwrap();

    assert!(out.join("config.error.txt").is_file());
    assert!(!out.join("config.toml").exists());
    let error = std::fs::read_to_string(out.join("config.error.txt")).unwrap();
    assert!(error.contains("does not load"), "{error}");
    assert!(!error.contains("AKIA"), "{error}");
    // and the doctor report says the same thing rather than dying on it
    let doctor = std::fs::read_to_string(out.join("doctor.txt")).unwrap();
    assert!(doctor.contains("FAIL config"), "{doctor}");
    // the mount list is unavailable for the same reason, and says so
    let mounts = std::fs::read_to_string(out.join("mounts.txt")).unwrap();
    assert!(!mounts.is_empty(), "{mounts}");

    assert_no_secret(&out);
}

/// A machine with no document at all still produces a bundle: that is the state
/// a fresh or wiped install is in, and it is the most useful thing to see.
#[test]
fn a_machine_without_a_document_still_produces_a_bundle() {
    let root = scratch("missing");
    let config = root.join("no-such-config.toml");
    let data_dir = root.join("data");
    let layout = Layout::under(root.join("engine"));
    let service = service();
    let out = root.join("report");

    write(
        &out,
        &inputs(&config, &data_dir, &layout, &service, &reachable),
    )
    .unwrap();

    let note = std::fs::read_to_string(out.join("config.missing.txt")).unwrap();
    assert!(note.contains("no configuration document"), "{note}");
    let status = std::fs::read_to_string(out.join("status.json")).unwrap();
    assert!(status.contains("missing"), "{status}");
}

/// The two files this build cannot fill say why: there is no log file, and
/// whether the metric surface exists is a build-time fact.
#[test]
fn the_log_note_and_the_metrics_file_say_what_they_are() {
    let root = scratch("logs");
    let config = config_at(&root, HEALTHY);
    let data_dir = root.join("data");
    let layout = Layout::under(root.join("engine"));
    let service = service();
    let out = root.join("report");

    write(
        &out,
        &inputs(&config, &data_dir, &layout, &service, &reachable),
    )
    .unwrap();

    let logs = std::fs::read_to_string(out.join("logs.txt")).unwrap();
    assert!(logs.contains("no log file"), "{logs}");
    assert!(logs.contains("event log"), "{logs}");
    let metrics = std::fs::read_to_string(out.join("metrics.txt")).unwrap();
    assert!(!metrics.trim().is_empty(), "an empty metrics file");
    let manifest = std::fs::read_to_string(out.join("install-manifest.txt")).unwrap();
    assert!(manifest.contains("not installed by setup"), "{manifest}");
    let version = std::fs::read_to_string(out.join("version.txt")).unwrap();
    assert!(version.contains(env!("CARGO_PKG_VERSION")), "{version}");
}

/// The bundle is a diagnosis, so an unreachable endpoint is written, not thrown:
/// exit code, files and the report all survive it.
#[test]
fn an_unreachable_endpoint_is_a_finding_not_a_failed_bundle() {
    let root = scratch("dead-endpoint");
    let config = config_at(&root, HEALTHY);
    let data_dir = root.join("data");
    let layout = Layout::under(root.join("engine"));
    let service = service();
    let out = root.join("report");
    let dead = |_: &str| EndpointProbe {
        ok: false,
        detail: "timed out".to_owned(),
    };

    write(&out, &inputs(&config, &data_dir, &layout, &service, &dead)).unwrap();

    let doctor = std::fs::read_to_string(out.join("doctor.txt")).unwrap();
    assert!(doctor.contains("FAIL endpoint"), "{doctor}");
    assert!(doctor.contains("timed out"), "{doctor}");
}

/// A path that is already a file is refused by name: writing over it would
/// destroy the thing the person meant to send.
#[test]
fn a_bundle_path_that_is_a_file_is_refused() {
    let root = scratch("taken");
    let config = config_at(&root, HEALTHY);
    let data_dir = root.join("data");
    let layout = Layout::under(root.join("engine"));
    let service = service();
    let out = root.join("report.txt");
    std::fs::write(&out, "not a directory").unwrap();

    let error = write(
        &out,
        &inputs(&config, &data_dir, &layout, &service, &reachable),
    )
    .expect_err("a file in the way is an error");
    assert!(error.to_string().contains("report.txt"), "{error}");
    assert_eq!(std::fs::read_to_string(&out).unwrap(), "not a directory");
}

/// The redactor is the one thing standing between a hand-edited document and a
/// key in a support ticket, so it is pinned on its own.
#[test]
fn the_redactor_drops_the_lines_that_name_a_key() {
    let text = "\
endpoint = \"https://s3.example.com\"
access_key = \"AKIAIOSFODNN7EXAMPLE\"
secret_key = \"shhh\"
aws_secret_access_key = \"shhh\"
password = \"hunter2\"
use_installer_credentials = true
credentials_file = \"C:/ProgramData/S3Drive/credentials.dpapi\"
bucket = \"b\"
error: unknown field `access_key`, expected one of `endpoint`, `bucket`
";
    let out = redacted(text);
    for secret in ["AKIA", "shhh", "hunter2", "access_key", "secret"] {
        assert!(!out.contains(secret), "{secret} survived:\n{out}");
    }
    // the settings a reader does want are still there
    assert!(
        out.contains("endpoint = \"https://s3.example.com\""),
        "{out}"
    );
    assert!(out.contains("use_installer_credentials = true"), "{out}");
    assert!(out.contains("credentials_file"), "{out}");
    assert!(out.contains("bucket = \"b\""), "{out}");
}

/// The pool block, on an allowlist: the chunk numbers and member rows are in
/// it, and no endpoint, bucket, key prefix, file key or sealed value is.
#[test]
fn pool_json_is_an_allowlist_on_the_chunk_model() {
    use crate::pool::fixtures::World;

    let doc = crate::pool::fixtures::chunk_document("mirror-2", "4MiB")
        .replace(
            "[pool.metadata]",
            "[[pool.chunks.rules]]\npath = \"media/\"\nprotection = \"mirror-2\"\n\n[pool.metadata]",
        )
        .replacen(
            "use_installer_credentials = false",
            "use_installer_credentials = true",
            1,
        );
    let mut world = World::new("bundle-pool", &doc, &[("s3drive/data/a", 1 << 20)]);
    seal_control(&world.context.data_dir, "aws", "https://aws.example.com");
    let layout = Layout::under(world.context.data_dir.clone());
    let service = service();
    let out = world.context.data_dir.join("report");
    write(
        &out,
        &Inputs {
            config_path: &world.context.config_path,
            data_dir: &world.context.data_dir,
            layout: &layout,
            service: &service,
            drive_letter_free: &free,
            probe_endpoint: &reachable,
            engine_state: &no_engine,
            legacy_journal: &no_legacy,
        },
    )
    .unwrap();

    let text = std::fs::read_to_string(out.join("pool.json")).unwrap();
    assert!(text.ends_with("}\n"), "{text}");
    let json: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(json["schema"], POOL_FILE_SCHEMA);
    assert_eq!(json["pool"]["name"], "prod");
    assert_eq!(json["pool"]["protection"], "mirror-2");
    assert_eq!(json["pool"]["mode"], "quota");
    assert_eq!(json["pool"]["state"], "healthy");
    assert_eq!(json["pool"]["reasons"].as_array().unwrap().len(), 0);
    assert_eq!(json["catalog"]["schema"], 3);
    assert_eq!(json["catalog"]["schema_expected"], 3);
    assert_eq!(json["catalog"]["present"], true);
    assert_eq!(json["catalog"]["measured"], true);
    assert_eq!(json["usage"]["logical"], 1 << 20);
    assert_eq!(json["usage"]["unique"], 1 << 20);
    assert_eq!(json["usage"]["data_stored"], 2 << 20);
    assert_eq!(json["usage"]["physical"], 2 << 20);
    assert_eq!(json["usage"]["files"], 1);
    assert_eq!(json["usage"]["chunks"], 1);
    assert_eq!(json["usage"]["pieces"], 2);
    assert_eq!(json["usage"]["generations"], 1);
    assert_eq!(json["usage"]["open_transactions"], 0);
    assert_eq!(json["usage"]["allocation_protection"], "mirror-2");
    assert_eq!(json["usage"]["declared_domains"], 2);
    assert_eq!(json["usage"]["allocation_total"], 100 * (1_u64 << 30));
    assert_eq!(json["capacity"]["mode"], "quota");
    assert_eq!(json["capacity"]["total"], 200 * (1_u64 << 30));
    assert_eq!(json["capacity"]["used"], 2 << 20);
    assert_eq!(json["domains"].as_array().unwrap().len(), 2);
    assert!(json["domains"][0]["members"].as_u64().unwrap() >= 1);
    assert_eq!(json["rules"][0]["path"], "media/");
    assert_eq!(json["rules"][0]["protection"], "mirror-2");
    assert_eq!(json["config"]["chunk_size"], 4 << 20);
    assert_eq!(json["config"]["block_cache_mb"], 64);
    assert_eq!(json["config"]["read_concurrency"], 4);
    assert_eq!(json["config"]["write_concurrency"], 2);
    assert_eq!(json["config"]["gc_grace_hours"], 24);
    assert_eq!(json["config"]["rule_count"], 1);
    let members = json["members"].as_array().unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(members[0]["id"], "aws");
    assert_eq!(members[0]["documented"], true);
    assert_eq!(members[0]["health"], "healthy");
    assert_eq!(members[0]["lifecycle"], "attached");
    assert_eq!(members[0]["failure_domain"], "provider:aws");
    assert_eq!(members[0]["limit"], 100 * (1_u64 << 30));

    // the allowlist, checked by the things that must not be in the file
    let lowered = text.to_ascii_lowercase();
    for leak in [
        "aws.example.com",
        "r2.example.com",
        "aws-bucket",
        "r2-bucket",
        "use_installer_credentials",
        "credentials_file",
        "https://",
        "secret",
        "s3drive/data",
        "s3drive/chunks",
    ] {
        assert!(
            !lowered.contains(leak),
            "{leak} leaked into pool.json:\n{text}"
        );
    }
    assert_no_secret(&out);
    world.close_and_drop();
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

/// Every file in the directory, one at a time: the check a reviewer would do by
/// hand before attaching the folder to a ticket.
fn assert_no_secret(dir: &Path) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let text = std::fs::read_to_string(&path).unwrap_or_default();
        let lowered = text.to_ascii_lowercase();
        for needle in ["access_key", "secret", "akia", "shhh", "hunter2"] {
            assert!(
                !lowered.contains(needle),
                "{needle} reached {:?}:\n{text}",
                path.file_name()
            );
        }
    }
}
