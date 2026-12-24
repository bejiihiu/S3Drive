#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use s3drive_config::{Addressing, CapabilityState};
use s3drive_core::{ChecksumAlgorithm, WriteCondition};

use super::*;

fn document(root: &std::path::Path) -> Config {
    Config::from_toml_str(&format!(
        r#"
[global]
max_concurrent_requests = 6

[cache]
directory = {}
max_size = "2GiB"

[mounts.work]
endpoint = "https://s3.example.com"
region = "auto"
bucket = "my-projects"
prefix = "workspace"
drive_letter = "S:"
cache_mode = "aggressive"
# tests sign with whatever the SDK chain finds: no key file is written here
use_installer_credentials = false

[mounts.work.multipart]
part_size = "16MiB"
max_concurrency = 4

[mounts.work.deadlines]
metadata_ms = 5000
io_ms = 60000
commit_ms = 900000
"#,
        format_args!("{:?}", root.join("cache").to_string_lossy())
    ))
    .unwrap()
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn the_engine_gets_the_values_the_document_names() {
    let root = std::env::temp_dir().join(format!("s3drive-cli-engine-{}", uuid_like()));
    let config = document(&root);
    let mount = config.mounts["work"].clone();
    let layout = Layout::under(&root);

    let live = runtime()
        .block_on(open("work", &config, &mount, &layout))
        .unwrap();

    let engine = live.engine.config();
    assert_eq!(engine.staging_dir, layout.staging("work"));
    assert_eq!(engine.part_size, 16 * 1024 * 1024);
    assert_eq!(engine.store_timeout, Some(Duration::from_secs(900)));
    assert!(!engine.unconditional_commits);
    assert!(layout.index("work").is_file(), "the index was not opened");

    // the document states no capability, so the mount has to say so
    let notice = live.notice.as_deref().expect("a note is owed here");
    assert!(notice.contains("[mounts.work.capabilities]"), "{notice}");

    drop(live);
    // the index and cache hold handles until they drop; a cleanup that
    // races them is not what this test is about
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_stated_profile_reaches_the_client_and_silences_the_note() {
    let root = std::env::temp_dir().join(format!("s3drive-cli-profile-{}", uuid_like()));
    let mut config = document(&root);
    let mount = config.mounts.get_mut("work").unwrap();
    mount.capabilities.conditional_writes = CapabilityState::Confirmed;
    mount.capabilities.conditional_complete = CapabilityState::Confirmed;
    mount.capabilities.multipart = CapabilityState::Confirmed;
    mount.capabilities.checksums = vec![ChecksumAlgorithm::Sha256];
    mount.capabilities.addressing = Addressing::Path;
    let mount = mount.clone();

    let store = open_store("work", &mount, &config).unwrap();
    let caps = store.capabilities();
    assert!(caps.conditional_writes.is_confirmed());
    assert!(caps.supports_complete_condition(&WriteCondition::CreateNew));
    assert!(caps.multipart);
    assert!(caps.path_style, "path-style came from the document");
    assert_eq!(caps.checksums, vec![ChecksumAlgorithm::Sha256]);
    assert!(provider::unproven_notice("work", &mount).is_none());
}

#[test]
fn an_unconfirmed_profile_refuses_the_first_commit() {
    // the store is a real adapter over a bogus endpoint: the refusal has to
    // happen before any request, so nothing here is slow or flaky
    let root = std::env::temp_dir().join(format!("s3drive-cli-refusal-{}", uuid_like()));
    let config = document(&root);
    let mount = config.mounts["work"].clone();
    let layout = Layout::under(&root);
    let rt = runtime();
    let live = rt.block_on(open("work", &config, &mount, &layout)).unwrap();

    rt.block_on(live.engine.create_file("", "first.txt"))
        .unwrap();
    let handle = rt
        .block_on(live.engine.open("first.txt", s3drive_fs::Access::ReadWrite))
        .unwrap();
    rt.block_on(handle.write_at(0, b"one byte")).unwrap();
    let error = rt.block_on(handle.flush()).unwrap_err();
    assert!(
        matches!(
            error,
            s3drive_fs::FsError::ConditionalWritesUnavailable { .. }
        ),
        "got {error:?}"
    );
    drop(handle);
    drop(live);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn the_escape_hatch_is_what_makes_the_engine_write_unconditionally() {
    let root = std::env::temp_dir().join(format!("s3drive-cli-hatch-{}", uuid_like()));
    let mut config = document(&root);
    config.mounts.get_mut("work").unwrap().unconditional_commits = true;
    let mount = config.mounts["work"].clone();
    let layout = Layout::under(&root);

    assert!(engine_config("work", &mount, &layout).unconditional_commits);
    // and an operator who accepted the trade does not get lectured
    assert!(provider::unproven_notice("work", &mount).is_none());
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_missing_key_file_stops_the_mount_instead_of_guessing() {
    let root = std::env::temp_dir().join(format!("s3drive-cli-keys-{}", uuid_like()));
    std::fs::create_dir_all(&root).unwrap();
    let mut config = document(&root);
    let mount = config.mounts.get_mut("work").unwrap();
    mount.use_installer_credentials = true;
    mount.credentials_file = Some(root.join("nope.dpapi"));
    let mount = mount.clone();
    let layout = Layout::under(&root);

    let error = runtime()
        .block_on(open("work", &config, &mount, &layout))
        .err()
        .expect("a missing key file stops the mount");
    let text = error.to_string();
    assert!(text.contains("use_installer_credentials = false"), "{text}");
    let _ = std::fs::remove_dir_all(&root);
}

/// The file the installer writes is the file the mount reads: same crate,
/// same blob format, and the keys arrive at the client as they went in.
#[cfg(all(feature = "setup", windows))]
#[test]
fn the_installers_key_file_is_what_the_mount_reads() {
    use s3drive_installer::layout::Layout as InstallerLayout;
    use s3drive_installer::secret;
    use s3drive_service::{CommandOutput, CommandRunner, ServiceError};

    struct IcqalsOk;
    impl CommandRunner for IcqalsOk {
        fn run(&self, _program: &str, _args: &[String]) -> Result<CommandOutput, ServiceError> {
            Ok(CommandOutput {
                success: true,
                exit_code: Some(0),
                stdout: String::new(),
                stderr: String::new(),
            })
        }
    }

    let root = std::env::temp_dir().join(format!("s3drive-cli-fixture-{}", uuid_like()));
    std::fs::create_dir_all(&root).unwrap();
    let install = InstallerLayout::rooted(&root);
    let keys = s3drive_installer::Credentials::new("AKIAEXAMPLEKEY", "top-secret-value");
    secret::write(&install, &keys, secret::Scope::CurrentUser, &IcqalsOk).unwrap();

    let mut config = document(&root);
    let mount = config.mounts.get_mut("work").unwrap();
    mount.use_installer_credentials = true;
    mount.credentials_file = Some(install.credentials());
    let mount = mount.clone();

    let loaded = crate::credentials::load("work", &mount).unwrap();
    assert_eq!(loaded.access_key(), "AKIAEXAMPLEKEY");
    assert_eq!(loaded.secret_key(), "top-secret-value");

    // and the whole mount opens over that file
    let layout = Layout::under(&root);
    let live = runtime().block_on(open("work", &config, &mount, &layout));
    assert!(live.is_ok(), "{:?}", live.err().map(|e| e.to_string()));
    drop(live);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn the_cache_budgets_and_modes_come_from_the_document() {
    let config = Config::from_toml_str(
        "[cache]\nmax_size = \"2GiB\"\n\
             [mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
             cache_mode = \"aggressive\"\n",
    )
    .unwrap();
    let mount = &config.mounts["work"];
    assert_eq!(
        engine_cache_mode(mount.cache_mode),
        EngineCacheMode::AggressivePrefetch
    );
    assert_eq!(
        l1_budget(2 * 1024 * 1024 * 1024),
        2 * 1024 * 1024 * 1024 / 10
    );
    assert_eq!(l1_budget(64 * 1024 * 1024), L1_FLOOR_BYTES);
    assert_eq!(l1_budget(8 * 1024 * 1024 * 1024), L1_CEILING_BYTES);
    assert_eq!(CACHE_BLOCK_BYTES, 4096);
}

#[test]
fn a_prefix_the_namespace_refuses_is_a_configuration_message() {
    // an empty prefix is fine for the file and meaningless as a service
    // prefix; a doubled separator is fine for the file and not a native
    // prefix either
    let mut mount = Config::from_toml_str(
        "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\nprefix = \"\"\n",
    )
    .unwrap()
    .mounts
    .remove("work")
    .unwrap();
    mount.namespace = s3drive_config::NamespaceMode::Managed;
    let error = namespace_mode("work", &mount).unwrap_err();
    assert!(error.to_string().contains("mounts.work"), "{error}");

    let mut native = Config::from_toml_str(
        "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\nprefix = \"a//b\"\n",
    )
    .unwrap()
    .mounts
    .remove("work")
    .unwrap();
    native.namespace = s3drive_config::NamespaceMode::Native;
    let error = namespace_mode("work", &native).unwrap_err();
    assert!(error.to_string().contains("native prefix"), "{error}");
}

/// No dependency for a unique temp name: the clock plus a counter is
/// enough for tests that only need different directories.
fn uuid_like() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("{nanos}-{}", NEXT.fetch_add(1, Ordering::Relaxed))
}
