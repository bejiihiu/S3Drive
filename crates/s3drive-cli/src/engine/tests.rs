#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;
use std::time::Duration;

use s3drive_config::{Addressing, CapabilityState};
use s3drive_core::{ChecksumAlgorithm, WriteCondition};
use s3drive_metadata::{JournalOpType, JournalState, JournalStore, NamespaceStore, StagingStore};
use s3drive_namespace::Revision;

use super::*;

fn document(root: &std::path::Path) -> Config {
    Config::from_toml_str(&format!(
        r#"
[global]
max_concurrent_requests = 6

[cache]
directory = {}
max_size = "2GiB"
block_size = "1MiB"

[mounts.work]
endpoint = "https://s3.example.com"
region = "auto"
bucket = "my-projects"
prefix = "workspace"
drive_letter = "S:"
namespace = "native"
cache_mode = "aggressive"
# tests sign with whatever the SDK chain finds: no key file is written here
use_installer_credentials = false
# small enough for the 16 MiB cut below: a provider takes 10000 parts, so the
# two numbers have to agree (16 MiB x 10000 = 156 GiB)
volume_size = "100GiB"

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
    let root = s3drive_testkit::TestDir::new("cli-engine");
    let config = document(&root);
    let mount = config.mounts["work"].clone();
    let layout = Layout::under(&root);

    let opened = runtime()
        .block_on(open(
            "work",
            &config,
            &mount,
            &layout,
            Recovery::default(),
            false,
        ))
        .unwrap();

    let engine = opened.live.engine.config();
    assert_eq!(engine.staging_dir, layout.staging("work"));
    assert_eq!(engine.part_size, 16 * 1024 * 1024);
    assert_eq!(engine.store_timeout, Some(Duration::from_secs(900)));
    assert!(!engine.unconditional_commits);
    assert_eq!(
        engine.part_concurrency, 4,
        "multipart.max_concurrency reaches the engine"
    );
    assert_eq!(
        opened.live.engine.block_size(),
        1024 * 1024,
        "the cache block size comes from the document, not a constant"
    );
    assert!(layout.index("work").is_file(), "the index was not opened");

    // a mount with nothing to settle still says so
    assert!(
        opened.startup.render().contains("0 recovered"),
        "{}",
        opened.startup.render()
    );

    // the document states no capability, so the mount has to say so
    let notices = &opened.live.notices;
    assert_eq!(notices.len(), 1, "{notices:?}");
    let notice = notices.first().expect("a note is owed here");
    assert!(notice.contains("[mounts.work.capabilities]"), "{notice}");
    // and an optimistic mount holds no exclusive lock
    assert!(opened.live.lock.is_none());

    drop(opened);
    // the index and cache hold handles until they drop; a cleanup that
    // races them is not what this test is about
}

#[test]
fn a_stated_profile_reaches_the_client_and_silences_the_note() {
    let root = s3drive_testkit::TestDir::new("cli-profile");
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
fn a_stated_conditional_delete_reaches_the_client() {
    use s3drive_storage::ConditionalWriteSupport;
    let root = s3drive_testkit::TestDir::new("cli-cdel");
    let mut config = document(&root);
    let mount = config.mounts.get_mut("work").unwrap();
    // a custom endpoint assumes nothing until the document states an answer
    mount.endpoint = "https://minio.example.com".to_owned();
    mount.capabilities.conditional_writes = CapabilityState::Confirmed;
    let silent = mount.clone();

    let store = open_store("work", &silent, &config).unwrap();
    assert_eq!(store.conditional_delete(), ConditionalWriteSupport::Unknown);

    let mut confirmed = silent.clone();
    confirmed.capabilities.conditional_delete = CapabilityState::Confirmed;
    let store = open_store("work", &confirmed, &config).unwrap();
    assert_eq!(
        store.conditional_delete(),
        ConditionalWriteSupport::Confirmed
    );

    let mut unavailable = silent;
    unavailable.capabilities.conditional_delete = CapabilityState::Unavailable;
    let store = open_store("work", &unavailable, &config).unwrap();
    assert_eq!(
        store.conditional_delete(),
        ConditionalWriteSupport::Unavailable
    );
}

#[test]
fn an_unconfirmed_profile_refuses_the_first_commit() {
    // the store is a real adapter over a bogus endpoint: the refusal has to
    // happen before any request, so nothing here is slow or flaky
    let root = s3drive_testkit::TestDir::new("cli-refusal");
    let config = document(&root);
    let mount = config.mounts["work"].clone();
    let layout = Layout::under(&root);
    let rt = runtime();
    let opened = rt
        .block_on(open(
            "work",
            &config,
            &mount,
            &layout,
            Recovery::default(),
            false,
        ))
        .unwrap();

    rt.block_on(opened.live.engine.create_file("", "first.txt"))
        .unwrap();
    let handle = rt
        .block_on(
            opened
                .live
                .engine
                .open("first.txt", s3drive_fs::Access::ReadWrite),
        )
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
    drop(opened);
}

#[test]
fn the_escape_hatch_is_what_makes_the_engine_write_unconditionally() {
    let root = s3drive_testkit::TestDir::new("cli-hatch");
    let mut config = document(&root);
    config.mounts.get_mut("work").unwrap().unconditional_commits = true;
    let mount = config.mounts["work"].clone();
    let layout = Layout::under(&root);

    assert!(engine_config("work", Some(&mount), &layout).unconditional_commits);
    // and an operator who accepted the trade does not get lectured
    assert!(provider::unproven_notice("work", &mount).is_none());
}

#[test]
fn a_missing_key_file_stops_the_mount_instead_of_guessing() {
    let root = s3drive_testkit::TestDir::new("cli-keys");
    std::fs::create_dir_all(&root).unwrap();
    let mut config = document(&root);
    let mount = config.mounts.get_mut("work").unwrap();
    mount.use_installer_credentials = true;
    mount.credentials_file = Some(root.join("nope.dpapi"));
    let mount = mount.clone();
    let layout = Layout::under(&root);

    let error = runtime()
        .block_on(open(
            "work",
            &config,
            &mount,
            &layout,
            Recovery::default(),
            false,
        ))
        .err()
        .expect("a missing key file stops the mount");
    let text = error.to_string();
    assert!(text.contains("use_installer_credentials = false"), "{text}");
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

    let root = s3drive_testkit::TestDir::new("cli-fixture");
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
    let live = runtime().block_on(open(
        "work",
        &config,
        &mount,
        &layout,
        Recovery::default(),
        false,
    ));
    assert!(live.is_ok(), "{:?}", live.err().map(|e| e.to_string()));
    drop(live);
}

#[test]
fn the_cache_budgets_and_modes_come_from_the_document() {
    let config = Config::from_toml_str(
        "[cache]\nmax_size = \"2GiB\"\n\
             [mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
             namespace = \"native\"\ncache_mode = \"aggressive\"\n",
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
}

#[test]
fn a_prefix_the_namespace_refuses_is_a_configuration_message() {
    // an empty prefix is fine for the file and meaningless as a service
    // prefix; a doubled separator is fine for the file and not a native
    // prefix either
    let mut mount = Config::from_toml_str(
        "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\nprefix = \"\"\n\
         namespace = \"native\"\n",
    )
    .unwrap()
    .mounts
    .remove("work")
    .unwrap();
    mount.namespace = s3drive_config::NamespaceMode::Managed;
    let error = namespace_mode("work", &mount).unwrap_err();
    assert!(error.to_string().contains("mounts.work"), "{error}");

    let mut native = Config::from_toml_str(
        "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\nprefix = \"workspace\"\n\
         namespace = \"native\"\n",
    )
    .unwrap()
    .mounts
    .remove("work")
    .unwrap();
    native.namespace = s3drive_config::NamespaceMode::Native;
    native.prefix = "a//b".to_owned();
    let error = namespace_mode("work", &native).unwrap_err();
    assert!(error.to_string().contains("native prefix"), "{error}");
}

/// One mount's index + staging root, seeded with the wreckage a crash
/// leaves: an operation with nothing staged, one whose staged bytes are
/// gone, and one the bucket already accepted.
struct Crash {
    root: s3drive_testkit::TestDir,
    committed: PathBuf,
    open_before: usize,
}

impl Crash {
    fn seed(tag: &str) -> Self {
        let root = s3drive_testkit::TestDir::new(&format!("cli-mount-{tag}"));
        let config = document(&root);
        let mount = config.mounts["work"].clone();
        let layout = Layout::under(&root);
        std::fs::create_dir_all(layout.staging("work")).unwrap();

        let now = SystemTime::now();
        let mode = namespace_mode("work", &mount).unwrap();
        let mut db = MetadataDb::open(&layout.index("work"), mode, now).unwrap();
        let root_id = db.root_id();
        // a crash is not fresh: the pass only settles operations nobody
        // has touched for a minute
        let then = now - Duration::from_secs(600);

        let pending = db
            .create_file(root_id, "pending.bin", 0, Revision::none(), now)
            .unwrap()
            .id;
        db.begin_journal(pending, JournalOpType::Put, Revision::none(), None, then)
            .unwrap();

        let gone = layout.staging("work").join("gone.bin");
        let staged = db
            .create_file(root_id, "staged.bin", 0, Revision::none(), now)
            .unwrap()
            .id;
        let op = db
            .begin_journal(
                staged,
                JournalOpType::Put,
                Revision::none(),
                Some(gone.clone()),
                then,
            )
            .unwrap();
        db.transition_journal(op.id, JournalState::Staged, then)
            .unwrap();

        let committed = layout.staging("work").join("committed.bin");
        std::fs::write(&committed, vec![1u8; 64]).unwrap();
        let done = db
            .create_file(root_id, "committed.bin", 0, Revision::none(), now)
            .unwrap()
            .id;
        db.register_staging(&committed, Some(done), 64, now)
            .unwrap();
        let op = db
            .begin_journal(
                done,
                JournalOpType::Put,
                Revision::none(),
                Some(committed.clone()),
                then,
            )
            .unwrap();
        for next in [
            JournalState::Staged,
            JournalState::Uploading,
            JournalState::Committed,
        ] {
            db.transition_journal(op.id, next, then).unwrap();
        }
        let open_before = db.list_pending_journal().unwrap().len();
        drop(db);
        Self {
            root,
            committed,
            open_before,
        }
    }
}

/// A mount settles the journal *before* the engine exists: by the time
/// `open` hands the engine out there is nothing left for the engine's own
/// scan to examine. That counter is the order the volume depends on.
#[test]
fn the_mount_path_settles_the_journal_before_the_engine_takes_the_index() {
    let crash = Crash::seed("settles");
    let config = document(&crash.root);
    let mount = config.mounts["work"].clone();
    let layout = Layout::under(&crash.root);
    assert_eq!(crash.open_before, 3);

    let opened = runtime()
        .block_on(open(
            "work",
            &config,
            &mount,
            &layout,
            Recovery::default(),
            false,
        ))
        .unwrap();

    let journal = opened.startup.journal().expect("the journal pass ran");
    assert_eq!(journal.len(), 3, "{:?}", journal.actions());
    assert_eq!(
        opened.startup.puts().expect("the scan ran").examined,
        0,
        "the engine's scan found nothing, because the pass above settled it first"
    );
    let text = opened.startup.render();
    assert!(text.contains("3 recovered"), "{text}");
    assert!(
        !crash.committed.exists(),
        "a committed operation releases its staging copy: {text}"
    );
    drop(opened);

    // and the index really is clean, not just the report
    let mode = namespace_mode("work", &mount).unwrap();
    let db = MetadataDb::open(&layout.index("work"), mode, SystemTime::now()).unwrap();
    assert!(db.list_pending_journal().unwrap().is_empty());
}

/// `--no-recover` is a real "touch nothing": no journal row moves, no
/// staging file goes, and the report says the mount is on its own.
#[test]
fn mounting_without_recovery_leaves_every_journal_row_open() {
    let crash = Crash::seed("no-recover");
    let config = document(&crash.root);
    let mount = config.mounts["work"].clone();
    let layout = Layout::under(&crash.root);

    let opened = runtime()
        .block_on(open("work", &config, &mount, &layout, Recovery::Off, false))
        .unwrap();

    assert!(opened.startup.journal().is_none());
    assert!(opened.startup.orphans().is_none());
    assert!(opened.startup.puts().is_none());
    let text = opened.startup.render();
    assert!(text.contains("--no-recover"), "{text}");
    assert!(
        crash.committed.exists(),
        "no pass ran, so the staging copy stays"
    );
    drop(opened);

    let mode = namespace_mode("work", &mount).unwrap();
    let db = MetadataDb::open(&layout.index("work"), mode, SystemTime::now()).unwrap();
    assert_eq!(
        db.list_pending_journal().unwrap().len(),
        3,
        "every operation is exactly where the crash left it"
    );
}

/// `--sweep` removes what nothing owns at mount time; without it the same
/// file is only counted.
#[test]
fn a_sweep_at_mount_removes_what_no_longer_belongs() {
    for sweep in [false, true] {
        let crash = Crash::seed(&format!("sweep-{sweep}"));
        let config = document(&crash.root);
        let mount = config.mounts["work"].clone();
        let layout = Layout::under(&crash.root);
        let orphan = layout.staging("work").join("nobody.bin");
        std::fs::write(&orphan, vec![3u8; 1024]).unwrap();
        // the sweep only looks at leftovers older than its grace
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&orphan)
            .unwrap();
        file.set_modified(SystemTime::now() - Duration::from_secs(2 * 60 * 60))
            .unwrap();

        let opened = runtime()
            .block_on(open(
                "work",
                &config,
                &mount,
                &layout,
                Recovery::On { sweep },
                false,
            ))
            .unwrap();

        let text = opened.startup.render();
        assert_eq!(orphan.exists(), !sweep, "{text}");
        if sweep {
            assert!(text.contains("removed 1 file (1.0 KiB)"), "{text}");
        } else {
            assert!(text.contains("1 file (1.0 KiB) (dry run"), "{text}");
        }
        drop(opened);
    }
}
