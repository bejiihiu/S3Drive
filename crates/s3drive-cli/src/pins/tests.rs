#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use s3drive_cache::fetcher::BoxFuture;
use s3drive_cache::{
    BlockFetchError, BlockFetcher, BlockKey, CacheConfig, CacheEngine, CacheMode, FetchRequest,
    inspect_cache_dir,
};
use s3drive_config::Config;
use s3drive_metadata::NamespaceStore;
use s3drive_namespace::{EntryId, Revision};

use super::*;

const BLOCK: u64 = 64 * 1024;
const FILE_BYTES: u64 = 2 * BLOCK;

/// Serves one block of a fixed width, so a warm-up is a real write into the
/// disk layer without a bucket anywhere near the test.
struct FakeFetcher {
    calls: AtomicUsize,
}

impl BlockFetcher for FakeFetcher {
    fn fetch_block<'a>(
        &'a self,
        _request: &'a FetchRequest,
        _token: CancellationToken,
    ) -> BoxFuture<'a, Result<Bytes, BlockFetchError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(Bytes::from(vec![0x7eu8; BLOCK as usize]))
        })
    }
}

fn scratch(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!("s3drive-cli-pins-{tag}-{nanos}"));
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn document(root: &Path, pins: &str) -> Config {
    Config::from_toml_str(&format!(
        r#"
[cache]
directory = {:?}
max_size = "1GiB"
block_size = "64KiB"

[mounts.work]
endpoint = "https://s3.example.com"
bucket = "b"
prefix = "workspace"
consistency = "readonly"
use_installer_credentials = false
{pins}
"#,
        root.join("cache").to_string_lossy()
    ))
    .unwrap()
}

/// An index on disk with `photos/` holding two files of `size` bytes, so a
/// pin has something to find. Returns the file ids in index order.
fn seed_index(layout: &Layout, size: u64) -> Vec<FileId> {
    std::fs::create_dir_all(layout.mount_dir("work")).unwrap();
    let mode = s3drive_namespace::NamespaceMode::Managed(
        s3drive_namespace::ManagedConfig::new("workspace").unwrap(),
    );
    let mut db = MetadataDb::open(&layout.index("work"), mode, SystemTime::now()).unwrap();
    let root = db.root_id();
    let photos = db.create_dir(root, "photos", SystemTime::now()).unwrap();
    let mut ids = Vec::new();
    for name in ["one.bin", "two.bin"] {
        let entry = db
            .create_file(
                photos.id,
                name,
                size,
                Revision::new(Some("\"etag-1\""), None),
                SystemTime::now(),
            )
            .unwrap();
        ids.push(FileId::from_uuid(entry.id.as_uuid()));
    }
    ids
}

async fn seed_cache(root: &Path, ids: &[FileId], size: u64) -> Arc<CacheEngine> {
    let config = CacheConfig::new(BLOCK, 1 << 20, 1 << 20, CacheMode::Standard).unwrap();
    let engine = CacheEngine::open(
        root.join("cache").join("work"),
        config,
        Arc::new(FakeFetcher {
            calls: AtomicUsize::new(0),
        }),
    )
    .await
    .unwrap();
    let revision =
        s3drive_core::Revision::from_etag(s3drive_core::Etag::new("\"etag-1\"").unwrap());
    for id in ids {
        for index in 0..size.div_ceil(BLOCK) {
            engine
                .put_block(
                    &BlockKey::new(*id, revision.clone(), index),
                    Bytes::from(vec![1u8; BLOCK as usize]),
                    false,
                )
                .await
                .unwrap();
        }
    }
    Arc::new(engine)
}

#[test]
fn a_directory_resolves_to_every_file_below_it() {
    let root = scratch("resolve");
    let layout = Layout::under(&root);
    let ids = seed_index(&layout, 32);
    let mode = engine::namespace_mode("work", &document(&root, "").mounts["work"]).unwrap();
    let index = MetadataDb::open_read_only(&layout.index("work"), mode).unwrap();

    let files = resolve_files(&index, "photos").unwrap();
    assert_eq!(files.len(), 2);
    let mut found: Vec<FileId> = files.iter().map(file_id).collect();
    found.sort();
    let mut expected = ids.clone();
    expected.sort();
    assert_eq!(found, expected);

    let one = resolve_files(&index, "photos/one.bin").unwrap();
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].name, "one.bin");

    let missing = resolve_files(&index, "photos/absent.bin").unwrap_err();
    assert!(
        missing.to_string().contains("not in this mount's index"),
        "{missing}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// The CLI path against a real index and a real block directory: pin marks
/// every cached block of the path, unpin hands them back, and a pin that
/// finds nothing says so through its "done" flag rather than looking like
/// success.
#[test]
fn pin_and_unpin_work_on_the_block_directory() {
    let root = scratch("offline");
    let layout = Layout::under(&root);
    let config = document(&root, "");
    let mount = config.mounts["work"].clone();
    let ids = seed_index(&layout, FILE_BYTES);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let engine = runtime.block_on(seed_cache(&root, &ids, FILE_BYTES));
    drop(engine);

    let cache_root = root.join("cache");
    let (text, complete) = offline(
        "work",
        &mount,
        &layout,
        &cache_root,
        "photos",
        PinAction::Pin,
    )
    .unwrap();
    assert!(complete, "{text}");
    assert!(text.contains("pinned \"photos\""), "{text}");
    assert!(text.contains("4 blocks"), "{text}");
    let report = inspect_cache_dir(cache_root.join("work")).unwrap();
    assert_eq!(report.pinned_entries, 4, "both files' blocks are kept");
    assert_eq!(report.pinned_bytes, 4 * BLOCK);

    let (text, complete) = offline(
        "work",
        &mount,
        &layout,
        &cache_root,
        "photos",
        PinAction::Unpin,
    )
    .unwrap();
    assert!(complete, "unpin has nothing to fail: {text}");
    assert!(text.contains("handed back"), "{text}");
    assert_eq!(
        inspect_cache_dir(cache_root.join("work"))
            .unwrap()
            .pinned_entries,
        0
    );

    // nothing cached under a third name: the pin did not reach its goal
    let empty = root.join("cache");
    let (text, complete) = offline(
        "work",
        &mount,
        &layout,
        &empty,
        "photos/one.bin",
        PinAction::Pin,
    )
    .unwrap();
    assert!(complete, "the blocks are still there: {text}");

    let other = scratch("offline-empty");
    let layout = Layout::under(&other);
    let config = document(&other, "");
    let mount = config.mounts["work"].clone();
    seed_index(&layout, FILE_BYTES);
    std::fs::create_dir_all(other.join("cache").join("work")).unwrap();
    let (text, complete) = offline(
        "work",
        &mount,
        &layout,
        &other.join("cache"),
        "photos/one.bin",
        PinAction::Pin,
    )
    .unwrap();
    assert!(
        !complete,
        "a pin that kept nothing must not read as done: {text}"
    );
    assert!(text.contains("no cached blocks yet"), "{text}");

    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&other);
}

/// A mount applies its pin list: the file's blocks are fetched and pinned
/// before the volume exists, and a pin that would blow the cache budget is
/// skipped with a line a person can act on.
#[tokio::test]
async fn pins_are_applied_at_mount_within_the_budget() {
    let root = scratch("mount");
    let layout = Layout::under(&root);
    let config = document(&root, "pins = [\"photos\"]");
    let mount = config.mounts["work"].clone();
    let _ids = seed_index(&layout, FILE_BYTES);

    let cache_config = CacheConfig::new(BLOCK, 1 << 20, 1 << 20, CacheMode::Standard).unwrap();
    let cache = Arc::new(
        CacheEngine::open(
            root.join("cache").join("work"),
            cache_config,
            Arc::new(FakeFetcher {
                calls: AtomicUsize::new(0),
            }),
        )
        .await
        .unwrap(),
    );
    let mode = engine::namespace_mode("work", &mount).unwrap();
    let index = shared_index(MetadataDb::open_read_only(&layout.index("work"), mode).unwrap());

    let notices = apply(
        "work",
        &mount,
        &config,
        &cache,
        &index,
        &CancellationToken::new(),
    )
    .await;
    assert!(
        notices
            .iter()
            .any(|line| line.contains("kept in the cache")),
        "the mount has to say what it kept: {notices:?}"
    );
    assert_eq!(cache.pinned_bytes(), 4 * BLOCK);
    let report = inspect_cache_dir(root.join("cache").join("work")).unwrap();
    assert_eq!(report.pinned_entries, 4);

    // a second mount over the same directory pins the same blocks without
    // fetching anything again
    let again = apply(
        "work",
        &mount,
        &config,
        &cache,
        &index,
        &CancellationToken::new(),
    )
    .await;
    assert!(
        again.iter().any(|line| line.contains("kept in the cache")),
        "{again:?}"
    );

    // and with a budget under the pinned bytes, the file is skipped loudly
    let tiny = Config::from_toml_str(&format!(
        r#"
[cache]
directory = {:?}
max_size = "16B"
block_size = "64KiB"

[mounts.work]
endpoint = "https://s3.example.com"
bucket = "b"
prefix = "workspace"
consistency = "readonly"
use_installer_credentials = false
pins = ["photos"]
"#,
        root.join("cache").to_string_lossy()
    ))
    .unwrap();
    assert_eq!(tiny.cache.max_size.as_bytes(), 16);
    let skipped = apply(
        "work",
        &tiny.mounts["work"],
        &tiny,
        &cache,
        &index,
        &CancellationToken::new(),
    )
    .await;
    assert!(
        skipped.iter().any(|line| line.contains("past the")),
        "a pin that does not fit has to be reported, not half-applied: {skipped:?}"
    );

    let _ = std::fs::remove_dir_all(&root);
}

/// A cache that came up without its disk layer (an unusable cache root
/// degrades instead of failing the mount) cannot keep a single byte, so the
/// whole pin list is refused in one line that names every path: path-by-path
/// refusal would report the first pin and silently leave the rest unmentioned.
#[tokio::test]
async fn a_cache_without_a_disk_layer_refuses_the_whole_pin_list() {
    let root = scratch("no-l2");
    let layout = Layout::under(&root);
    let config = document(&root, "pins = [\"photos\", \"photos/one.bin\"]");
    let mount = config.mounts["work"].clone();
    seed_index(&layout, FILE_BYTES);

    // a file where the cache wants a directory: the disk layer cannot open
    std::fs::create_dir_all(root.join("cache")).unwrap();
    std::fs::write(root.join("cache").join("work"), b"not a directory").unwrap();
    let cache = Arc::new(
        CacheEngine::open(
            root.join("cache").join("work"),
            CacheConfig::new(BLOCK, 1 << 20, 1 << 20, CacheMode::Standard).unwrap(),
            Arc::new(FakeFetcher {
                calls: AtomicUsize::new(0),
            }),
        )
        .await
        .expect("an unusable cache root must not fail the open"),
    );
    assert!(!cache.l2_available(), "the disk layer is gone");

    let mode = engine::namespace_mode("work", &mount).unwrap();
    let index = shared_index(MetadataDb::open_read_only(&layout.index("work"), mode).unwrap());
    let notices = apply(
        "work",
        &mount,
        &config,
        &cache,
        &index,
        &CancellationToken::new(),
    )
    .await;

    assert_eq!(notices.len(), 1, "one line, not one per path: {notices:?}");
    let line = &notices[0];
    assert!(line.contains("no disk layer"), "{line}");
    assert!(
        line.contains("\"photos\"") && line.contains("\"photos/one.bin\""),
        "every pin in the list is named: {line}"
    );
    assert_eq!(cache.pinned_bytes(), 0, "nothing was pinned");

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_file_that_was_never_written_has_no_blocks_to_fetch() {
    let unwritten = EntryRecord {
        id: EntryId::new(),
        parent_id: None,
        name: "draft.bin".to_owned(),
        kind: s3drive_namespace::EntryKind::File,
        size: FILE_BYTES,
        created_at: SystemTime::now(),
        accessed_at: SystemTime::now(),
        modified_at: SystemTime::now(),
        revision: Revision::none(),
        object_key: String::new(),
        state: s3drive_namespace::EntryState::Active,
    };
    assert!(
        block_keys(&unwritten, BLOCK).unwrap().is_empty(),
        "an object with no etag has no remote bytes to warm"
    );

    let written = EntryRecord {
        revision: Revision::new(Some("\"etag-1\""), None),
        ..unwritten
    };
    let keys = block_keys(&written, BLOCK).unwrap();
    assert_eq!(keys.len(), 2, "two blocks of a two-block file");
    assert_eq!(keys[1].block_index(), 1);
    assert_eq!(keys[0].file_id(), file_id(&written));
}

/// Entry ids are the file identity the cache keys blocks by: the mapping
/// has one implementation, and this pins it.
#[test]
fn the_entry_id_is_the_cache_file_id() {
    let id = EntryId::new();
    let record = EntryRecord {
        id,
        parent_id: None,
        name: "x".to_owned(),
        kind: s3drive_namespace::EntryKind::File,
        size: 0,
        created_at: SystemTime::now(),
        accessed_at: SystemTime::now(),
        modified_at: SystemTime::now(),
        revision: Revision::none(),
        object_key: String::new(),
        state: s3drive_namespace::EntryState::Active,
    };
    assert_eq!(file_id(&record).as_uuid(), id.as_uuid());
}
