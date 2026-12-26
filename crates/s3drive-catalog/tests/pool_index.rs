//! Rebuilding a pool's namespace index from its chunk catalog (`chunk_files`).
//!
//! A managed key (`s3drive/data/<entry id>`) refreshes the entry that already
//! exists; a foreign key (`foreign/<member>/<key>`) is adopted at `<key>` bound
//! to the full chunk key; a second pass changes nothing; a key the volume cannot
//! name is counted instead of mangled; a path the index already holds for
//! another key is never overwritten.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, SystemTime};

use rusqlite::params;
use s3drive_catalog::pool::{PoolCatalog, PoolMeta};
use s3drive_catalog::{
    AdoptResult, CatalogError, CatalogObject, PoolRebuildOptions, adopt_object, rebuild_pool_index,
};
use s3drive_metadata::{MetadataDb, NamespaceStore};
use s3drive_namespace::{EntryKind, ManagedConfig, NamespaceMode, NativeConfig, Revision};
use tokio_util::sync::CancellationToken;

const NOW_MS: u64 = 1_700_000_000_000;

fn now() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_millis(NOW_MS)
}

fn mode() -> NamespaceMode {
    NamespaceMode::Managed(ManagedConfig::new("s3drive").unwrap())
}

fn index() -> MetadataDb {
    MetadataDb::open_in_memory(mode(), now()).unwrap()
}

fn catalog() -> PoolCatalog {
    PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), NOW_MS).unwrap()
}

/// A 64-hex digest derived from the key so every row has a distinct file_ref
/// and manifest digest.
fn hex64(seed: &str) -> String {
    let digest = blake3::hash(seed.as_bytes());
    let mut out = String::with_capacity(64);
    for byte in digest.as_bytes() {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// One live committed `chunk_files` row, written the way the store commits it.
fn seed(catalog: &mut PoolCatalog, key: &str, size: u64, generation: u64) {
    let file_ref = s3drive_catalog::pool::FileRef::of_key(key)
        .as_str()
        .to_owned();
    let sha = hex64(&format!("sha:{key}:{generation}"));
    catalog
        .write::<(), rusqlite::Error>(|tx| {
            tx.execute(
                "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size,
                     manifest_sha256, head_etag, state, created_at_ms, modified_at_ms,
                     deleted_at_ms)
                 VALUES (?1, ?2, ?3, ?4, 4, ?5, NULL, 'live', ?6, ?7, NULL)",
                params![
                    key,
                    file_ref,
                    i64::try_from(generation).unwrap(),
                    i64::try_from(size).unwrap(),
                    sha,
                    i64::try_from(NOW_MS - 1_000).unwrap(),
                    i64::try_from(NOW_MS - 500).unwrap(),
                ],
            )?;
            Ok(())
        })
        .unwrap();
}

/// One live row that has not committed a generation yet.
fn seed_uncommitted(catalog: &mut PoolCatalog, key: &str) {
    let file_ref = s3drive_catalog::pool::FileRef::of_key(key)
        .as_str()
        .to_owned();
    catalog
        .write::<(), rusqlite::Error>(|tx| {
            tx.execute(
                "INSERT INTO chunk_files(file_key, file_ref, generation, size, chunk_size,
                     manifest_sha256, state, created_at_ms, modified_at_ms)
                 VALUES (?1, ?2, 0, 0, 4, NULL, 'live', ?3, ?3)",
                params![key, file_ref, i64::try_from(NOW_MS - 1_000).unwrap()],
            )?;
            Ok(())
        })
        .unwrap();
}

fn rebuild(
    index: &mut MetadataDb,
    catalog: &PoolCatalog,
    options: PoolRebuildOptions,
    cancel: CancellationToken,
) -> s3drive_catalog::PoolRebuildReport {
    rebuild_pool_index(index, catalog, &mode(), options, now(), cancel).unwrap()
}

#[test]
fn foreign_keys_become_a_listable_tree_and_a_second_pass_changes_nothing() {
    let mut catalog = catalog();
    seed(&mut catalog, "foreign/aws/photos/a.jpg", 42, 3);
    seed(&mut catalog, "foreign/aws/photos/sub/b.png", 7, 1);
    seed(&mut catalog, "loose.txt", 5, 2);

    let mut index = index();
    let report = rebuild(
        &mut index,
        &catalog,
        PoolRebuildOptions::new(),
        CancellationToken::new(),
    );
    assert_eq!(report.objects, 3);
    assert_eq!(report.files, 3);
    assert_eq!(report.dirs, 2);
    assert_eq!(report.refreshed, 0);
    assert_eq!(report.already_known, 0);
    assert_eq!(report.conflicts, 0);
    assert_eq!(report.service, 0);
    assert_eq!(report.unsafe_names, 0);
    assert!(!report.cancelled);
    assert!(
        report.render().contains("3 files adopted"),
        "{}",
        report.render()
    );

    let a = index.resolve_path_str("photos/a.jpg").unwrap();
    assert_eq!(a.kind, EntryKind::File);
    assert_eq!(a.size, 42);
    assert_eq!(
        a.object_key, "foreign/aws/photos/a.jpg",
        "the full chunk file key, not the logical path"
    );
    let sha16 = &hex64("sha:foreign/aws/photos/a.jpg:3")[..16];
    assert_eq!(
        a.revision.etag.as_deref(),
        Some(format!("c3-{sha16}").as_str())
    );
    assert_eq!(
        a.modified_at,
        SystemTime::UNIX_EPOCH + Duration::from_millis(NOW_MS - 500),
        "the catalog's modified_at_ms, not the pass clock"
    );
    assert_eq!(
        index
            .resolve_path_str("photos/sub/b.png")
            .unwrap()
            .object_key,
        "foreign/aws/photos/sub/b.png"
    );
    assert_eq!(
        index.resolve_path_str("loose.txt").unwrap().object_key,
        "loose.txt"
    );
    let names: Vec<String> = index
        .list_children(index.root_id())
        .unwrap()
        .into_iter()
        .map(|entry| entry.name)
        .collect();
    assert_eq!(names, vec!["loose.txt".to_owned(), "photos".to_owned()]);

    let count = index.entry_count().unwrap();
    let again = rebuild(
        &mut index,
        &catalog,
        PoolRebuildOptions::new(),
        CancellationToken::new(),
    );
    assert_eq!(again.files, 0, "nothing is adopted twice");
    assert_eq!(again.dirs, 0);
    assert_eq!(
        again.refreshed, 3,
        "existing bindings are refreshed in place"
    );
    assert_eq!(again.conflicts, 0);
    assert_eq!(index.entry_count().unwrap(), count, "a re-run adds nothing");
}

#[test]
fn managed_keys_refresh_their_entry_and_uncommitted_rows_are_counted() {
    let mut index = index();
    let root = index.root_id();
    let entry = index
        .create_file(root, "one.bin", 1, Revision::new(Some("p1"), None), now())
        .unwrap();
    let mut catalog = catalog();
    let data_key = format!("s3drive/data/{}", entry.id);
    seed(&mut catalog, &data_key, 4096, 2);
    seed_uncommitted(&mut catalog, &format!("s3drive/data/{}", uuid::Uuid::nil()));
    // a managed data key with no index entry is reported, not adopted at a path
    let missing = format!("s3drive/data/{}", uuid::Uuid::from_u128(7));
    seed(&mut catalog, &missing, 10, 1);

    let report = rebuild(
        &mut index,
        &catalog,
        PoolRebuildOptions::new(),
        CancellationToken::new(),
    );
    assert_eq!(report.objects, 3);
    assert_eq!(report.files, 0, "managed keys are refreshed, not adopted");
    assert_eq!(report.refreshed, 1);
    assert_eq!(report.missing_entries, 1);
    assert_eq!(report.uncommitted, 1);
    assert_eq!(report.service, 0);

    let refreshed = index.resolve_path_str("one.bin").unwrap();
    assert_eq!(refreshed.id, entry.id);
    assert_eq!(refreshed.size, 4096);
    let sha16 = &hex64(&format!("sha:{data_key}:2"))[..16];
    assert_eq!(
        refreshed.revision.etag.as_deref(),
        Some(format!("c2-{sha16}").as_str())
    );
    assert_eq!(
        refreshed.modified_at,
        SystemTime::UNIX_EPOCH + Duration::from_millis(NOW_MS - 500)
    );
}

#[test]
fn keys_the_volume_cannot_name_are_counted_and_never_mangled() {
    let mut catalog = catalog();
    seed(&mut catalog, "CON.txt", 1, 1);
    seed(&mut catalog, "trailing .txt ", 1, 1);
    seed(&mut catalog, "s3drive/other/x", 1, 1);
    seed(&mut catalog, "ok.txt", 1, 1);

    let mut index = index();
    let report = rebuild(
        &mut index,
        &catalog,
        PoolRebuildOptions::new(),
        CancellationToken::new(),
    );
    assert_eq!(report.objects, 4);
    assert_eq!(report.files, 1);
    assert_eq!(
        report.service, 1,
        "a key under the managed service prefix is the pool's own layout"
    );
    assert_eq!(report.unsafe_names, 2, "CON.txt and a trailing space name");
    assert!(
        report.unsafe_examples.iter().any(|key| key == "CON.txt"),
        "{:?}",
        report.unsafe_examples
    );
    assert_eq!(
        index.resolve_path_str("ok.txt").unwrap().object_key,
        "ok.txt"
    );
    assert!(
        index.resolve_path_str("CON.txt").is_err(),
        "never silently renamed to something Windows accepts"
    );
    assert_eq!(index.entry_count().unwrap(), 2, "root + ok.txt");
}

#[test]
fn an_existing_entry_bound_to_another_key_is_never_overwritten() {
    let mut catalog = catalog();
    seed(&mut catalog, "foreign/aws/a.jpg", 42, 3);
    seed(&mut catalog, "foreign/aws/photos/inside.jpg", 1, 1);
    seed(&mut catalog, "foreign/aws/docs", 1, 1);

    let mut index = index();
    let root = index.root_id();
    let existing = index
        .adopt_file(
            root,
            "a.jpg",
            9,
            Revision::new(Some("p1"), None),
            "other/a.jpg",
            now(),
        )
        .unwrap();
    index
        .create_file(root, "photos", 3, Revision::new(Some("p1"), None), now())
        .unwrap();
    index.create_dir(root, "docs", now()).unwrap();

    let report = rebuild(
        &mut index,
        &catalog,
        PoolRebuildOptions::new(),
        CancellationToken::new(),
    );
    assert_eq!(report.files, 0, "nothing was adopted over a taken path");
    assert_eq!(report.conflicts, 3);
    for key in [
        "foreign/aws/a.jpg",
        "foreign/aws/photos/inside.jpg",
        "foreign/aws/docs",
    ] {
        assert!(
            report
                .conflict_examples
                .iter()
                .any(|example| example == key),
            "{key} missing from {:?}",
            report.conflict_examples
        );
    }

    let kept = index.get(existing.id).unwrap();
    assert_eq!(kept.object_key, "other/a.jpg", "the old binding stands");
    assert_eq!(kept.size, 9);
    assert!(
        index.resolve_path_str("photos/inside.jpg").is_err(),
        "a file named photos still blocks a directory of that name"
    );
    assert_eq!(
        index.resolve_path_str("docs").unwrap().kind,
        EntryKind::Directory
    );
    assert_eq!(
        index.entry_count().unwrap(),
        4,
        "root + a.jpg + photos + docs, unchanged"
    );
}

#[test]
fn a_cancelled_pass_stops_between_pages_and_resumes_from_where_it_stopped() {
    let mut catalog = catalog();
    for i in 0..5 {
        seed(&mut catalog, &format!("f{i}.bin"), i.max(1), 1);
    }
    let mut index = index();

    let cancel = CancellationToken::new();
    let tripped = cancel.clone();
    let options = PoolRebuildOptions::new()
        .with_batch(2)
        .with_progress(move |progress| {
            assert_eq!(
                progress.objects, 2,
                "the first page is all that was asked for"
            );
            tripped.cancel();
        });
    let report = rebuild(&mut index, &catalog, options, cancel);
    assert!(report.cancelled);
    assert_eq!(report.objects, 2);
    assert_eq!(report.files, 2);
    assert!(report.render().contains("stopped early"));

    let resumed = rebuild(
        &mut index,
        &catalog,
        PoolRebuildOptions::new(),
        CancellationToken::new(),
    );
    assert!(!resumed.cancelled);
    assert_eq!(
        resumed.objects, 5,
        "the second pass scans the catalog again"
    );
    assert_eq!(
        resumed.refreshed, 2,
        "and recognises what the first pass adopted"
    );
    assert_eq!(resumed.files, 3);
    for i in 0..5 {
        assert!(index.resolve_path_str(&format!("f{i}.bin")).is_ok());
    }
}

#[test]
fn adoption_is_managed_only_and_a_repeat_is_refreshed() {
    let mut catalog = catalog();
    seed(&mut catalog, "foreign/aws/x/y.bin", 3, 4);

    let mut native =
        MetadataDb::open_in_memory(NamespaceMode::Native(NativeConfig::new("").unwrap()), now())
            .unwrap();
    let error = rebuild_pool_index(
        &mut native,
        &catalog,
        &NamespaceMode::Native(NativeConfig::new("").unwrap()),
        PoolRebuildOptions::new(),
        now(),
        CancellationToken::new(),
    )
    .unwrap_err();
    assert!(matches!(error, CatalogError::NotManaged), "{error:?}");

    let mut index = index();
    let object = CatalogObject {
        key: "foreign/aws/x/y.bin",
        size: 3,
        revision: "c4-0123456789abcdef",
        created_at_ms: NOW_MS,
        modified_at_ms: NOW_MS,
    };
    let first = adopt_object(&mut index, &mode(), &object, now()).unwrap();
    assert_eq!(first.result, AdoptResult::Adopted);
    assert_eq!(first.dirs_created, 1);
    let second = adopt_object(&mut index, &mode(), &object, now()).unwrap();
    assert_eq!(second.result, AdoptResult::Refreshed);
    assert_eq!(second.dirs_created, 0);
}
