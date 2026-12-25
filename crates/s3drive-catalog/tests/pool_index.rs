//! Rebuilding a pool's namespace index from the pool catalog.
//!
//! A pool's objects live in the catalog by key, and a key the pool imported,
//! attached or restored has no id-shaped name. These tests pin the whole pass:
//! a catalog key becomes a listable entry bound to that exact key, a second
//! pass is a delta of zero, a key the volume cannot name is counted instead of
//! being mangled, and a path the index already holds is never overwritten.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, SystemTime};

use rusqlite::params;
use s3drive_catalog::federation::{PoolCatalog, PoolMeta};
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

/// One live row in the catalog's `objects` table, written the way an import or
/// a commit writes it: no copies needed for a namespace rebuild.
fn seed(catalog: &mut PoolCatalog, key: &str, size: u64, version: u64) {
    catalog
        .write::<(), rusqlite::Error>(|tx| {
            tx.execute(
                "INSERT INTO objects(key, size, version, checksum, content_type, created_at_ms, \
                 modified_at_ms, state, deleted_at_ms, copies_expected, origin) \
                 VALUES (?1, ?2, ?3, NULL, NULL, ?4, ?4, 'live', NULL, 1, 'created')",
                params![
                    key,
                    i64::try_from(size).unwrap(),
                    i64::try_from(version).unwrap(),
                    i64::try_from(NOW_MS - 1_000).unwrap(),
                ],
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
fn a_catalog_key_becomes_a_listable_tree_and_a_second_pass_is_a_delta_of_zero() {
    let mut catalog = catalog();
    seed(&mut catalog, "photos/a.jpg", 42, 3);
    seed(&mut catalog, "photos/sub/b.png", 7, 1);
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
        a.object_key, "photos/a.jpg",
        "the catalog key, not an id key"
    );
    assert_eq!(a.revision.etag.as_deref(), Some("p3"));
    assert_eq!(
        a.modified_at,
        now() - Duration::from_millis(1_000),
        "the catalog's time, not the pass's clock"
    );
    assert_eq!(
        index
            .resolve_path_str("photos/sub/b.png")
            .unwrap()
            .object_key,
        "photos/sub/b.png"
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
    assert_eq!(again.files, 0);
    assert_eq!(again.dirs, 0);
    assert_eq!(again.already_known, 3);
    assert_eq!(again.conflicts, 0);
    assert_eq!(index.entry_count().unwrap(), count, "a re-run adds nothing");
}

#[test]
fn keys_the_volume_cannot_name_are_counted_and_never_mangled() {
    let mut catalog = catalog();
    seed(&mut catalog, "CON.txt", 1, 1);
    seed(&mut catalog, "bad\\slash.txt", 1, 1);
    seed(
        &mut catalog,
        &format!("s3drive/data/{}", uuid::Uuid::nil()),
        1,
        1,
    );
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
    assert_eq!(report.unsafe_names, 2, "CON.txt and a backslash key");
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
    seed(&mut catalog, "a.jpg", 42, 3);
    seed(&mut catalog, "photos/inside.jpg", 1, 1);
    seed(&mut catalog, "docs", 1, 1);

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
    for key in ["a.jpg", "photos/inside.jpg", "docs"] {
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
        seed(&mut catalog, &format!("f{i}.bin"), i, 1);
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
        resumed.already_known, 2,
        "and recognises what the first pass adopted"
    );
    assert_eq!(resumed.files, 3);
    for i in 0..5 {
        assert!(index.resolve_path_str(&format!("f{i}.bin")).is_ok());
    }
}

#[test]
fn adoption_is_managed_only_and_a_repeat_is_known() {
    let mut catalog = catalog();
    seed(&mut catalog, "x/y.bin", 3, 4);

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
        key: "x/y.bin",
        size: 3,
        version: 4,
        created_at_ms: NOW_MS,
        modified_at_ms: NOW_MS,
    };
    let first = adopt_object(&mut index, &mode(), &object, now()).unwrap();
    assert_eq!(first.result, AdoptResult::Adopted);
    assert_eq!(first.dirs_created, 1);
    let second = adopt_object(&mut index, &mode(), &object, now()).unwrap();
    assert_eq!(second.result, AdoptResult::Known);
    assert_eq!(second.dirs_created, 0);
}
