//! Discovery through the public surface: what an existing bucket turns into,
//! what a second pass does, and what it refuses to touch.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::sync::Arc;
use std::time::SystemTime;

use s3drive_catalog::{CatalogError, RebuildOptions, rebuild};
use s3drive_metadata::{MetadataDb, NamespaceStore};
use s3drive_namespace::{ManagedConfig, NamespaceMode, NativeConfig};
use s3drive_storage::ObjectStore;
use support::FakeBucket;
use tokio_util::sync::CancellationToken;

fn native(prefix: &str) -> NamespaceMode {
    NamespaceMode::Native(NativeConfig::new(prefix).unwrap())
}

fn index(mode: &NamespaceMode) -> MetadataDb {
    MetadataDb::open_in_memory(mode.clone(), SystemTime::UNIX_EPOCH).unwrap()
}

fn options() -> RebuildOptions {
    RebuildOptions::new().with_page_size(50).with_concurrency(4)
}

/// A bucket that existed before S3Drive did: a thousand files in twenty
/// directories, plus files at the root.
fn thousand_object_bucket() -> Arc<FakeBucket> {
    let bucket = FakeBucket::new();
    for i in 0..1000u32 {
        let dir = i % 20;
        bucket.put_external(&format!("docs/dir-{dir}/file-{i}.txt"), b"payload");
    }
    for i in 0..5u32 {
        bucket.put_external(&format!("loose-{i}.bin"), &[0u8; 3]);
    }
    bucket
}

#[tokio::test]
async fn a_thousand_objects_are_imported_with_their_size_and_etag() {
    let bucket = thousand_object_bucket();
    let mode = native("");
    let mut db = index(&mode);
    let store: Arc<dyn ObjectStore> = bucket.clone();

    let report = rebuild(&mut db, store, &mode, options(), CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(report.files, 1005, "every object the bucket holds");
    assert_eq!(
        report.dirs, 21,
        "docs plus the twenty directories under it: directories are the key \
         prefixes"
    );
    assert_eq!(report.objects, 1005);
    assert_eq!(report.unsafe_names, 0);
    assert!(!report.cancelled);
    assert!(
        report.pages >= 22,
        "a 50-key page size over 1005 keys plus 21 prefixes is at least 22 \
         pages, got {}",
        report.pages
    );
    assert_eq!(
        db.entry_count().unwrap(),
        1 + 1005 + 21,
        "root + files + directories"
    );

    let file = db.resolve_path_str("docs/dir-7/file-7.txt").unwrap();
    assert_eq!(file.size, 7);
    assert_eq!(
        file.revision.etag.as_deref(),
        Some("e8"),
        "the etag travels from the listing, so the first conditional write \
         already knows its base"
    );
    assert_eq!(
        file.modified_at,
        SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000),
        "the bucket's LastModified is adopted, not the import clock"
    );
    let dir = db.resolve_path_str("docs/dir-3").unwrap();
    assert!(dir.is_directory());
}

#[tokio::test]
async fn a_second_pass_imports_nothing_and_creates_no_duplicates() {
    let bucket = thousand_object_bucket();
    let mode = native("");
    let mut db = index(&mode);
    let store: Arc<dyn ObjectStore> = bucket.clone();

    let first = rebuild(
        &mut db,
        store.clone(),
        &mode,
        options(),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let entries = db.entry_count().unwrap();

    let second = rebuild(&mut db, store, &mode, options(), CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(second.files, 0, "nothing imported twice");
    assert_eq!(second.dirs, 0);
    assert_eq!(
        second.already_known,
        first.files + first.dirs,
        "every name the first pass wrote is recognised"
    );
    assert_eq!(
        db.entry_count().unwrap(),
        entries,
        "the tree did not grow: a rebuild is not a merge"
    );
    let by_name = db
        .lookup_child(db.root_id(), "docs")
        .unwrap()
        .expect("docs is in the index");
    assert_eq!(
        by_name.id,
        db.resolve_path_str("docs").unwrap().id,
        "the same id resolves through both paths"
    );
}

#[tokio::test]
async fn a_native_prefix_decides_what_the_volume_sees() {
    let bucket = FakeBucket::new();
    bucket.put_external("workspace/src/main.rs", b"fn main() {}");
    bucket.put_external("workspace/src/lib.rs", b"");
    bucket.put_external("outside/other.txt", b"not ours");
    let mode = native("workspace/");
    let mut db = index(&mode);

    let report = rebuild(
        &mut db,
        bucket.clone() as Arc<dyn ObjectStore>,
        &mode,
        options(),
        CancellationToken::new(),
    )
    .await
    .unwrap();

    assert_eq!(report.files, 2, "only keys under the prefix are the volume");
    assert_eq!(report.dirs, 1);
    assert_eq!(
        db.resolve_path_str("src/main.rs").unwrap().object_key,
        "workspace/src/main.rs"
    );
    assert!(
        db.resolve_path_str("outside/other.txt").is_err(),
        "the key outside the prefix is not part of this mount"
    );
}

#[tokio::test]
async fn keys_windows_cannot_represent_are_counted_not_renamed() {
    let bucket = FakeBucket::new();
    bucket.put_external("ok.txt", b"fine");
    bucket.put_external("CON.txt", b"reserved device");
    bucket.put_external("trailing .txt ", b"trailing space");
    let mode = native("");
    let mut db = index(&mode);

    let report = rebuild(
        &mut db,
        bucket.clone() as Arc<dyn ObjectStore>,
        &mode,
        options(),
        CancellationToken::new(),
    )
    .await
    .unwrap();

    assert_eq!(report.files, 1, "only the usable key became an entry");
    assert_eq!(report.unsafe_names, 2);
    assert_eq!(
        report.unsafe_examples.len(),
        2,
        "both are named in the report"
    );
    assert_eq!(
        db.entry_count().unwrap(),
        2,
        "root + ok.txt: nothing invented for the unusable names"
    );
    assert!(
        bucket.key_count() == 3,
        "the bucket still holds the keys nothing can show"
    );
}

#[tokio::test]
async fn a_managed_bucket_gets_a_report_and_no_entries() {
    let bucket = FakeBucket::new();
    bucket.put_external(".s3drive/data/0190a000-0000-7000-8000-000000000001", b"x");
    bucket.put_external(".s3drive/catalog/entries/x.json", b"{}");
    bucket.put_external("somebody-elses.txt", b"foreign");
    let mode = NamespaceMode::Managed(ManagedConfig::default());
    let mut db = index(&mode);

    let report = rebuild(
        &mut db,
        bucket.clone() as Arc<dyn ObjectStore>,
        &mode,
        options(),
        CancellationToken::new(),
    )
    .await
    .unwrap();

    assert_eq!(report.files, 0, "managed keys carry no paths");
    assert_eq!(report.dirs, 0);
    assert_eq!(report.service, 2);
    assert_eq!(report.foreign, 1);
    assert_eq!(
        db.entry_count().unwrap(),
        1,
        "only the root: a managed tree comes back through the catalog"
    );
}

#[tokio::test]
async fn cancelling_stops_the_pass_and_says_so() {
    let bucket = thousand_object_bucket();
    let mode = native("");
    let mut db = index(&mode);
    let cancel = CancellationToken::new();
    cancel.cancel();

    let report = rebuild(
        &mut db,
        bucket as Arc<dyn ObjectStore>,
        &mode,
        options(),
        cancel,
    )
    .await
    .unwrap();

    assert!(report.cancelled);
    assert_eq!(
        report.objects, 0,
        "nothing was read after the token tripped"
    );
    assert_eq!(db.entry_count().unwrap(), 1);
}

#[tokio::test]
async fn a_dead_endpoint_is_a_typed_error_not_a_panic() {
    let bucket = FakeBucket::new();
    bucket.put_external("a.txt", b"x");
    bucket.break_listings();
    let mode = native("");
    let mut db = index(&mode);

    let error = rebuild(
        &mut db,
        bucket as Arc<dyn ObjectStore>,
        &mode,
        options(),
        CancellationToken::new(),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(&error, CatalogError::Storage(_)),
        "a provider failure arrives as the storage error it is: {error:?}"
    );
    assert_eq!(
        db.entry_count().unwrap(),
        1,
        "a dead listing changed nothing"
    );
}

#[tokio::test]
async fn a_provider_that_repeats_its_token_stops_the_pass() {
    let bucket = FakeBucket::new();
    bucket.put_external("a.txt", b"x");
    bucket.repeat_tokens();
    let mode = native("");
    let mut db = index(&mode);

    let error = rebuild(
        &mut db,
        bucket as Arc<dyn ObjectStore>,
        &mode,
        options(),
        CancellationToken::new(),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(&error, CatalogError::StuckListing { prefix } if prefix.is_empty()),
        "following the same token forever is an error, not a hang: {error:?}"
    );
    assert_eq!(db.entry_count().unwrap(), 1);
}

/// Progress is reported by the importing loop, so a page counter that never
/// advances is a pass that never printed anything.
#[tokio::test]
async fn progress_is_reported_every_n_pages() {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    let bucket = thousand_object_bucket();
    let mode = native("");
    let mut db = index(&mode);
    let seen = Arc::new(AtomicU64::new(0));
    let last = Arc::new(Mutex::new(s3drive_catalog::RebuildProgress::default()));
    let counter = Arc::clone(&seen);
    let sink_state = Arc::clone(&last);
    let options = options().with_progress(5, move |progress| {
        counter.fetch_add(1, Ordering::SeqCst);
        *sink_state.lock().unwrap() = *progress;
    });

    rebuild(
        &mut db,
        bucket as Arc<dyn ObjectStore>,
        &mode,
        options,
        CancellationToken::new(),
    )
    .await
    .unwrap();

    assert!(
        seen.load(Ordering::SeqCst) >= 2,
        "a 21-page pass reports more than once at every fifth page"
    );
    let last = *last.lock().unwrap();
    assert!(last.pages > 0 && last.objects > 0, "{last:?}");
}
