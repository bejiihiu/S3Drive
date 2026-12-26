//! T32 migration engine edge paths: per-file failures, hostile keys, v1 /
//! attach / corrupt preconditions, partial cleanup + resume, crash between the
//! renames, changed old-copy etags, cancellation.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod migrate_support;

use std::sync::atomic::{AtomicUsize, Ordering};

use rusqlite::{Connection, params};
use s3drive_catalog::legacy_v2::{LegacyCatalog, LegacyError};
use s3drive_fleet::MemberHealth;
use s3drive_pool::MemberId;

use s3drive_chunk::{MigrateError, MigrateOptions, MigratePaths};
use tokio_util::sync::CancellationToken;

use migrate_support::{CopySpec, Fixture, LOCK_KEY, NOW, ObjectSpec};

fn token() -> CancellationToken {
    CancellationToken::new()
}

fn opts(dry_run: bool, max_bytes: Option<u64>, resume: bool) -> MigrateOptions {
    MigrateOptions {
        dry_run,
        max_bytes,
        resume,
    }
}

fn put_count(fixture: &Fixture, member: &str) -> usize {
    fixture
        .member_handle(member)
        .calls()
        .iter()
        .filter(|call| call.method == s3drive_fault_tests::fleet::Method::Put)
        .count()
}

fn count_entries(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn failures_are_listed_per_key_and_good_objects_still_migrate() {
    let fixture = Fixture::new(
        "mig-failures",
        &[("a", "da")],
        vec![
            ObjectSpec::new(
                "s3drive/data/good",
                b"good data",
                vec![CopySpec::new("a", "data/a/good")],
            ),
            ObjectSpec::new(
                "s3drive/data/bad-checksum",
                b"payload",
                vec![CopySpec::new("a", "data/a/bad-checksum")],
            ),
            ObjectSpec::new(
                "s3drive/data/short",
                b"1234567890",
                vec![CopySpec::new("a", "data/a/short")],
            ),
            ObjectSpec::new(
                "s3drive/chunks/r/aa/evil",
                b"not a file",
                vec![CopySpec::new("a", "data/a/evil")],
            ),
            ObjectSpec::new(
                "s3drive/data/reserved-physical",
                b"hidden",
                vec![CopySpec::new("a", ".s3drive/other.json")],
            ),
        ],
    );
    // corrupt the checksum column: valid wire shape, wrong bytes
    let wrong_digest: [u8; 32] = {
        use sha2::{Digest as _, Sha256};
        Sha256::digest(b"other").into()
    };
    let wrong_wire =
        s3drive_core::Checksum::from_digest(s3drive_core::ChecksumAlgorithm::Sha256, &wrong_digest)
            .unwrap();
    let conn = Connection::open(&fixture.v2_path).unwrap();
    conn.execute(
        "UPDATE objects SET checksum = ?1 WHERE key = 's3drive/data/bad-checksum'",
        params![format!("sha256:{}", wrong_wire.value())],
    )
    .unwrap();
    // the row promises 20 bytes, the member holds 10
    conn.execute(
        "UPDATE objects SET size = 20 WHERE key = 's3drive/data/short'",
        [],
    )
    .unwrap();
    // a copy on a member the pool does not have
    conn.execute(
        "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
             capacity_limit, failure_domain, health, lifecycle, health_at_ms, added_at_ms,
             detached_at_ms)
         VALUES ('ghost', 's3', 'https://ghost.example.com', 'auto', 'ghost-bucket',
             'data/ghost/', 'managed', 1, NULL, 'named:dg', 'healthy', 'attached', 30, 10,
             NULL)",
        [],
    )
    .unwrap();
    conn.execute_batch(
        "INSERT INTO objects(key, size, version, checksum, content_type, created_at_ms,
             modified_at_ms, state, deleted_at_ms, copies_expected, origin)
         VALUES ('s3drive/data/ghost', 3, 1, NULL, NULL, 10, 20, 'live', NULL, 1, 'created');
         INSERT INTO locations(object_key, member_id, physical_key, key_digest,
             endpoint_fingerprint, member_etag, member_size, role, state, verified_at_ms,
             written_at_ms)
         VALUES ('s3drive/data/ghost', 'ghost', 'data/ghost/obj', NULL, NULL, '\"e9\"', 3,
             'primary', 'present', 30, 20);",
    )
    .unwrap();
    drop(conn);

    let report = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap();
    assert!(!report.renamed, "{report:?}");
    assert_eq!(report.objects_total, 6);
    assert_eq!(report.objects_migrated, 1);
    assert_eq!(report.remaining, 5);
    let failed: Vec<&str> = report
        .failures
        .iter()
        .map(|failure| failure.file_key.as_str())
        .collect();
    for key in [
        "s3drive/data/bad-checksum",
        "s3drive/data/short",
        "s3drive/chunks/r/aa/evil",
        "s3drive/data/reserved-physical",
        "s3drive/data/ghost",
    ] {
        assert!(failed.contains(&key), "{key} missing from {failed:?}");
    }
    let reason = |key: &str| {
        report
            .failures
            .iter()
            .find(|failure| failure.file_key == key)
            .unwrap()
            .reason
            .clone()
    };
    assert!(reason("s3drive/data/bad-checksum").contains("checksum"));
    assert!(reason("s3drive/data/short").contains("bytes"));
    assert!(reason("s3drive/chunks/r/aa/evil").contains("refused file key"));
    assert!(reason("s3drive/data/reserved-physical").contains("reserved"));
    assert!(reason("s3drive/data/ghost").contains("not in this pool"));

    // the good object went through and its old copy is gone
    assert!(fixture.member_object("a", "data/a/good").is_none());
    // hostile rows never touched the objects they point at
    assert!(fixture.member_object("a", "data/a/evil").is_some());
    assert!(fixture.member_object("a", ".s3drive/other.json").is_some());
    // the v2 catalog is still in place for a resumed run
    assert!(LegacyCatalog::open(&fixture.v2_path).is_ok());
    assert!(!fixture.pool_dir().join("catalog.v2.bak").exists());
    // the good object is in the v3 catalog and reads back
    let v3 = fixture.open_catalog(&fixture.pool_dir().join("catalog.v3.db"));
    assert_eq!(
        fixture.read_v3_file(&v3, "s3drive/data/good").await,
        b"good data"
    );
    assert_eq!(
        fixture.count(&v3, "SELECT COUNT(*) FROM chunk_files"),
        1,
        "only the good object has a chunk_files row"
    );
}

#[tokio::test]
async fn v1_attach_wrong_pool_and_corrupt_rows_are_refused_before_any_write() {
    // v1 catalog: refused with the 0.1.0 hint
    let fixture = Fixture::new("mig-v1", &[("a", "da")], vec![]);
    std::fs::remove_file(&fixture.v2_path).unwrap();
    let conn = Connection::open(&fixture.v2_path).unwrap();
    conn.execute_batch("CREATE TABLE pool_state (id INTEGER PRIMARY KEY);")
        .unwrap();
    conn.pragma_update(None, "user_version", 1).unwrap();
    drop(conn);
    let error = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap_err();
    assert!(
        matches!(error, MigrateError::Legacy(LegacyError::LegacyV1)),
        "{error:?}"
    );
    assert!(error.to_string().contains("0.1.0"), "{error}");
    assert!(!fixture.pool_dir().join("catalog.v3.db").exists());
    assert!(!fixture.pool_dir().join("catalog.v2.bak").exists());
    assert_eq!(put_count(&fixture, "a"), 0);
    assert!(fixture.member_object("a", LOCK_KEY).is_none());
    drop(fixture);

    // attach member: refused before the lock or the v3 file
    let fixture = Fixture::new(
        "mig-attach",
        &[("a", "da")],
        vec![ObjectSpec::new(
            "s3drive/data/x",
            b"x",
            vec![CopySpec::new("a", "data/a/x")],
        )],
    );
    {
        let conn = Connection::open(&fixture.v2_path).unwrap();
        conn.execute("UPDATE members SET mode = 'attach' WHERE id = 'a'", [])
            .unwrap();
    }
    let error = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap_err();
    assert!(matches!(error, MigrateError::Precondition(_)), "{error:?}");
    assert!(error.to_string().contains("attach"), "{error}");
    assert!(!fixture.pool_dir().join("catalog.v3.db").exists());
    assert_eq!(put_count(&fixture, "a"), 0);
    drop(fixture);

    // catalog of another pool: refused
    let fixture = Fixture::new("mig-wrong-pool", &[("a", "da")], vec![]);
    {
        let conn = Connection::open(&fixture.v2_path).unwrap();
        conn.execute("UPDATE pool_state SET name = 'another-pool'", [])
            .unwrap();
    }
    let error = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap_err();
    assert!(matches!(error, MigrateError::Precondition(_)), "{error:?}");
    assert!(error.to_string().contains("another-pool"), "{error}");
    assert!(!fixture.pool_dir().join("catalog.v3.db").exists());
    assert_eq!(put_count(&fixture, "a"), 0);
    drop(fixture);

    // corrupt v2 row: typed legacy error, nothing written
    let fixture = Fixture::new(
        "mig-corrupt",
        &[("a", "da")],
        vec![ObjectSpec::new(
            "s3drive/data/x",
            b"x",
            vec![CopySpec::new("a", "data/a/x")],
        )],
    );
    {
        let conn = Connection::open(&fixture.v2_path).unwrap();
        conn.execute("UPDATE locations SET state = 'weird'", [])
            .unwrap();
    }
    let error = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            MigrateError::Legacy(LegacyError::CorruptRow {
                table: "locations",
                ..
            })
        ),
        "{error:?}"
    );
    assert!(!fixture.pool_dir().join("catalog.v3.db").exists());
    assert_eq!(put_count(&fixture, "a"), 0);
}

#[tokio::test]
async fn an_unreachable_member_leaves_cleanup_incomplete_and_resume_finishes() {
    let fixture = Fixture::new(
        "mig-partial",
        &[("a", "da"), ("b", "db")],
        vec![ObjectSpec::new(
            "s3drive/data/two",
            b"both copies",
            vec![
                CopySpec::new("a", "data/a/two"),
                CopySpec::new("b", "data/b/two"),
            ],
        )],
    );
    // b is offline for both the placement engine and the cleanup
    fixture.member_handle("b").set_offline(true);
    fixture
        .fleet
        .member(&MemberId::new("b").unwrap())
        .unwrap()
        .set_health(MemberHealth::Offline);

    let first = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap();
    assert!(!first.renamed, "{first:?}");
    assert_eq!(first.objects_migrated, 1);
    assert_eq!(first.objects_total, 1);
    assert_eq!(first.remaining, 1);
    assert_eq!(first.old_copies_deleted, 1);
    assert_eq!(first.old_copies_left, 1);
    assert_eq!(first.incomplete.len(), 1);
    assert_eq!(first.incomplete[0].file_key, "s3drive/data/two");
    assert!(
        first.incomplete[0].reason.contains("member b"),
        "{:?}",
        first.incomplete
    );
    assert!(first.failures.is_empty());
    assert!(fixture.member_object("a", "data/a/two").is_none());
    assert!(fixture.member_object("b", "data/b/two").is_some());
    assert!(!fixture.pool_dir().join("catalog.v2.bak").exists());

    // b comes back; the resumed run skips the migrated file and cleans up
    fixture.member_handle("b").set_offline(false);
    fixture
        .fleet
        .member(&MemberId::new("b").unwrap())
        .unwrap()
        .set_health(MemberHealth::Healthy);
    let second = fixture
        .run(&opts(false, None, true), token())
        .await
        .unwrap();
    assert!(second.renamed, "{second:?}");
    assert!(second.is_complete(), "{second:?}");
    assert_eq!(second.objects_already, 1);
    assert_eq!(second.objects_migrated, 0);
    assert_eq!(second.old_copies_deleted, 1);
    assert_eq!(second.remaining, 0);
    assert!(fixture.member_object("b", "data/b/two").is_none());
    let catalog = fixture.open_migrated();
    assert_eq!(
        fixture.read_v3_file(&catalog, "s3drive/data/two").await,
        b"both copies"
    );
}

#[tokio::test]
async fn a_crash_between_the_renames_is_finished_by_the_next_run() {
    let fixture = Fixture::new(
        "mig-crash-rename",
        &[("a", "da")],
        vec![ObjectSpec::new(
            "s3drive/data/one",
            b"one",
            vec![CopySpec::new("a", "data/a/one")],
        )],
    );
    let first = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap();
    assert!(first.renamed, "{first:?}");
    let dir = fixture.pool_dir();
    // simulate the crash window: catalog.db retired, catalog.v3.db still there
    std::fs::rename(dir.join("catalog.db"), dir.join("catalog.v3.db")).unwrap();
    assert!(!dir.join("catalog.db").exists());
    let entries_before = count_entries(dir);

    // dry run leaves the half-renamed state alone and reports success
    let dry = fixture
        .run(&opts(true, None, false), token())
        .await
        .unwrap();
    assert!(dry.dry_run);
    assert!(!dry.renamed);
    assert_eq!(dry.remaining, 0);
    assert_eq!(count_entries(dir), entries_before);

    let finished = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap();
    assert!(finished.renamed, "{finished:?}");
    assert!(finished.is_complete(), "{finished:?}");
    assert_eq!(finished.epoch, first.epoch);
    assert!(dir.join("catalog.db").exists());
    assert!(!dir.join("catalog.v3.db").exists());
    assert!(dir.join("catalog.v2.bak").exists());
    let catalog = fixture.open_migrated();
    assert_eq!(
        fixture.read_v3_file(&catalog, "s3drive/data/one").await,
        b"one"
    );
    assert!(fixture.member_object("a", LOCK_KEY).is_none());
}

#[tokio::test]
async fn a_changed_old_copy_etag_is_left_in_place_and_never_deleted_blindly() {
    let fixture = Fixture::new(
        "mig-etag",
        &[("a", "da")],
        vec![ObjectSpec::new(
            "s3drive/data/obj",
            b"old",
            vec![CopySpec::new("a", "data/a/obj")],
        )],
    );
    // somebody rewrote the old key after v2 recorded the etag (same bytes, new etag)
    let new_etag = fixture
        .member_handle("a")
        .put_external("data/a/obj", b"old");
    let first = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap();
    assert!(!first.renamed, "{first:?}");
    assert_eq!(first.objects_migrated, 1);
    assert_eq!(first.old_copies_deleted, 0);
    assert_eq!(first.old_copies_left, 1);
    assert_eq!(first.incomplete.len(), 1);
    assert!(
        first.incomplete[0].reason.contains("changed"),
        "{:?}",
        first.incomplete
    );
    assert_eq!(
        fixture.member_object("a", "data/a/obj").as_deref(),
        Some(&b"old"[..])
    );

    // the operator updates the recorded etag to the copy that is actually there
    {
        let conn = Connection::open(&fixture.v2_path).unwrap();
        conn.execute(
            "UPDATE locations SET member_etag = ?1 WHERE object_key = 's3drive/data/obj'",
            params![new_etag],
        )
        .unwrap();
    }
    let second = fixture
        .run(&opts(false, None, true), token())
        .await
        .unwrap();
    assert!(second.renamed, "{second:?}");
    assert!(second.is_complete(), "{second:?}");
    assert_eq!(second.objects_already, 1);
    assert_eq!(second.old_copies_deleted, 1);
    assert!(fixture.member_object("a", "data/a/obj").is_none());
    let catalog = fixture.open_migrated();
    assert_eq!(
        fixture.read_v3_file(&catalog, "s3drive/data/obj").await,
        b"old"
    );
}

/// Cancels the run when the resolver is asked about `key`, which lands in the
/// middle of that file's migration (after the first file finished).
struct CancelOnKey {
    key: &'static str,
    cancel: CancellationToken,
    calls: AtomicUsize,
}

impl MigratePaths for CancelOnKey {
    fn logical_path(&self, file_key: &str) -> Option<String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if file_key == self.key {
            self.cancel.cancel();
        }
        None
    }
}

#[tokio::test]
async fn a_cancelled_run_mid_way_releases_the_lock_and_resume_finishes() {
    let fixture = Fixture::new(
        "mig-cancel-mid",
        &[("a", "da")],
        vec![
            ObjectSpec::new(
                "s3drive/data/one",
                b"first",
                vec![CopySpec::new("a", "data/a/one")],
            ),
            ObjectSpec::new(
                "s3drive/data/two",
                b"second",
                vec![CopySpec::new("a", "data/a/two")],
            ),
        ],
    );
    let cancel = CancellationToken::new();
    let resolver = CancelOnKey {
        key: "s3drive/data/two",
        cancel: cancel.clone(),
        calls: AtomicUsize::new(0),
    };
    let error = fixture
        .run_with(&opts(false, None, false), NOW, cancel, Some(&resolver))
        .await
        .unwrap_err();
    assert!(matches!(error, MigrateError::Cancelled), "{error:?}");
    // the lock was released with a live token, the v2 catalog is intact, the
    // first file is done and the second is still on its old copy
    assert!(fixture.member_object("a", LOCK_KEY).is_none());
    assert!(LegacyCatalog::open(&fixture.v2_path).is_ok());
    assert!(fixture.member_object("a", "data/a/one").is_none());
    assert!(fixture.member_object("a", "data/a/two").is_some());
    assert!(fixture.pool_dir().join("catalog.v3.db").exists());
    assert!(!fixture.pool_dir().join("catalog.v2.bak").exists());

    let resumed = fixture
        .run(&opts(false, None, true), token())
        .await
        .unwrap();
    assert!(resumed.renamed, "{resumed:?}");
    assert!(resumed.is_complete(), "{resumed:?}");
    assert_eq!(resumed.objects_already, 1);
    assert_eq!(resumed.objects_migrated, 1);
    let catalog = fixture.open_migrated();
    assert_eq!(
        fixture.read_v3_file(&catalog, "s3drive/data/one").await,
        b"first"
    );
    assert_eq!(
        fixture.read_v3_file(&catalog, "s3drive/data/two").await,
        b"second"
    );
    assert!(fixture.member_object("a", "data/a/two").is_none());
}

#[tokio::test]
async fn a_pre_cancelled_run_refuses_without_touching_anything() {
    let fixture = Fixture::new(
        "mig-cancel",
        &[("a", "da")],
        vec![ObjectSpec::new(
            "s3drive/data/x",
            b"x",
            vec![CopySpec::new("a", "data/a/x")],
        )],
    );
    let before = std::fs::read(&fixture.v2_path).unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let error = fixture
        .run_at(&opts(false, None, false), NOW, cancel)
        .await
        .unwrap_err();
    assert!(matches!(error, MigrateError::Cancelled), "{error:?}");
    assert_eq!(put_count(&fixture, "a"), 0);
    assert!(fixture.member_object("a", LOCK_KEY).is_none());
    assert!(fixture.member_object("a", "data/a/x").is_some());
    assert!(!fixture.pool_dir().join("catalog.v3.db").exists());
    assert_eq!(std::fs::read(&fixture.v2_path).unwrap(), before);
}
