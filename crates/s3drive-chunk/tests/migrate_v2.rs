//! T32 migration engine: the happy path over real pieces/control plane, dry
//! run estimates, budget + resume, protection rules, and the rename/rollback
//! story.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod migrate_support;

use s3drive_catalog::legacy_v2::LegacyCatalog;
use s3drive_catalog::pool::file_get;
use s3drive_chunk::{ChunkPolicy, ChunkRule, MigrateOptions};
use s3drive_fault_tests::fleet::Method;
use s3drive_manifest::Protection;
use tokio_util::sync::CancellationToken;

use migrate_support::{CopySpec, Fixture, NOW, ObjectSpec, PrefixPaths};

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

fn put_and_delete_calls(fixture: &Fixture, member: &str) -> (usize, usize) {
    let calls = fixture.member_handle(member).calls();
    let puts = calls
        .iter()
        .filter(|call| call.method == Method::Put)
        .count();
    let deletes = calls
        .iter()
        .filter(|call| call.method == Method::Delete)
        .count();
    (puts, deletes)
}

#[tokio::test]
async fn happy_path_migrates_managed_and_foreign_objects_and_deletes_old_copies() {
    let fixture = Fixture::new(
        "mig-happy",
        &[("a", "da"), ("b", "db")],
        vec![
            ObjectSpec::new(
                "s3drive/data/entry-1",
                b"hello chunked world",
                vec![
                    CopySpec::new("a", "data/a/entry-1"),
                    CopySpec::new("b", "data/b/entry-1"),
                ],
            ),
            ObjectSpec::new(
                "foreign/b/notes.txt",
                b"foreign bytes",
                vec![CopySpec::new("b", "notes.txt")],
            )
            .without_checksum(),
            ObjectSpec::new(
                "s3drive/data/entry-empty",
                b"",
                vec![CopySpec::new("a", "data/a/empty")],
            ),
        ],
    );
    let report = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap();
    assert!(report.renamed, "{report:?}");
    assert!(report.lock_released);
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.objects_total, 3);
    assert_eq!(report.objects_migrated, 3);
    assert_eq!(report.objects_already, 0);
    assert_eq!(report.bytes_read, 19 + 13);
    assert_eq!(report.chunks, 2);
    assert_eq!(report.pieces, 2);
    assert_eq!(report.old_copies_deleted, 4);
    assert_eq!(report.old_copies_left, 0);
    assert!(report.failures.is_empty());
    assert!(report.incomplete.is_empty());
    assert_eq!(report.remaining, 0);
    assert!(!report.budget_stopped);
    assert!(report.epoch != "legacy-epoch");

    // the v2 catalog is retired as a backup and the v3 file took its place
    let dir = fixture.pool_dir();
    assert!(dir.join("catalog.db").exists());
    assert!(dir.join("catalog.v2.bak").exists());
    assert!(!dir.join("catalog.v3.db").exists());
    let backup = LegacyCatalog::open(&dir.join("catalog.v2.bak")).unwrap();
    assert_eq!(backup.live_objects().unwrap().len(), 3);
    drop(backup);

    let catalog = fixture.open_migrated();
    let state = catalog.pool_state().unwrap();
    assert_eq!(state.name, "test-pool");
    assert_eq!(state.format_version, 3);
    assert_ne!(state.epoch, "legacy-epoch");
    assert_eq!(state.epoch, report.epoch);

    // members, capacity, counters and placement rows were copied as designed
    assert_eq!(fixture.count(&catalog, "SELECT COUNT(*) FROM members"), 2);
    assert_eq!(
        fixture.count(
            &catalog,
            "SELECT COUNT(*) FROM capacity WHERE reported_used = 100 AND reserve_floor = 7"
        ),
        2
    );
    // the ledger counts piece bytes, not the old objects: 19 + 13 stored
    assert_eq!(
        fixture.count(&catalog, "SELECT SUM(indexed_used) FROM capacity"),
        19 + 13
    );
    assert_eq!(
        fixture.count(
            &catalog,
            "SELECT (SELECT SUM(indexed_used) FROM capacity) \
                - (SELECT COALESCE(SUM(cs.size), 0) FROM chunk_pieces p \
                   JOIN chunks cs ON cs.id = p.chunk_id)"
        ),
        0,
        "capacity.indexed_used must equal the piece rows"
    );
    assert_eq!(
        fixture.count(
            &catalog,
            "SELECT COUNT(*) FROM placement_counters WHERE pieces = 0"
        ),
        2
    );
    assert_eq!(
        fixture.count(
            &catalog,
            "SELECT COUNT(*) FROM counters_daily WHERE day = '2026-12-24' AND puts = 2 \
             AND files = 0 AND bytes_written = 200"
        ),
        2
    );
    assert_eq!(
        fixture.count(
            &catalog,
            "SELECT COUNT(*) FROM chunk_files WHERE generation = 1"
        ),
        3
    );
    assert_eq!(
        fixture.count(
            &catalog,
            "SELECT COUNT(*) FROM chunk_pieces WHERE state = 'present'"
        ),
        2
    );
    // file_ref is blake3(file_key)
    for key in [
        "s3drive/data/entry-1",
        "foreign/b/notes.txt",
        "s3drive/data/entry-empty",
    ] {
        let row = catalog
            .read_with(|conn| file_get(conn, key))
            .unwrap()
            .unwrap();
        assert_eq!(
            row.file_ref.as_str(),
            blake3::hash(key.as_bytes()).to_hex().as_str(),
            "{key}"
        );
    }

    // bytes read back through the real piece reader
    for (key, expected) in [
        ("s3drive/data/entry-1", &b"hello chunked world"[..]),
        ("foreign/b/notes.txt", &b"foreign bytes"[..]),
        ("s3drive/data/entry-empty", &b""[..]),
    ] {
        assert_eq!(fixture.read_v3_file(&catalog, key).await, expected, "{key}");
    }

    // old copies are gone; the v3 pieces live under the chunk prefix
    assert!(fixture.member_object("a", "data/a/entry-1").is_none());
    assert!(fixture.member_object("b", "data/b/entry-1").is_none());
    assert!(fixture.member_object("b", "notes.txt").is_none());
    assert!(fixture.member_object("a", "data/a/empty").is_none());
    let chunk_keys: Vec<String> = ["a", "b"]
        .iter()
        .flat_map(|member| fixture.member_handle(member).calls())
        .filter_map(|call| call.key)
        .filter(|key| key.starts_with("s3drive/chunks/"))
        .collect();
    assert!(
        !chunk_keys.is_empty(),
        "pieces written under the chunk prefix"
    );

    // the pool lock is released; manifests and heads live under the control
    // prefix on the pinned control member
    assert!(
        fixture
            .member_object("a", migrate_support::LOCK_KEY)
            .is_none()
    );
    let control_keys = fixture.member_handle("a").calls();
    let keys: Vec<&str> = control_keys
        .iter()
        .filter_map(|call| call.key.as_deref())
        .collect();
    assert!(
        keys.iter()
            .any(|key| key.starts_with(".s3drive/chunks/manifests/")),
        "manifests written"
    );
    assert!(
        keys.iter()
            .any(|key| key.starts_with(".s3drive/chunks/heads/")),
        "heads written"
    );

    // rollback: put the backup back over catalog.db and the old reader reads it
    drop(catalog);
    std::fs::rename(dir.join("catalog.db"), dir.join("rolled-forward.db")).unwrap();
    std::fs::rename(dir.join("catalog.v2.bak"), dir.join("catalog.db")).unwrap();
    let rolled_back = LegacyCatalog::open(&dir.join("catalog.db")).unwrap();
    assert_eq!(rolled_back.live_objects().unwrap().len(), 3);
}

#[tokio::test]
async fn member_prefix_applies_to_legacy_cleanup_and_new_v3_keys() {
    let fixture = Fixture::new_with_prefix(
        "mig-prefix",
        &[("a", "da")],
        vec![ObjectSpec::new(
            "s3drive/data/plain",
            b"prefixed migration",
            vec![CopySpec::new("a", "s3drive/data/plain")],
        )],
        |name| format!("data/{name}/"),
    );
    let report = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.old_copies_deleted, 1);
    assert_eq!(report.old_copies_left, 0);

    // the old v2 copy was a raw bucket key: it is read and deleted there, with
    // no second member prefix put in front of it
    assert!(
        fixture.member_object("a", "s3drive/data/plain").is_none(),
        "old v2 copy at its bucket key is gone"
    );
    assert!(
        fixture
            .member_object("a", "data/a/s3drive/data/plain")
            .is_none(),
        "the prefix is not applied twice to the legacy key"
    );

    // new pieces and control records go under the member's prefix
    let calls = fixture.member_handle("a").calls();
    let keys: Vec<&str> = calls
        .iter()
        .filter_map(|call| call.key.as_deref())
        .collect();
    assert!(
        keys.iter()
            .any(|key| key.starts_with("data/a/s3drive/chunks/r/")),
        "new pieces under the member prefix: {keys:?}"
    );
    assert!(
        keys.iter()
            .any(|key| key.starts_with("data/a/.s3drive/chunks/manifests/")),
        "manifests under the member prefix: {keys:?}"
    );
    assert!(
        keys.iter()
            .any(|key| key.starts_with("data/a/.s3drive/chunks/heads/")),
        "heads under the member prefix: {keys:?}"
    );
    assert!(
        !keys
            .iter()
            .any(|key| key.starts_with(".s3drive/chunks/") || key.starts_with("s3drive/chunks/")),
        "nothing new lands raw at the bucket root: {keys:?}"
    );

    let catalog = fixture.open_migrated();
    assert_eq!(
        fixture.read_v3_file(&catalog, "s3drive/data/plain").await,
        b"prefixed migration"
    );
}

#[tokio::test]
async fn dry_run_writes_nothing_and_reports_estimates_per_protection() {
    let mut fixture = Fixture::new(
        "mig-dry",
        &[("a", "da"), ("b", "db")],
        vec![
            ObjectSpec::new(
                "s3drive/data/plain",
                b"small",
                vec![CopySpec::new("a", "data/a/plain")],
            ),
            ObjectSpec::new(
                "s3drive/data/clip.mkv",
                &vec![7_u8; (4 << 20) + 100],
                vec![CopySpec::new("a", "data/a/big")],
            ),
        ],
    );
    fixture.policy.chunk_size = 4 << 20;
    fixture
        .policy
        .rules
        .push(ChunkRule::new("media/", Protection::Mirror2).unwrap());
    let paths = PrefixPaths { prefix: "media/" };
    let before = std::fs::read(&fixture.v2_path).unwrap();
    let entries_before: Vec<String> = {
        let mut names: Vec<String> = std::fs::read_dir(fixture.pool_dir())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    };
    let report = fixture
        .run_with(&opts(true, None, false), NOW, token(), Some(&paths))
        .await
        .unwrap();
    assert!(report.dry_run);
    assert!(!report.renamed);
    assert_eq!(report.objects_total, 2);
    assert_eq!(report.objects_migrated, 0);
    assert_eq!(report.remaining, 2);
    assert_eq!(report.bytes_read, 5 + ((4 << 20) as u64) + 100);
    assert_eq!(report.chunks, 1 + 2);
    assert_eq!(report.pieces, 1 + 4);
    assert_eq!(
        report.bytes_written,
        5 + 2 * ((4 << 20) as u64) + 200,
        "mirror-2 doubles the stored bytes"
    );
    assert_eq!(report.estimates.len(), 2);
    let single = report
        .estimates
        .iter()
        .find(|estimate| estimate.protection == "single")
        .unwrap();
    assert_eq!(single.objects, 1);
    assert_eq!(single.chunks, 1);
    assert_eq!(single.pieces, 1);
    assert_eq!(single.bytes_written, 5);
    let mirror = report
        .estimates
        .iter()
        .find(|estimate| estimate.protection == "mirror-2")
        .unwrap();
    assert_eq!(mirror.objects, 1);
    assert_eq!(mirror.chunks, 2);
    assert_eq!(mirror.pieces, 4);
    assert_eq!(mirror.bytes_written, 2 * ((4 << 20) as u64) + 200);

    // nothing written anywhere: no file, no PUT, no DELETE, same bytes
    assert_eq!(std::fs::read(&fixture.v2_path).unwrap(), before);
    let entries_after: Vec<String> = {
        let mut names: Vec<String> = std::fs::read_dir(fixture.pool_dir())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    };
    assert_eq!(entries_after, entries_before);
    assert!(!fixture.pool_dir().join("catalog.v3.db").exists());
    assert!(!fixture.pool_dir().join("catalog.v2.bak").exists());
    for member in ["a", "b"] {
        assert_eq!(put_and_delete_calls(&fixture, member), (0, 0), "{member}");
        assert!(
            fixture
                .member_object(member, migrate_support::LOCK_KEY)
                .is_none()
        );
    }
    assert!(fixture.member_object("a", "data/a/plain").is_some());
}

#[tokio::test]
async fn max_bytes_stops_between_files_and_resume_continues() {
    let fixture = Fixture::new(
        "mig-budget",
        &[("a", "da")],
        vec![
            ObjectSpec::new(
                "s3drive/data/k1",
                &[1_u8; 10],
                vec![CopySpec::new("a", "data/a/k1")],
            ),
            ObjectSpec::new(
                "s3drive/data/k2",
                &[2_u8; 20],
                vec![CopySpec::new("a", "data/a/k2")],
            ),
            ObjectSpec::new(
                "s3drive/data/k3",
                &[3_u8; 30],
                vec![CopySpec::new("a", "data/a/k3")],
            ),
        ],
    );
    let before = std::fs::read(&fixture.v2_path).unwrap();
    let first = fixture
        .run(&opts(false, Some(10), false), token())
        .await
        .unwrap();
    assert!(first.budget_stopped, "{first:?}");
    assert!(!first.renamed);
    assert_eq!(first.objects_migrated, 1);
    assert_eq!(first.objects_total, 3);
    assert_eq!(first.remaining, 2);
    assert_eq!(first.bytes_read, 10);
    assert_eq!(first.old_copies_deleted, 1);
    // the v2 catalog is untouched while the run is unfinished
    assert_eq!(std::fs::read(&fixture.v2_path).unwrap(), before);
    assert!(!fixture.pool_dir().join("catalog.v2.bak").exists());
    assert!(fixture.pool_dir().join("catalog.v3.db").exists());
    assert!(LegacyCatalog::open(&fixture.v2_path).is_ok());
    assert!(fixture.member_object("a", "data/a/k1").is_none());
    assert!(fixture.member_object("a", "data/a/k2").is_some());
    assert!(fixture.member_object("a", "data/a/k3").is_some());

    // an existing catalog.v3.db needs --resume
    let refused = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("--resume"), "{refused}");

    let second = fixture
        .run(&opts(false, None, true), token())
        .await
        .unwrap();
    assert!(second.renamed, "{second:?}");
    assert!(second.is_complete(), "{second:?}");
    assert_eq!(second.objects_total, 3);
    assert_eq!(second.objects_migrated, 2);
    assert_eq!(second.objects_already, 1);
    assert_eq!(second.remaining, 0);
    assert_eq!(second.bytes_read, 50);
    assert_eq!(second.old_copies_deleted, 2);
    assert!(!second.budget_stopped);
    assert!(fixture.pool_dir().join("catalog.v2.bak").exists());

    let catalog = fixture.open_migrated();
    for (key, byte) in [
        ("s3drive/data/k1", 1_u8),
        ("s3drive/data/k2", 2),
        ("s3drive/data/k3", 3),
    ] {
        let expected = vec![
            byte;
            match key {
                "s3drive/data/k1" => 10,
                "s3drive/data/k2" => 20,
                _ => 30,
            }
        ];
        assert_eq!(fixture.read_v3_file(&catalog, key).await, expected, "{key}");
    }
}

#[tokio::test]
async fn protection_rules_resolve_through_the_path_lookup() {
    let mut fixture = Fixture::new(
        "mig-rules",
        &[("a", "da"), ("b", "db")],
        vec![ObjectSpec::new(
            "s3drive/data/clip.mkv",
            b"a clip",
            vec![CopySpec::new("a", "data/a/clip")],
        )],
    );
    fixture
        .policy
        .rules
        .push(ChunkRule::new("media/", Protection::Mirror2).unwrap());
    let paths = PrefixPaths { prefix: "media/" };
    let report = fixture
        .run_with(&opts(false, None, false), NOW, token(), Some(&paths))
        .await
        .unwrap();
    assert!(report.renamed, "{report:?}");
    // mirror-2: 1 chunk, 2 pieces (one per domain)
    assert_eq!(report.chunks, 1);
    assert_eq!(report.pieces, 2);
    let catalog = fixture.open_migrated();
    assert_eq!(
        fixture.count(
            &catalog,
            "SELECT COUNT(*) FROM chunk_pieces WHERE role = 'primary'"
        ),
        1
    );
    assert_eq!(
        fixture.count(
            &catalog,
            "SELECT COUNT(*) FROM chunk_pieces WHERE role = 'replica'"
        ),
        1
    );
    assert_eq!(
        fixture
            .read_v3_file(&catalog, "s3drive/data/clip.mkv")
            .await,
        b"a clip"
    );
    assert!(fixture.member_object("a", "data/a/clip").is_none());
}

#[tokio::test]
async fn an_unchunked_policy_with_dedup_uses_the_keyed_id() {
    let mut fixture = Fixture::new(
        "mig-dedup",
        &[("a", "da")],
        vec![
            ObjectSpec::new(
                "s3drive/data/d1",
                b"same content",
                vec![CopySpec::new("a", "data/a/d1")],
            ),
            ObjectSpec::new(
                "s3drive/data/d2",
                b"same content",
                vec![CopySpec::new("a", "data/a/d2")],
            ),
        ],
    );
    fixture.policy = ChunkPolicy {
        chunk_size: 4 << 20,
        dedup: true,
        ..ChunkPolicy::default()
    };
    fixture.dedup_key = Some([0x9a; 32]);
    let report = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap();
    assert!(report.renamed, "{report:?}");
    assert_eq!(report.objects_migrated, 2);
    // the same content twice in one pool: the keyed chunk is reused
    assert_eq!(report.chunks, 2);
    let catalog = fixture.open_migrated();
    // both manifests reference the same chunk (one chunks row, two refs)
    assert_eq!(
        fixture.count(&catalog, "SELECT COUNT(*) FROM chunks"),
        1,
        "dedup stored the content once"
    );
    assert_eq!(
        fixture.count(&catalog, "SELECT COUNT(*) FROM chunk_refs"),
        2
    );
    let expected = s3drive_manifest::ChunkId::content_keyed(&[0x9a; 32], b"same content");
    assert_eq!(
        fixture.count(
            &catalog,
            &format!(
                "SELECT COUNT(*) FROM chunks WHERE id = '{}'",
                expected.to_hex()
            )
        ),
        1
    );
    for key in ["s3drive/data/d1", "s3drive/data/d2"] {
        assert_eq!(
            fixture.read_v3_file(&catalog, key).await,
            b"same content",
            "{key}"
        );
    }
}

#[tokio::test]
async fn empty_pool_migrates_trivially() {
    let fixture = Fixture::new("mig-empty", &[("a", "da"), ("b", "db")], vec![]);
    let report = fixture
        .run(&opts(false, None, false), token())
        .await
        .unwrap();
    assert!(report.renamed, "{report:?}");
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.objects_total, 0);
    assert_eq!(report.objects_migrated, 0);
    assert_eq!(report.remaining, 0);
    assert!(fixture.pool_dir().join("catalog.v2.bak").exists());
    let catalog = fixture.open_migrated();
    assert_eq!(catalog.pool_state().unwrap().format_version, 3);
    assert_eq!(fixture.count(&catalog, "SELECT COUNT(*) FROM members"), 2);
    assert_eq!(
        fixture.count(
            &catalog,
            "SELECT COUNT(*) FROM counters_daily WHERE files = 0"
        ),
        2
    );
    assert!(
        fixture
            .member_object("a", migrate_support::LOCK_KEY)
            .is_none()
    );
}
