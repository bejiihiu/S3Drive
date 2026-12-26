//! `pool catalog restore` against the control area in the bucket, over the fake
//! fleet: a real catalog, a real sealed key file, records and a snapshot written by
//! the same store a mount runs.
//!
//! Every test writes through the federated store (so a committed operation leaves
//! its control record), takes a snapshot at the point the test needs, then wipes the
//! local file and runs the CLI verb. The rebuild is read back through `PoolCatalog`
//! and compared with what was there before the wipe.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use s3drive_catalog::federation::control::{ControlArea, MacKey};
use s3drive_catalog::federation::snapshot::snapshot_read;
use s3drive_catalog::federation::{PoolCatalog, PoolMeta};
use s3drive_core::ObjectKey;
use s3drive_storage::{DeleteRequest, ObjectStore, PutRequest};
use tokio_util::sync::CancellationToken;

use super::{CONTROL_SECRET, NOW, World};
use crate::pool::command::{CatalogCommand, PoolCommand};
use crate::pool::snapshot::{backup_path, remove_catalog_files};
use crate::pool::store::Store;

fn open_store(world: &World) -> Store {
    let context = world.context();
    let config = world.config();
    let adapters = world.adapters();
    match Store::open(&context, &config, &adapters) {
        Ok(store) => store,
        Err(error) => panic!("the pool store did not open: {error:?}"),
    }
}

fn put(world: &World, key: &str, bytes: &[u8]) {
    let store = open_store(world);
    let request = PutRequest::new(ObjectKey::new(key).unwrap(), Bytes::copy_from_slice(bytes));
    crate::pool::runtime()
        .unwrap()
        .block_on(store.federation().put(request, CancellationToken::new()))
        .unwrap();
}

fn delete(world: &World, key: &str) {
    let store = open_store(world);
    let request = DeleteRequest::new(ObjectKey::new(key).unwrap());
    crate::pool::runtime()
        .unwrap()
        .block_on(store.federation().delete(request, CancellationToken::new()))
        .unwrap();
}

fn write_snapshot(world: &World) {
    let store = open_store(world);
    crate::pool::runtime()
        .unwrap()
        .block_on(store.federation().write_control_snapshot())
        .unwrap();
}

fn wipe(world: &World) {
    let path = world.context().catalog_path("prod");
    remove_catalog_files(&path);
    assert!(!path.exists(), "the local catalog is gone");
}

fn restore(from_bucket: bool, dry_run: bool, force: bool) -> PoolCommand {
    PoolCommand::Catalog(CatalogCommand::Restore {
        name: "prod".to_owned(),
        from: None,
        from_bucket,
        into: None,
        dry_run,
        force,
    })
}

type Objects = Vec<(String, String, u64, u64, Option<String>)>;
type Copies = Vec<(String, String, String)>;
type Journal = Vec<(u64, String, String, String)>;

fn rows(path: &Path) -> (Objects, Copies, Journal) {
    let conn = rusqlite::Connection::open(path).unwrap();
    let objects = conn
        .prepare("SELECT key, state, size, version, checksum FROM objects ORDER BY key")
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                u64::try_from(row.get::<_, i64>(2)?).unwrap(),
                u64::try_from(row.get::<_, i64>(3)?).unwrap(),
                row.get::<_, Option<String>>(4)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let copies = conn
        .prepare("SELECT object_key, member_id, physical_key FROM locations ORDER BY 1, 2")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let journal = conn
        .prepare("SELECT seq, op, object_key, state FROM journal ORDER BY seq")
        .unwrap()
        .query_map([], |row| {
            Ok((
                u64::try_from(row.get::<_, i64>(0)?).unwrap(),
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    (objects, copies, journal)
}

fn seq_of(path: &Path) -> u64 {
    let catalog = PoolCatalog::open(path, PoolMeta::new("prod"), NOW).unwrap();
    catalog.seq().unwrap()
}

fn live_keys(path: &Path) -> Vec<String> {
    rows(path)
        .0
        .into_iter()
        .filter(|(_, state, ..)| state == "live")
        .map(|(key, ..)| key)
        .collect()
}

/// The member and physical key of one object's primary copy.
fn primary_copy(path: &Path, key: &str) -> (String, String) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.query_row(
        "SELECT member_id, physical_key FROM locations WHERE object_key = ?1 AND role = 'primary'",
        rusqlite::params![key],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .unwrap()
}

/// The first control record above the snapshot the bucket holds: what a tamper
/// test edits and a wrong-key test expects to fail at.
fn first_record_after_snapshot(world: &World) -> u64 {
    let aws = world.fleet.member("aws");
    let stored = aws
        .object(".s3drive/snapshot.json")
        .expect("the snapshot is in the bucket");
    let snapshot = snapshot_read(&stored[..]).unwrap();
    let store: Arc<dyn ObjectStore> = world.fleet.handle("aws");
    let area = ControlArea::new(
        store,
        ".s3drive",
        snapshot.epoch.clone(),
        MacKey::derive(CONTROL_SECRET.as_bytes()),
    )
    .unwrap();
    let records = crate::pool::runtime()
        .unwrap()
        .block_on(area.records_since(snapshot.seq, CancellationToken::new()))
        .unwrap();
    records
        .first()
        .expect("the bucket holds a record above the snapshot")
        .seq
}

fn seal(world: &World, secret: &str) {
    let keys = s3drive_credentials::Keys::new("AKIAEXAMPLE", secret);
    let blob = s3drive_credentials::encrypt_for_member(
        &keys,
        "aws",
        "https://aws.example.com",
        s3drive_credentials::Scope::CurrentUser,
    )
    .unwrap();
    let path = s3drive_credentials::member_file_path(&world.context().data_dir, "aws").unwrap();
    std::fs::write(path, blob).unwrap();
}

// ---------------------------------------------------------------------------
// full rebuild
// ---------------------------------------------------------------------------

/// Write a catalog with several operations, snapshot it part-way, commit more
/// operations, wipe the file, restore from the bucket: the rebuilt catalog has the
/// objects, copies and watermark the original had, and `reconcile()` is clean.
#[test]
fn a_wiped_catalog_comes_back_from_the_bucket() {
    let world = World::with_control("restore-full");
    put(&world, "docs/a.txt", b"alpha");
    put(&world, "docs/b.txt", b"beta");
    write_snapshot(&world);
    delete(&world, "docs/b.txt");
    put(&world, "docs/c.txt", b"gamma");
    put(&world, "docs/d.txt", b"delta");

    let path = world.context().catalog_path("prod");
    let original = rows(&path);
    let original_seq = seq_of(&path);
    assert_eq!(original_seq, 10, "five operations, two rows each");
    assert_eq!(
        live_keys(&path),
        vec!["docs/a.txt", "docs/c.txt", "docs/d.txt"]
    );
    assert_eq!(
        original
            .1
            .iter()
            .filter(|(key, ..)| key == "docs/a.txt")
            .count(),
        2,
        "both copies of the snapshot object are in the document"
    );

    wipe(&world);
    let report = world
        .run(restore(true, false, false))
        .expect("the bucket rebuilds the catalog");
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        report
            .text
            .contains("3 control record(s) above the watermark"),
        "{}",
        report.text
    );
    assert!(
        report
            .text
            .contains("6 journal row(s): 4 committed, 2 adopted"),
        "the records above the watermark replayed: {}",
        report.text
    );

    assert_eq!(seq_of(&path), original_seq, "the watermark came back");
    assert_eq!(
        live_keys(&path),
        vec!["docs/a.txt", "docs/c.txt", "docs/d.txt"]
    );

    let (objects, copies, journal) = rows(&path);
    let (original_objects, original_copies, original_journal) = original;
    assert_eq!(
        objects, original_objects,
        "same object rows (b is a tombstone, as before the wipe)"
    );
    assert_eq!(copies, original_copies, "same copies on the same members");
    assert_eq!(
        journal, original_journal,
        "same journal rows, replayed rows committed"
    );

    let catalog = PoolCatalog::open(&path, PoolMeta::new("prod"), NOW).unwrap();
    assert!(
        catalog.reconcile().unwrap().is_clean(),
        "the rebuilt ledger agrees with its copies"
    );
}

/// A bucket that never moved past its snapshot needs no replay: the snapshot alone
/// rebuilds the catalog. No `--from` is the bucket (the default), not an error.
#[test]
fn a_snapshot_only_restore_works() {
    let world = World::with_control("restore-snapshot-only");
    put(&world, "docs/a.txt", b"alpha");
    put(&world, "docs/b.txt", b"beta");
    write_snapshot(&world);
    let path = world.context().catalog_path("prod");
    let original = rows(&path);
    wipe(&world);

    let report = world
        .run(restore(false, false, false))
        .expect("the snapshot alone rebuilds the catalog");
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        report
            .text
            .contains("0 control record(s) above the watermark"),
        "{}",
        report.text
    );
    assert_eq!(live_keys(&path), vec!["docs/a.txt", "docs/b.txt"]);
    assert_eq!(rows(&path), original);
    assert_eq!(seq_of(&path), 4);
    let catalog = PoolCatalog::open(&path, PoolMeta::new("prod"), NOW).unwrap();
    assert!(catalog.reconcile().unwrap().is_clean());
}

// ---------------------------------------------------------------------------
// replay refusals
// ---------------------------------------------------------------------------

/// A record edited in the bucket does not verify under the chain key: the restore
/// stops at that record's seq and leaves no catalog file behind.
#[test]
fn a_tampered_record_stops_the_restore_at_its_seq() {
    let world = World::with_control("restore-tamper");
    put(&world, "docs/a.txt", b"alpha");
    write_snapshot(&world);
    put(&world, "docs/b.txt", b"beta");

    let seq = first_record_after_snapshot(&world);
    let record_key = format!(".s3drive/journal/{seq:020}.json");
    let aws = world.fleet.member("aws");
    let stored = aws
        .object(&record_key)
        .expect("the record is in the bucket");
    let mut body: serde_json::Value = serde_json::from_slice(&stored).unwrap();
    body["rows"][0]["state"] = serde_json::Value::String("abandoned".to_owned());
    aws.put_external(&record_key, &serde_json::to_vec(&body).unwrap());

    wipe(&world);
    let error = world
        .run(restore(true, false, false))
        .expect_err("a tampered record cannot be replayed");
    let text = error.to_string();
    assert!(text.contains(&format!("seq {seq}")), "{text}");
    assert!(
        text.contains("does not verify") || text.contains("broken"),
        "{text}"
    );
    assert!(
        !world.context().catalog_path("prod").exists(),
        "a refused restore leaves no partial catalog"
    );
}

/// Rotating the control member's sealed secret changes the derived chain key: the
/// first record above the snapshot no longer verifies and nothing is restored.
#[test]
fn a_restore_with_the_wrong_chain_key_fails_at_the_first_record() {
    let world = World::with_control("restore-wrong-key");
    assert_eq!(CONTROL_SECRET, "s3cr3t-with/slash+==");
    put(&world, "docs/a.txt", b"alpha");
    write_snapshot(&world);
    put(&world, "docs/b.txt", b"beta");
    let seq = first_record_after_snapshot(&world);

    // the operator re-sealed the control member with another secret: same bucket,
    // another chain key
    seal(&world, "another-secret");
    wipe(&world);
    let error = world
        .run(restore(true, false, false))
        .expect_err("the wrong key cannot verify the chain");
    let text = error.to_string();
    assert!(text.contains(&format!("seq {seq}")), "{text}");
    assert!(
        text.contains("does not verify") || text.contains("broken"),
        "{text}"
    );
    assert!(
        !world.context().catalog_path("prod").exists(),
        "nothing was restored from a chain that does not verify"
    );
}

/// The record names a digest and the member's bytes have another: the row is
/// refused (not adopted), the restore says so and exits non-zero.
#[test]
fn a_record_whose_digest_disagrees_is_refused_not_adopted() {
    let world = World::with_control("restore-digest");
    put(&world, "docs/a.txt", b"alpha");
    write_snapshot(&world);
    put(&world, "docs/b.txt", b"hello");
    let path = world.context().catalog_path("prod");
    let (member, physical) = primary_copy(&path, "docs/b.txt");

    // somebody rewrote the bytes at the recorded physical key, same length
    world
        .fleet
        .member(&member)
        .put_external(&physical, b"WORLD");

    wipe(&world);
    let report = world
        .run(restore(true, false, false))
        .expect("the restore runs and reports the refusal");
    assert_eq!(report.outcome.code(), 1, "{}", report.text);
    assert!(report.text.contains("abandoned"), "{}", report.text);
    assert!(
        report.text.contains("digest is not the one"),
        "{}",
        report.text
    );
    assert_eq!(
        live_keys(&path),
        vec!["docs/a.txt"],
        "the mismatching record was not adopted"
    );
    let catalog = PoolCatalog::open(&path, PoolMeta::new("prod"), NOW).unwrap();
    assert!(
        catalog.reconcile().unwrap().is_clean(),
        "the refused row left the ledger consistent"
    );
}

// ---------------------------------------------------------------------------
// target and secret handling
// ---------------------------------------------------------------------------

/// A dry run reads the bucket, checks everything a real restore would check, and
/// writes nothing: no catalog file appears.
#[test]
fn a_dry_run_writes_nothing() {
    let world = World::with_control("restore-dry");
    put(&world, "docs/a.txt", b"alpha");
    write_snapshot(&world);
    put(&world, "docs/b.txt", b"beta");
    wipe(&world);
    let path = world.context().catalog_path("prod");

    let report = world.run(restore(true, true, false)).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(report.text.contains("dry run"), "{}", report.text);
    assert!(report.text.contains("would restore"), "{}", report.text);
    assert!(
        report
            .text
            .contains("1 control record(s) above the watermark"),
        "{}",
        report.text
    );
    assert!(
        !path.exists(),
        "a dry run wrote the catalog file: {}",
        path.display()
    );

    // and the real run right after it does restore the same thing
    let real = world.run(restore(true, false, false)).unwrap();
    assert_eq!(real.outcome.code(), 0, "{}", real.text);
    assert_eq!(live_keys(&path), vec!["docs/a.txt", "docs/b.txt"]);
}

/// A catalog that already exists is not overwritten without `--force`; `--force`
/// replaces it and keeps the old file as `catalog.db.bak`.
#[test]
fn restoring_over_an_existing_catalog_refuses_unless_forced() {
    let world = World::with_control("restore-existing");
    put(&world, "docs/a.txt", b"alpha");
    write_snapshot(&world);
    wipe(&world);
    // a different, empty catalog sits where the restore wants to write
    world.catalog();
    let path = world.context().catalog_path("prod");
    assert!(path.is_file());
    let before = rows(&path);

    let error = world
        .run(restore(true, false, false))
        .expect_err("an existing catalog is never overwritten silently");
    assert_eq!(error.exit_code(), 1, "{error}");
    assert!(
        error.to_string().contains("already holds a catalog"),
        "{error}"
    );
    assert_eq!(rows(&path), before, "the catalog it refused is untouched");

    // a dry run says the same in words and still writes nothing
    let dry = world.run(restore(true, true, false)).unwrap();
    assert!(dry.text.contains("already holds a catalog"), "{}", dry.text);
    assert_eq!(rows(&path), before);

    let report = world.run(restore(true, false, true)).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(report.text.contains(".bak"), "{}", report.text);
    let backup = backup_path(&path);
    assert!(backup.is_file(), "the replaced catalog is kept as a backup");
    assert_eq!(live_keys(&path), vec!["docs/a.txt"]);
}

/// A control member signed by the SDK chain has no sealed secret, so the writer
/// recorded nothing off-machine; the restore says exactly that instead of inventing
/// a key.
#[test]
fn a_missing_sealed_secret_reports_like_the_writer() {
    let world = World::new("restore-no-key");
    let error = world
        .run(restore(true, false, false))
        .expect_err("no chain key, nothing to read back");
    let text = error.to_string();
    assert!(text.contains("keeps no control records"), "{text}");
    assert!(
        text.contains("no sealed secret to derive one from"),
        "{text}"
    );
}
