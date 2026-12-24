//! Corruption: bytes that were fine when they were written and are not fine
//! any more.
//!
//! Two rules for everything here:
//!
//! - a bad byte is a **miss**, never data: the cache verifies BLAKE3, the
//!   engine verifies the revision a block was minted for, and neither ever
//!   hands out content it could not check;
//! - a bad *structure* (a database that will not open, a row this build
//!   cannot read, a schema from the future) is a **typed error**, never a
//!   panic and never a guess.
//!
//! Tests that pin a behaviour that is wrong (and are named so) say why in a
//! comment: the point is to make a fix deliberate, not to bless the defect.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use s3drive_cache::{CacheMode, inspect_cache_dir};
use s3drive_fault_tests::support::{
    Injection, SplitMix64, TINY_BLOCK, World, cache_files, payload_of,
};
use s3drive_fs::{Access, FsError};
use s3drive_metadata::{
    JournalStore, MetadataDb, MetadataError, NamespaceStore, SCHEMA_VERSION, StagingStore,
};

fn tiny_world(tag: &str) -> World {
    World::new(tag)
        .with_cache_mode(CacheMode::Standard)
        .with_block_size(TINY_BLOCK)
}

fn bins(cache_root: &Path) -> Vec<PathBuf> {
    cache_files(cache_root)
        .into_iter()
        .filter(|path| path.extension().is_some_and(|extension| extension == "bin"))
        .collect()
}

fn metas(cache_root: &Path) -> Vec<PathBuf> {
    cache_files(cache_root)
        .into_iter()
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "meta")
        })
        .collect()
}

fn flip_every_byte(path: &Path) {
    let mut bytes = std::fs::read(path).unwrap();
    for byte in &mut bytes {
        *byte ^= 0xA5;
    }
    std::fs::write(path, bytes).unwrap();
}

fn wal_path(db: &Path) -> PathBuf {
    let mut path = db.as_os_str().to_os_string();
    path.push("-wal");
    PathBuf::from(path)
}

/// A cached block whose bytes changed under us (bit rot, a bad sector, some
/// tool writing in the cache directory). The read must fall through to the
/// bucket and hand back the real bytes: a corrupt block is a miss, never
/// content.
#[tokio::test]
async fn a_corrupt_cache_block_is_a_miss_not_garbage() {
    let world = tiny_world("corrupt-block");
    let data = payload_of(11, 200);
    let session = world.mount().await;
    let entry = session.commit_write("a.bin", &data).await;
    assert_eq!(session.read_all("a.bin").await.as_ref(), &data[..]);

    let blocks = bins(&world.cache_dir());
    assert!(
        blocks.len() >= 3,
        "a 200-byte file over 64-byte blocks must have cached several blocks: {blocks:?}"
    );
    for block in &blocks {
        flip_every_byte(block);
    }

    let world = session.crash();
    let recovered = world.mount().await;
    assert_eq!(
        recovered.read_all("a.bin").await.as_ref(),
        &data[..],
        "every cached byte was destroyed; the answer must come from the bucket"
    );
    let after = recovered.engine.getattr_by_id(entry.id).await.unwrap();
    assert_eq!(after.size, data.len() as u64);
    assert!(
        after.revision.etag.is_some(),
        "the revision the cache recovered under is the committed one"
    );
}

/// A sidecar that is not a sidecar (NUL bytes, invalid UTF-8, a truncated
/// write). Opening the cache must drop the pair rather than interpret it, and
/// the file must still read correctly.
#[tokio::test]
async fn a_garbage_sidecar_is_dropped_at_open_and_the_read_refetches() {
    let world = tiny_world("garbage-sidecar");
    let data = payload_of(12, 150);
    let session = world.mount().await;
    session.commit_write("a.bin", &data).await;
    session.read_all("a.bin").await;

    let sidecars = metas(&world.cache_dir());
    assert!(!sidecars.is_empty(), "the read-through must leave sidecars");
    std::fs::write(&sidecars[0], b"\x00\x00 not a sidecar \xff\xfe\n").unwrap();

    let before = inspect_cache_dir(world.cache_dir()).unwrap();
    assert_eq!(before.malformed_entries, 1, "{before:?}");

    let world = session.crash();
    let recovered = world.mount().await;
    assert_eq!(
        recovered.read_all("a.bin").await.as_ref(),
        &data[..],
        "a broken sidecar costs a refetch, not the file"
    );
    let after = inspect_cache_dir(world.cache_dir()).unwrap();
    assert_eq!(
        after.malformed_entries, 0,
        "the startup scan has to clean the pair it could not use: {after:?}"
    );
}

/// The data file deleted from under its sidecar. Same rule: drop the pair at
/// open, refetch on read.
#[tokio::test]
async fn a_deleted_block_file_is_dropped_with_its_sidecar() {
    let world = tiny_world("missing-block");
    let data = payload_of(13, 150);
    let session = world.mount().await;
    session.commit_write("a.bin", &data).await;
    session.read_all("a.bin").await;

    let blocks = bins(&world.cache_dir());
    std::fs::remove_file(&blocks[0]).unwrap();
    let before = inspect_cache_dir(world.cache_dir()).unwrap();
    assert_eq!(before.malformed_entries, 1, "{before:?}");

    let world = session.crash();
    let recovered = world.mount().await;
    assert_eq!(recovered.read_all("a.bin").await.as_ref(), &data[..]);
    let after = inspect_cache_dir(world.cache_dir()).unwrap();
    assert_eq!(after.malformed_entries, 0, "{after:?}");
    assert_eq!(
        after.orphan_data_files, 0,
        "a sidecar without bytes is as useless as bytes without a sidecar"
    );
}

/// A block file that is shorter than its sidecar says. The sidecar's length
/// check has to catch it at open; a short file must never be served as a
/// short block.
#[tokio::test]
async fn a_truncated_block_file_is_dropped_at_open() {
    let world = tiny_world("short-block");
    let data = payload_of(14, 150);
    let session = world.mount().await;
    session.commit_write("a.bin", &data).await;
    session.read_all("a.bin").await;

    let blocks = bins(&world.cache_dir());
    let victim = &blocks[0];
    let len = std::fs::metadata(victim).unwrap().len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(victim)
        .unwrap()
        .set_len(len / 2)
        .unwrap();
    let before = inspect_cache_dir(world.cache_dir()).unwrap();
    assert_eq!(before.malformed_entries, 1, "{before:?}");

    let world = session.crash();
    let recovered = world.mount().await;
    assert_eq!(recovered.read_all("a.bin").await.as_ref(), &data[..]);
}

/// A 206 whose body stopped one byte early. The store contract says a read
/// returns exactly the requested range (short only at EOF), so a provider
/// that does this is broken -- but "the provider broke its contract" is
/// exactly what a saboteur is supposed to act out. The block must not be
/// served and, above all, must not be cached under the file's revision: a
/// short body that the object's own end does not explain is a typed read
/// failure, never zeros in the middle of a file.
#[tokio::test]
async fn a_short_read_body_is_a_typed_error_and_is_not_cached() {
    let world = World::new("short-read").with_block_size(TINY_BLOCK);
    let data = payload_of(15, 200);
    let session = world.mount().await;
    session.commit_write("a.bin", &data).await;

    world.store.arm(Injection::GetRangeShort);
    let error = session
        .try_read_all("a.bin")
        .await
        .expect_err("a block that arrived short must fail the read, not invent bytes");
    assert!(
        matches!(error, FsError::Cache(_)),
        "a short body is a typed read failure: {error:?}"
    );

    // nothing was stored under the revision either: with the provider honest
    // again the very same read is correct, and the invented byte never was
    assert_eq!(
        session.read_all("a.bin").await.as_ref(),
        &data[..],
        "a refused fetch leaves no cached block behind"
    );
}

/// Half a database file. Opening it must fail with a typed error (or open and
/// fail the first read), never panic and never look healthy.
#[tokio::test]
async fn a_truncated_metadata_database_is_a_typed_error() {
    let world = World::new("truncated-db");
    let session = world.mount().await;
    session.commit_write("a.bin", b"some durable bytes").await;
    let world = session.crash();

    let len = std::fs::metadata(&world.db_path).unwrap().len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&world.db_path)
        .unwrap()
        .set_len(len / 2)
        .unwrap();

    match MetadataDb::open(&world.db_path, world.mode.clone(), SystemTime::now()) {
        Ok(db) => {
            let root = db.root_id();
            assert!(
                db.get_entry(root).is_err(),
                "a database cut in half must not answer reads as if it were whole"
            );
        }
        Err(error) => assert!(
            matches!(
                error,
                MetadataError::Sqlite(_) | MetadataError::CorruptRow { .. }
            ),
            "a truncated database is a storage failure: {error:?}"
        ),
    }
}

/// A database file that is not a database (all high bytes). Open is a typed
/// error; nothing is created, migrated or rewritten on the way.
#[tokio::test]
async fn garbage_database_bytes_are_refused() {
    let world = World::new("garbage-db");
    let session = world.mount().await;
    let world = session.crash();

    std::fs::write(&world.db_path, vec![0xA5u8; 8192]).unwrap();
    let error = MetadataDb::open(&world.db_path, world.mode.clone(), SystemTime::now())
        .expect_err("a file of high bytes is not a database");
    assert!(matches!(error, MetadataError::Sqlite(_)), "got {error:?}");
}

/// A write-ahead log cut in the middle of a frame. SQLite replays frames until
/// the first one whose checksum does not hold, so the expected outcome is a
/// database at the last committed transaction before the tear -- and if it
/// refuses instead, that is a typed error too. What it may not do is panic or
/// hand back a schema it cannot read.
#[tokio::test]
async fn a_torn_wal_is_replayed_as_far_as_it_goes() {
    let world = World::new("torn-wal");
    let session = world.mount().await;
    session.commit_write("a.bin", b"first version").await;
    session.commit_write("b.bin", b"second version").await;
    // the writer is alive, so its WAL is on disk; the copy keeps the same
    // absolute paths inside the rows, which is fine -- only open reads here
    let copy = world.copy_state("torn-wal");
    drop(session);

    let wal = wal_path(&copy.db_path);
    assert!(
        wal.exists(),
        "a live writer keeps its WAL beside the database"
    );
    let len = std::fs::metadata(&wal).unwrap().len();
    assert!(len > 0, "the WAL carries the commits");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&wal)
        .unwrap()
        .set_len(len / 2)
        .unwrap();

    match MetadataDb::open(&copy.db_path, copy.mode.clone(), SystemTime::now()) {
        Ok(db) => {
            assert_eq!(db.user_version().unwrap(), SCHEMA_VERSION);
            let root = db.root_id();
            assert!(
                db.get_entry(root).unwrap().is_some(),
                "whatever survived the tear still describes a whole tree"
            );
        }
        Err(error) => assert!(
            matches!(
                error,
                MetadataError::Sqlite(_) | MetadataError::CorruptRow { .. }
            ),
            "a torn WAL is a storage failure: {error:?}"
        ),
    }
}

/// A WAL that is not a WAL at all. Same expectation: a typed refusal or a
/// clean replay, never a panic.
#[tokio::test]
async fn a_wal_full_of_garbage_is_refused_or_ignored() {
    let world = World::new("garbage-wal");
    let session = world.mount().await;
    session.commit_write("a.bin", b"bytes").await;
    let copy = world.copy_state("garbage-wal");
    drop(session);

    let wal = wal_path(&copy.db_path);
    // whatever was there (a live writer's WAL or none at all) is replaced by
    // high bytes: not a WAL header, not a frame, nothing
    std::fs::write(&wal, [0xEEu8; 1024]).unwrap();

    match MetadataDb::open(&copy.db_path, copy.mode.clone(), SystemTime::now()) {
        Ok(db) => {
            let root = db.root_id();
            assert!(
                db.get_entry(root).is_ok(),
                "an ignored WAL leaves the database exactly as it was"
            );
        }
        Err(error) => assert!(
            matches!(
                error,
                MetadataError::Sqlite(_) | MetadataError::CorruptRow { .. }
            ),
            "got {error:?}"
        ),
    }
}

/// A database written by a newer build. `PRAGMA user_version` rides in the
/// header, four bytes at offset 60, so a test can write it without sqlite:
/// the refusal must be `SchemaTooNew`, and the file must be left byte for
/// byte as it was.
#[tokio::test]
async fn a_newer_schema_version_is_refused_and_left_alone() {
    use std::io::{Seek, SeekFrom, Write};

    let world = World::new("schema-future");
    let session = world.mount().await;
    session.commit_write("a.bin", b"bytes").await;
    let world = session.crash();

    let future = u32::try_from(SCHEMA_VERSION + 5).unwrap().to_be_bytes();
    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(&world.db_path)
            .unwrap();
        file.seek(SeekFrom::Start(60)).unwrap();
        file.write_all(&future).unwrap();
    }
    let before = std::fs::read(&world.db_path).unwrap();

    let error = MetadataDb::open(&world.db_path, world.mode.clone(), SystemTime::now())
        .expect_err("a schema from the future is not this build's business");
    assert!(
        matches!(
            error,
            MetadataError::SchemaTooNew { found, supported }
                if found == SCHEMA_VERSION + 5 && supported == SCHEMA_VERSION
        ),
        "got {error:?}"
    );
    let read_only = MetadataDb::open_read_only(&world.db_path, world.mode.clone())
        .expect_err("a reader cannot read a newer schema either");
    assert!(
        matches!(read_only, MetadataError::SchemaTooNew { .. }),
        "got {read_only:?}"
    );
    assert_eq!(
        std::fs::read(&world.db_path).unwrap(),
        before,
        "a refused open must not rewrite the header it refused"
    );
}

/// A row this build cannot interpret (an entry kind from some other tool).
/// The CHECK constraint in the schema would normally refuse the value, so the
/// test turns that guard off: what is being tested is the reader, not sqlite.
#[tokio::test]
async fn a_corrupt_entry_row_is_a_typed_error_not_a_panic() {
    let world = World::new("corrupt-entry");
    let session = world.mount().await;
    session.commit_write("a.bin", b"bytes").await;
    let world = session.crash();

    {
        let connection = rusqlite::Connection::open(&world.db_path).unwrap();
        connection
            .execute_batch("PRAGMA ignore_check_constraints = ON;")
            .unwrap();
        let changed = connection
            .execute(
                "UPDATE entries SET kind = 'klingon' WHERE name = 'a.bin'",
                [],
            )
            .unwrap();
        assert_eq!(changed, 1, "the row to corrupt must exist");
    }

    let recovered = world.mount().await;
    let error = recovered
        .engine
        .getattr("a.bin")
        .await
        .expect_err("a row with an unknown kind cannot be served");
    assert!(
        matches!(
            error,
            FsError::Metadata(MetadataError::CorruptRow {
                table: "entries",
                ..
            })
        ),
        "got {error:?}"
    );
    // and the rest of the volume still works
    assert!(recovered.engine.getattr("").await.is_ok());
}

/// A journal row in a state the state machine does not know. Recovery has to
/// stop and say so: settling a row it cannot interpret would delete or upload
/// bytes on a guess.
#[tokio::test]
async fn a_corrupt_journal_row_stops_recovery_with_a_typed_error() {
    let world = World::new("corrupt-journal");
    let session = world.mount().await;
    let (_, handle) = session.stage_write("big.bin", &payload_of(16, 4096)).await;
    world.store.arm(Injection::CompleteFailsBeforeApply);
    handle.flush().await.unwrap_err();
    drop(handle);
    let world = session.crash();

    {
        let connection = rusqlite::Connection::open(&world.db_path).unwrap();
        connection
            .execute_batch("PRAGMA ignore_check_constraints = ON;")
            .unwrap();
        let changed = connection
            .execute("UPDATE journal_operations SET state = 'kettle'", [])
            .unwrap();
        assert_eq!(changed, 1, "the operation to corrupt must exist");
    }

    let recovered = world.mount().await;
    let error = recovered
        .engine
        .recover()
        .await
        .expect_err("recovery cannot settle a state it does not know");
    assert!(
        matches!(
            error,
            FsError::Metadata(MetadataError::CorruptRow {
                table: "journal_operations",
                ..
            })
        ),
        "got {error:?}"
    );
    let operations = {
        let index = recovered.index();
        let index = index.lock().await;
        index.list_pending_journal()
    };
    assert!(
        operations.is_err(),
        "and asking again still refuses instead of guessing"
    );
}

/// Random damage to a real database, seeded so a failure is reproducible:
/// flips, appended garbage, a cut tail. The rule under all of it is the same
/// -- opening and reading must produce a typed error or a coherent index,
/// never a panic and never a silent "looks fine".
///
/// This is the cheap in-repo stand-in for `cargo fuzz` on the metadata file:
/// the corpus is one valid database and the mutator is a seeded SplitMix64,
/// so a crash reproduces from the seed alone.
#[tokio::test]
async fn seeded_database_damage_never_panics() {
    const SEEDS: u64 = 24;
    for seed in 0..SEEDS {
        let mut rng = SplitMix64::new(seed);
        let world = World::new(&format!("db-fuzz-{seed}"));
        let session = world.mount().await;
        session.commit_write("a.bin", b"a body worth keeping").await;
        session.commit_write("b.bin", b"another one").await;
        let world = session.crash();

        let mut bytes = std::fs::read(&world.db_path).unwrap();
        let flips = 1 + rng.below(8) as usize;
        for _ in 0..flips {
            // half the flips hit the header page, where every byte matters
            let limit = if rng.below(2) == 0 {
                bytes.len().min(100)
            } else {
                bytes.len()
            };
            if limit == 0 {
                continue;
            }
            let offset = rng.below(limit as u64) as usize;
            bytes[offset] ^= 1u8 << (rng.below(8) as u8);
        }
        match rng.below(4) {
            0 => bytes.extend_from_slice(&[0x5Au8; 64]),
            1 => {
                let keep = rng.below(bytes.len() as u64) as usize;
                bytes.truncate(keep);
            }
            _ => {}
        }
        std::fs::write(&world.db_path, &bytes).unwrap();

        let opened = MetadataDb::open(&world.db_path, world.mode.clone(), SystemTime::now());
        match opened {
            Ok(db) => {
                // whatever survived must still be a tree this build can walk
                let root = db.root_id();
                match db.get_entry(root) {
                    Ok(Some(entry)) => {
                        assert!(
                            entry.parent_id.is_none(),
                            "seed {seed}: a surviving root has no parent"
                        );
                        let _ = db.entry_count();
                        let _ = db.list_pending_journal();
                        let _ = db.list_dirty_staging();
                    }
                    Ok(None) => {}
                    Err(error) => assert!(
                        matches!(
                            error,
                            MetadataError::Sqlite(_) | MetadataError::CorruptRow { .. }
                        ),
                        "seed {seed}: {error:?}"
                    ),
                }
            }
            Err(error) => assert!(
                matches!(
                    error,
                    MetadataError::Sqlite(_)
                        | MetadataError::CorruptRow { .. }
                        | MetadataError::SchemaTooNew { .. }
                        | MetadataError::SchemaTooOld { .. }
                ),
                "seed {seed}: {error:?}"
            ),
        }
    }
}

/// The staging file truncated from outside (a cleaner, a disk that lost a
/// block) while the registry still says it holds N bytes. Adopting it by
/// *setting* the length the registry remembers is how the missing tail turns
/// into zeros that get uploaded as the user's content. Refusing is the only
/// answer that neither invents bytes nor silently drops the only local copy:
/// recovery reports the operation and leaves it open, and opening the file
/// fails with the typed error.
#[tokio::test]
async fn a_truncated_staging_file_is_refused_not_zero_filled() {
    let world = World::new("staging-truncated");
    let data = payload_of(17, TINY_BLOCK * 2);
    let session = world.mount().await;
    let (entry, handle) = session.stage_write("big.bin", &data).await;
    world.store.arm(Injection::CompleteFailsBeforeApply);
    handle.flush().await.unwrap_err();
    drop(handle);

    let staged = session.staging_path(entry.id);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&staged)
        .unwrap()
        .set_len(0)
        .unwrap();
    let world = session.crash();

    let recovered = world.mount().await;
    let report = recovered.engine.recover().await.unwrap();
    assert!(
        report.resumed.is_empty(),
        "the truncated copy must not be resumed: {report:?}"
    );
    assert_eq!(
        report.failed.len(),
        1,
        "the damage has to be reported, not swallowed: {report:?}"
    );
    assert!(
        report.failed[0].reason.contains("staging"),
        "the failure names the damaged file: {:?}",
        report.failed[0].reason
    );
    assert!(
        world.store.object(&entry.object_key).is_none(),
        "nothing was uploaded out of a file that no longer holds the bytes"
    );
    assert!(
        staged.exists(),
        "the damaged file stays as evidence; deleting it would erase the only trace"
    );
    let after = recovered.engine.getattr_by_id(entry.id).await.unwrap();
    assert_eq!(
        after.size, 0,
        "nothing was committed, so the entry keeps its size"
    );

    // a read-only handle is not a writer and does not take the damaged file
    // over: it reads the committed revision (here: nothing), and its close
    // publishes nothing. the refusal belongs to the door that would adopt it.
    let size_before = after.size;
    let reader = recovered
        .engine
        .open("big.bin", Access::Read)
        .await
        .expect("a read-only open reads committed bytes and never adopts staging");
    assert!(
        reader.read_at(0, 64).await.unwrap().is_empty(),
        "the committed entry is empty, so there is nothing to read"
    );
    reader.close().await.unwrap();
    assert_eq!(
        recovered.engine.getattr_by_id(entry.id).await.unwrap().size,
        size_before,
        "a read-only close published nothing"
    );

    let error = match recovered.engine.open("big.bin", Access::ReadWrite).await {
        Ok(_) => panic!("a write-access open cannot adopt a staging file that lost bytes"),
        Err(error) => error,
    };
    assert!(
        matches!(error, FsError::StagingCorrupt { .. }),
        "a truncated staging file is a typed refusal: {error:?}"
    );
}
