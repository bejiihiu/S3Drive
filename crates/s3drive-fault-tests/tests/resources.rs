//! Host resources: a disk with no room, a directory the process may not
//! write to, a path the OS will not resolve, names past every comfort limit.
//!
//! These are not network faults and not corruption: the storage core is asked
//! to do something perfectly ordinary and the *host* says no. Two rules for
//! everything here, same as the rest of the suite:
//!
//! - a refusal is a **typed error** naming the layer that refused (staging
//!   file, metadata database), never a panic and never a silent success;
//! - bytes that were already durable stay durable: a write that fails because
//!   the host ran out of something must not take earlier bytes with it, and
//!   the same operation must go through once the resource is back.
//!
//! The block cache is where both rules meet their limit, on purpose: it is an
//! optimisation, so a cache directory the host will not give us costs the
//! **cache**, never the volume. Reads fall back to L1 and the network and the
//! mount still comes up; only an operation that exists *for* durability is
//! refused, and it is refused typed. The tests in the cache section pin that
//! boundary from both sides.
//!
//! Nothing here needs privileges by default. The ACL and the real-volume
//! tests need a host that can express the fault, so they are gated:
//! `S3DRIVE_FAULT_ACL=1` and `S3DRIVE_FAULT_VOLUME=<small volume>`. Without
//! the gate they print why they were skipped and pass, so a plain
//! `cargo test -p s3drive-fault-tests` stays green everywhere.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};

use s3drive_fault_tests::support::{
    MountFailure, TINY_BLOCK, World, cache_files, managed_mode, payload_of,
};
use s3drive_fs::{Access, FsError};

/// Small enough to span several blocks, big enough to be unmistakable.
const DATA: usize = 200;

fn standard_world(tag: &str) -> World {
    World::new(tag)
        .with_cache_mode(s3drive_cache::CacheMode::Standard)
        .with_block_size(TINY_BLOCK)
}

fn is_staging(error: &FsError) -> bool {
    matches!(error, FsError::Staging { .. })
}

/// Make `path` an ordinary file. Used to put a file where a directory has to
/// be: the OS then refuses every `create_dir_all`/`open` under it with a
/// deterministic error (`AlreadyExists` / `AccessDenied`) and no privileges
/// are involved.
fn block_with_a_file(path: &Path) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, b"not a directory").unwrap();
}

fn unblock(path: &Path) {
    std::fs::remove_file(path).unwrap();
}

// ---------------------------------------------------------------------------
// staging: a directory the host will not give us
// ---------------------------------------------------------------------------

/// A mount whose staging directory cannot be created is refused *typed*: the
/// caller learns the engine layer said no, and nothing was half-mounted.
/// Once the path is usable again the same world mounts and roundtrips.
#[tokio::test]
async fn a_blocked_staging_directory_is_a_typed_mount_failure_and_a_retry_works() {
    let world = World::new("res-staging-dir").with_block_size(TINY_BLOCK);
    block_with_a_file(&world.staging_dir());

    let failure = world
        .try_mount()
        .await
        .err()
        .expect("a staging directory that cannot be created must not mount");
    assert!(
        matches!(failure, MountFailure::Engine(FsError::Io(_))),
        "the engine layer has to refuse, got {failure:?}"
    );

    unblock(&world.staging_dir());
    let session = world.mount().await;
    let data = payload_of(101, DATA as u64);
    session.commit_write("a.bin", &data).await;
    assert_eq!(session.read_all("a.bin").await.as_ref(), &data[..]);
}

/// One entry's staging file cannot be opened (a directory sits on its name).
///
/// The write fails with [`FsError::Staging`] carrying the exact path, the
/// bytes another entry already staged are still readable, and once the name
/// is free again both the retry and the first file's commit go through.
#[tokio::test]
async fn a_staging_file_the_host_will_not_open_is_typed_and_keeps_other_entries() {
    let world = World::new("res-staging-file").with_block_size(TINY_BLOCK);
    let session = world.mount().await;

    let first = payload_of(102, 40);
    let (first_entry, first_handle) = session.stage_write("a.bin", &first).await;

    let second_entry = session.engine.create_file("", "b.bin").await.unwrap();
    let blocked = world.staging_path(second_entry.id);
    std::fs::create_dir(&blocked).unwrap();

    // staging is created on the first write, not on open, so the refusal
    // surfaces exactly where the bytes would have gone
    let handle = session
        .engine
        .open_entry(second_entry.clone(), Access::ReadWrite)
        .await
        .expect("opening does not touch staging");
    let failure = handle
        .write_at(0, b"hello")
        .await
        .expect_err("a staging file the host will not open must fail the write");
    assert!(is_staging(&failure), "got {failure:?}");
    match &failure {
        FsError::Staging { path, .. } => assert_eq!(path, &blocked),
        other => panic!("expected a staging error, got {other:?}"),
    }
    drop(handle);

    assert_eq!(
        first_handle.read_at(0, 40).await.unwrap().as_ref(),
        &first[..],
        "a refusal on one entry must not disturb bytes already staged for another"
    );

    std::fs::remove_dir(&blocked).unwrap();
    let handle = session
        .engine
        .open_entry(second_entry, Access::ReadWrite)
        .await
        .expect("the same entry opens once the path is free");
    handle.write_at(0, b"hello").await.unwrap();
    handle.close().await.unwrap();

    first_handle.close().await.unwrap();
    assert_eq!(session.read_all("a.bin").await.as_ref(), &first[..]);
    assert_eq!(session.read_all("b.bin").await.as_ref(), b"hello");
    assert_eq!(first_entry.size, 40);
}

// ---------------------------------------------------------------------------
// a refusal that outlives the process
// ---------------------------------------------------------------------------

/// The write the host refused is not a half-written file when the process
/// dies right after it: nothing recorded the bytes, so a remount finds an
/// empty entry, the journal is clean, and the same entry takes the write once
/// the host cooperates again.
#[tokio::test]
async fn a_refused_write_survives_a_crash_as_an_empty_entry() {
    let world = World::new("res-refused-crash").with_block_size(TINY_BLOCK);
    let session = world.mount().await;
    let data = payload_of(120, 40);
    session.commit_write("a.bin", &data).await;

    let entry = session.engine.create_file("", "b.bin").await.unwrap();
    let blocked = world.staging_path(entry.id);
    std::fs::create_dir(&blocked).unwrap();
    let handle = session
        .engine
        .open_entry(entry, Access::ReadWrite)
        .await
        .unwrap();
    let failure = handle
        .write_at(0, b"hello")
        .await
        .expect_err("the write must be refused while the path is a directory");
    assert!(is_staging(&failure), "got {failure:?}");

    // no close, no flush: the shape a killed process leaves
    let world = session.crash();
    std::fs::remove_dir(&blocked).unwrap();

    let session = world.mount().await;
    let report = session.engine.recover().await.expect("recovery runs");
    assert!(
        report.failed.is_empty(),
        "a refused write must not leave work recovery cannot finish: {}",
        s3drive_fault_tests::support::describe(&report)
    );
    assert_eq!(session.read_all("a.bin").await.as_ref(), &data[..]);
    assert_eq!(
        session.engine.getattr("b.bin").await.unwrap().size,
        0,
        "the refused write invented no size"
    );

    let handle = session
        .engine
        .open("b.bin", Access::ReadWrite)
        .await
        .unwrap();
    handle.write_at(0, b"hello").await.unwrap();
    handle.close().await.unwrap();
    assert_eq!(session.read_all("b.bin").await.as_ref(), b"hello");
}

// ---------------------------------------------------------------------------
// cache: a directory the host will not give us, and one that cannot grow
// ---------------------------------------------------------------------------

/// A cache root that cannot be created costs the L2, not the volume: the mount
/// comes up with L1 and the network only, the data path roundtrips, and the
/// cache does not hold a single block it could not really write.
///
/// This used to take the whole mount down before a byte was served, in every
/// mode -- `CacheMode::Minimal` included, where read-through is not persisted
/// at all. A cache is an optimisation; losing it costs throughput.
#[tokio::test]
async fn a_cache_directory_that_cannot_be_created_costs_the_cache_not_the_mount() {
    let world = standard_world("res-cache-dir");
    block_with_a_file(&world.cache_dir());

    let session = world
        .try_mount()
        .await
        .expect("a cache root the host refuses must not stop the mount");
    let data = payload_of(103, DATA as u64);
    session.commit_write("a.bin", &data).await;
    assert_eq!(
        session.read_all("a.bin").await.as_ref(),
        &data[..],
        "a read must not depend on a cache directory the host refused"
    );
    assert!(
        cache_files(&world.cache_dir()).is_empty(),
        "a cache that could not open must not hold blocks"
    );

    unblock(&world.cache_dir());
    drop(session);
    let session = world.mount().await;
    assert_eq!(
        session.read_all("a.bin").await.as_ref(),
        &data[..],
        "the same volume serves the same file once the cache directory works"
    );
    assert!(
        !cache_files(&world.cache_dir()).is_empty(),
        "and the recovered cache keeps what it reads again"
    );
}

/// An L2 budget smaller than one block is a legal config, and a read no longer
/// pays for it: the block is fetched, the L2 refuses to hold it, and the caller
/// gets the bytes anyway -- straight from memory, with the refusal counted as a
/// write failure instead of handed back as a read error.
///
/// This is the deterministic stand-in for a full disk on the cache volume: the
/// same `disk.put(...)` on the read path, the same blast radius, now on the
/// cache side only. `CacheMode::Minimal` sits alongside as the control that the
/// read path itself was never the problem.
#[tokio::test]
async fn a_read_whose_block_does_not_fit_the_l2_budget_is_served_not_cached() {
    let world = standard_world("res-quota").with_l2_capacity(TINY_BLOCK / 4);
    let session = world.mount().await;
    let data = payload_of(104, DATA as u64);
    session.commit_write("a.bin", &data).await;

    assert_eq!(
        session.read_all("a.bin").await.as_ref(),
        &data[..],
        "a block the L2 budget cannot hold is still a block the caller gets"
    );
    let over_budget: Vec<PathBuf> = cache_files(&world.cache_dir())
        .into_iter()
        .filter(|path| path.extension().is_some_and(|extension| extension == "bin"))
        .filter(|path| std::fs::metadata(path).is_ok_and(|meta| meta.len() > TINY_BLOCK / 4))
        .collect();
    assert!(
        over_budget.is_empty(),
        "a block over the budget was written anyway: {over_budget:?}"
    );

    // a short tail block fits the budget, and only it is served from disk
    let tail = payload_of(105, 8);
    session.commit_write("tail.bin", &tail).await;
    assert_eq!(session.read_all("tail.bin").await.as_ref(), &tail[..]);

    // control: the same budget with read-through storage off serves every byte
    let minimal = World::new("res-quota-min")
        .with_cache_mode(s3drive_cache::CacheMode::Minimal)
        .with_block_size(TINY_BLOCK)
        .with_l2_capacity(TINY_BLOCK / 4);
    let session = minimal.mount().await;
    let data = payload_of(106, DATA as u64);
    session.commit_write("a.bin", &data).await;
    assert_eq!(session.read_all("a.bin").await.as_ref(), &data[..]);
}

/// The same fault with the budget intact and the *directory* broken: after the
/// mount, the block directory is replaced by a file, so registering a new block
/// fails. Reads are served anyway -- repeatedly, from the network -- because an
/// unusable block directory means a miss, not a failed read. The engine itself
/// stays usable, and `CacheMode::Minimal` is unaffected as always.
#[tokio::test]
async fn a_broken_l2_directory_costs_the_l2_not_the_read() {
    let world = standard_world("res-l2-broken");
    let session = world.mount().await;
    let data = payload_of(107, DATA as u64);
    session.commit_write("a.bin", &data).await;

    let blocks = world.cache_dir().join("s3drive-cache-v1").join("blocks");
    std::fs::remove_dir_all(&blocks).unwrap();
    std::fs::write(&blocks, b"not a directory").unwrap();

    for attempt in 0..2 {
        assert_eq!(
            session.read_all("a.bin").await.as_ref(),
            &data[..],
            "attempt {attempt}: a read must not depend on the block directory"
        );
    }

    // the engine itself is fine: metadata, the journal and staging all answer
    let entry = session.engine.getattr("a.bin").await.expect("getattr");
    assert_eq!(entry.size, DATA as u64);

    let minimal = World::new("res-l2-broken-min")
        .with_cache_mode(s3drive_cache::CacheMode::Minimal)
        .with_block_size(TINY_BLOCK);
    let session = minimal.mount().await;
    let data = payload_of(108, DATA as u64);
    session.commit_write("a.bin", &data).await;
    let blocks = minimal.cache_dir().join("s3drive-cache-v1").join("blocks");
    std::fs::remove_dir_all(&blocks).unwrap();
    std::fs::write(&blocks, b"not a directory").unwrap();
    assert_eq!(session.read_all("a.bin").await.as_ref(), &data[..]);
}

/// A budget smaller than a block must not turn eviction into a spin: inserts
/// that do not fit are refused, inserts that fit evict the least recently used
/// block, and the tracked file count stays bounded by the budget.
#[tokio::test]
async fn a_budget_smaller_than_a_block_refuses_oversized_blocks_and_evicts_the_rest() {
    let budget = TINY_BLOCK / 2;
    let world = standard_world("res-evict").with_l2_capacity(budget);
    let session = world.mount().await;

    // every file is a single short block: each one fits, two of them do not
    for index in 0..8u8 {
        let name = format!("short-{index}.bin");
        let data = payload_of(u64::from(index) + 200, 20);
        session.commit_write(&name, &data).await;
        assert_eq!(
            session.read_all(&name).await.as_ref(),
            &data[..],
            "the block just written must be servable (index {index})"
        );
    }

    let entries = cache_files(&world.cache_dir());
    let blocks: Vec<&PathBuf> = entries
        .iter()
        .filter(|path| path.extension().is_some_and(|e| e == "bin"))
        .collect();
    let used: u64 = blocks
        .iter()
        .map(|path| std::fs::metadata(path).map(|m| m.len()).unwrap_or(0))
        .sum();
    assert!(
        blocks.len() as u64 <= 2,
        "{} blocks left on disk, budget {budget} holds at most two short blocks",
        blocks.len()
    );
    assert!(
        used <= budget,
        "{used} bytes on disk over the {budget}-byte budget"
    );
}

// ---------------------------------------------------------------------------
// names and paths: long, unicode, and past MAX_PATH
// ---------------------------------------------------------------------------

/// Names the namespace accepts must never be handed to the local filesystem
/// raw -- staging files are entry ids and cache files are key fingerprints, so
/// a 250-character emoji name cannot hit a Windows path limit. Names it
/// refuses are refused typed.
#[tokio::test]
async fn long_unicode_and_rtl_names_roundtrip_and_stay_off_the_filesystem() {
    let world = standard_world("res-names");
    let session = world.mount().await;
    let data = payload_of(109, 40);

    let long: String = "н".repeat(250);
    let accepted = [
        ("250 cyrillic", long.as_str()),
        ("emoji", "🌍🎉📁.txt"),
        ("rtl mixed", "שלום-abc-مرحبا.txt"),
    ];
    for (tag, name) in accepted {
        session.commit_write(name, &data).await;
        assert_eq!(
            session.read_all(name).await.as_ref(),
            &data[..],
            "{tag} must roundtrip"
        );
    }

    let staging: Vec<String> = std::fs::read_dir(world.staging_dir())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    for name in &staging {
        assert!(
            name.ends_with(".stage")
                && name
                    .chars()
                    .all(|c| c.is_ascii_hexdigit() || c == '.' || c == '-'),
            "staging file {name:?} looks like a user name, not an entry id"
        );
        assert!(
            name.chars().count() < 64,
            "staging file name {name:?} is as long as a user name"
        );
    }

    for (tag, name) in [
        ("256 chars", "a".repeat(256)),
        ("trailing dot", "b".repeat(10) + "."),
    ] {
        let failure = session
            .engine
            .create_file("", &name)
            .await
            .expect_err(&format!("{tag} must be refused"));
        // the sqlite-backed index nests the validation error inside the
        // metadata layer; either shape is "refused typed", not "truncated"
        assert!(
            matches!(
                failure,
                FsError::Index(s3drive_namespace::IndexError::Validation(_))
                    | FsError::Metadata(s3drive_metadata::MetadataError::Index(
                        s3drive_namespace::IndexError::Validation(_)
                    ))
            ),
            "{tag}: got {failure:?}"
        );
    }
}

/// A volume root past the legacy 260-character MAX_PATH: the core opens its
/// database, creates staging files and roundtrips, because Rust and sqlite
/// reach the filesystem through verbatim (`\\?\`) paths. Pinned so a future
/// caller that drops the prefix is caught here rather than on a user's deep
/// folder.
#[tokio::test]
async fn a_volume_root_past_max_path_still_roundtrips() {
    let top = std::env::temp_dir().join(format!(
        "s3drive-res-long-root-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    // the guard removes the whole tree even if an assertion below fails
    let _tree = RemoveOnDrop(top.clone());
    let mut root = top.clone();
    for _ in 0..6 {
        root = root.join("l".repeat(120));
    }
    std::fs::create_dir_all(&root).unwrap();
    assert!(
        root.display().to_string().chars().count() > 700,
        "the root has to be far past MAX_PATH, got {} chars",
        root.display().to_string().chars().count()
    );

    let world = World::at(root.join("meta.db"), &root, managed_mode()).with_block_size(TINY_BLOCK);
    let session = world.mount().await;
    let data = payload_of(110, DATA as u64);
    session.commit_write("a.bin", &data).await;
    assert_eq!(session.read_all("a.bin").await.as_ref(), &data[..]);
}

/// Deletes a tree when it goes out of scope, so a failing test does not leave
/// a 700-character path behind in the temp directory.
struct RemoveOnDrop(PathBuf);

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// ---------------------------------------------------------------------------
// ACL: a directory the process may not write to (needs a real Windows ACL)
// ---------------------------------------------------------------------------

/// Is the ACL gate on? `icacls` can express a deny for the current user
/// without elevation, but a host that runs as a backup-operator-equivalent
/// account may be able to ignore it, so the test checks its own effect.
fn acl_gate() -> bool {
    std::env::var("S3DRIVE_FAULT_ACL").is_ok_and(|value| value == "1")
}

fn skip(reason: &str) {
    eprintln!("skipped: {reason}");
}

/// A deny-write ACE on `dir`, removed again on drop -- including when the test
/// panics, so a failing run does not leave a directory nobody can write to.
///
/// The mask is spelled out as `(WD,AD,WEA,WA)` rather than the obvious `(W)`
/// on purpose: `(W)` maps to `FILE_GENERIC_WRITE`, which *includes*
/// `SYNCHRONIZE`, and a deny-first ACE on `SYNCHRONIZE` makes the files
/// unopenable for reading too. That is not a read-only directory, it is a dead
/// one, and it would quietly turn every "the cache should still serve reads"
/// assertion into a tautology. These four rights block creating, writing,
/// appending and deleting while leaving open-for-read intact.
struct DenyWrite {
    dir: PathBuf,
    user: String,
    active: bool,
}

impl DenyWrite {
    /// `None` when the deny could not be expressed here (no `icacls`, or the
    /// process still wrote through it): the caller skips with a message rather
    /// than asserting something the host cannot demonstrate.
    fn apply(dir: &Path) -> Option<Self> {
        let user = std::env::var("USERNAME").ok()?;
        let mut guard = Self {
            dir: dir.to_path_buf(),
            user,
            active: false,
        };
        let status = std::process::Command::new("icacls")
            .arg(dir)
            .arg("/deny")
            .arg(format!("{}:(OI)(CI)(WD,AD,WEA,WA)", guard.user))
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .ok()?;
        if !status.success() {
            return None;
        }
        guard.active = true;
        let probe = guard.dir.join("write-probe");
        let blocked = std::fs::write(&probe, b"x").is_err();
        let _ = std::fs::remove_file(&probe);
        if blocked { Some(guard) } else { None }
    }

    fn release(&mut self) {
        if !self.active {
            return;
        }
        let _ = std::process::Command::new("icacls")
            .arg(&self.dir)
            .arg("/remove:d")
            .arg(&self.user)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status();
        self.active = false;
    }
}

impl Drop for DenyWrite {
    fn drop(&mut self) {
        self.release();
    }
}

/// A cache directory the process may not write to costs the L2, not the mount:
/// the engine comes up on L1 and the network, the data written before the ACL is
/// still readable, and the blocks that were on disk are served again once the
/// rights are back.
///
/// This is the shape a stale cache left by another account has in the field, and
/// it used to mean "the volume does not mount".
#[tokio::test]
async fn an_acl_denied_cache_directory_costs_the_cache_not_the_mount() {
    if !acl_gate() {
        skip("S3DRIVE_FAULT_ACL is not set: needs icacls deny on the cache root");
        return;
    }
    let world = standard_world("res-acl-cache");
    let session = world.mount().await;
    let data = payload_of(111, DATA as u64);
    session.commit_write("a.bin", &data).await;
    session.read_all("a.bin").await;
    assert!(
        !cache_files(&world.cache_dir()).is_empty(),
        "the cache has to hold blocks before the ACL goes on"
    );
    drop(session);

    let mut denied = match DenyWrite::apply(&world.cache_dir()) {
        Some(guard) => guard,
        None => {
            skip("icacls deny had no effect on this host");
            return;
        }
    };

    let session = world
        .try_mount()
        .await
        .expect("a cache root that cannot be written must not stop the mount");
    assert_eq!(
        session.read_all("a.bin").await.as_ref(),
        &data[..],
        "the bytes are served from the network while the cache directory is dead"
    );
    drop(session);

    denied.release();
    let session = world.mount().await;
    assert_eq!(
        session.read_all("a.bin").await.as_ref(),
        &data[..],
        "the blocks written before the ACL went on are still good"
    );
}

/// The read-only cache case the field actually has: the engine is up, the
/// block directory stops taking new files, and the volume has to keep serving.
///
/// Blocks that are on disk are still served (the read path only ever reads
/// them), a read that needs a *new* block goes to the network instead of
/// failing, the engine itself stays usable, and the same read goes through once
/// the directory takes writes again -- now with the block kept in L2.
#[tokio::test]
async fn an_acl_denied_block_directory_keeps_serving_cached_blocks() {
    if !acl_gate() {
        skip("S3DRIVE_FAULT_ACL is not set: needs icacls deny on the block directory");
        return;
    }
    let world = standard_world("res-acl-blocks");
    let session = world.mount().await;
    let cached = payload_of(115, DATA as u64);
    session.commit_write("a.bin", &cached).await;
    session.read_all("a.bin").await;
    let fresh = payload_of(116, 40);
    session.commit_write("b.bin", &fresh).await;
    assert!(
        !cache_files(&world.cache_dir()).is_empty(),
        "a.bin has to be on disk in L2 before the ACL goes on"
    );
    // a new engine, so the answer can only come from the disk layer
    drop(session);
    let session = world.mount().await;

    let blocks = world.cache_dir().join("s3drive-cache-v1").join("blocks");
    let mut denied = match DenyWrite::apply(&blocks) {
        Some(guard) => guard,
        None => {
            skip("icacls deny had no effect on this host");
            return;
        }
    };

    assert_eq!(
        session.read_all("a.bin").await.as_ref(),
        &cached[..],
        "a block already on disk is served from a directory that takes no writes"
    );

    assert_eq!(
        session.read_all("b.bin").await.as_ref(),
        &fresh[..],
        "a block that cannot be registered is served from the network"
    );

    // the engine is not poisoned: metadata still answers, and the failure is a
    // cache miss every time rather than sometimes an error
    assert_eq!(
        session.engine.getattr("b.bin").await.unwrap().size,
        40,
        "the engine keeps answering while the cache refuses writes"
    );
    assert_eq!(
        session.read_all("b.bin").await.as_ref(),
        &fresh[..],
        "the same read answers the same way, not sometimes"
    );

    denied.release();
    assert_eq!(
        session.read_all("b.bin").await.as_ref(),
        &fresh[..],
        "the same read goes through once the directory takes writes again"
    );
}

/// A staging directory the process may not write to: the mount succeeds (the
/// directory exists), a write fails with [`FsError::Staging`] naming the file,
/// committed data stays readable, and the same write goes through once the ACL
/// is back.
#[tokio::test]
async fn an_acl_denied_staging_directory_is_typed_and_a_retry_works() {
    if !acl_gate() {
        skip("S3DRIVE_FAULT_ACL is not set: needs icacls deny on the staging root");
        return;
    }
    let world = World::new("res-acl-staging").with_block_size(TINY_BLOCK);
    let session = world.mount().await;
    let data = payload_of(112, 40);
    session.commit_write("a.bin", &data).await;
    drop(session);

    let mut denied = match DenyWrite::apply(&world.staging_dir()) {
        Some(guard) => guard,
        None => {
            skip("icacls deny had no effect on this host");
            return;
        }
    };

    let session = world.mount().await;
    let failure = session
        .try_commit_write("b.bin", b"hello")
        .await
        .expect_err("a staging file that cannot be created must fail the write");
    assert!(is_staging(&failure), "got {failure:?}");
    assert_eq!(
        session.read_all("a.bin").await.as_ref(),
        &data[..],
        "committed data is served while staging is unwritable"
    );
    assert_eq!(
        session.engine.getattr("b.bin").await.unwrap().size,
        0,
        "a write the host refused leaves an empty entry, never a partial one"
    );

    denied.release();
    // the entry already exists: the retry opens it, it does not create it again
    let handle = session
        .engine
        .open("b.bin", Access::ReadWrite)
        .await
        .unwrap();
    handle.write_at(0, b"hello").await.unwrap();
    handle.close().await.unwrap();
    assert_eq!(session.read_all("b.bin").await.as_ref(), b"hello");
}

// ---------------------------------------------------------------------------
// a real volume with no room left
// ---------------------------------------------------------------------------

/// Point `S3DRIVE_FAULT_VOLUME` at a directory on a small volume (a VHD, a
/// tiny USB stick) to run this. Filling a normal disk is not something a test
/// may do, and Windows has no per-process quota a plain user can set, so this
/// is the only honest way to see a real `ENOSPC`/`ERROR_DISK_FULL`.
///
/// What it asserts: the engine reports a typed error (staging io, or metadata
/// if sqlite fills first), nothing invents bytes, and the same write lands once
/// the ballast file is gone.
#[tokio::test]
async fn a_full_volume_is_a_typed_error_and_freeing_space_lets_the_write_through() {
    let Some(root) = std::env::var_os("S3DRIVE_FAULT_VOLUME") else {
        skip("S3DRIVE_FAULT_VOLUME is not set: needs a volume small enough to fill");
        return;
    };
    let root = PathBuf::from(root);
    let world = World::at(root.join("meta.db"), &root, managed_mode()).with_block_size(TINY_BLOCK);
    let session = world.mount().await;
    let data = payload_of(113, 40);
    session.commit_write("a.bin", &data).await;

    // eat every free byte, deterministically, one megabyte at a time
    let ballast = root.join("ballast");
    let chunk = vec![0xA5u8; 1024 * 1024];
    let mut filled = 0u64;
    {
        use std::io::Write as _;
        let mut file = std::fs::File::create(&ballast).unwrap();
        while file.write_all(&chunk).is_ok() {
            filled += chunk.len() as u64;
        }
        let _ = file.sync_all();
    }
    assert!(
        filled > 0,
        "the volume had no room to fill: nothing to test"
    );

    let big = payload_of(114, 1024);
    let failure = session
        .try_commit_write("big.bin", &big)
        .await
        .expect_err("a full volume must fail the write");
    assert!(
        matches!(failure, FsError::Staging { .. } | FsError::Metadata(_)),
        "a full disk must be typed, got {failure:?}"
    );

    std::fs::remove_file(&ballast).unwrap();
    // the entry was created before the write failed: the retry opens it
    // instead of creating it again
    let handle = session
        .engine
        .open("big.bin", Access::ReadWrite)
        .await
        .unwrap();
    handle.write_at(0, &big).await.unwrap();
    handle.close().await.unwrap();
    assert_eq!(session.read_all("big.bin").await.as_ref(), &big[..]);
    assert_eq!(
        session.read_all("a.bin").await.as_ref(),
        &data[..],
        "the file written before the disk filled is intact"
    );
}
