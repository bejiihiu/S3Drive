//! A real process death: a child process writes to staging, is killed with no
//! chance to flush, close or say goodbye, and the parent proves that the next
//! start finds the write and finishes it.
//!
//! This is the only test here that needs a stable environment (a test binary
//! that can spawn itself, a filesystem whose writes are visible to the
//! parent), so it is gated: run it with `S3DRIVE_FAULT_PROCESS=1`.
//!
//!     S3DRIVE_FAULT_PROCESS=1 cargo test -p s3drive-fault-tests --test process_kill
//!
//! The child half is a test function of its own: `current_exe` + `--exact`
//! turns the same binary into the victim, and `std::process::abort` is the
//! closest thing to `TerminateProcess` a test can do to itself.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;
use std::process::Command;

use s3drive_fault_tests::support::{BLOCK, Injection, World, managed_mode, payload_of};

/// Where the child builds its world.
const CHILD_ROOT: &str = "S3DRIVE_FAULT_CHILD_ROOT";

/// Run the killed-process test. Without `S3DRIVE_FAULT_PROCESS` this is a
/// no-op, not a failure: the ordinary `cargo test` run stays hermetic.
const GATE: &str = "S3DRIVE_FAULT_PROCESS";

/// The bytes the child writes and the parent expects back.
fn victim_payload() -> Vec<u8> {
    payload_of(424_242, BLOCK * 2 + 123)
}

/// The child. does nothing unless the parent pointed it at a directory.
#[test]
fn child_role_kill_mid_write() {
    let Some(root) = std::env::var_os(CHILD_ROOT) else {
        return;
    };
    let root = PathBuf::from(root);
    let world = World::at(root.join("meta.db"), &root, managed_mode());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async move {
        let session = world.mount().await;

        // 1. bytes that never reached a commit: no journal row, only staging
        let unsent = victim_payload();
        let (_, unsent_handle) = session.stage_write("unsent.bin", &unsent).await;

        // 2. a commit that started and died: the object never landed, the
        //    journal is left at `uploading` with the staging path recorded
        let victim = victim_payload();
        let (_, victim_handle) = session.stage_write("victim.bin", &victim).await;
        world.store.arm(Injection::CompleteFailsBeforeApply);
        victim_handle
            .flush()
            .await
            .expect_err("the fault must bite");

        // 3. die. no flush, no close, no Drop, nothing that could turn this
        //    into a clean shutdown.
        drop(unsent_handle);
        std::process::abort();
    });
}

/// The parent: kill a writer mid-write, then mount the same directory and
/// check that recovery finishes the write.
///
/// Invariants:
/// - the killed process loses nothing it had been told was durable: the staged
///   bytes are exactly what it wrote;
/// - the WAL is replayed, so the entry it created is there even though no
///   close ever ran;
/// - recovery either commits those bytes or rolls the operation back -- here
///   it resumes, and the file reads back byte for byte;
/// - a second recovery pass has nothing to do.
#[tokio::test]
async fn a_killed_process_leaves_a_recoverable_write() {
    if std::env::var_os(GATE).is_none() {
        eprintln!("skipping: set {GATE}=1 to run the killed-process test");
        return;
    }

    let world = World::new("process-kill");
    let data = victim_payload();
    let executable = std::env::current_exe().expect("the test binary path");

    let status = Command::new(&executable)
        .args([
            "child_role_kill_mid_write",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_ROOT, &world.root)
        .status()
        .expect("the child must start");
    assert!(
        !status.success(),
        "the child has to die mid-write, not exit cleanly: {status:?}"
    );

    // what the death left behind, on disk
    assert!(
        world.db_path.exists(),
        "the child's database is still there"
    );
    let mut wal = world.db_path.clone().into_os_string();
    wal.push("-wal");
    let wal = PathBuf::from(wal);
    assert!(
        wal.exists(),
        "a killed process does not checkpoint its WAL, so the WAL is on disk"
    );

    let recovered = world.mount().await;
    let victim = recovered
        .engine
        .lookup("", "victim.bin")
        .await
        .expect("lookup")
        .expect("the WAL replay must bring back the entry the child created");
    let unsent = recovered
        .engine
        .lookup("", "unsent.bin")
        .await
        .expect("lookup")
        .expect("the second entry is in the WAL too");
    assert_eq!(
        unsent.size, 0,
        "nothing was ever committed for it, and the pending overlay is not in the index"
    );

    let report = recovered.engine.recover().await.expect("recovery");
    assert!(report.failed.is_empty(), "{report:?}");
    assert_eq!(
        report.resumed,
        vec![victim.id],
        "the interrupted commit is resumed, not dropped: {report:?}"
    );
    assert_eq!(
        recovered.read_all("victim.bin").await.as_ref(),
        data.as_slice(),
        "the file comes back exactly as the killed writer left it"
    );
    assert!(
        !world.staging_path(victim.id).exists(),
        "the local copy is released once the bucket owns the bytes"
    );

    // the bytes that never reached a commit are still there: the killed
    // process lost nothing it had staged, and the next close commits them
    let handle = recovered
        .engine
        .open("unsent.bin", s3drive_fs::Access::ReadWrite)
        .await
        .expect("the staged bytes are adoptable after a restart");
    handle.flush().await.expect("flushing the adopted staging");
    handle.close().await.expect("close");
    assert_eq!(
        recovered
            .engine
            .getattr_by_id(unsent.id)
            .await
            .unwrap()
            .size,
        data.len() as u64
    );
    assert_eq!(
        recovered.read_all("unsent.bin").await.as_ref(),
        data.as_slice()
    );

    let again = recovered.engine.recover().await.expect("second recovery");
    assert!(again.is_clean(), "recovery is idempotent: {again:?}");
}
