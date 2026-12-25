//! The volume going away while an application is still using it.
//!
//! two ways a volume dies under a caller, and both are promises a user relies on:
//!
//! - the process that owns the mount is killed (a Task Manager kill, a crash, a
//!   logoff): the drive letter has to go with it, or the machine keeps a dead
//!   letter that hangs Explorer on the next click;
//! - `unmount` is asked for while a read is still running: the read has to end
//!   (cancelled or failed, not left parked) and the unmount has to finish, in a
//!   bounded time rather than waiting for a caller that will never return.
//!
//! neither test can use the adapter's own API for the thing it checks: the first
//! kills a real process with `TerminateProcess` and watches the OS's drive table,
//! the second reads through `std::fs` from a second thread and watches how both
//! sides come back.

#![allow(unsafe_code)]

use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use crate::live_harness::{
    Live, WAIT, free_letter, letter_in_use, skip_without_live, wait_for, wait_for_size,
};

/// The letter a helper child mounts, handed to it through the environment so the
/// parent knows what to watch for.
const HELPER_LETTER: &str = "S3DRIVE_LIVE_HELPER_LETTER";

/// The helper test, by the name `--exact` needs. spelled once so the parent and
/// the helper cannot drift apart.
const HELPER_TEST: &str = "live_lifecycle::the_helper_mounts_a_volume_and_waits_to_be_killed";

// ---------------------------------------------------------------------------
// a killed mount
// ---------------------------------------------------------------------------

/// A child process, killed on the way out even if the parent panics first: a
/// leftover helper would hold a drive letter for the rest of the run.
struct Helper(Child);

impl Helper {
    /// Whatever the helper managed to print, for a failure that says why.
    fn output(&mut self) -> String {
        let mut text = String::new();
        if let Some(mut pipe) = self.0.stdout.take() {
            let _ = pipe.read_to_string(&mut text);
        }
        text
    }
}

impl Drop for Helper {
    fn drop(&mut self) {
        // `Child::kill` on windows is `TerminateProcess`: no exit path, no
        // Drop, no unmount in the child whatsoever
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The child half: mount the letter the parent picked and park until it is
/// killed.
///
/// it runs only when `S3DRIVE_LIVE_HELPER_LETTER` is set, so a plain run of the
/// suite sees it print why it did nothing.
#[test]
fn the_helper_mounts_a_volume_and_waits_to_be_killed() {
    let Ok(letter) = std::env::var(HELPER_LETTER) else {
        eprintln!("not the helper: nothing to mount");
        return;
    };
    skip_without_live!();
    let live = Live::mount_on(&letter);
    println!("mounted {}", live.letter());
    // the parent terminates this process; the point is that nothing here gets a
    // chance to shut the volume down
    loop {
        std::thread::sleep(Duration::from_secs(1));
    }
}

#[test]
fn a_killed_mount_takes_its_drive_letter_with_it() {
    skip_without_live!();
    let Some(letter) = free_letter() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };

    let me = std::env::current_exe().expect("the test binary knows where it is");
    let mut child = Helper(
        Command::new(&me)
            .arg("--exact")
            .arg(HELPER_TEST)
            .arg("--nocapture")
            .env(HELPER_LETTER, &letter)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("the helper process starts"),
    );

    // the letter shows up only once the volume is really mounted; a helper that
    // died first is a failure with its own output, not a timeout
    let deadline = Instant::now() + WAIT;
    while !letter_in_use(&letter) {
        if let Some(status) = child.0.try_wait().expect("the helper is pollable") {
            let printed = child.output();
            panic!("the helper exited before it mounted ({status}); it printed: {printed}");
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for the helper to mount {letter}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // a volume that answers before it dies: the kill lands on a working mount
    fs::read_dir(format!("{letter}\\"))
        .expect("the helper's volume lists")
        .collect::<Result<Vec<_>, _>>()
        .expect("the helper's root is readable");

    child.0.kill().expect("the child is terminated");
    let status = child.0.wait().expect("the child is reaped");
    assert!(
        !status.success(),
        "a terminated process must not report a clean exit: {status}"
    );

    wait_for("the killed volume's drive letter to go away", || {
        !letter_in_use(&letter)
    });
}

// ---------------------------------------------------------------------------
// an unmount with a read in flight
// ---------------------------------------------------------------------------

#[test]
fn an_unmount_finishes_while_a_read_is_still_in_flight() {
    skip_without_live!();
    let Some(mut live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };

    // four megabytes is a thousand cache blocks: a first read pass is long
    // enough that an unmount lands in the middle of it rather than after
    const SIZE: usize = 4 * 1024 * 1024;
    let path = live.root.join("bulk.bin");
    fs::write(&path, vec![0xa5_u8; SIZE]).expect("the file is written");
    // the size has to be visible before the reader can be asked to read the whole
    // thing: see `wait_for_size` (the volume caches file info for a second)
    wait_for_size(&path, SIZE as u64);

    let progress = Arc::new(AtomicU64::new(0));
    let (done_tx, done_rx) = mpsc::channel::<std::io::Result<()>>();
    let seen = Arc::clone(&progress);
    let reader = std::thread::spawn(move || {
        // a reader with no end: it starts over at offset zero every pass, so a
        // read is running whenever the unmount lands -- a pass that happened to
        // finish first does not turn the test into a race
        let mut file = match File::open(&path) {
            Ok(file) => file,
            Err(error) => {
                let _ = done_tx.send(Err(error));
                return;
            }
        };
        let mut buffer = vec![0_u8; 64 * 1024];
        loop {
            match file.read(&mut buffer) {
                Ok(0) => {
                    if let Err(error) = file.seek(SeekFrom::Start(0)) {
                        let _ = done_tx.send(Err(error));
                        return;
                    }
                }
                Ok(read) => {
                    seen.fetch_add(read as u64, Ordering::SeqCst);
                }
                Err(error) => {
                    let _ = done_tx.send(Err(error));
                    return;
                }
            }
        }
    });

    wait_for("the reader to get into the file", || {
        progress.load(Ordering::SeqCst) > 0
    });
    assert!(
        done_rx.try_recv().is_err(),
        "the reader gave up before the unmount: the volume was already broken"
    );

    let started = Instant::now();
    live.unmount();
    let unmounted_after = started.elapsed();

    let outcome = done_rx
        .recv_timeout(WAIT)
        .expect("the reader stops when the volume goes away instead of parking");
    assert!(
        outcome.is_err(),
        "a read succeeded after the volume was gone: {outcome:?}"
    );
    assert!(
        unmounted_after < WAIT,
        "the unmount took {unmounted_after:?} with a read in flight"
    );
    reader.join().expect("the reader thread returns");
}
