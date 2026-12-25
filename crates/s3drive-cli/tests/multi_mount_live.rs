//! Two volumes at once, driven by the real supervisor.
//!
//! This is the one test that proves the whole `mount --all` story on a real
//! machine: two configured mounts on two free drive letters, one supervisor
//! process, both letters appearing, `mounts` reporting both, `unmount --all`
//! taking both down and the supervisor exiting 0.
//!
//! It is gated twice, on purpose:
//!
//! - `S3DRIVE_LIVE_MOUNT=1` at runtime, because it needs the WinFsp driver
//!   installed and two free drive letters. A plain `cargo test` skips it.
//! - nothing at compile time: the test only drives the built binary, so it
//!   type-checks in a build without `winfsp-host`. In such a build the binary
//!   itself refuses to mount (exit 3), which is a failure — and that is why the
//!   CI job that sets the variable also builds the feature.
//!
//! `--test-threads=1` is what the CI step uses: a drive letter is a
//! process-global resource.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

/// The binary under test, as cargo built it.
const BINARY: &str = env!("CARGO_BIN_EXE_s3drive");

/// How long the two volumes get to appear. A first mount creates its index and
/// settles its journal; ten seconds is the usual number on a laptop, and the
/// supervisor itself gives up reporting on a start after 30.
const START_BUDGET: Duration = Duration::from_secs(90);

/// How long `unmount --all` and the supervisor's exit get.
const STOP_BUDGET: Duration = Duration::from_secs(60);

#[test]
fn two_mounts_come_up_and_go_down_together() {
    if std::env::var("S3DRIVE_LIVE_MOUNT").as_deref() != Ok("1") {
        eprintln!("skipping: set S3DRIVE_LIVE_MOUNT=1 on a machine with WinFsp to run this");
        return;
    }
    let Some((first, second)) = two_free_letters() else {
        eprintln!("skipping: this machine has no two free drive letters");
        return;
    };

    let dir = temp_dir("two-mounts");
    let config = write_config(&dir, &first, &second);

    // the supervisor: blocks until both children are gone
    let mut supervisor = Command::new(BINARY)
        .arg("--config")
        .arg(&config)
        .arg("mount")
        .arg("--all")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("the s3drive binary under test must start");

    let up = wait_for(Duration::from_millis(250), START_BUDGET, || {
        live(&config) == 2
    });
    let report = mounts(&config);
    assert!(
        up,
        "both volumes did not appear as up within {START_BUDGET:?}; `s3drive mounts` says:\n{report}"
    );
    assert!(
        report.contains(&first) && report.contains(&second),
        "both letters are in the report:\n{report}"
    );

    // and down again, in one command
    let stopped = Command::new(BINARY)
        .arg("--config")
        .arg(&config)
        .arg("unmount")
        .arg("--all")
        .output()
        .expect("the unmount command must run");
    let text = format!(
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&stopped.stdout),
        String::from_utf8_lossy(&stopped.stderr)
    );
    assert!(stopped.status.success(), "unmount --all failed:\n{text}");
    assert_eq!(
        text.matches("unmounted ").count(),
        2,
        "one line per mount:\n{text}"
    );

    let status = wait_child(&mut supervisor, STOP_BUDGET)
        .expect("the supervisor must end once both mounts are gone");
    assert!(
        status.success(),
        "the supervisor exited with {status} after a clean unmount"
    );

    for letter in [&first, &second] {
        assert!(
            wait_for(Duration::from_millis(100), STOP_BUDGET, || !Path::new(
                &format!("{letter}\\")
            )
            .exists()),
            "{letter} is still a drive after unmount --all"
        );
    }

    assert_eq!(live(&config), 0, "`s3drive mounts` still shows a mount");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two letters nothing on this machine holds, highest first.
fn two_free_letters() -> Option<(String, String)> {
    let free: Vec<String> = ('D'..='Z')
        .rev()
        .map(|letter| format!("{letter}:"))
        .filter(|letter| !Path::new(&format!("{letter}\\")).exists())
        .collect();
    match free.as_slice() {
        [first, second, ..] => Some((first.clone(), second.clone())),
        _ => None,
    }
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("s3drive-multi-mount-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a temp directory for the two mounts");
    dir
}

/// A document with two mounts, a cache directory nobody else uses, and an
/// endpoint that is never reached: a volume mounts without its bucket.
fn write_config(dir: &Path, first: &str, second: &str) -> PathBuf {
    let cache = dir.join("cache");
    let text = format!(
        "[cache]\ndirectory = {cache:?}\nmax_size = \"64MiB\"\n\n\
         [mounts.alpha]\nendpoint = \"http://127.0.0.1:1\"\nbucket = \"live-alpha\"\n\
         drive_letter = \"{first}\"\nuse_installer_credentials = false\n\n\
         [mounts.beta]\nendpoint = \"http://127.0.0.1:1\"\nbucket = \"live-beta\"\n\
         drive_letter = \"{second}\"\nuse_installer_credentials = false\n",
        cache = cache.display().to_string()
    );
    let path = dir.join("config.toml");
    std::fs::write(&path, text).expect("the configuration document");
    path
}

/// What `s3drive mounts` prints.
fn mounts(config: &Path) -> String {
    let output = Command::new(BINARY)
        .arg("--config")
        .arg(config)
        .arg("mounts")
        .output()
        .expect("the mounts command must run");
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// How many configured mounts the machine says are up.
fn live(config: &Path) -> usize {
    mounts(config)
        .lines()
        .filter(|line| line.ends_with(" up"))
        .count()
}

/// Look every `step` until `ready` or the budget runs out.
fn wait_for(step: Duration, budget: Duration, mut ready: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + budget;
    loop {
        if ready() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(step);
    }
}

/// Wait for a child the test started.
fn wait_child(child: &mut Child, budget: Duration) -> Option<ExitStatus> {
    let deadline = Instant::now() + budget;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(100)),
            Err(_) => return None,
        }
    }
}
