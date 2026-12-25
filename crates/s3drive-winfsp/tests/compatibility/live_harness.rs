//! The one live mount every live test builds: a real volume on a real drive
//! letter, over a bucket in memory.
//!
//! the live half of this crate is split by subject -- [`crate::live`] for the
//! mount, content and listings, [`crate::live_meta`] for the metadata surface
//! Windows asks about separately (share modes, times, attributes, security,
//! memory mapping), [`crate::live_lifecycle`] for a volume that goes away under
//! an application -- and all of them need the same three things: a free letter,
//! a fixture, and a bounded wait. a second copy of any of those is a second
//! place for a live test to go wrong for a reason that is not the adapter's.
//!
//! opt-in on purpose: a live mount needs the WinFsp runtime installed *and* a
//! free drive letter, and a drive letter is a process-global resource, so CI runs
//! these with `--test-threads=1`. without `S3DRIVE_LIVE_MOUNT=1` every test
//! prints why it is skipping and passes -- the unit half of this crate still
//! runs on a machine with no driver at all.
//!
//! one drive letter per test, picked from the free set at start, never a fixed
//! `Z:`; one staging directory per test, so parallel runs cannot see each
//! other's fixtures.

#![allow(unsafe_code)]

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use s3drive_config::{Config, MountConfig};
use s3drive_namespace::EntryId;
use s3drive_winfsp::mount::{MountRequest, MountedVolume};
use s3drive_winfsp::state::AdapterLimits;
use windows::Win32::Storage::FileSystem::GetLogicalDrives;

use crate::support;

/// The label the mount reports; the configuration calls the mount `live`.
pub(crate) const LABEL: &str = "live";
/// What the volume claims, from the configuration.
pub(crate) const VOLUME_SIZE: u64 = 1024 * 1024 * 1024 * 1024;
/// A wait for something that should happen in milliseconds, with a message that
/// says what was expected when it does not.
pub(crate) const WAIT: Duration = Duration::from_secs(20);

/// The live tests are opt-in: say why and pass when they are not asked for.
macro_rules! skip_without_live {
    () => {
        if std::env::var("S3DRIVE_LIVE_MOUNT").as_deref() != Ok("1") {
            eprintln!(
                "skipping: set S3DRIVE_LIVE_MOUNT=1 to mount a real volume \
                 (needs WinFsp installed and a free drive letter)"
            );
            return;
        }
    };
}

pub(crate) use skip_without_live;

/// One mounted volume over an in-memory bucket, and the letter it took.
pub(crate) struct Live {
    volume: Option<MountedVolume>,
    letter: String,
    pub(crate) root: PathBuf,
    pub(crate) store: Arc<support::FakeStore>,
    pub(crate) staging: PathBuf,
    /// Kept alive for the length of the test: the fixture's futures were
    /// spawned onto it.
    _runtime: tokio::runtime::Runtime,
}

impl Live {
    /// Mount a volume on a free letter. `None` means the machine has no free
    /// letter, which is a skip rather than a failure.
    pub(crate) fn mount() -> Option<Self> {
        Self::mount_with(|_| {}, |_, _| {})
    }

    /// Mount on the letter the caller picked, exactly as it is: the process
    /// that dies in [`crate::live_lifecycle`] needs the parent to know the
    /// letter before the volume exists.
    pub(crate) fn mount_on(letter: &str) -> Self {
        Self::mount_on_with(letter, |_| {}, |_, _| {})
    }

    /// Mount with the configuration adjusted (`consistency = "readonly"`, a
    /// different claim) and entries seeded before the volume exists -- a
    /// read-only mount cannot create the file it is asked to read.
    pub(crate) fn mount_with(
        tweak: impl FnOnce(&mut MountConfig),
        seed: impl FnOnce(&tokio::runtime::Runtime, &support::Fixture),
    ) -> Option<Self> {
        let letter = free_letter()?;
        Some(Self::build(&letter, tweak, seed))
    }

    /// [`Live::mount_with`] on a caller-chosen letter.
    pub(crate) fn mount_on_with(
        letter: &str,
        tweak: impl FnOnce(&mut MountConfig),
        seed: impl FnOnce(&tokio::runtime::Runtime, &support::Fixture),
    ) -> Self {
        Self::build(letter, tweak, seed)
    }

    fn build(
        letter: &str,
        tweak: impl FnOnce(&mut MountConfig),
        seed: impl FnOnce(&tokio::runtime::Runtime, &support::Fixture),
    ) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("the test runtime starts");
        let fixture = runtime.block_on(support::Fixture::new());
        let mut config = mount_config(letter);
        tweak(&mut config);
        seed(&runtime, &fixture);
        let request = MountRequest {
            root_created: runtime
                .block_on(fixture.engine.getattr_by_id(EntryId::root()))
                .expect("the root entry exists")
                .created_at,
            cancel: fixture.cancel.clone(),
            ..MountRequest::new(LABEL, config.clone(), fixture.engine.clone())
        };
        // the limits the mount layer would read from the document are the ones
        // the defaults already mirror; assert that where it matters, here
        assert_eq!(
            request.limits,
            AdapterLimits::defaults_for(&config),
            "the request must carry the configured limits"
        );
        let volume = MountedVolume::mount(request).expect("the volume mounts");
        Self {
            volume: Some(volume),
            root: PathBuf::from(format!("{letter}\\")),
            letter: letter.to_owned(),
            store: fixture.store,
            staging: fixture.dir,
            _runtime: runtime,
        }
    }

    /// The letter this volume took.
    pub(crate) fn letter(&self) -> &str {
        &self.letter
    }

    /// The volume, taken out of the guard: a test that wants the outcome of an
    /// unmount it drives itself.
    pub(crate) fn take(&mut self) -> Option<MountedVolume> {
        self.volume.take()
    }

    /// Take the volume down and check the letter really came back.
    pub(crate) fn unmount(&mut self) {
        let Some(mut volume) = self.volume.take() else {
            return;
        };
        let outcome = volume.unmount();
        assert!(outcome.drained, "unmount left work inside the store");
        drop(volume);
        wait_for("the drive letter to be released", || {
            !letter_in_use(&self.letter)
        });
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        self.unmount();
        let _ = fs::remove_dir_all(&self.staging);
    }
}

/// The mount configuration the tests build: this letter, a claimed terabyte,
/// managed names, default everything else.
pub(crate) fn mount_config(letter: &str) -> MountConfig {
    Config::from_toml_str(&format!(
        "[mounts.{LABEL}]\n\
         endpoint = \"https://s3.example.com\"\n\
         bucket = \"live-test\"\n\
         prefix = \"workspace\"\n\
         drive_letter = \"{letter}\"\n\
         volume_size = \"1TiB\"\n"
    ))
    .expect("the test configuration is valid")
    .mounts
    .remove(LABEL)
    .expect("the mount is configured")
}

/// A drive letter nothing currently holds, from the bottom of the alphabet up.
pub(crate) fn free_letter() -> Option<String> {
    let used = unsafe { GetLogicalDrives() };
    // C: is skipped: it is the machine's own disk on every runner
    for letter in b'D'..=b'Z' {
        let bit = 1u32 << u32::from(letter - b'A');
        if used & bit == 0 {
            return Some(format!("{}:", letter as char));
        }
    }
    None
}

/// Whether the OS reports the letter as a mounted drive right now.
pub(crate) fn letter_in_use(letter: &str) -> bool {
    let byte = letter.as_bytes().first().copied().unwrap_or(b'?');
    let bit = 1u32 << u32::from(byte.to_ascii_uppercase().saturating_sub(b'A'));
    (unsafe { GetLogicalDrives() } & bit) != 0
}

/// Bounded wait on an observable state. no `sleep`-then-assert: the predicate
/// is checked until it holds or the deadline passes.
pub(crate) fn wait_for(what: &str, mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while Instant::now() < deadline {
        if ready() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out waiting for {what}");
}

/// Wait until Windows reports `expected` as the size of `path`.
///
/// this is a workaround, not a contract: the volume declares a one-second file
/// info cache and nothing invalidates it when a write changes the size, so the
/// `stat` right after a write still sees the old length. a real application that
/// writes a file and immediately maps or reopens it sees the stale number (a
/// mapping taken in that window is zero bytes long) -- that is reported as a
/// defect; without this wait the test would be measuring the cache instead of the
/// thing it is about.
pub(crate) fn wait_for_size(path: &std::path::Path, expected: u64) {
    wait_for(
        &format!("{} to report {expected} bytes", path.display()),
        || std::fs::metadata(path).is_ok_and(|meta| meta.len() == expected),
    );
}
