//! Live mount tests: a real volume on a real drive letter, driven through
//! `std::fs` and `Command` only.
//!
//! never through our own API: a test that asked the adapter for the bytes it
//! just wrote could agree with a broken adapter by construction. everything
//! here looks like Explorer, a compiler or a game would.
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

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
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
const LABEL: &str = "live";
/// What the volume claims, from the configuration.
const VOLUME_SIZE: u64 = 1024 * 1024 * 1024 * 1024;
/// A wait for something that should happen in milliseconds, with a message that
/// says what was expected when it does not.
const WAIT: Duration = Duration::from_secs(20);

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

/// One mounted volume over an in-memory bucket, and the letter it took.
struct Live {
    volume: Option<MountedVolume>,
    letter: String,
    root: PathBuf,
    store: Arc<support::FakeStore>,
    staging: PathBuf,
    /// Kept alive for the length of the test: the fixture's futures were
    /// spawned onto it.
    _runtime: tokio::runtime::Runtime,
}

impl Live {
    /// Mount a volume on a free letter. `None` means the machine has no free
    /// letter, which is a skip rather than a failure.
    fn mount() -> Option<Self> {
        let letter = free_letter()?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("the test runtime starts");
        let fixture = runtime.block_on(support::Fixture::new());
        let config = mount_config(&letter);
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
        Some(Self {
            volume: Some(volume),
            root: PathBuf::from(format!("{letter}\\")),
            letter,
            store: fixture.store,
            staging: fixture.dir,
            _runtime: runtime,
        })
    }

    /// Take the volume down and check the letter really came back.
    fn unmount(&mut self) {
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

// ---------------------------------------------------------------------------
// the mount itself
// ---------------------------------------------------------------------------

#[test]
fn a_volume_mounts_lists_an_empty_root_and_unmounts() {
    skip_without_live!();
    let Some(mut live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };

    let entries: Vec<_> = fs::read_dir(&live.root)
        .expect("the mounted root is listable")
        .collect::<Result<Vec<_>, _>>()
        .expect("every entry is readable");
    assert!(
        entries.is_empty(),
        "a fresh mount must be empty, found {entries:?}"
    );

    // the letter is the one the configuration asked for
    assert!(
        letter_in_use(&live.letter),
        "{} is not mounted",
        live.letter
    );
    live.unmount();
    assert!(!letter_in_use(&live.letter), "the letter survived unmount");
}

#[test]
fn a_second_unmount_is_a_no_op() {
    skip_without_live!();
    let Some(mut live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };
    let Some(mut volume) = live.volume.take() else {
        return;
    };
    let first = volume.unmount();
    assert!(!first.already_unmounted);
    let second = volume.unmount();
    assert!(
        second.already_unmounted,
        "the second unmount did work again"
    );
    assert!(second.drained);
    drop(volume);
    let _ = fs::remove_dir_all(&live.staging);
}

// ---------------------------------------------------------------------------
// content
// ---------------------------------------------------------------------------

#[test]
fn write_read_append_seek_and_truncate_through_std_fs() {
    skip_without_live!();
    let Some(live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };

    let path = live.root.join("hello.txt");
    let mut file = File::create(&path).expect("a new file is created");
    file.write_all(b"hello world").expect("the bytes land");
    file.sync_all().expect("sync is accepted");
    drop(file);
    assert_eq!(fs::read(&path).unwrap(), b"hello world");

    // append goes to the end, not to the offset the caller passes
    let mut appender = OpenOptions::new()
        .append(true)
        .open(&path)
        .expect("the file reopens for append");
    appender.write_all(b"!").expect("the append lands");
    appender.sync_all().unwrap();
    drop(appender);
    assert_eq!(fs::read(&path).unwrap(), b"hello world!");

    // a read at a non-zero offset returns exactly the requested window
    let mut reader = File::open(&path).unwrap();
    reader.seek(SeekFrom::Start(6)).expect("seek is accepted");
    let mut window = [0u8; 5];
    reader.read_exact(&mut window).expect("the window is read");
    assert_eq!(&window, b"world");

    // an offset past EOF is a short read, not a failure
    reader.seek(SeekFrom::Start(4096)).expect("seek past EOF");
    let mut past = Vec::new();
    assert_eq!(reader.read_to_end(&mut past).unwrap(), 0);
    drop(reader);

    // truncate shorter
    let file = OpenOptions::new().write(true).open(&path).unwrap();
    file.set_len(5).expect("truncate is accepted");
    drop(file);
    assert_eq!(fs::read(&path).unwrap(), b"hello");

    // and longer: the tail reads back as zeros
    let file = OpenOptions::new().write(true).open(&path).unwrap();
    file.set_len(10).expect("extend is accepted");
    drop(file);
    let bytes = fs::read(&path).unwrap();
    assert_eq!(&bytes[..5], b"hello");
    assert!(bytes[5..].iter().all(|byte| *byte == 0), "{bytes:?}");

    // the commit landed: the bucket holds the object after the handles closed.
    // the key is the managed mapping's business, not the file name's, so this
    // looks for the bytes, not for a name
    wait_for("the commit to reach the bucket", || {
        live.store.keys().iter().any(|key| {
            live.store
                .object(key)
                .is_some_and(|bytes| bytes.len() == 10)
        })
    });
}

#[test]
fn rename_move_and_delete_pending_behave_like_windows() {
    skip_without_live!();
    let Some(live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };

    fs::create_dir(live.root.join("dir")).expect("a directory is created");
    let source = live.root.join("a.txt");
    fs::write(&source, b"payload").expect("the file is written");

    // rename inside one directory
    let renamed = live.root.join("b.txt");
    fs::rename(&source, &renamed).expect("rename is accepted");
    assert!(!source.exists());
    assert_eq!(fs::read(&renamed).unwrap(), b"payload");

    // move across directories
    let moved = live.root.join("dir").join("c.txt");
    fs::rename(&renamed, &moved).expect("move across directories is accepted");
    assert_eq!(fs::read(&moved).unwrap(), b"payload");

    // rename onto an existing name replaces it, as Windows does
    fs::write(live.root.join("other.txt"), b"older").unwrap();
    fs::rename(&moved, live.root.join("other.txt")).expect("replace is accepted");
    assert_eq!(fs::read(live.root.join("other.txt")).unwrap(), b"payload");
    assert!(!moved.exists());

    // delete-pending: the open handle keeps reading, the name goes away when
    // the last handle closes
    let target = live.root.join("other.txt");
    let mut open = File::open(&target).expect("the file opens");
    fs::remove_file(&target).expect("delete of an open file is accepted");
    let mut bytes = Vec::new();
    open.read_to_end(&mut bytes)
        .expect("the open handle still reads");
    assert_eq!(bytes, b"payload");
    drop(open);
    wait_for("the deleted name to disappear", || !target.exists());
}

// ---------------------------------------------------------------------------
// listings and volume info
// ---------------------------------------------------------------------------

#[test]
fn a_listing_larger_than_one_buffer_terminates_without_gaps() {
    skip_without_live!();
    let Some(live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };

    const FILES: usize = 300;
    for index in 0..FILES {
        fs::write(live.root.join(format!("file-{index:03}.txt")), b"x")
            .expect("the file is written");
    }

    let names = |live: &Live| -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(&live.root)
            .expect("the directory lists")
            .map(|entry| {
                entry
                    .expect("the entry is readable")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        names.sort();
        names
    };

    let first = names(&live);
    assert_eq!(first.len(), FILES, "a listing lost or repeated entries");
    assert_eq!(
        first,
        names(&live),
        "two listings of an unchanged directory disagreed"
    );
    assert_eq!(first.first().map(String::as_str), Some("file-000.txt"));
    assert_eq!(first.last().map(String::as_str), Some("file-299.txt"));
}

#[test]
fn volume_info_reports_the_configured_size_and_label() {
    skip_without_live!();
    let Some(live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };

    let (label, total) = volume_info(&live.letter);
    assert_eq!(
        label, LABEL,
        "the volume label comes from the configuration"
    );
    assert_eq!(
        total, VOLUME_SIZE,
        "the claimed size comes from the configuration"
    );
}

// ---------------------------------------------------------------------------
// the failures the plan owes an answer for
// ---------------------------------------------------------------------------

#[test]
fn a_busy_letter_fails_with_a_message_that_names_it() {
    skip_without_live!();
    let Some(mut live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let fixture = runtime.block_on(support::Fixture::new());
    let config = mount_config(&live.letter);
    let request = MountRequest::new(LABEL, config, fixture.engine.clone());
    let error = match MountedVolume::mount(request) {
        Ok(_) => panic!("the letter is already taken, so this must fail"),
        Err(error) => error,
    };
    let text = error.to_string();
    assert!(text.contains(&live.letter), "{text}");
    assert!(text.contains("in use"), "{text}");

    // and the volume that holds the letter is untouched
    assert!(live.root.exists());
    live.unmount();
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

/// The mount configuration the tests build: this letter, a claimed terabyte,
/// managed names, default everything else.
fn mount_config(letter: &str) -> MountConfig {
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
fn free_letter() -> Option<String> {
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
fn letter_in_use(letter: &str) -> bool {
    let byte = letter.as_bytes().first().copied().unwrap_or(b'?');
    let bit = 1u32 << u32::from(byte.to_ascii_uppercase().saturating_sub(b'A'));
    (unsafe { GetLogicalDrives() } & bit) != 0
}

/// Volume label and claimed total size, straight from the OS.
fn volume_info(letter: &str) -> (String, u64) {
    use windows::Win32::Storage::FileSystem::{GetDiskFreeSpaceExW, GetVolumeInformationW};
    use windows::core::PCWSTR;

    let root: Vec<u16> = format!("{letter}\\")
        .encode_utf16()
        .chain(std::iter::once(0))
        .collect();
    let mut label = [0u16; 64];
    let mut serial = 0u32;
    let mut max_component = 0u32;
    let mut flags = 0u32;
    let mut filesystem = [0u16; 64];
    unsafe {
        GetVolumeInformationW(
            PCWSTR(root.as_ptr()),
            Some(&mut label),
            Some(&mut serial),
            Some(&mut max_component),
            Some(&mut flags),
            Some(&mut filesystem),
        )
        .expect("the volume answers for its label");
    }
    let end = label
        .iter()
        .position(|unit| *unit == 0)
        .unwrap_or(label.len());
    let label = String::from_utf16_lossy(&label[..end]);

    let mut free = 0u64;
    let mut total = 0u64;
    let mut available = 0u64;
    unsafe {
        GetDiskFreeSpaceExW(
            PCWSTR(root.as_ptr()),
            Some(&mut available),
            Some(&mut total),
            Some(&mut free),
        )
        .expect("the volume answers for its size");
    }
    (label, total)
}

/// Bounded wait on an observable state. no `sleep`-then-assert: the predicate
/// is checked until it holds or the deadline passes.
fn wait_for(what: &str, mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while Instant::now() < deadline {
        if ready() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out waiting for {what}");
}
