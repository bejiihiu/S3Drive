//! The metadata surface Windows asks about separately from the bytes: how many
//! handles may share one file, what the timestamps and the attribute word do, the
//! security descriptor, and a memory mapping.
//!
//! everything here goes through the Win32 calls a real application makes --
//! `std::fs`, `OpenOptions::share_mode`, `SetFileAttributesW`, `GetFileSecurityW`,
//! `MapViewOfFile` -- and never through the adapter's own API, so a broken
//! callback cannot agree with the test by construction. the promises these pin are
//! the ones in `docs/compatibility.md`: share modes enforced per open, a timestamp
//! that moves only when it is named, an attribute the volume does not model
//! refused instead of dropped, one static DACL that nobody may rewrite, and
//! mapped io that reads back what was written.

#![allow(unsafe_code)]

use std::ffi::c_void;
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::OpenOptionsExt;
use std::path::Path;
use std::ptr;
use std::time::{Duration, UNIX_EPOCH};

use s3drive_config::ConsistencyMode;
use s3drive_fs::Access;
use windows::Win32::Foundation::{GetLastError, WIN32_ERROR};
use windows::Win32::Security::{
    DACL_SECURITY_INFORMATION, GetFileSecurityW, GetSecurityDescriptorDacl,
    IsValidSecurityDescriptor, PSECURITY_DESCRIPTOR, SetFileSecurityW,
};
use windows::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_ARCHIVE, FILE_ATTRIBUTE_HIDDEN, FILE_ATTRIBUTE_READONLY, GetFileAttributesW,
    INVALID_FILE_ATTRIBUTES, SetFileAttributesW,
};
use windows::core::{BOOL, PCWSTR};

use crate::live_harness::{Live, skip_without_live, wait_for_size};

// ---------------------------------------------------------------------------
// share modes
// ---------------------------------------------------------------------------

/// `FILE_SHARE_READ`: the mask two readers use to read the same file.
const SHARE_READ: u32 = 0x0000_0001;
/// `FILE_SHARE_NONE`: what a database or an installer means by "exclusive".
const SHARE_NONE: u32 = 0x0000_0000;
/// `ERROR_SHARING_VIOLATION`: "the process cannot access the file because it is
/// being used by another process", as a number the locale cannot change.
const ERROR_SHARING_VIOLATION: i32 = 32;

#[test]
fn a_second_open_that_the_held_one_forbids_is_refused() {
    skip_without_live!();
    let Some(live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };
    let path = live.root.join("exclusive.txt");
    fs::write(&path, b"payload").expect("the file is written");

    // held with no sharing at all: the second open conflicts with this handle's
    // *absence* of a share mode, not with anything the adapter does
    let held = OpenOptions::new()
        .read(true)
        .share_mode(SHARE_NONE)
        .open(&path)
        .expect("the first open takes the file exclusively");

    let refused = OpenOptions::new()
        .read(true)
        .open(&path)
        .expect_err("the file is held without sharing, so this cannot succeed");
    assert_eq!(
        refused.raw_os_error(),
        Some(ERROR_SHARING_VIOLATION),
        "expected a sharing violation, got {refused}"
    );
    // the wording is Windows' own; the code above is the assertion, this line is
    // only here so a failing run prints what the application would have seen
    assert!(!refused.to_string().is_empty(), "{refused}");

    // the holder is untouched by the refusal
    let mut bytes = Vec::new();
    let mut reader = held;
    reader
        .read_to_end(&mut bytes)
        .expect("the holder still reads");
    assert_eq!(bytes, b"payload");
}

#[test]
fn two_readers_that_share_reading_open_the_same_file() {
    skip_without_live!();
    let Some(live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };
    let path = live.root.join("shared.txt");
    fs::write(&path, b"shared bytes").expect("the file is written");

    let mut first = OpenOptions::new()
        .read(true)
        .share_mode(SHARE_READ)
        .open(&path)
        .expect("the first reader opens");
    let mut second = OpenOptions::new()
        .read(true)
        .share_mode(SHARE_READ)
        .open(&path)
        .expect("a compatible share mode is not a conflict");

    let mut one = Vec::new();
    let mut two = Vec::new();
    first.read_to_end(&mut one).expect("the first reader reads");
    second
        .read_to_end(&mut two)
        .expect("the second reader reads");
    assert_eq!(one, b"shared bytes");
    assert_eq!(two, one, "the two handles disagreed about the content");
}

// ---------------------------------------------------------------------------
// timestamps
// ---------------------------------------------------------------------------

/// A timestamp write is a write this volume stores: the write time lands, the
/// creation time and the attribute word do not move.
///
/// the request arrives as `SetFileInformation(FileBasicInformation)` with
/// `INVALID_FILE_ATTRIBUTES` (`0xFFFFFFFF`) in the attribute word, which is the
/// driver's way of saying "the caller did not ask to change the attributes".
/// reading that sentinel as a request for every unmodelled bit refused the
/// whole call, so `File::set_modified`, `touch`, `tar -x` and every tool that
/// stamps an output got `ERROR_ACCESS_DENIED`; this test is the promise that
/// `docs/compatibility.md` makes instead.
#[test]
fn a_timestamp_write_moves_the_write_time_and_nothing_else() {
    skip_without_live!();
    let Some(live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };
    let path = live.root.join("dated.txt");
    fs::write(&path, b"x").expect("the file is written");
    // how fast a write's size becomes visible is its own promise; waiting for it
    // here keeps this test about the times only
    wait_for_size(&path, 1);
    let before = fs::metadata(&path).expect("the file has metadata");
    let attributes = unsafe { GetFileAttributesW(PCWSTR(wide(&path).as_ptr())) };
    assert_ne!(
        attributes, INVALID_FILE_ATTRIBUTES,
        "the attributes are readable"
    );

    let when = UNIX_EPOCH + Duration::from_secs(1_650_000_000);
    assert_ne!(
        before.modified().expect("a write time"),
        when,
        "the file was written with the time this test is about to set"
    );

    {
        let file = OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("the file opens for a timestamp change");
        file.set_modified(when)
            .expect("a timestamp write is a request this volume stores");
        // the write time is the one that was asked for, while the handle is
        // still open: the answer came back from the same call
        assert_eq!(
            file.metadata()
                .expect("the open handle has metadata")
                .modified()
                .expect("a write time"),
            when,
            "the write time did not land"
        );
    }

    let after = fs::metadata(&path).expect("the file still has metadata");
    assert_eq!(
        after.modified().expect("a write time"),
        when,
        "the write time did not survive the close"
    );
    assert_eq!(
        after.created().expect("a creation time"),
        before.created().expect("a creation time"),
        "a write time request moved the creation time"
    );
    assert_eq!(
        after.len(),
        before.len(),
        "a write time request moved the size"
    );
    assert_eq!(
        unsafe { GetFileAttributesW(PCWSTR(wide(&path).as_ptr())) },
        attributes,
        "a write time request changed the attribute word"
    );
}

// ---------------------------------------------------------------------------
// times a write did not ask for
// ---------------------------------------------------------------------------

/// Opening a file for writing and closing it without writing a byte leaves the
/// write time where it was, exactly as NTFS does.
///
/// the time is set to a fixed past value first, so the comparison is a value and
/// not a race: a volume that touched the time on every write-intent open would
/// move it away from that value.
#[test]
fn an_open_that_writes_nothing_leaves_the_write_time_alone() {
    skip_without_live!();
    let Some(live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };
    let path = live.root.join("untouched.txt");
    // an empty file: nothing was staged for it, so no commit is behind this test
    File::create(&path)
        .expect("the file is created")
        .set_modified(UNIX_EPOCH + Duration::from_secs(1_650_000_000))
        .expect("the write time is set");

    let when = UNIX_EPOCH + Duration::from_secs(1_650_000_000);
    assert_eq!(
        fs::metadata(&path)
            .expect("the file has metadata")
            .modified()
            .expect("a write time"),
        when,
        "the time did not land before the opens this test is about"
    );

    // a write-intent open that never writes, twice: closing one of those must
    // not be a write
    for attempt in 0..2 {
        {
            let held = OpenOptions::new()
                .write(true)
                .open(&path)
                .expect("a write-intent open of an existing file");
            // nothing is written through `held`
            drop(held);
        }
        let after = fs::metadata(&path).expect("the file still has metadata");
        assert_eq!(
            after.modified().expect("a write time"),
            when,
            "open {attempt} that wrote nothing moved the write time"
        );
        assert_eq!(
            after.len(),
            0,
            "an open that wrote nothing gave the file a size"
        );
    }
}

// ---------------------------------------------------------------------------
// sizes
// ---------------------------------------------------------------------------

/// The length a write just gave the file is the length the very next `stat`
/// reports, and an application that writes a file and maps it at once gets a
/// mapping of what it wrote.
///
/// two things used to hide that length, and this test asserts the *first*
/// sample so neither can come back: the driver's file-info cache, which the
/// volume declared for a second and had no way to invalidate, and the window
/// between `close` and the commit that publishes the bytes. a bounded wait
/// would pass even if the length only became visible a second later, which is
/// exactly the regression this pins.
#[test]
fn a_size_a_write_just_gave_is_the_one_the_next_stat_reports() {
    skip_without_live!();
    let Some(live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };
    let path = live.root.join("sized.bin");
    let data: Vec<u8> = (0..64 * 1024).map(|index| (index % 251) as u8).collect();

    // a file that already exists at a different length, so the number the stat
    // has to see is a change and not the first value the driver ever cached
    fs::write(&path, b"short").expect("the first write lands");
    fs::write(&path, &data).expect("the write that this test is about lands");

    let seen = fs::metadata(&path).expect("the file has metadata").len();
    assert_eq!(
        seen,
        data.len() as u64,
        "the stat right after a write reported a length from before it"
    );
}

// ---------------------------------------------------------------------------
// attributes
// ---------------------------------------------------------------------------

#[test]
fn an_attribute_the_volume_does_not_model_is_refused_and_not_applied() {
    skip_without_live!();
    let Some(live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };
    let path = live.root.join("attrs.txt");
    fs::write(&path, b"x").expect("the file is written");
    let wide = wide(&path);

    // what an archive bit alone asks: the volume already derives it, so it is
    // accepted -- this is the control that keeps the refusal below meaningful
    unsafe { SetFileAttributesW(PCWSTR(wide.as_ptr()), FILE_ATTRIBUTE_ARCHIVE) }
        .expect("the archive bit is an attribute this volume stores");

    // HIDDEN is not modelled: a silent success would be a lie about a file the
    // user would then never see
    let refused = unsafe { SetFileAttributesW(PCWSTR(wide.as_ptr()), FILE_ATTRIBUTE_HIDDEN) }
        .expect_err("HIDDEN is not an attribute this volume stores");
    assert_eq!(
        win32(&refused),
        Some(WIN32_ERROR(5)),
        "expected ERROR_ACCESS_DENIED, got {refused}"
    );

    // and the refusal left the word where it was
    let attributes = unsafe { GetFileAttributesW(PCWSTR(wide.as_ptr())) };
    assert_ne!(
        attributes, INVALID_FILE_ATTRIBUTES,
        "the attributes are readable"
    );
    assert_eq!(
        attributes & FILE_ATTRIBUTE_HIDDEN.0,
        0,
        "the refused HIDDEN bit was applied anyway: {attributes:#x}"
    );
    assert_eq!(
        attributes & FILE_ATTRIBUTE_ARCHIVE.0,
        FILE_ATTRIBUTE_ARCHIVE.0,
        "the archive bit is what a writable volume derives: {attributes:#x}"
    );

    // read-only is the mount's business, not the file's: a writable mount cannot
    // make one file read-only either
    let refused = unsafe { SetFileAttributesW(PCWSTR(wide.as_ptr()), FILE_ATTRIBUTE_READONLY) }
        .expect_err("read-only comes from the mount configuration");
    assert_eq!(
        win32(&refused),
        Some(WIN32_ERROR(5)),
        "expected ERROR_ACCESS_DENIED, got {refused}"
    );
}

#[test]
fn a_read_only_mount_refuses_an_attribute_change_on_a_file_it_serves() {
    skip_without_live!();
    // a read-only volume cannot create the file it serves, so the entry is seeded
    // through the engine before the mount exists -- and it is a real file with
    // bytes, because the point is that the volume still reads it
    let Some(live) = Live::mount_with(
        |config| config.consistency = ConsistencyMode::Readonly,
        |runtime, fixture| {
            runtime.block_on(async {
                let entry = fixture
                    .engine
                    .create_file("", "kept.txt")
                    .await
                    .expect("the entry is created before the mount");
                let handle = fixture
                    .engine
                    .open_entry(entry, Access::ReadWrite)
                    .await
                    .expect("the seed writes through a handle");
                handle.write_at(0, b"kept").await.expect("the bytes land");
                handle.close().await.expect("the seed commits");
            });
        },
    ) else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };

    let path = live.root.join("kept.txt");
    assert_eq!(
        fs::read(&path).expect("a read-only mount still reads"),
        b"kept"
    );

    let wide = wide(&path);
    let refused = unsafe { SetFileAttributesW(PCWSTR(wide.as_ptr()), FILE_ATTRIBUTE_HIDDEN) }
        .expect_err("a read-only volume cannot change an attribute");
    assert!(
        matches!(win32(&refused), Some(WIN32_ERROR(5) | WIN32_ERROR(19))),
        "expected ERROR_ACCESS_DENIED or ERROR_WRITE_PROTECT, got {refused}"
    );

    // the volume is still the volume it was: the file reads and nothing moved
    assert_eq!(
        fs::read(&path).expect("the volume still reads after the refusal"),
        b"kept"
    );
    let attributes = unsafe { GetFileAttributesW(PCWSTR(wide.as_ptr())) };
    assert_ne!(
        attributes, INVALID_FILE_ATTRIBUTES,
        "the attributes are readable"
    );
    assert_eq!(
        attributes & FILE_ATTRIBUTE_HIDDEN.0,
        0,
        "the refused HIDDEN bit was applied anyway: {attributes:#x}"
    );
    assert_eq!(
        attributes & FILE_ATTRIBUTE_READONLY.0,
        FILE_ATTRIBUTE_READONLY.0,
        "a read-only mount reports its files read-only: {attributes:#x}"
    );
}

// ---------------------------------------------------------------------------
// security
// ---------------------------------------------------------------------------

#[test]
fn the_volume_serves_one_dacl_by_name_and_refuses_to_rewrite_it() {
    skip_without_live!();
    let Some(live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };
    let path = live.root.join("acl.txt");
    fs::write(&path, b"x").expect("the file is written");
    let wide = wide(&path);

    // the first call of every security query asks for the length
    let mut needed = 0_u32;
    let size_only = unsafe {
        GetFileSecurityW(
            PCWSTR(wide.as_ptr()),
            DACL_SECURITY_INFORMATION.0,
            None,
            0,
            &mut needed,
        )
    };
    assert!(!size_only.as_bool(), "a zero-length buffer must not fit");
    assert!(needed > 0, "the volume did not say how long its DACL is");

    let mut buffer = vec![0_u8; needed as usize];
    let descriptor = PSECURITY_DESCRIPTOR(buffer.as_mut_ptr().cast::<c_void>());
    let got = unsafe {
        GetFileSecurityW(
            PCWSTR(wide.as_ptr()),
            DACL_SECURITY_INFORMATION.0,
            Some(descriptor),
            needed,
            &mut needed,
        )
    };
    assert!(got.as_bool(), "the descriptor is readable: {:?}", unsafe {
        GetLastError()
    });
    assert!(
        unsafe { IsValidSecurityDescriptor(descriptor) }.as_bool(),
        "the volume served a descriptor Windows cannot parse"
    );

    let mut present = BOOL::default();
    let mut dacl = ptr::null_mut();
    let mut defaulted = BOOL::default();
    unsafe { GetSecurityDescriptorDacl(descriptor, &mut present, &mut dacl, &mut defaulted) }
        .expect("the descriptor answers for its DACL");
    assert!(present.as_bool(), "the descriptor has no DACL");
    let aces = unsafe { (*dacl).AceCount };
    assert_eq!(
        aces, 3,
        "the volume grants SYSTEM, Administrators and Authenticated Users"
    );

    // writing the *same* DACL back is still a write: refused, not swallowed,
    // because an application that believes it changed an ACL would be lied to
    let refused =
        unsafe { SetFileSecurityW(PCWSTR(wide.as_ptr()), DACL_SECURITY_INFORMATION, descriptor) };
    assert!(
        !refused.as_bool(),
        "an ACL write succeeded on a static DACL"
    );
    assert_eq!(
        win32(&windows::core::Error::from_thread()),
        Some(WIN32_ERROR(5)),
        "expected ERROR_ACCESS_DENIED from the ACL write"
    );
}

// ---------------------------------------------------------------------------
// memory mapping
// ---------------------------------------------------------------------------

#[test]
fn a_memory_mapping_reads_back_the_bytes_that_were_written() {
    skip_without_live!();
    let Some(live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };
    let path = live.root.join("mapped.bin");
    // more than one cache block, and a pattern that catches a swapped range
    let data: Vec<u8> = (0..64 * 1024).map(|index| (index % 251) as u8).collect();
    fs::write(&path, &data).expect("the file is written");

    // no wait: a mapping is sized from the metadata, so the write has to be the
    // length the next query sees. an application that writes a file and maps it
    // in the same breath used to get a zero-byte view here
    let file = File::open(&path).expect("the file opens for mapping");
    // SAFETY: the file is not truncated for as long as the map is alive, which is
    // the one thing `Mmap` asks of its caller
    let map = unsafe { memmap2::Mmap::map(&file) }.expect("the volume is mappable");
    assert_eq!(map.len(), data.len(), "the mapping is the size of the file");
    assert_eq!(
        &map[..],
        &data[..],
        "the mapped view disagreed with the bytes that were written"
    );
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

/// The UTF-16, NUL-terminated name the Win32 calls take.
fn wide(path: &Path) -> Vec<u16> {
    path.as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

/// The Win32 error a failing `windows_core::Error` carries, when it has one.
fn win32(error: &windows::core::Error) -> Option<WIN32_ERROR> {
    // the code is an HRESULT: a failure from a Win32 API is
    // `HRESULT_FROM_WIN32(code)`, i.e. 0x8007_xxxx
    let code = error.code().0 as u32;
    (code & 0xFFFF_0000 == 0x8007_0000).then_some(WIN32_ERROR(code & 0xFFFF))
}
