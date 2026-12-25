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

/// A timestamp write reaches `set_basic_info` carrying `0xFFFFFFFF` in the
/// attribute word, and `0xFFFFFFFF` is WinFsp's `INVALID_FILE_ATTRIBUTES`: "the
/// caller did not ask to change the attributes". `Semantics::attribute_change`
/// reads it as a request to set every bit the adapter does not model and refuses
/// the whole call, so on this volume **no** application can change a timestamp:
/// `File::set_modified`, `File::set_times`, `touch`, `tar -x`, `robocopy
/// /COPY:T`, a build tool stamping an output -- all of them get
/// `ERROR_ACCESS_DENIED`.
///
/// the promise in `docs/compatibility.md` is the opposite, so this test is a pin
/// on a known defect rather than on the behaviour we want: it is the one that has
/// to flip (to "the write time moves and the creation time does not") when the
/// sentinel is handled. the repro is one line and it is in this test.
#[test]
fn a_timestamp_write_is_refused_by_the_attribute_word_it_never_asked_for() {
    skip_without_live!();
    let Some(live) = Live::mount() else {
        eprintln!("skipping: no free drive letter on this machine");
        return;
    };
    let path = live.root.join("dated.txt");
    fs::write(&path, b"x").expect("the file is written");

    let before = fs::metadata(&path).expect("the file has metadata");
    let when = UNIX_EPOCH + Duration::from_secs(1_650_000_000);
    assert_ne!(
        before.modified().expect("a write time"),
        when,
        "the file was written with the time this test is about to set"
    );

    let file = OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("the file opens for a timestamp change");
    let refused = file
        .set_modified(when)
        .expect_err("BUG: a timestamp write is refused on this volume (see this test's doc)");
    assert_eq!(
        refused.raw_os_error(),
        Some(5),
        "the refusal is ERROR_ACCESS_DENIED, not a time this volume cannot store: {refused}"
    );

    // and the file does not carry the time that was asked for: the refusal did
    // not half-apply. (the write-intent open itself moves the entry's write time
    // in this adapter, which is its own small deviation from NTFS; what this line
    // is about is that `when` never landed)
    let after = fs::metadata(&path).expect("the file still has metadata");
    assert_ne!(
        after.modified().expect("a write time"),
        when,
        "the refused write time was applied anyway"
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

    // a mapping is sized from the metadata, and this volume caches file info for
    // a second: mapping before the size is visible asks for a zero-byte view.
    // waiting for the size is the application's side of that contract, and the
    // deadline is what makes it a wait and not a sleep
    wait_for_size(&path, data.len() as u64);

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
