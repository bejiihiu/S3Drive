//! The data directory itself: who owns it, and what its DACL allows.
//!
//! `%ProgramData%` lets a standard user create a folder, and whoever creates a
//! folder owns it. An owner can rewrite the DACL whenever it likes, so an
//! account that creates `C:\ProgramData\S3Drive` before setup runs keeps the
//! ability to rewrite the config, the keys and (soon) the pool catalog after the
//! install. Cutting an ACL onto the credential file is not enough for that: the
//! directory is the boundary.
//!
//! So setup does three things here, in this order, before it writes a single
//! file: refuse a directory that already exists and is owned by another
//! account, create the directories it needs, and put an explicit DACL on each
//! of them -- `SYSTEM` and `Administrators`, plus the mounting user when the
//! install is per user, inheritable, with the inherited ACEs removed.
//!
//! A failure to secure the directory is a hard failure. There is no fallback to
//! the user profile or `%TEMP%`: a second storage location is a second trust
//! boundary that nobody remembers in six months, and the keys are exactly the
//! thing that must not end up in one.

use std::path::Path;

use s3drive_credentials::Scope;

use crate::error::InstallerError;
use crate::install::Context;
use crate::report::{Report, State};
use crate::secret;

/// `NT AUTHORITY\SYSTEM`, as a security identifier. A SID rather than a name:
/// Windows localises the name ("NT AUTHORITY\SYSTEM" is "NT AUTHORITY\СИСТЕМА"
/// on a Russian build), and an owner check that only works in English is a check
/// that quietly renames itself into a bypass.
pub const SYSTEM: &str = "S-1-5-18";

/// `BUILTIN\Administrators`, as a security identifier.
pub const ADMINISTRATORS: &str = "S-1-5-32-544";

/// Who owns a directory, and which account this process is.
///
/// A trait because the real answer needs Win32 and a test cannot create a
/// directory owned by somebody else without a second account on the machine.
pub trait Ownership: Send + Sync {
    /// The owner of `path`, as a SID string (`S-1-5-21-…`).
    fn owner(&self, path: &Path) -> Result<String, String>;

    /// This process's user, as a SID string. Empty when it cannot be read, which
    /// only ever makes [`adopt`] more careful.
    fn current_account(&self) -> String;
}

/// The real thing, through `GetNamedSecurityInfoW` and the process token.
#[cfg(windows)]
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemOwnership;

#[cfg(windows)]
impl Ownership for SystemOwnership {
    fn owner(&self, path: &Path) -> Result<String, String> {
        owner_sid(path)
    }

    fn current_account(&self) -> String {
        current_user_sid().unwrap_or_default()
    }
}

/// Off Windows there is no ProgramData and no DPAPI, so the answer is "cannot
/// say" rather than a guess that would pass the check.
#[cfg(not(windows))]
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemOwnership;

#[cfg(not(windows))]
impl Ownership for SystemOwnership {
    fn owner(&self, _path: &Path) -> Result<String, String> {
        Err("this platform has no file owners to read".to_owned())
    }

    fn current_account(&self) -> String {
        String::new()
    }
}

/// Create the data directory, prove we control it, and lock it down.
///
/// Returns after every directory the install uses is restricted; the report says
/// which ones, because "the directory" is not a fact a person can check.
pub fn adopt(ctx: &Context, scope: Scope, report: &mut Report) -> Result<(), InstallerError> {
    let layout = &ctx.layout;
    let data_dir = layout.data_dir().to_path_buf();
    let owner = if data_dir.is_dir() {
        Some(check_owner(ctx, &data_dir)?)
    } else {
        None
    };
    // everything below is ours now: the directory either did not exist or we
    // just proved we are allowed to shape it
    layout.create_dirs()?;
    let dirs = [data_dir.clone(), layout.bin_dir(), layout.credentials_dir()];
    for dir in &dirs {
        restrict(ctx, dir, scope)?;
    }
    report.push(
        State::Done,
        "data directory",
        format!(
            "{} {}; SYSTEM and Administrators only{} can read or write it ({})",
            data_dir.display(),
            if owner.is_some() {
                "was already there"
            } else {
                "created"
            },
            match scope {
                Scope::CurrentUser => " and the user who mounts",
                Scope::LocalMachine => "",
            },
            dirs.iter()
                .map(|dir| dir.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    );
    Ok(())
}

/// Refuse a directory owned by an account that is not us and not an
/// administrator group.
fn check_owner(ctx: &Context, dir: &Path) -> Result<String, InstallerError> {
    let owner = ctx
        .ownership
        .owner(dir)
        .map_err(|detail| InstallerError::DataDirectory {
            path: dir.to_path_buf(),
            detail: format!("its owner could not be read: {detail}"),
        })?;
    let me = ctx.ownership.current_account();
    let mine = is_administrator(&owner) || (!me.is_empty() && owner.eq_ignore_ascii_case(&me));
    if mine {
        return Ok(owner);
    }
    Err(InstallerError::DataDirectorySquatted {
        path: dir.to_path_buf(),
        owner,
    })
}

fn is_administrator(sid: &str) -> bool {
    sid.eq_ignore_ascii_case(SYSTEM) || sid.eq_ignore_ascii_case(ADMINISTRATORS)
}

/// `icacls` arguments that leave only SYSTEM, Administrators -- and the calling
/// user in logon-task mode -- able to touch anything in a directory, now or
/// later. `(OI)(CI)` is what makes it a rule for the directory's contents
/// instead of a rule for the directory entry.
///
/// Pure, so the quoting can be asserted without a file system.
pub fn dir_acl_args(path: &Path, scope: Scope, user: Option<&str>) -> Vec<String> {
    let mut args = vec![
        path.display().to_string(),
        "/inheritance:r".to_owned(),
        "/grant:r".to_owned(),
        "\"NT AUTHORITY\\SYSTEM:(OI)(CI)F\"".to_owned(),
        "\"BUILTIN\\Administrators:(OI)(CI)F\"".to_owned(),
    ];
    if scope == Scope::CurrentUser
        && let Some(user) = user.filter(|user| !user.trim().is_empty())
    {
        args.push(format!("\"{user}:(OI)(CI)F\""));
    }
    args
}

fn restrict(ctx: &Context, dir: &Path, scope: Scope) -> Result<(), InstallerError> {
    let user = match scope {
        Scope::CurrentUser => secret::current_user(),
        Scope::LocalMachine => None,
    };
    let args = dir_acl_args(dir, scope, user.as_deref());
    let output =
        ctx.runner
            .run("icacls.exe", &args)
            .map_err(|source| InstallerError::DataDirectory {
                path: dir.to_path_buf(),
                detail: source.to_string(),
            })?;
    if output.success {
        return Ok(());
    }
    Err(InstallerError::DataDirectory {
        path: dir.to_path_buf(),
        detail: secret::describe(&output),
    })
}

/// The owner of `path` as a SID string.
#[cfg(windows)]
fn owner_sid(path: &Path) -> Result<String, String> {
    #![allow(unsafe_code)]

    use windows::Win32::Foundation::{ERROR_SUCCESS, HLOCAL, LocalFree};
    use windows::Win32::Security::Authorization::{
        ConvertSidToStringSidW, GetNamedSecurityInfoW, SE_FILE_OBJECT,
    };
    use windows::Win32::Security::{OWNER_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR, PSID};
    use windows::core::{PCWSTR, PWSTR};

    let wide = wide(path);
    let mut owner = PSID::default();
    let mut descriptor = PSECURITY_DESCRIPTOR::default();

    // SAFETY: `wide` is a live NUL-terminated string, the two out-pointers are
    // live locals, and the descriptor the call hands back is freed below.
    let status = unsafe {
        GetNamedSecurityInfoW(
            PCWSTR(wide.as_ptr()),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION,
            Some(&mut owner),
            None,
            None,
            None,
            &mut descriptor,
        )
    };
    if status != ERROR_SUCCESS {
        return Err(format!("GetNamedSecurityInfoW failed with {}", status.0));
    }
    if owner.0.is_null() {
        if !descriptor.0.is_null() {
            // SAFETY: the descriptor came from the call above and belongs to
            // LocalFree.
            unsafe {
                let _ = LocalFree(Some(HLOCAL(descriptor.0)));
            }
        }
        return Err("the directory has no owner".to_owned());
    }

    let mut text = PWSTR::null();
    // SAFETY: `owner` points into the descriptor, which is still allocated here,
    // and ConvertSidToStringSidW only reads it.
    let converted = unsafe { ConvertSidToStringSidW(owner, &mut text) };
    if !descriptor.0.is_null() {
        // SAFETY: the descriptor came from the call above and belongs to
        // LocalFree; the SID has been printed by now, so nothing points into it.
        unsafe {
            let _ = LocalFree(Some(HLOCAL(descriptor.0)));
        }
    }
    if converted.is_err() || text.is_null() {
        return Err("the owner SID could not be printed".to_owned());
    }
    // SAFETY: ConvertSidToStringSidW returns a NUL-terminated buffer allocated
    // by LocalAlloc, so it is ours to read and to free.
    Ok(unsafe { read_and_free(text) })
}

/// Copy a `LocalAlloc`ed NUL-terminated UTF-16 string out and free it.
///
/// # Safety
///
/// `text` must point at a NUL-terminated UTF-16 buffer allocated by
/// `LocalAlloc` that nothing else holds.
#[cfg(windows)]
unsafe fn read_and_free(text: windows::core::PWSTR) -> String {
    #![allow(unsafe_code)]

    use windows::Win32::Foundation::{HLOCAL, LocalFree};

    let mut len = 0usize;
    // SAFETY: the caller guarantees a terminated buffer.
    unsafe {
        while *text.0.add(len) != 0 {
            len += 1;
        }
    }
    // SAFETY: the caller guarantees `len` readable units from the same buffer.
    let sid = String::from_utf16_lossy(unsafe { std::slice::from_raw_parts(text.0, len) });
    // SAFETY: the buffer came from LocalAlloc, so it belongs to LocalFree.
    unsafe {
        let _ = LocalFree(Some(HLOCAL(text.0.cast())));
    }
    sid
}

/// The SID of the account this process runs as.
#[cfg(windows)]
fn current_user_sid() -> Result<String, String> {
    #![allow(unsafe_code)]

    use windows::Win32::Foundation::CloseHandle;
    use windows::Win32::Security::Authorization::ConvertSidToStringSidW;
    use windows::Win32::Security::{GetTokenInformation, TOKEN_QUERY, TOKEN_USER, TokenUser};
    use windows::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};
    use windows::core::PWSTR;

    let mut token = windows::Win32::Foundation::HANDLE::default();
    // SAFETY: the pseudo-handle needs no closing, the out-pointer is a live
    // local, and the token is closed before returning either way.
    unsafe {
        OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token)
            .map_err(|error| error.to_string())?;
    }
    let mut needed = 0u32;
    // SAFETY: a size probe with a null buffer is the documented way to ask how
    // much room TOKEN_USER needs.
    let _ = unsafe { GetTokenInformation(token, TokenUser, None, 0, &mut needed) };
    if needed == 0 {
        // SAFETY: the token was opened above.
        unsafe {
            let _ = CloseHandle(token);
        }
        return Err("the process token holds no user".to_owned());
    }
    let mut buffer = vec![0u8; needed as usize];
    // SAFETY: `buffer` is `needed` bytes, which is what the probe asked for.
    let read = unsafe {
        GetTokenInformation(
            token,
            TokenUser,
            Some(buffer.as_mut_ptr().cast()),
            needed,
            &mut needed,
        )
    };
    // SAFETY: the token was opened above and is not used again.
    unsafe {
        let _ = CloseHandle(token);
    }
    read.map_err(|error| error.to_string())?;

    // SAFETY: a successful TokenUser query filled the buffer with a TOKEN_USER
    // whose Sid points inside it; the buffer outlives the SID.
    let sid = unsafe { (*buffer.as_ptr().cast::<TOKEN_USER>()).User.Sid };
    if sid.0.is_null() {
        return Err("the process token holds no user".to_owned());
    }
    let mut text = PWSTR::null();
    // SAFETY: `sid` is live (it points into `buffer`).
    let converted = unsafe { ConvertSidToStringSidW(sid, &mut text) };
    if converted.is_err() || text.is_null() {
        return Err("the user SID could not be printed".to_owned());
    }
    // SAFETY: the returned string is NUL-terminated and LocalAlloc'ed.
    Ok(unsafe { read_and_free(text) })
}

#[cfg(windows)]
fn wide(path: &Path) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt as _;

    path.as_os_str().encode_wide().chain([0]).collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::testkit::{FakeHost, context, squatting_ownership, temp_layout};
    use std::sync::Arc;

    #[test]
    fn a_directory_acl_inherits_instead_of_applying_to_the_entry_alone() {
        let args = dir_acl_args(
            Path::new("C:/ProgramData/S3Drive"),
            Scope::LocalMachine,
            Some("PC\\alice"),
        );
        assert_eq!(
            args,
            vec![
                "C:/ProgramData/S3Drive".to_owned(),
                "/inheritance:r".to_owned(),
                "/grant:r".to_owned(),
                "\"NT AUTHORITY\\SYSTEM:(OI)(CI)F\"".to_owned(),
                "\"BUILTIN\\Administrators:(OI)(CI)F\"".to_owned(),
            ],
            "a directory without (OI)(CI) leaves its contents open"
        );
        let with_user = dir_acl_args(Path::new("C:/x"), Scope::CurrentUser, Some("PC\\alice"));
        assert_eq!(with_user.last().unwrap(), "\"PC\\alice:(OI)(CI)F\"");
    }

    #[test]
    fn a_fresh_directory_is_created_and_restricted() {
        let (dir, _layout, source) = temp_layout("datadir-fresh");
        // a data directory that nothing has created yet, which is the first
        // install: the owner check has nothing to check and the ACL is ours to
        // choose
        let layout = crate::layout::Layout::rooted(dir.join("S3Drive"));
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let mut report = Report::default();
        adopt(&ctx, Scope::LocalMachine, &mut report).unwrap();
        assert!(layout.credentials_dir().is_dir(), "created before any key");
        // the data directory and each subdirectory were restricted, not the
        // files inside them
        let dirs: Vec<String> = host
            .calls()
            .into_iter()
            .filter(|(program, _)| program == "icacls.exe")
            .map(|(_, args)| args[0].clone())
            .collect();
        for expected in [
            layout.data_dir().to_path_buf(),
            layout.bin_dir(),
            layout.credentials_dir(),
        ] {
            assert!(
                dirs.iter()
                    .any(|dir| dir == &expected.display().to_string()),
                "{} was not restricted: {dirs:?}",
                expected.display()
            );
        }
        let text = report.render();
        assert!(text.contains("created"), "{text}");
        assert!(text.contains("SYSTEM"), "{text}");
    }

    #[test]
    fn a_directory_created_by_another_account_is_refused_with_its_owner() {
        let (_dir, layout, source) = temp_layout("datadir-squatted");
        let host = Arc::new(FakeHost::new());
        let mut ctx = context(&layout, &source, &host, true);
        ctx.ownership = squatting_ownership("S-1-5-21-11-22-33-1001");
        let mut report = Report::default();
        let error = adopt(&ctx, Scope::CurrentUser, &mut report).unwrap_err();
        let text = error.to_string();
        assert!(
            matches!(&error, InstallerError::DataDirectorySquatted { owner, .. }
                if owner == "S-1-5-21-11-22-33-1001"),
            "{error:?}"
        );
        assert!(text.contains("S-1-5-21-11-22-33-1001"), "{text}");
        assert!(text.contains("setowner"), "{text}");
        assert!(text.contains("elevated"), "{text}");
        // nothing was touched: a squatted directory is refused before any ACL
        assert!(
            host.calls()
                .iter()
                .all(|(program, _)| program != "icacls.exe"),
            "{:?}",
            host.verbs()
        );
        assert!(report.lines().is_empty());
    }

    #[test]
    fn our_own_directory_is_adopted_on_a_second_run() {
        let (_dir, layout, source) = temp_layout("datadir-ours");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let mut report = Report::default();
        adopt(&ctx, Scope::LocalMachine, &mut report).unwrap();
        adopt(&ctx, Scope::LocalMachine, &mut report).unwrap();
        let text = report.render();
        assert!(text.contains("was already there"), "{text}");
        assert_eq!(
            report
                .lines()
                .iter()
                .filter(|line| line.name == "data directory")
                .count(),
            2,
            "{text}"
        );
    }

    /// C3: a directory that cannot be restricted stops the install. There is no
    /// second place to put the keys, so there is nothing to fall back to.
    #[test]
    fn an_unsecured_directory_is_a_hard_failure() {
        let (_dir, layout, source) = temp_layout("datadir-icacls-fails");
        let mut host = FakeHost::new();
        host.fail_acl = true;
        let host = Arc::new(host);
        let ctx = context(&layout, &source, &host, false);
        let mut report = Report::default();
        let error = adopt(&ctx, Scope::CurrentUser, &mut report).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("elevated"), "{text}");
        assert!(text.contains("Access is denied"), "{text}");
        assert!(report.lines().is_empty(), "{}", report.render());
    }

    /// The real probe, on a real directory: this machine's temp folder belongs
    /// to the account running the tests, so the answer has to be a SID string.
    #[cfg(windows)]
    #[test]
    fn the_real_owner_of_a_directory_can_be_read() {
        let dir = s3drive_testkit::TestDir::new("datadir-owner");
        let ownership = SystemOwnership;
        let owner = ownership.owner(&dir).expect("the owner is readable");
        assert!(owner.starts_with("S-1-"), "{owner}");
        let me = ownership.current_account();
        assert!(me.starts_with("S-1-"), "{me}");
    }
}
