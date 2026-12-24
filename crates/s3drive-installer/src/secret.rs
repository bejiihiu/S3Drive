//! S3 keys on disk: DPAPI-encrypted, in their own file, with a tight ACL.
//!
//! The TOML document is shown, edited and printed by tools that have no reason
//! to see a secret, so the keys never go in there. They live in
//! `credentials.dpapi` next to the config, encrypted with DPAPI so the blob is
//! useless on another machine or to another account, and the file ACL is cut
//! down to SYSTEM, Administrators and -- in logon-task mode -- the user whose
//! session does the mounting.
//!
//! Scope follows the autostart mode: the service runs as LocalSystem, which
//! cannot open a `CurrentUser` blob, so a service install uses the machine
//! scope (still DPAPI, still bound to this machine). A per-user install uses
//! the user scope, where the blob is bound to that user's profile.

use std::path::Path;

use s3drive_service::{CommandOutput, CommandRunner};

use crate::error::InstallerError;
use crate::fsutil;
use crate::layout::Layout;
use crate::plan::{AutostartMode, Credentials};

/// Which DPAPI scope a blob is bound to. Mirrors the autostart mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    /// Only the account that wrote it can decrypt it.
    CurrentUser,
    /// Any account on this machine can decrypt it, so the ACL is the only gate.
    LocalMachine,
}

impl Scope {
    pub const fn for_autostart(mode: AutostartMode) -> Self {
        match mode {
            AutostartMode::Service => Self::LocalMachine,
            AutostartMode::LogonTask => Self::CurrentUser,
        }
    }

    const fn protect_flag(self) -> u32 {
        match self {
            Self::CurrentUser => 0,
            Self::LocalMachine => CRYPTPROTECT_LOCAL_MACHINE,
        }
    }
}

const CRYPTPROTECT_LOCAL_MACHINE: u32 = 4;
const CRYPTPROTECT_UI_FORBIDDEN: u32 = 1;

/// Write the keys encrypted and lock the file down. Idempotent: the file is
/// replaced whole, and the ACL is re-applied each time.
pub fn write(
    layout: &Layout,
    credentials: &Credentials,
    scope: Scope,
    runner: &dyn CommandRunner,
) -> Result<(), InstallerError> {
    credentials.validate()?;
    let payload = payload_of(credentials);
    let blob = protect(&payload, scope)?;
    let path = layout.credentials();
    fsutil::write_atomic(&path, &blob)?;
    apply_acl(&path, scope, runner)
}

/// Read the keys back. A missing file is `NotInstalled`; a file that will not
/// decrypt is `Credentials`, because the usual cause is "installed by another
/// user" or "copied from another machine".
pub fn read(layout: &Layout) -> Result<Credentials, InstallerError> {
    let path = layout.credentials();
    if !path.is_file() {
        return Err(InstallerError::Credentials {
            message: format!(
                "{} is missing; run `s3drive setup reconfigure` to store the keys again",
                path.display()
            ),
        });
    }
    let blob = std::fs::read(&path).map_err(|e| InstallerError::io("could not read", &path, e))?;
    let plain = unprotect(&blob)?;
    let text = String::from_utf8(plain).map_err(|_| InstallerError::Credentials {
        message: "the decrypted blob is not text".to_owned(),
    })?;
    from_payload(&text)
}

/// Remove the key file. Missing counts as success (the desired end state
/// already holds).
pub fn remove(layout: &Layout) -> Result<bool, InstallerError> {
    let path = layout.credentials();
    if !path.exists() {
        return Ok(false);
    }
    std::fs::remove_file(&path).map_err(|e| InstallerError::io("could not remove", &path, e))?;
    Ok(true)
}

/// One line per value, so the opaque blob needs no format crate.
fn payload_of(credentials: &Credentials) -> Vec<u8> {
    format!(
        "{}\n{}\n",
        credentials.access_key(),
        credentials.secret_key()
    )
    .into_bytes()
}

fn from_payload(text: &str) -> Result<Credentials, InstallerError> {
    let mut lines = text.lines();
    let (Some(access), Some(secret)) = (lines.next(), lines.next()) else {
        return Err(InstallerError::Credentials {
            message: "the decrypted blob does not hold an access key and a secret".to_owned(),
        });
    };
    Ok(Credentials::new(access, secret))
}

/// `icacls` arguments that leave only SYSTEM, Administrators -- and the calling
/// user in logon-task mode -- able to read the file. Pure, so the quoting can
/// be asserted without a file.
pub fn acl_args(path: &Path, scope: Scope, user: Option<&str>) -> Vec<String> {
    let mut args = vec![
        path.display().to_string(),
        "/inheritance:r".to_owned(),
        "/grant:r".to_owned(),
        "\"NT AUTHORITY\\SYSTEM:(F)\"".to_owned(),
        "\"BUILTIN\\Administrators:(F)\"".to_owned(),
    ];
    if scope == Scope::CurrentUser
        && let Some(user) = user.filter(|user| !user.trim().is_empty())
    {
        args.push(format!("\"{user}:(F)\""));
    }
    args
}

/// The account name to grant in logon-task mode: `DOMAIN\user` when the domain
/// is known, the bare user name otherwise.
pub fn current_user() -> Option<String> {
    let user = std::env::var("USERNAME").ok()?;
    if user.trim().is_empty() {
        return None;
    }
    match std::env::var("USERDOMAIN") {
        Ok(domain) if !domain.trim().is_empty() => Some(format!("{domain}\\{user}")),
        _ => Some(user),
    }
}

fn apply_acl(path: &Path, scope: Scope, runner: &dyn CommandRunner) -> Result<(), InstallerError> {
    let user = match scope {
        Scope::CurrentUser => current_user(),
        Scope::LocalMachine => None,
    };
    let args = acl_args(path, scope, user.as_deref());
    let output = runner
        .run("icacls.exe", &args)
        .map_err(|source| InstallerError::Credentials {
            message: format!("could not set the credentials file ACL: {source}"),
        })?;
    if output.success {
        return Ok(());
    }
    Err(InstallerError::Credentials {
        message: format!(
            "icacls could not restrict {}: {}",
            path.display(),
            describe(&output)
        ),
    })
}

fn describe(output: &CommandOutput) -> String {
    let stderr = output.stderr.trim();
    if stderr.is_empty() {
        format!("exit code {:?}", output.exit_code)
    } else {
        stderr.to_owned()
    }
}

#[cfg(windows)]
fn protect(plain: &[u8], scope: Scope) -> Result<Vec<u8>, InstallerError> {
    blob_call(
        plain,
        scope.protect_flag() | CRYPTPROTECT_UI_FORBIDDEN,
        true,
    )
}

#[cfg(windows)]
fn unprotect(blob: &[u8]) -> Result<Vec<u8>, InstallerError> {
    // the scope is recorded inside the blob; only the UI flag matters here
    blob_call(blob, CRYPTPROTECT_UI_FORBIDDEN, false)
}

/// One `CryptProtectData`/`CryptUnprotectData` call. `input` stays borrowed for
/// the whole call; DPAPI hands back a `LocalAlloc`ed buffer that has to be
/// freed with `LocalFree` after copying it out.
#[cfg(windows)]
fn blob_call(input: &[u8], flags: u32, encrypt: bool) -> Result<Vec<u8>, InstallerError> {
    #![allow(unsafe_code)]

    use windows::Win32::Foundation::{HLOCAL, LocalFree};
    use windows::Win32::Security::Cryptography::{
        CRYPT_INTEGER_BLOB, CryptProtectData, CryptUnprotectData,
    };
    use windows::core::PCWSTR;

    let in_blob = CRYPT_INTEGER_BLOB {
        cbData: u32::try_from(input.len()).map_err(|_| InstallerError::Credentials {
            message: "the credential blob is larger than DPAPI accepts".to_owned(),
        })?,
        pbData: input.as_ptr().cast_mut(),
    };
    let mut out = CRYPT_INTEGER_BLOB::default();

    // SAFETY: both blobs point at live buffers for the duration of the call and
    // DPAPI only writes the out-parameters it is given.
    let result = unsafe {
        if encrypt {
            CryptProtectData(&in_blob, PCWSTR::null(), None, None, None, flags, &mut out)
        } else {
            CryptUnprotectData(&in_blob, None, None, None, None, flags, &mut out)
        }
    };
    result.map_err(|source| InstallerError::Credentials {
        message: if encrypt {
            format!("DPAPI could not encrypt the keys: {source}")
        } else {
            format!(
                "DPAPI could not decrypt the keys ({source}); they were written by another \
                 account or on another machine"
            )
        },
    })?;

    if out.pbData.is_null() {
        return Err(InstallerError::Credentials {
            message: "DPAPI returned an empty blob".to_owned(),
        });
    }
    // SAFETY: DPAPI guarantees a readable buffer of cbData bytes.
    let bytes = unsafe { std::slice::from_raw_parts(out.pbData, out.cbData as usize) }.to_vec();
    // SAFETY: the buffer came from DPAPI's LocalAlloc, so it belongs to LocalFree.
    unsafe {
        let _ = LocalFree(Some(HLOCAL(out.pbData.cast())));
    }
    Ok(bytes)
}

#[cfg(not(windows))]
fn protect(_plain: &[u8], _scope: Scope) -> Result<Vec<u8>, InstallerError> {
    Err(no_dpapi())
}

#[cfg(not(windows))]
fn unprotect(_blob: &[u8]) -> Result<Vec<u8>, InstallerError> {
    Err(no_dpapi())
}

#[cfg(not(windows))]
fn no_dpapi() -> InstallerError {
    InstallerError::Credentials {
        message: "DPAPI is a Windows API; credentials cannot be stored on this platform".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_service::ServiceError;

    struct Recording {
        reply: CommandOutput,
    }

    impl CommandRunner for Recording {
        fn run(&self, program: &str, raw_args: &[String]) -> Result<CommandOutput, ServiceError> {
            assert_eq!(program, "icacls.exe");
            assert!(!raw_args.is_empty());
            Ok(self.reply.clone())
        }
    }

    fn ok_runner() -> Recording {
        Recording {
            reply: CommandOutput {
                success: true,
                exit_code: Some(0),
                stdout: "processed".to_owned(),
                stderr: String::new(),
            },
        }
    }

    #[test]
    fn service_scope_grants_only_system_and_administrators() {
        let args = acl_args(
            Path::new("C:/ProgramData/S3Drive/credentials.dpapi"),
            Scope::LocalMachine,
            Some("PC\\alice"),
        );
        assert_eq!(
            args,
            vec![
                "C:/ProgramData/S3Drive/credentials.dpapi".to_owned(),
                "/inheritance:r".to_owned(),
                "/grant:r".to_owned(),
                "\"NT AUTHORITY\\SYSTEM:(F)\"".to_owned(),
                "\"BUILTIN\\Administrators:(F)\"".to_owned(),
            ]
        );
    }

    #[test]
    fn user_scope_also_grants_the_calling_user() {
        let args = acl_args(
            Path::new("C:/x/credentials.dpapi"),
            Scope::CurrentUser,
            Some("PC\\alice"),
        );
        assert_eq!(args.last().unwrap(), "\"PC\\alice:(F)\"");
        let without_user = acl_args(
            Path::new("C:/x/credentials.dpapi"),
            Scope::CurrentUser,
            None,
        );
        assert_eq!(without_user.len(), 5);
    }

    #[test]
    fn the_payload_round_trips_through_its_line_format() {
        let credentials = Credentials::new("AKIAEXAMPLE", "s3cr3t-with/slash+==");
        let payload = String::from_utf8(payload_of(&credentials)).unwrap();
        assert_eq!(from_payload(&payload).unwrap(), credentials);
        assert!(from_payload("only-one-line").is_err());
    }

    #[test]
    fn a_failed_acl_is_reported_without_the_secret() {
        let dir = std::env::temp_dir().join("s3drive-installer-acl-fail");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let layout = Layout::rooted(&dir);
        let runner = Recording {
            reply: CommandOutput {
                success: false,
                exit_code: Some(5),
                stdout: String::new(),
                stderr: "Access is denied.".to_owned(),
            },
        };
        let credentials = Credentials::new("AKIAEXAMPLE", "shhh");
        let error = write(&layout, &credentials, Scope::LocalMachine, &runner).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("Access is denied"), "{text}");
        assert!(!text.contains("shhh"), "{text}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(windows)]
    #[test]
    fn dpapi_round_trips_the_keys() {
        let dir = std::env::temp_dir().join("s3drive-installer-dpapi");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let layout = Layout::rooted(&dir);
        let credentials = Credentials::new("AKIAEXAMPLEKEY", "top-secret-value");

        write(&layout, &credentials, Scope::CurrentUser, &ok_runner()).unwrap();
        let on_disk = std::fs::read(layout.credentials()).unwrap();
        // the file on disk never holds the plain secret
        assert!(
            !on_disk.windows(4).any(|window| window == b"AKIA"),
            "the blob looks like plaintext"
        );
        assert_eq!(read(&layout).unwrap(), credentials);
        assert!(remove(&layout).unwrap());
        assert!(!remove(&layout).unwrap());
        assert!(read(&layout).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(windows)]
    #[test]
    fn a_tampered_blob_is_refused() {
        let dir = std::env::temp_dir().join("s3drive-installer-dpapi-tampered");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let layout = Layout::rooted(&dir);
        write(
            &layout,
            &Credentials::new("AKIAEXAMPLEKEY", "top-secret-value"),
            Scope::LocalMachine,
            &ok_runner(),
        )
        .unwrap();
        let mut blob = std::fs::read(layout.credentials()).unwrap();
        let last = blob.len() - 1;
        blob[last] ^= 0xff;
        std::fs::write(layout.credentials(), &blob).unwrap();
        assert!(read(&layout).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
