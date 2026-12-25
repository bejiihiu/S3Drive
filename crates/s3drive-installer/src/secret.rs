//! S3 keys on disk: the installer's side of the shared key file.
//!
//! The blob format and the DPAPI calls live in `s3drive-credentials`, because
//! `s3drive mount` has to read exactly what this writes. What stays here is
//! what only an install does: write the file atomically into the data
//! directory and cut its ACL down to SYSTEM, Administrators and -- in
//! logon-task mode -- the user whose session does the mounting.
//!
//! Two shapes, one per identity and never one file with a map: the single
//! mount's `credentials.dpapi`, and, for a pool, `credentials\<member>.dpapi`
//! per member. The second is what [`write_members`] writes and
//! [`read_member`] checks.
//!
//! Scope follows the autostart mode: the service runs as LocalSystem, which
//! cannot open a `CurrentUser` blob, so a service install uses the machine
//! scope (still DPAPI, still bound to this machine). A per-user install uses
//! the user scope, where the blob is bound to that user's profile.

use std::path::{Path, PathBuf};

use s3drive_service::{CommandOutput, CommandRunner};

use crate::error::InstallerError;
use crate::fsutil;
use crate::layout::Layout;
use crate::plan::{AutostartMode, Credentials};

pub use s3drive_credentials::Scope;

/// The keys of one pool member, and what its sealed file is bound to.
///
/// A pool has one of these per member and therefore one sealed file per member.
/// Never one file holding a map: one leaked backup would be every provider's
/// keys at once, and the ACL of a single file cannot be different for one
/// member than for the rest.
#[derive(Clone, PartialEq, Eq)]
pub struct MemberCredentials {
    pub member: String,
    pub endpoint: String,
    pub keys: Credentials,
}

impl MemberCredentials {
    pub fn new(member: impl Into<String>, endpoint: impl Into<String>, keys: Credentials) -> Self {
        Self {
            member: member.into(),
            endpoint: endpoint.into(),
            keys,
        }
    }
}

impl std::fmt::Debug for MemberCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // the endpoint is not a secret and the member id is its name; the keys
        // are, and `Keys`'s own Debug is the thing that redacts them
        f.debug_struct("MemberCredentials")
            .field("member", &self.member)
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

/// Which scope a blob gets for a given autostart mode.
pub const fn scope_for(mode: AutostartMode) -> Scope {
    match mode {
        AutostartMode::Service => Scope::LocalMachine,
        AutostartMode::LogonTask | AutostartMode::None => Scope::CurrentUser,
    }
}

/// Write the keys encrypted and lock the file down. Idempotent: the file is
/// replaced whole, and the ACL is re-applied each time.
pub fn write(
    layout: &Layout,
    credentials: &Credentials,
    scope: Scope,
    runner: &dyn CommandRunner,
) -> Result<(), InstallerError> {
    let blob = s3drive_credentials::encrypt(credentials, scope)?;
    let path = layout.credentials();
    fsutil::write_atomic(&path, &blob)?;
    apply_acl(&path, scope, runner)
}

/// Read the keys back. A missing file is `NotInstalled`; a file that will not
/// decrypt is `Credentials`, because the usual cause is "installed by another
/// user" or "copied from another machine".
pub fn read(layout: &Layout) -> Result<Credentials, InstallerError> {
    let path = layout.credentials();
    s3drive_credentials::read_file(&path).map_err(|error| match error {
        s3drive_credentials::CredentialsError::Missing { .. } => InstallerError::Credentials {
            message: format!(
                "{} is missing; run `s3drive setup reconfigure` to store the keys again",
                path.display()
            ),
        },
        other => InstallerError::from(other),
    })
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

/// Seal one file per member, named after the member id, each with the same file
/// ACL the single mount's key file gets.
///
/// Returns the paths that were written, so the report can name them instead of
/// saying "the credentials". A member whose id is not a legal file name is
/// refused by the credentials crate before anything is written.
pub fn write_members(
    layout: &Layout,
    members: &[MemberCredentials],
    scope: Scope,
    runner: &dyn CommandRunner,
) -> Result<Vec<PathBuf>, InstallerError> {
    let mut written = Vec::with_capacity(members.len());
    for member in members {
        let blob = s3drive_credentials::encrypt_for_member(
            &member.keys,
            &member.member,
            &member.endpoint,
            scope,
        )?;
        let path = layout.member_credentials(&member.member)?;
        fsutil::write_atomic(&path, &blob)?;
        apply_acl(&path, scope, runner)?;
        written.push(path);
    }
    Ok(written)
}

/// One member's keys, checked against the member and endpoint the document
/// names.
///
/// The two refusals this can produce are the point: a file that belongs to
/// another member, and a file whose endpoint is no longer the one in the
/// document. Both are `Credentials` here, with the reader's own sentence
/// attached.
pub fn read_member(
    layout: &Layout,
    member: &str,
    endpoint: &str,
) -> Result<Credentials, InstallerError> {
    let path = layout.member_credentials(member)?;
    s3drive_credentials::read_member_file(&path, member, endpoint).map_err(|error| match error {
        s3drive_credentials::CredentialsError::Missing { .. } => InstallerError::Credentials {
            message: format!(
                "member {member} has no sealed credentials at {}; run `s3drive setup \
                 reconfigure` (or `pool member add` again) to store them",
                path.display()
            ),
        },
        other => InstallerError::from(other),
    })
}

/// Remove one member's sealed file. Missing counts as success.
pub fn remove_member(layout: &Layout, member: &str) -> Result<bool, InstallerError> {
    let path = layout.member_credentials(member)?;
    if !path.exists() {
        return Ok(false);
    }
    std::fs::remove_file(&path).map_err(|e| InstallerError::io("could not remove", &path, e))?;
    Ok(true)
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

/// `describe` is shared with the directory ACL code, which reports a refusal the
/// same way: the command's own sentence when it has one, the exit code
/// otherwise.
pub(crate) fn describe(output: &CommandOutput) -> String {
    let stderr = output.stderr.trim();
    if stderr.is_empty() {
        format!("exit code {:?}", output.exit_code)
    } else {
        stderr.to_owned()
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
    fn the_scope_follows_the_autostart_mode() {
        assert_eq!(scope_for(AutostartMode::Service), Scope::LocalMachine);
        assert_eq!(scope_for(AutostartMode::LogonTask), Scope::CurrentUser);
        // nobody mounts at boot, but whoever runs the mount is the user
        assert_eq!(scope_for(AutostartMode::None), Scope::CurrentUser);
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

    /// The blob this writes is the blob the mount path decrypts: both sides go
    /// through `s3drive-credentials`, and this is the cross-crate proof of it.
    #[cfg(windows)]
    #[test]
    fn what_the_installer_writes_the_shared_reader_opens() {
        let dir = std::env::temp_dir().join("s3drive-installer-shared-blob");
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
        assert_eq!(
            s3drive_credentials::read_file(&layout.credentials()).unwrap(),
            credentials
        );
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

    fn member(name: &str, endpoint: &str, access: &str, secret: &str) -> MemberCredentials {
        MemberCredentials::new(name, endpoint, Credentials::new(access, secret))
    }

    /// C1 on the installer side: one sealed file per member, named after the
    /// member, never one file holding a map of every provider's keys.
    #[cfg(windows)]
    #[test]
    fn one_sealed_file_per_member() {
        let dir = s3drive_testkit::TestDir::new("installer-members");
        let layout = Layout::rooted(&dir);
        layout.create_dirs().unwrap();
        let members = [
            member(
                "aws-primary",
                "https://s3.example",
                "AKIAAWSKEY",
                "aws-secret-value",
            ),
            member(
                "r2-secondary",
                "https://r2.example",
                "AKIAR2KEY",
                "r2-secret-value",
            ),
        ];

        let written = write_members(&layout, &members, Scope::CurrentUser, &ok_runner()).unwrap();
        assert_eq!(written.len(), members.len());
        assert_eq!(
            written[0],
            layout.member_credentials("aws-primary").unwrap(),
            "the name comes from the member id"
        );
        assert!(
            !layout.credentials().exists(),
            "a pool install must not also write one file with every member's keys"
        );
        for member in &members {
            assert_eq!(
                read_member(&layout, &member.member, &member.endpoint).unwrap(),
                member.keys
            );
            let bytes = std::fs::read(layout.member_credentials(&member.member).unwrap()).unwrap();
            for needle in [
                member.keys.access_key().as_bytes(),
                member.keys.secret_key().as_bytes(),
            ] {
                assert!(
                    !bytes.windows(needle.len()).any(|window| window == needle),
                    "{} is readable on disk",
                    String::from_utf8_lossy(needle)
                );
            }
        }
    }

    #[cfg(windows)]
    #[test]
    fn a_member_blob_on_another_members_path_names_both() {
        let dir = s3drive_testkit::TestDir::new("installer-member-copy");
        let layout = Layout::rooted(&dir);
        layout.create_dirs().unwrap();
        let members = [
            member(
                "aws-primary",
                "https://s3.example",
                "AKIAAWSKEY",
                "aws-secret-value",
            ),
            member(
                "r2-secondary",
                "https://r2.example",
                "AKIAR2KEY",
                "r2-secret-value",
            ),
        ];
        write_members(&layout, &members, Scope::LocalMachine, &ok_runner()).unwrap();
        // the attack: move one member's file onto another member's name
        let stolen = std::fs::read(layout.member_credentials("aws-primary").unwrap()).unwrap();
        std::fs::write(layout.member_credentials("r2-secondary").unwrap(), &stolen).unwrap();

        let error = read_member(&layout, "r2-secondary", "https://r2.example").unwrap_err();
        let text = error.to_string();
        assert!(text.contains("aws-primary"), "{text}");
        assert!(text.contains("r2-secondary"), "{text}");
        assert!(!text.contains("aws-secret-value"), "{text}");
    }

    #[cfg(windows)]
    #[test]
    fn a_changed_endpoint_is_refused_for_that_member() {
        let dir = s3drive_testkit::TestDir::new("installer-member-endpoint");
        let layout = Layout::rooted(&dir);
        layout.create_dirs().unwrap();
        let members = [member(
            "aws-primary",
            "https://s3.example",
            "AKIAAWSKEY",
            "aws-secret-value",
        )];
        write_members(&layout, &members, Scope::LocalMachine, &ok_runner()).unwrap();

        let error = read_member(&layout, "aws-primary", "https://attacker.example").unwrap_err();
        let text = error.to_string();
        assert!(text.contains("endpoint changed"), "{text}");
        assert!(!text.contains("aws-secret-value"), "{text}");
    }

    #[test]
    fn a_missing_member_file_says_how_to_fix_it() {
        let dir = s3drive_testkit::TestDir::new("installer-member-missing");
        let layout = Layout::rooted(&dir);
        let error = read_member(&layout, "aws-primary", "https://s3.example").unwrap_err();
        let text = error.to_string();
        assert!(text.contains("aws-primary"), "{text}");
        assert!(text.contains("s3drive setup reconfigure"), "{text}");
    }

    #[test]
    fn a_member_id_that_cannot_be_a_file_name_is_refused_before_a_write() {
        let dir = s3drive_testkit::TestDir::new("installer-member-bad-id");
        let layout = Layout::rooted(&dir);
        layout.create_dirs().unwrap();
        for bad in ["con", "../aws", "AWS"] {
            let members = [member(bad, "https://s3.example", "AKIA", "secret")];
            let error =
                write_members(&layout, &members, Scope::CurrentUser, &ok_runner()).unwrap_err();
            assert!(
                matches!(error, InstallerError::KeyFile(_)),
                "{bad}: {error:?}"
            );
            assert!(
                std::fs::read_dir(layout.credentials_dir())
                    .unwrap()
                    .next()
                    .is_none(),
                "{bad} wrote a file"
            );
        }
    }
}
