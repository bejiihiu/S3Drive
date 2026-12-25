//! The mounts an update has to get out of the way of.
//!
//! `ReplaceFileW` fails while any process runs the installed image, and a
//! mounted volume is one such process. So an apply asks every mount of this
//! session to come down *before* it stops the service, and reports a drive that
//! refused rather than retrying behind the user's back.
//!
//! Two exits from `s3drive unmount --all` count as success here: `0` (every
//! mount that was up came down) and `1` (nothing was mounted anywhere, which is
//! exactly what an update wants — it is the normal answer on a machine where
//! nobody is logged in). Everything else — `4`, the "one mount did not let go"
//! code, or a spawn that failed — is reported as [`UpdateError::MountInUse`].
//!
//! The unmount events are session-local, so this only ever reaches mounts in
//! the session the updater runs in. That limit is documented rather than
//! worked around: a mount in another session makes the swap fail and the
//! rollback reports why.

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::error::UpdateError;

/// The logon task the installer registers. Kept in step with
/// `s3drive_service::MOUNT_TASK_NAME` and the installer's plan; the updater
/// does not depend on either crate just to spell one string.
pub const MOUNT_TASK_NAME: &str = "S3Drive-Mount";

/// How often the bounded wait looks at the unmount child.
const WAIT_STEP: Duration = Duration::from_millis(50);

/// What an update can ask of the mounts on this machine.
pub trait MountControl {
    /// Ask every mount of this session to come down.
    ///
    /// # Errors
    ///
    /// a drive is still mounted, or the command could not be run at all.
    fn unmount_all(&self) -> Result<(), UpdateError>;

    /// Ask the logon task to mount again, when that task exists.
    ///
    /// # Errors
    ///
    /// the scheduler could not be asked. Callers treat this as best effort.
    fn restart_logon_task(&self) -> Result<(), UpdateError>;
}

/// The real thing: the installed binary, and `schtasks.exe`.
pub struct SystemMountControl {
    binary: PathBuf,
    timeout: Duration,
}

impl SystemMountControl {
    /// Drive the installed binary, bounded by the same timeout a service stop
    /// gets.
    #[must_use]
    pub fn new(binary: PathBuf, timeout: Duration) -> Self {
        Self { binary, timeout }
    }
}

impl MountControl for SystemMountControl {
    fn unmount_all(&self) -> Result<(), UpdateError> {
        if !self.binary.is_file() {
            // nothing can be mounted from a binary that is not there
            return Ok(());
        }
        let mut child = Command::new(&self.binary)
            .arg("unmount")
            .arg("--all")
            // the mount's own report is the user's, keep it: it says which
            // drive refused, and the update is about to tell them to close it
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|source| UpdateError::Spawn {
                program: self.binary.display().to_string(),
                source,
            })?;
        match await_exit(&mut child, self.timeout)? {
            Some(0) => Ok(()),
            // "nothing is mounted in this session": the goal holds
            Some(1) => Ok(()),
            Some(code) => Err(UpdateError::MountInUse {
                detail: format!(
                    "`s3drive unmount --all` exited {code}. A drive is still mounted; close the \
                     S3Drive drives and re-run the update"
                ),
            }),
            None => {
                let _ = child.kill();
                let _ = child.wait();
                Err(UpdateError::MountInUse {
                    detail: format!(
                        "`s3drive unmount --all` did not finish within {}s. A drive is still \
                         mounted; close the S3Drive drives and re-run the update",
                        self.timeout.as_secs()
                    ),
                })
            }
        }
    }

    fn restart_logon_task(&self) -> Result<(), UpdateError> {
        // a service-only install has no logon task and no reason to get one
        let query = Command::new("schtasks.exe")
            .args(["/Query", "/TN", MOUNT_TASK_NAME])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map_err(|source| UpdateError::Spawn {
                program: "schtasks.exe".to_owned(),
                source,
            })?;
        if !query.success() {
            return Ok(());
        }
        let run = Command::new("schtasks.exe")
            .args(["/Run", "/TN", MOUNT_TASK_NAME])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map_err(|source| UpdateError::Spawn {
                program: "schtasks.exe".to_owned(),
                source,
            })?;
        if run.success() {
            Ok(())
        } else {
            Err(UpdateError::Service {
                message: format!("the scheduler refused to run the {MOUNT_TASK_NAME} task"),
            })
        }
    }
}

/// Wait for a child, bounded. `None` means it was still running at the deadline.
fn await_exit(child: &mut Child, timeout: Duration) -> Result<Option<i32>, UpdateError> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().map_err(|source| UpdateError::Spawn {
            program: "s3drive unmount --all".to_owned(),
            source,
        })? {
            return Ok(Some(status.code().unwrap_or(-1)));
        }
        if Instant::now() >= deadline {
            return Ok(None);
        }
        std::thread::sleep(WAIT_STEP);
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    /// A missing binary is not a mount: an installation that lost its
    /// executable has nothing running from it.
    #[test]
    fn a_missing_binary_has_nothing_to_unmount() {
        let control = SystemMountControl::new(
            PathBuf::from("C:/no-such-dir/s3drive.exe"),
            Duration::from_millis(10),
        );
        assert!(control.unmount_all().is_ok());
    }

    #[test]
    fn a_child_that_ends_is_read_and_one_that_hangs_is_cut_off() {
        let mut quick = Command::new("cmd.exe")
            .args(["/C", "exit 3"])
            .spawn()
            .unwrap();
        assert_eq!(
            await_exit(&mut quick, Duration::from_secs(10)).unwrap(),
            Some(3)
        );

        // a child that never ends must not hold the update forever
        let mut slow = Command::new("cmd.exe")
            .args(["/C", "ping -n 30 127.0.0.1 > NUL"])
            .spawn()
            .unwrap();
        assert_eq!(
            await_exit(&mut slow, Duration::from_millis(50)).unwrap(),
            None
        );
        let _ = slow.kill();
        let _ = slow.wait();
    }

    #[test]
    fn the_logon_task_name_is_the_one_the_installer_writes() {
        assert_eq!(MOUNT_TASK_NAME, "S3Drive-Mount");
    }
}
