//! Autostart for the interactive (non-service) mode.
//!
//! The background service autostarts through the SCM (`start= auto` at
//! install). The mount agent cannot: it has to appear in the user's own
//! session, at logon, with the user's credentials and network drives. So it
//! gets a Task Scheduler entry with a logon trigger.
//!
//! `HIGHEST` run level is requested only when the caller is elevated: some
//! machines restrict on-logon tasks for standard users, and `schtasks /Create
//! /RL HIGHEST` from a standard user fails with access denied. A per-user logon
//! task runs in the user's own session and does not need the highest level.
//!
//! The registry `Run` key was the other candidate and is the wrong tool for the
//! machines that do need elevation: it cannot request it (a mount that needs it
//! silently fails at logon), it has no retry/policy knobs, and it is invisible
//! to every admin tooling that lists startup tasks. `schtasks.exe` is the same
//! code path the UI uses, needs no COM FFI, and its `/Query` gives us an honest
//! installed/not answer.

use std::path::Path;
use std::sync::Arc;

use crate::control::{CommandOutput, CommandRunner};
use crate::error::ServiceError;

/// Task name used for the logon autostart entry.
pub const MOUNT_TASK_NAME: &str = "S3Drive-Mount";

/// Program the task launches, relative to the binary itself.
pub const MOUNT_TASK_ARGS: &str = "mount --all";

pub struct Autostart {
    task_name: String,
    runner: Arc<dyn CommandRunner>,
    elevated: bool,
}

impl Autostart {
    pub fn new(task_name: impl Into<String>, runner: Arc<dyn CommandRunner>) -> Self {
        Self {
            task_name: task_name.into(),
            runner,
            elevated: false,
        }
    }

    /// Request the highest run level when the task is created. Only an
    /// elevated caller can ask the scheduler for it; a non-elevated caller
    /// gets a plain per-user logon task instead.
    #[must_use]
    pub fn with_elevation(mut self, elevated: bool) -> Self {
        self.elevated = elevated;
        self
    }

    #[cfg(windows)]
    pub fn system() -> Self {
        Self::new(MOUNT_TASK_NAME, Arc::new(crate::control::SystemRunner))
            .with_elevation(is_elevated())
    }

    pub fn task_name(&self) -> &str {
        &self.task_name
    }

    /// Arguments handed to `schtasks.exe` to (re)create the logon task.
    /// Kept pure so the quoting can be asserted without touching the scheduler.
    ///
    /// `/TR` needs the whole command line as *one* argv entry, with the quotes
    /// around the binary escaped: `schtasks` splits its own command line, and a
    /// bare `"binary" args` arrives as three separate arguments, which it
    /// rejects with "invalid argument -- 'mount'".
    ///
    /// `/RL HIGHEST` is only for an elevated caller: the scheduler refuses
    /// that request from a standard user with access denied, and a per-user
    /// logon trigger does not need it to run in that user's session.
    pub fn create_args(task: &str, binary: &Path, args: &str, elevated: bool) -> Vec<String> {
        let mut argv = vec![
            "/Create".to_owned(),
            "/F".to_owned(),
            "/SC".to_owned(),
            "ONLOGON".to_owned(),
            "/TN".to_owned(),
            task.to_owned(),
            "/TR".to_owned(),
            format!("\"\\\"{}\\\" {args}\"", binary.display()),
        ];
        if elevated {
            argv.push("/RL".to_owned());
            argv.push("HIGHEST".to_owned());
        }
        argv
    }

    fn run(&self, args: Vec<String>) -> Result<CommandOutput, ServiceError> {
        self.runner.run("schtasks.exe", &args)
    }

    /// `true` when the task exists. A non-zero query result is the scheduler
    /// saying "no such task"; anything else is a real failure.
    pub fn is_enabled(&self) -> Result<bool, ServiceError> {
        let output = self.run(vec![
            "/Query".to_owned(),
            "/TN".to_owned(),
            self.task_name.clone(),
        ])?;
        if output.success {
            return Ok(true);
        }
        // schtasks prints "ERROR: The system cannot find the file specified."
        // for a missing task; a permission problem prints "Access is denied".
        if output.stderr.contains("Access is denied") || output.stdout.contains("Access is denied")
        {
            return Err(ServiceError::Command {
                command: format!("schtasks.exe /Query /TN {}", self.task_name),
                code: output.exit_code,
                stderr: output.stderr.trim().to_owned(),
            });
        }
        Ok(false)
    }

    pub fn enable(&self, binary: &Path, args: &str) -> Result<(), ServiceError> {
        if !binary.is_file() {
            return Err(ServiceError::MissingBinary {
                path: binary.to_path_buf(),
            });
        }
        let output = self.run(Self::create_args(
            &self.task_name,
            binary,
            args,
            self.elevated,
        ))?;
        if output.success {
            Ok(())
        } else {
            Err(ServiceError::Command {
                command: format!("schtasks.exe /Create /TN {}", self.task_name),
                code: output.exit_code,
                stderr: output.stderr.trim().to_owned(),
            })
        }
    }

    /// Ask the scheduler to start the task now, so the mount is up without a
    /// sign-out. The scheduler says no when the task runs elevated and this
    /// process does not; that is an answer, not a broken task -- the logon
    /// trigger still fires.
    pub fn run_now(&self) -> Result<(), ServiceError> {
        let output = self.run(vec![
            "/Run".to_owned(),
            "/TN".to_owned(),
            self.task_name.clone(),
        ])?;
        if output.success {
            return Ok(());
        }
        Err(ServiceError::Command {
            command: format!("schtasks.exe /Run /TN {}", self.task_name),
            code: output.exit_code,
            stderr: output.stderr.trim().to_owned(),
        })
    }

    /// Remove the task. Missing counts as success (desired end state holds).
    pub fn disable(&self) -> Result<bool, ServiceError> {
        let output = self.run(vec![
            "/Delete".to_owned(),
            "/F".to_owned(),
            "/TN".to_owned(),
            self.task_name.clone(),
        ])?;
        if output.success {
            return Ok(true);
        }
        if output.stderr.contains("Access is denied") || output.stdout.contains("Access is denied")
        {
            return Err(ServiceError::Command {
                command: format!("schtasks.exe /Delete /TN {}", self.task_name),
                code: output.exit_code,
                stderr: output.stderr.trim().to_owned(),
            });
        }
        Ok(false)
    }
}

#[cfg(windows)]
fn is_elevated() -> bool {
    #![allow(unsafe_code)]

    // SAFETY: IsUserAnAdmin takes no arguments and returns a BOOL.
    unsafe { windows::Win32::UI::Shell::IsUserAnAdmin().as_bool() }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use std::sync::Mutex;

    struct FakeTasks {
        calls: Mutex<Vec<Vec<String>>>,
        reply: CommandOutput,
    }

    impl FakeTasks {
        fn new(reply: CommandOutput) -> Arc<Self> {
            Arc::new(Self {
                calls: Mutex::new(Vec::new()),
                reply,
            })
        }
    }

    impl CommandRunner for FakeTasks {
        fn run(&self, _program: &str, raw_args: &[String]) -> Result<CommandOutput, ServiceError> {
            self.calls.lock().unwrap().push(raw_args.to_vec());
            Ok(self.reply.clone())
        }
    }

    fn reply(success: bool, stderr: &str) -> CommandOutput {
        CommandOutput {
            success,
            exit_code: Some(if success { 0 } else { 1 }),
            stdout: String::new(),
            stderr: stderr.to_owned(),
        }
    }

    #[test]
    fn create_args_quote_the_whole_command_line() {
        let args = Autostart::create_args(
            MOUNT_TASK_NAME,
            Path::new("C:/Program Files/S3Drive/s3drive.exe"),
            MOUNT_TASK_ARGS,
            true,
        );
        assert_eq!(args[0], "/Create");
        assert_eq!(args[1], "/F");
        assert!(args.contains(&"ONLOGON".to_owned()));
        let trigger = args.iter().position(|a| a == "/TR").unwrap();
        // one argv entry, inner quotes escaped: schtasks splits its own command
        // line and a bare "binary" args would arrive as three arguments
        assert_eq!(
            args[trigger + 1],
            "\"\\\"C:/Program Files/S3Drive/s3drive.exe\\\" mount --all\""
        );
        let level = args.iter().position(|a| a == "/RL").unwrap();
        assert_eq!(args[level + 1], "HIGHEST");
    }

    /// A standard user cannot ask `schtasks` for the highest run level: it
    /// answers access denied. The per-user logon task runs in that user's own
    /// session without it, so the request is dropped when the caller is not
    /// elevated.
    #[test]
    fn a_non_elevated_caller_does_not_request_the_highest_run_level() {
        let args = Autostart::create_args(
            MOUNT_TASK_NAME,
            Path::new("C:/Program Files/S3Drive/s3drive.exe"),
            MOUNT_TASK_ARGS,
            false,
        );
        assert_eq!(args[0], "/Create");
        assert!(!args.iter().any(|arg| arg == "/RL"), "{args:?}");
        assert!(!args.iter().any(|arg| arg == "HIGHEST"), "{args:?}");
        let trigger = args.iter().position(|a| a == "/TR").unwrap();
        assert_eq!(
            args[trigger + 1],
            "\"\\\"C:/Program Files/S3Drive/s3drive.exe\\\" mount --all\""
        );
    }

    #[test]
    fn missing_task_is_reported_as_disabled_not_error() {
        let fake = FakeTasks::new(reply(false, "ERROR: cannot find the file"));
        let autostart = Autostart::new(MOUNT_TASK_NAME, fake);
        assert!(!autostart.is_enabled().unwrap());
    }

    #[test]
    fn access_denied_on_query_is_a_real_error() {
        let fake = FakeTasks::new(reply(false, "ERROR: Access is denied."));
        let autostart = Autostart::new(MOUNT_TASK_NAME, fake);
        assert!(matches!(
            autostart.is_enabled(),
            Err(ServiceError::Command { .. })
        ));
    }

    #[test]
    fn enable_refuses_a_missing_binary() {
        let fake = FakeTasks::new(reply(true, ""));
        let autostart = Autostart::new(MOUNT_TASK_NAME, fake);
        assert!(matches!(
            autostart.enable(Path::new("C:/nope/s3drive.exe"), MOUNT_TASK_ARGS),
            Err(ServiceError::MissingBinary { .. })
        ));
    }

    #[test]
    fn a_refused_run_now_is_reported_and_not_swallowed() {
        let fake = FakeTasks::new(reply(false, "ERROR: Access is denied."));
        let autostart = Autostart::new(MOUNT_TASK_NAME, fake.clone());
        let error = autostart.run_now().unwrap_err();
        assert!(error.to_string().contains("Access is denied"), "{error}");
        assert_eq!(fake.calls.lock().unwrap()[0][0], "/Run");
    }

    #[test]
    fn run_now_asks_for_the_task_by_name() {
        let fake = FakeTasks::new(reply(true, ""));
        let autostart = Autostart::new(MOUNT_TASK_NAME, fake.clone());
        autostart.run_now().unwrap();
        let calls = fake.calls.lock().unwrap();
        assert_eq!(
            calls[0],
            vec![
                "/Run".to_owned(),
                "/TN".to_owned(),
                MOUNT_TASK_NAME.to_owned()
            ]
        );
    }
}
