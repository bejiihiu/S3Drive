//! SCM control through `sc.exe`.
//!
//! Why the command line and not `OpenSCManager`/`CreateService`: those are
//! raw `advapi32` calls, i.e. `unsafe` FFI plus hand-rolled `SC_HANDLE`
//! cleanup, and the workspace lints treat `unsafe_code` as a warning. `sc.exe`
//! ships with every supported Windows, its verbs are stable, and its output is
//! a short text block we can parse and pin down in tests. The only thing we
//! hand to it verbatim is `binPath=`, which needs `raw_arg` (sc's own parser
//! wants `key= value`, and `Command`'s auto-quoting would break it).

use std::path::Path;
use std::sync::Arc;

use crate::error::ServiceError;

/// What a finished child process said.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandOutput {
    pub success: bool,
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

/// Runs an external program with already-formatted arguments.
///
/// Exists so tests can drive [`ServiceManager`] without touching the real SCM,
/// and so every place that shells out (state, delete, start, stop) shares one
/// error-mapping path.
pub trait CommandRunner: Send + Sync {
    fn run(&self, program: &str, raw_args: &[String]) -> Result<CommandOutput, ServiceError>;
}

#[cfg(windows)]
pub struct SystemRunner;

#[cfg(windows)]
impl CommandRunner for SystemRunner {
    fn run(&self, program: &str, raw_args: &[String]) -> Result<CommandOutput, ServiceError> {
        use std::os::windows::process::CommandExt;
        use std::process::Command;

        let mut command = Command::new(program);
        for arg in raw_args {
            command.raw_arg(arg);
        }
        let output = command.output().map_err(|source| ServiceError::Spawn {
            command: format!("{program} {}", raw_args.join(" ")),
            source,
        })?;
        Ok(CommandOutput {
            success: output.status.success(),
            exit_code: output.status.code(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        })
    }
}

/// `sc.exe` exit code for "the service does not exist".
const ERROR_SERVICE_DOES_NOT_EXIST: i32 = 1060;

/// `sc.exe` exit code for "a service with this name is already registered".
const ERROR_SERVICE_EXISTS: i32 = 1073;

/// State of the service as the SCM reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceStatus {
    NotInstalled,
    Stopped,
    StartPending,
    StopPending,
    Running,
    Paused,
    /// A state this build does not know by name; the raw label is kept so it
    /// can be printed instead of guessed at.
    Other(String),
}

impl ServiceStatus {
    pub fn is_running(&self) -> bool {
        matches!(self, Self::Running)
    }
}

impl std::fmt::Display for ServiceStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = match self {
            Self::NotInstalled => "not installed",
            Self::Stopped => "stopped",
            Self::StartPending => "start pending",
            Self::StopPending => "stop pending",
            Self::Running => "running",
            Self::Paused => "paused",
            Self::Other(raw) => raw,
        };
        f.write_str(text)
    }
}

/// Start mode written into the SCM at install time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceStart {
    /// Boot with Windows -- the background service.
    Auto,
    /// Installed but only started on demand.
    Demand,
}

impl ServiceStart {
    fn sc_value(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Demand => "demand",
        }
    }
}

/// What [`ServiceManager::install`] found on the SCM.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Installation {
    /// The SCM accepted a fresh registration.
    Created,
    /// The name was already registered; the stored binPath/start mode were
    /// left exactly as they were.
    AlreadyPresent,
}

/// Install/start/stop/query for one named service.
pub struct ServiceManager {
    name: String,
    runner: Arc<dyn CommandRunner>,
}

impl ServiceManager {
    pub fn new(name: impl Into<String>, runner: Arc<dyn CommandRunner>) -> Self {
        Self {
            name: name.into(),
            runner,
        }
    }

    #[cfg(windows)]
    pub fn system(name: impl Into<String>) -> Self {
        Self::new(name, Arc::new(SystemRunner))
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    fn sc(&self, verb: &str, extra: &[String]) -> Result<CommandOutput, ServiceError> {
        let mut args = vec![verb.to_owned(), self.name.clone()];
        args.extend_from_slice(extra);
        self.runner.run("sc.exe", &args)
    }

    fn sc_to_status(&self, output: &CommandOutput) -> Result<ServiceStatus, ServiceError> {
        if output.exit_code == Some(ERROR_SERVICE_DOES_NOT_EXIST) {
            return Ok(ServiceStatus::NotInstalled);
        }
        if !output.success {
            return Err(ServiceError::Command {
                command: format!("sc.exe query {}", self.name),
                code: output.exit_code,
                stderr: output.stderr.trim().to_owned(),
            });
        }
        parse_query_state(&output.stdout).ok_or_else(|| ServiceError::UnparsableOutput {
            program: "sc.exe query".to_owned(),
            output: output.stdout.trim().to_owned(),
        })
    }

    /// Current SCM state; `NotInstalled` when the SCM has no such service.
    pub fn status(&self) -> Result<ServiceStatus, ServiceError> {
        let output = self.sc("query", &[])?;
        self.sc_to_status(&output)
    }

    /// Register `binary --service-arg` with the SCM. Refuses a path that is
    /// not there, so a typo cannot install a service that can never start.
    ///
    /// Idempotent: a name the SCM already knows reports
    /// [`Installation::AlreadyPresent`] and leaves the stored registration
    /// alone. That registration keeps the binPath and start mode it was created
    /// with, which is why the caller is told which of the two happened instead
    /// of reading "installed" twice.
    ///
    /// # Errors
    ///
    /// [`ServiceError::MissingBinary`], or [`ServiceError::Command`] when the
    /// SCM refused for a reason of its own.
    pub fn install(
        &self,
        binary: &Path,
        service_args: &str,
        display_name: &str,
        start: ServiceStart,
    ) -> Result<Installation, ServiceError> {
        if !binary.is_file() {
            return Err(ServiceError::MissingBinary {
                path: binary.to_path_buf(),
            });
        }
        let bin_path = if service_args.trim().is_empty() {
            format!("\"{}\"", binary.display())
        } else {
            format!("\"{}\" {}", binary.display(), service_args.trim())
        };
        let args = vec![
            format!("binPath= \"{bin_path}\""),
            format!("start= {}", start.sc_value()),
            format!("DisplayName= \"{display_name}\""),
        ];
        let output = self.sc("create", &args)?;
        if output.exit_code == Some(ERROR_SERVICE_EXISTS) {
            tracing::info!(
                service = %self.name,
                "the SCM already has this service; its registration was left untouched"
            );
            return Ok(Installation::AlreadyPresent);
        }
        Self::expect_success(output, &format!("sc.exe create {}", self.name))?;
        Ok(Installation::Created)
    }

    /// Remove the service registration. Not installed counts as success: the
    /// desired end state ("no service") already holds.
    pub fn uninstall(&self) -> Result<bool, ServiceError> {
        let output = self.sc("delete", &[])?;
        if output.exit_code == Some(ERROR_SERVICE_DOES_NOT_EXIST) {
            return Ok(false);
        }
        Self::expect_success(output, &format!("sc.exe delete {}", self.name))?;
        Ok(true)
    }

    pub fn start(&self) -> Result<(), ServiceError> {
        let output = self.sc("start", &[])?;
        Self::expect_success(output, &format!("sc.exe start {}", self.name))
    }

    pub fn stop(&self) -> Result<(), ServiceError> {
        let output = self.sc("stop", &[])?;
        Self::expect_success(output, &format!("sc.exe stop {}", self.name))
    }

    fn expect_success(output: CommandOutput, command: &str) -> Result<(), ServiceError> {
        if output.success {
            Ok(())
        } else {
            Err(ServiceError::Command {
                command: command.to_owned(),
                code: output.exit_code,
                stderr: output.stderr.trim().to_owned(),
            })
        }
    }
}

/// Pull the state out of an `sc query` block: the `STATE` line carries a
/// numeric code followed by the name the SCM prints.
pub fn parse_query_state(stdout: &str) -> Option<ServiceStatus> {
    for line in stdout.lines() {
        let Some((label, value)) = line.split_once(':') else {
            continue;
        };
        if !label.trim().eq_ignore_ascii_case("STATE") {
            continue;
        }
        let mut parts = value.split_whitespace();
        let code: u32 = parts.next()?.parse().ok()?;
        let status = match code {
            1 => ServiceStatus::Stopped,
            2 => ServiceStatus::StartPending,
            3 => ServiceStatus::StopPending,
            4 => ServiceStatus::Running,
            7 => ServiceStatus::Paused,
            other => ServiceStatus::Other(format!("state {other}")),
        };
        return Some(status);
    }
    None
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use std::sync::Mutex;

    const QUERY_RUNNING: &str = "\r\nSERVICE_NAME: S3Drive\r\n        \
        TYPE               : 10  WIN32_OWN_PROCESS\r\n        \
        STATE              : 4  RUNNING\r\n                                \
        (STOPPABLE, NOT_PAUSABLE, ACCEPTS_SHUTDOWN)\r\n        \
        WIN32_EXIT_CODE    : 0  (0x0)\r\n        \
        SERVICE_EXIT_CODE  : 0  (0x0)\r\n";

    struct FakeSc {
        calls: Mutex<Vec<(String, Vec<String>)>>,
        replies: Mutex<Vec<CommandOutput>>,
    }

    impl FakeSc {
        fn new(reply: CommandOutput) -> Arc<Self> {
            Self::sequence(vec![reply])
        }

        fn sequence(replies: Vec<CommandOutput>) -> Arc<Self> {
            Arc::new(Self {
                calls: Mutex::new(Vec::new()),
                replies: Mutex::new(replies),
            })
        }

        /// The next scripted answer; the last one repeats.
        fn next_reply(&self) -> CommandOutput {
            let mut replies = self.replies.lock().unwrap();
            if replies.len() > 1 {
                replies.remove(0)
            } else {
                replies.first().cloned().expect("scripted reply")
            }
        }
    }

    impl CommandRunner for FakeSc {
        fn run(&self, program: &str, raw_args: &[String]) -> Result<CommandOutput, ServiceError> {
            self.calls
                .lock()
                .unwrap()
                .push((program.to_owned(), raw_args.to_vec()));
            Ok(self.next_reply())
        }
    }

    fn ok_reply(stdout: &str) -> CommandOutput {
        CommandOutput {
            success: true,
            exit_code: Some(0),
            stdout: stdout.to_owned(),
            stderr: String::new(),
        }
    }

    #[test]
    fn parses_running_state() {
        assert_eq!(
            parse_query_state(QUERY_RUNNING),
            Some(ServiceStatus::Running)
        );
        assert!(parse_query_state(QUERY_RUNNING).unwrap().is_running());
        assert_eq!(
            parse_query_state("STATE : 1  STOPPED"),
            Some(ServiceStatus::Stopped)
        );
        assert_eq!(
            parse_query_state("STATE : 3  STOP_PENDING"),
            Some(ServiceStatus::StopPending)
        );
        assert_eq!(parse_query_state("SERVICE_NAME: x"), None);
    }

    #[test]
    fn status_maps_missing_service_to_not_installed() {
        let reply = CommandOutput {
            success: false,
            exit_code: Some(ERROR_SERVICE_DOES_NOT_EXIST),
            stdout: String::new(),
            stderr: "[SC] OpenService FAILED 1060:".to_owned(),
        };
        let manager = ServiceManager::new("S3Drive", FakeSc::new(reply));
        assert_eq!(manager.status().unwrap(), ServiceStatus::NotInstalled);
    }

    #[test]
    fn status_reads_the_state_block() {
        let fake = FakeSc::new(ok_reply(QUERY_RUNNING));
        let manager = ServiceManager::new("S3Drive", Arc::clone(&fake) as Arc<dyn CommandRunner>);
        assert_eq!(manager.status().unwrap(), ServiceStatus::Running);
        let calls = fake.calls.lock().unwrap();
        assert_eq!(calls[0].0, "sc.exe");
        assert_eq!(calls[0].1, vec!["query".to_owned(), "S3Drive".to_owned()]);
    }

    #[test]
    fn install_refuses_a_missing_binary() {
        let fake = FakeSc::new(ok_reply(""));
        let manager = ServiceManager::new("S3Drive", fake);
        let err = manager
            .install(
                Path::new("C:/definitely/not/here/s3drive.exe"),
                "service run",
                "S3Drive",
                ServiceStart::Auto,
            )
            .unwrap_err();
        assert!(matches!(err, ServiceError::MissingBinary { .. }));
    }

    #[test]
    fn install_sends_raw_bin_path_and_start_mode() {
        let fake = FakeSc::new(ok_reply("SUCCESS"));
        let manager = ServiceManager::new("S3Drive", Arc::clone(&fake) as Arc<dyn CommandRunner>);
        let exe = std::env::current_exe().unwrap();
        let outcome = manager
            .install(&exe, "service run", "S3Drive", ServiceStart::Auto)
            .unwrap();
        assert_eq!(outcome, Installation::Created);
        let calls = fake.calls.lock().unwrap();
        let args = &calls[0].1;
        assert_eq!(args[0], "create");
        assert_eq!(args[1], "S3Drive");
        assert!(args[2].starts_with("binPath= \""));
        assert!(args[2].ends_with("\" service run\""));
        assert_eq!(args[3], "start= auto");
        assert_eq!(args[4], "DisplayName= \"S3Drive\"");
    }

    #[test]
    fn a_second_install_reports_the_registration_instead_of_failing() {
        let exists = CommandOutput {
            success: false,
            exit_code: Some(ERROR_SERVICE_EXISTS),
            stdout: String::new(),
            stderr: "[SC] CreateService FAILED 1073:".to_owned(),
        };
        let fake = FakeSc::sequence(vec![ok_reply("SUCCESS"), exists]);
        let manager = ServiceManager::new("S3Drive", Arc::clone(&fake) as Arc<dyn CommandRunner>);
        let exe = std::env::current_exe().unwrap();

        let first = manager
            .install(&exe, "service run", "S3Drive", ServiceStart::Auto)
            .unwrap();
        let second = manager
            .install(&exe, "service run", "S3Drive", ServiceStart::Auto)
            .unwrap();
        assert_eq!(first, Installation::Created);
        assert_eq!(
            second,
            Installation::AlreadyPresent,
            "installing twice is the state the caller asked for, not an error"
        );
        assert_eq!(fake.calls.lock().unwrap().len(), 2);
    }

    #[test]
    fn uninstall_of_a_missing_service_is_not_an_error() {
        let reply = CommandOutput {
            success: false,
            exit_code: Some(ERROR_SERVICE_DOES_NOT_EXIST),
            stdout: String::new(),
            stderr: "[SC] OpenService FAILED 1060:".to_owned(),
        };
        let manager = ServiceManager::new("S3Drive", FakeSc::new(reply));
        assert!(!manager.uninstall().unwrap());
    }

    #[test]
    fn failed_command_keeps_the_exit_code_and_stderr() {
        let reply = CommandOutput {
            success: false,
            exit_code: Some(5),
            stdout: String::new(),
            stderr: "Access is denied.".to_owned(),
        };
        let manager = ServiceManager::new("S3Drive", FakeSc::new(reply));
        let err = manager.start().unwrap_err();
        match err {
            ServiceError::Command { code, stderr, .. } => {
                assert_eq!(code, Some(5));
                assert!(stderr.contains("Access is denied"));
            }
            other => panic!("expected Command error, got {other:?}"),
        }
    }
}
