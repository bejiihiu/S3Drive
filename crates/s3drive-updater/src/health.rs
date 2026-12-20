//! The health check after the swap.
//!
//! A swap that "succeeded" and left a binary that cannot answer `doctor` is not
//! an update, it is an outage. So the new binary has to pass two things: the
//! doctor exit code, and its own reported version — the second one catches a
//! replacement that put the wrong file in place.

use std::path::Path;
use std::time::Duration;

use semver::Version;

use crate::error::UpdateError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandOutcome {
    pub success: bool,
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

pub trait ProcessRunner: Send + Sync {
    fn run(&self, program: &Path, args: &[&str]) -> Result<CommandOutcome, UpdateError>;
}

impl<T: ProcessRunner + ?Sized> ProcessRunner for std::sync::Arc<T> {
    fn run(&self, program: &Path, args: &[&str]) -> Result<CommandOutcome, UpdateError> {
        (**self).run(program, args)
    }
}

pub trait HealthCheck: Send + Sync {
    /// Prove that `binary` is the build `expected` and that it starts.
    fn check(&self, binary: &Path, expected: &Version) -> Result<(), UpdateError>;
}

impl<T: HealthCheck + ?Sized> HealthCheck for std::sync::Arc<T> {
    fn check(&self, binary: &Path, expected: &Version) -> Result<(), UpdateError> {
        (**self).check(binary, expected)
    }
}

/// Doctor, then the version line. Both through the injected runner.
pub struct DoctorHealthCheck<R: ProcessRunner> {
    runner: R,
}

impl<R: ProcessRunner> DoctorHealthCheck<R> {
    pub fn new(runner: R) -> Self {
        Self { runner }
    }
}

impl<R: ProcessRunner> HealthCheck for DoctorHealthCheck<R> {
    fn check(&self, binary: &Path, expected: &Version) -> Result<(), UpdateError> {
        let doctor = self.runner.run(binary, &["doctor"])?;
        if !doctor.success {
            return Err(UpdateError::Unhealthy {
                detail: format!(
                    "`{} doctor` exited with {}: {}",
                    binary.display(),
                    doctor
                        .exit_code
                        .map_or_else(|| "no code".to_owned(), |code| code.to_string()),
                    tail(&doctor.stdout, &doctor.stderr)
                ),
            });
        }

        let version = self.runner.run(binary, &["--version"])?;
        if !version.success {
            return Err(UpdateError::Unhealthy {
                detail: format!(
                    "`{} --version` exited with {}: {}",
                    binary.display(),
                    version
                        .exit_code
                        .map_or_else(|| "no code".to_owned(), |code| code.to_string()),
                    tail(&version.stdout, &version.stderr)
                ),
            });
        }
        let reported = version_of(&version.stdout).ok_or_else(|| UpdateError::Unhealthy {
            detail: format!(
                "`{} --version` printed {:?}, which carries no version",
                binary.display(),
                version.stdout.trim()
            ),
        })?;
        if reported != *expected {
            return Err(UpdateError::Unhealthy {
                detail: format!(
                    "the binary reports {reported}, expected {expected}; the wrong file may have \
                     landed"
                ),
            });
        }
        Ok(())
    }
}

/// The last non-empty line of stdout, or stderr when stdout is empty. One line
/// is enough to say why doctor refused and keeps the report readable.
fn tail(stdout: &str, stderr: &str) -> String {
    let pick = |text: &str| {
        text.lines()
            .rev()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .map(str::to_owned)
    };
    pick(stdout)
        .or_else(|| pick(stderr))
        .unwrap_or_else(|| "no output".to_owned())
}

/// The last whitespace-separated token that parses as a version, which is the
/// shape `clap` prints (`s3drive 0.1.0`).
pub fn version_of(text: &str) -> Option<Version> {
    text.split_whitespace()
        .filter_map(|token| Version::parse(token).ok())
        .next_back()
}

/// The real runner: one child process, no shell, and a wall-clock budget.
///
/// `doctor` probes the endpoint, so "hangs forever" is a plausible outcome of a
/// bad build or a wedged network stack. Without a deadline the apply would wait
/// forever and never reach the rollback that exists for exactly this case. At
/// the deadline the child is killed and [`UpdateError::HealthTimeout`] sends the
/// caller down the rollback path like any other failed check.
pub struct SystemProcessRunner {
    timeout: std::time::Duration,
}

impl SystemProcessRunner {
    pub fn new(timeout: std::time::Duration) -> Self {
        Self { timeout }
    }
}

impl Default for SystemProcessRunner {
    fn default() -> Self {
        Self::new(Duration::from_secs(DEFAULT_TIMEOUT_SECS))
    }
}

/// How long a health-check child may run before it counts as hung.
pub const DEFAULT_TIMEOUT_SECS: u64 = 120;

/// How often the child is reaped-or-killed check runs. Small enough that a
/// healthy `doctor` is not slowed down, large enough to cost nothing while
/// waiting.
const POLL: Duration = Duration::from_millis(25);

impl ProcessRunner for SystemProcessRunner {
    fn run(&self, program: &Path, args: &[&str]) -> Result<CommandOutcome, UpdateError> {
        let mut child = std::process::Command::new(program)
            .args(args)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .map_err(|source| UpdateError::Spawn {
                program: program.display().to_string(),
                source,
            })?;

        let deadline = std::time::Instant::now() + self.timeout;
        loop {
            match child.try_wait() {
                Ok(Some(_)) => break,
                Ok(None) => {}
                Err(source) => {
                    let _ = child.kill();
                    return Err(UpdateError::io("could not wait for", program, source));
                }
            }
            if std::time::Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                return Err(UpdateError::HealthTimeout {
                    program: program.display().to_string(),
                    timeout_ms: self.timeout.as_millis() as u64,
                });
            }
            std::thread::sleep(POLL);
        }

        let output = child.wait_with_output().map_err(|source| {
            UpdateError::io("could not collect the output of", program, source)
        })?;
        Ok(CommandOutcome {
            success: output.status.success(),
            exit_code: output.status.code(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use std::path::PathBuf;
    use std::sync::Mutex;

    struct FakeRunner {
        replies: Mutex<Vec<CommandOutcome>>,
        calls: Mutex<Vec<Vec<String>>>,
    }

    impl FakeRunner {
        fn scripted(replies: Vec<CommandOutcome>) -> Self {
            Self {
                replies: Mutex::new(replies),
                calls: Mutex::new(Vec::new()),
            }
        }
    }

    impl ProcessRunner for FakeRunner {
        fn run(&self, _program: &Path, args: &[&str]) -> Result<CommandOutcome, UpdateError> {
            self.calls
                .lock()
                .unwrap()
                .push(args.iter().map(|arg| (*arg).to_owned()).collect());
            let mut replies = self.replies.lock().unwrap();
            if replies.len() > 1 {
                Ok(replies.remove(0))
            } else {
                Ok(replies.first().cloned().unwrap_or(CommandOutcome {
                    success: true,
                    exit_code: Some(0),
                    stdout: String::new(),
                    stderr: String::new(),
                }))
            }
        }
    }

    fn ok(stdout: &str) -> CommandOutcome {
        CommandOutcome {
            success: true,
            exit_code: Some(0),
            stdout: stdout.to_owned(),
            stderr: String::new(),
        }
    }

    fn failed(code: i32, stdout: &str) -> CommandOutcome {
        CommandOutcome {
            success: false,
            exit_code: Some(code),
            stdout: stdout.to_owned(),
            stderr: String::new(),
        }
    }

    fn expected() -> Version {
        Version::parse("0.2.0").unwrap()
    }

    #[test]
    fn a_binary_that_passes_doctor_and_reports_the_version_is_healthy() {
        let runner = FakeRunner::scripted(vec![ok("4 checks, 0 failed"), ok("s3drive 0.2.0\n")]);
        DoctorHealthCheck::new(runner)
            .check(&PathBuf::from("C:/bin/s3drive.exe"), &expected())
            .unwrap();
    }

    #[test]
    fn a_failing_doctor_is_unhealthy_and_says_which_check_failed() {
        let runner =
            FakeRunner::scripted(vec![failed(1, "FAIL endpoint (default): timed out\r\n")]);
        let error = DoctorHealthCheck::new(runner)
            .check(&PathBuf::from("C:/bin/s3drive.exe"), &expected())
            .unwrap_err();
        match error {
            UpdateError::Unhealthy { detail } => {
                assert!(detail.contains("timed out"), "{detail}");
                assert!(detail.contains("doctor"), "{detail}");
            }
            other => panic!("expected unhealthy, got {other:?}"),
        }
    }

    #[test]
    fn the_wrong_version_is_caught_even_when_doctor_passes() {
        let runner = FakeRunner::scripted(vec![ok("ok"), ok("s3drive 0.1.0\n")]);
        let error = DoctorHealthCheck::new(runner)
            .check(&PathBuf::from("C:/bin/s3drive.exe"), &expected())
            .unwrap_err();
        match error {
            UpdateError::Unhealthy { detail } => {
                assert!(detail.contains("0.1.0"), "{detail}");
                assert!(detail.contains("0.2.0"), "{detail}");
            }
            other => panic!("expected unhealthy, got {other:?}"),
        }
    }

    #[test]
    fn the_version_line_is_read_from_the_last_token() {
        assert_eq!(version_of("s3drive 1.2.3\n"), Some(Version::new(1, 2, 3)));
        assert_eq!(version_of("s3drive 1.2.3\r\n"), Some(Version::new(1, 2, 3)));
        assert_eq!(version_of("no version here"), None);
    }

    #[test]
    fn doctor_is_run_before_the_version_probe() {
        let runner = FakeRunner::scripted(vec![ok("ok"), ok("s3drive 0.2.0\n")]);
        let check = DoctorHealthCheck::new(runner);
        check
            .check(&PathBuf::from("C:/bin/s3drive.exe"), &expected())
            .unwrap();
        let calls = check.runner.calls.lock().unwrap();
        assert_eq!(calls[0], vec!["doctor".to_owned()]);
        assert_eq!(calls[1], vec!["--version".to_owned()]);
    }

    // ---- the real runner ---------------------------------------------------

    /// A child that outlives any sane deadline, and would run for ~30 s on its
    /// own if nobody killed it.
    #[cfg(windows)]
    fn hanging_command() -> (PathBuf, Vec<&'static str>) {
        (PathBuf::from("cmd.exe"), vec!["/c", "ping -n 30 127.0.0.1"])
    }

    #[cfg(unix)]
    fn hanging_command() -> (PathBuf, Vec<&'static str>) {
        (PathBuf::from("sh"), vec!["-c", "sleep 30"])
    }

    #[test]
    fn a_hung_child_is_killed_at_the_deadline() {
        let (program, args) = hanging_command();
        let runner = SystemProcessRunner::new(Duration::from_millis(300));
        let started = std::time::Instant::now();

        let error = runner.run(&program, &args).unwrap_err();

        assert!(
            matches!(
                error,
                UpdateError::HealthTimeout {
                    timeout_ms: 300,
                    ..
                }
            ),
            "{error}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "the child was killed early instead of running its full 30 s: {:?}",
            started.elapsed()
        );
    }

    #[cfg(windows)]
    #[test]
    fn a_quick_child_still_reports_its_output() {
        let outcome = SystemProcessRunner::default()
            .run(&PathBuf::from("cmd.exe"), &["/c", "echo hello"])
            .unwrap();
        assert!(outcome.success);
        assert!(outcome.stdout.contains("hello"), "{}", outcome.stdout);
    }

    #[cfg(unix)]
    #[test]
    fn a_quick_child_still_reports_its_output() {
        let outcome = SystemProcessRunner::default()
            .run(&PathBuf::from("sh"), &["-c", "echo hello"])
            .unwrap();
        assert!(outcome.success);
        assert!(outcome.stdout.contains("hello"), "{}", outcome.stdout);
    }

    #[test]
    fn the_default_deadline_is_two_minutes() {
        let runner = SystemProcessRunner::default();
        assert_eq!(runner.timeout, Duration::from_secs(DEFAULT_TIMEOUT_SECS));
    }
}
