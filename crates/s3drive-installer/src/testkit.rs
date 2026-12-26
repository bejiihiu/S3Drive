//! Test scaffolding shared by the scenario tests: a fake SCM/scheduler behind
//! the real `CommandRunner` trait, a temp install root and a filled-in plan.
//!
//! Nothing here touches the real machine: the file system is a temp folder and
//! every `sc.exe`/`schtasks.exe`/`icacls.exe` call is answered in memory.

#![allow(clippy::expect_used)]

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use s3drive_config::ByteSize;
use s3drive_service::{CommandOutput, CommandRunner, ServiceError};

use crate::install::{Context, ProbeAnswer};
use crate::layout::Layout;
use crate::plan::{AutostartMode, InstallPlan};

/// Answers by verb: `query` reports what the fake SCM holds, `create`
/// registers it, `delete` forgets it. Enough to exercise idempotency.
#[derive(Default)]
pub struct FakeHost {
    calls: Mutex<Vec<(String, Vec<String>)>>,
    pub installed: Mutex<bool>,
    pub running: Mutex<bool>,
    pub task_present: Mutex<bool>,
    pub fail_acl: bool,
    /// The scheduler says no to new tasks (a locked-down machine).
    pub refuse_tasks: bool,
    /// The scheduler accepts the task but will not start it now.
    pub refuse_run: bool,
    /// The scheduler refuses `/RL HIGHEST` (a non-elevated caller asking for
    /// the highest run level), the way Windows does with access denied.
    pub refuse_highest: bool,
}

impl FakeHost {
    pub fn new() -> Self {
        Self::default()
    }

    /// A host that already has the logon task, for "second run" tests.
    #[allow(dead_code)]
    pub fn with_task(self) -> Self {
        *self.task_present.lock().expect("lock") = true;
        self
    }

    /// A locked-down machine: the scheduler refuses new tasks.
    pub fn refusing_tasks(self) -> Self {
        Self {
            refuse_tasks: true,
            ..self
        }
    }

    /// A machine that lets a person register the task but not start it now.
    pub fn refusing_run(self) -> Self {
        Self {
            refuse_run: true,
            ..self
        }
    }

    /// A machine where the scheduler refuses `/RL HIGHEST` from a
    /// non-elevated caller.
    pub fn refusing_highest(self) -> Self {
        Self {
            refuse_highest: true,
            ..self
        }
    }

    pub fn calls(&self) -> Vec<(String, Vec<String>)> {
        self.calls.lock().expect("lock").clone()
    }

    /// `sc.exe query`-style list of what was asked, for assertion messages.
    pub fn verbs(&self) -> Vec<String> {
        self.calls()
            .into_iter()
            .map(|(program, args)| {
                format!("{} {}", program, args.first().cloned().unwrap_or_default())
            })
            .collect()
    }

    pub fn count(&self, program: &str, verb: &str) -> usize {
        self.calls()
            .into_iter()
            .filter(|(p, args)| p == program && args.first().map(String::as_str) == Some(verb))
            .count()
    }
}

fn ok(stdout: &str) -> CommandOutput {
    CommandOutput {
        success: true,
        exit_code: Some(0),
        stdout: stdout.to_owned(),
        stderr: String::new(),
    }
}

fn failed(stderr: &str) -> CommandOutput {
    CommandOutput {
        success: false,
        exit_code: Some(1),
        stdout: String::new(),
        stderr: stderr.to_owned(),
    }
}

const MISSING_SERVICE: &str = "[SC] OpenService FAILED 1060:";

impl CommandRunner for FakeHost {
    fn run(&self, program: &str, raw_args: &[String]) -> Result<CommandOutput, ServiceError> {
        self.calls
            .lock()
            .expect("lock")
            .push((program.to_owned(), raw_args.to_vec()));
        let verb = raw_args.first().map(String::as_str).unwrap_or_default();
        match program {
            "sc.exe" => self.sc(verb),
            "schtasks.exe" => self.schtasks(verb, raw_args),
            "icacls.exe" => Ok(if self.fail_acl {
                failed("Access is denied.")
            } else {
                ok("processed")
            }),
            other => Err(ServiceError::Command {
                command: other.to_owned(),
                code: None,
                stderr: "unexpected program in a test".to_owned(),
            }),
        }
    }
}

impl FakeHost {
    fn sc(&self, verb: &str) -> Result<CommandOutput, ServiceError> {
        let mut installed = self.installed.lock().expect("lock");
        let mut running = self.running.lock().expect("lock");
        let missing = || CommandOutput {
            success: false,
            exit_code: Some(1060),
            stdout: String::new(),
            stderr: MISSING_SERVICE.to_owned(),
        };
        Ok(match verb {
            "query" if !*installed => missing(),
            "query" if *running => ok("    STATE              : 4  RUNNING"),
            "query" => ok("    STATE              : 1  STOPPED"),
            "create" => {
                *installed = true;
                ok("SUCCESS")
            }
            "start" => {
                *running = true;
                ok("SUCCESS")
            }
            "stop" => {
                *running = false;
                ok("SUCCESS")
            }
            "delete" if !*installed => missing(),
            "delete" => {
                *installed = false;
                *running = false;
                ok("SUCCESS")
            }
            other => {
                return Err(ServiceError::Command {
                    command: format!("sc.exe {other}"),
                    code: None,
                    stderr: "unexpected verb in a test".to_owned(),
                });
            }
        })
    }

    fn schtasks(&self, verb: &str, raw_args: &[String]) -> Result<CommandOutput, ServiceError> {
        let mut present = self.task_present.lock().expect("lock");
        let asks_highest = raw_args
            .windows(2)
            .any(|pair| pair[0] == "/RL" && pair[1] == "HIGHEST");
        Ok(match verb {
            "/Query" if *present => ok("TaskName: S3Drive-Mount"),
            "/Query" => failed("ERROR: cannot find the file specified"),
            "/Create" if self.refuse_tasks => failed("ERROR: Access is denied."),
            "/Create" if self.refuse_highest && asks_highest => failed("ERROR: Access is denied."),
            "/Create" => {
                *present = true;
                ok("SUCCESS")
            }
            // a task created with HIGHEST run level cannot always be started
            // by a console that is not elevated
            "/Run" if !*present => failed("ERROR: cannot find the file specified"),
            "/Run" if self.refuse_run => failed("ERROR: Access is denied."),
            "/Run" => ok("SUCCESS"),
            "/Delete" if !*present => failed("ERROR: cannot find the file specified"),
            "/Delete" => {
                *present = false;
                ok("SUCCESS")
            }
            other => {
                return Err(ServiceError::Command {
                    command: format!("schtasks.exe {other}"),
                    code: None,
                    stderr: "unexpected verb in a test".to_owned(),
                });
            }
        })
    }
}

/// A fresh install root with a stand-in release binary in it. The tree goes
/// away with the guard, so a run leaves the temp folder as it found it.
pub fn temp_layout(name: &str) -> (s3drive_testkit::TestDir, Layout, PathBuf) {
    let dir = s3drive_testkit::TestDir::new(&format!("installer-{name}"));
    let layout = Layout::rooted(&dir);
    layout.create_dirs().expect("create dirs");
    let source = dir.join("release-s3drive.exe");
    std::fs::write(&source, b"fake binary").expect("write source");
    (dir, layout, source)
}

/// A plan a person could have filled in, for tests that care about the
/// scenarios rather than the answers.
pub fn sample_plan(autostart: AutostartMode) -> InstallPlan {
    let mut plan = InstallPlan::blank(PathBuf::from("C:\\ProgramData\\S3Drive\\cache"), autostart);
    plan.endpoint = "https://account.r2.cloudflarestorage.com".to_owned();
    plan.bucket = "my-bucket".to_owned();
    plan.cache_size = ByteSize::from_bytes(10 * 1024 * 1024 * 1024);
    plan
}

pub fn credentials() -> crate::plan::Credentials {
    crate::plan::Credentials::new("AKIAEXAMPLE", "secret-value")
}

/// A probe that answers from the test instead of the network.
///
/// `answer` is `Ok(profile)` or `Err(reason)`, and `asked` remembers how often
/// the wizard reached for it -- an install that never asks is the bug this
/// whole injection exists to catch.
pub struct FakeProber {
    answer: Mutex<Result<ProbeAnswer, String>>,
    pub asked: Mutex<usize>,
}

impl FakeProber {
    /// A probe that measures a provider with confirmed conditional writes.
    pub fn confirming() -> Self {
        Self::answering(Ok(ProbeAnswer {
            capabilities: s3drive_config::CapabilitiesConfig {
                conditional_writes: s3drive_config::CapabilityState::Confirmed,
                conditional_complete: s3drive_config::CapabilityState::Confirmed,
                multipart: s3drive_config::CapabilityState::Confirmed,
                ..s3drive_config::CapabilitiesConfig::default()
            },
            summary: vec!["conditional create: 412 PreconditionFailed".to_owned()],
        }))
    }

    /// A probe that got nothing usable out of the endpoint.
    pub fn failing(reason: &str) -> Self {
        Self::answering(Err(reason.to_owned()))
    }

    pub fn answering(answer: Result<ProbeAnswer, String>) -> Self {
        Self {
            answer: Mutex::new(answer),
            asked: Mutex::new(0),
        }
    }

    pub fn asked(&self) -> usize {
        *self.asked.lock().expect("lock")
    }
}

impl crate::install::Prober for FakeProber {
    fn probe(&self, _question: &crate::install::ProbeQuestion<'_>) -> Result<ProbeAnswer, String> {
        *self.asked.lock().expect("lock") += 1;
        self.answer.lock().expect("lock").clone()
    }
}

/// A WinFsp runtime a test controls: a stand-in DLL in the temp root, or
/// nothing at all. The stand-in file is created on the first lookup, so a
/// context that is never asked about WinFsp does not touch the file system.
pub struct FakeWinFsp {
    path: Option<PathBuf>,
}

impl FakeWinFsp {
    pub fn at(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    /// A machine without WinFsp installed.
    pub fn missing() -> Self {
        Self { path: None }
    }
}

impl crate::winfsp::WinFspLocator for FakeWinFsp {
    fn locate(&self) -> Option<PathBuf> {
        let path = self.path.as_ref()?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create winfsp dir");
        }
        if !path.is_file() {
            std::fs::write(path, b"fake winfsp runtime").expect("write fake winfsp");
        }
        Some(path.clone())
    }
}

/// Where the stand-in runtime of a test layout lives, under the temp root.
pub fn fake_winfsp(layout: &Layout) -> PathBuf {
    layout
        .data_dir()
        .join("test-winfsp")
        .join("WinFsp")
        .join("bin")
        .join(crate::winfsp::RUNTIME_DLL_NAME)
}

pub fn context(
    layout: &Layout,
    source: &std::path::Path,
    host: &Arc<FakeHost>,
    is_admin: bool,
) -> Context {
    Context {
        layout: layout.clone(),
        runner: Arc::clone(host) as Arc<dyn CommandRunner>,
        is_admin,
        source_binary: source.to_path_buf(),
        // the default for a test: a program that cannot reach an endpoint, so a
        // scenario that does not care about the probe sees the honest message
        probe: Arc::new(crate::install::Unavailable),
        // and a directory owned by the account that is installing, which is
        // what a second run over an install of ours looks like
        ownership: Arc::new(TestOwnership::default()),
        // a WinFsp runtime in the temp root; a test that wants the machine
        // without WinFsp swaps this for FakeWinFsp::missing()
        winfsp: Arc::new(FakeWinFsp::at(fake_winfsp(layout))),
    }
}

/// The account every test process runs as, as a SID string.
pub const TEST_ACCOUNT: &str = "S-1-5-21-0-0-0-1001";

/// An ownership answer a test controls: `me` is always this test process, and
/// `owner` is whatever the directory is supposed to belong to.
pub struct TestOwnership {
    pub owner: String,
    pub me: String,
}

impl Default for TestOwnership {
    fn default() -> Self {
        Self {
            owner: TEST_ACCOUNT.to_owned(),
            me: TEST_ACCOUNT.to_owned(),
        }
    }
}

impl crate::datadir::Ownership for TestOwnership {
    fn owner(&self, _path: &std::path::Path) -> Result<String, String> {
        Ok(self.owner.clone())
    }

    fn current_account(&self) -> String {
        self.me.clone()
    }
}

/// A data directory that some other account created before setup ran.
pub fn squatting_ownership(owner: &str) -> Arc<dyn crate::datadir::Ownership> {
    Arc::new(TestOwnership {
        owner: owner.to_owned(),
        me: TEST_ACCOUNT.to_owned(),
    })
}

/// The same context, with a probe the test controls.
pub fn context_with_probe(
    layout: &Layout,
    source: &std::path::Path,
    host: &Arc<FakeHost>,
    is_admin: bool,
    probe: Arc<FakeProber>,
) -> Context {
    let mut ctx = context(layout, source, host, is_admin);
    ctx.probe = probe;
    ctx
}

/// A terminal that plays back a script instead of asking a person. Every screen
/// is kept, so a test can assert on what was actually shown.
pub struct Scripted {
    interactive: bool,
    lines: std::collections::VecDeque<String>,
    keys: std::collections::VecDeque<crate::console::Key>,
    screens: Vec<String>,
    /// How many answers were read with echo off, i.e. the S3 secret.
    pub secret_reads: usize,
}

impl Scripted {
    pub fn new(interactive: bool, lines: &[&str], keys: &[crate::console::Key]) -> Self {
        Self {
            interactive,
            lines: lines.iter().map(|line| (*line).to_owned()).collect(),
            keys: keys.iter().copied().collect(),
            screens: Vec::new(),
            secret_reads: 0,
        }
    }

    /// Everything drawn, in order, so a test can look for a phrase.
    pub fn drawn_text(&self) -> String {
        self.screens.join("\n")
    }

    /// Every frame, one per screen: the preview in `docs/` is nothing but this.
    pub fn screens(&self) -> &[String] {
        &self.screens
    }
}

impl crate::console::Terminal for Scripted {
    fn interactive(&self) -> bool {
        self.interactive
    }

    fn draw(&mut self, text: &str) -> Result<(), crate::InstallerError> {
        self.screens.push(text.to_owned());
        Ok(())
    }

    fn read_line(&mut self) -> Result<Option<String>, crate::InstallerError> {
        Ok(self.lines.pop_front())
    }

    fn read_secret_line(&mut self) -> Result<Option<String>, crate::InstallerError> {
        self.secret_reads += 1;
        Ok(self.lines.pop_front())
    }

    fn read_key(&mut self) -> Result<crate::console::Key, crate::InstallerError> {
        Ok(self
            .keys
            .pop_front()
            .unwrap_or(crate::console::Key::Interrupt))
    }
}
