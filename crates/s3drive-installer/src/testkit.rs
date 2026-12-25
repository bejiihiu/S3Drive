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

use crate::install::Context;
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
            "schtasks.exe" => self.schtasks(verb),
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

    fn schtasks(&self, verb: &str) -> Result<CommandOutput, ServiceError> {
        let mut present = self.task_present.lock().expect("lock");
        Ok(match verb {
            "/Query" if *present => ok("TaskName: S3Drive-Mount"),
            "/Query" => failed("ERROR: cannot find the file specified"),
            "/Create" if self.refuse_tasks => failed("ERROR: Access is denied."),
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

/// A fresh install root with a stand-in release binary in it.
pub fn temp_layout(name: &str) -> (Layout, PathBuf) {
    let root = std::env::temp_dir().join(format!("s3drive-installer-{name}"));
    let _ = std::fs::remove_dir_all(&root);
    let layout = Layout::rooted(&root);
    layout.create_dirs().expect("create dirs");
    let source = root.join("release-s3drive.exe");
    std::fs::write(&source, b"fake binary").expect("write source");
    (layout, source)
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
    }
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
