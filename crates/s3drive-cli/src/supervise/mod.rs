//! `s3drive mount --all`: one child process per mount, one wait call.
//!
//! A mounted volume already owns its drive letter, its host and its dispatcher,
//! so "several mounts" cannot mean "several volumes in one process" without
//! moving the whole lifecycle into `mount.rs`. What it means instead: one
//! `s3drive mount <name>` child per configured mount, all of them assigned to
//! one Job Object, and this process parked in a single `WaitForMultipleObjects`
//! until they are gone.
//!
//! The budget is the point of this shape and it is small: no runtime, no timer,
//! no health check, no restart-on-exit. The one bounded loop is the start-up
//! check -- it looks every [`START_STEP`] for at most [`START_BUDGET`], and only
//! while the run is starting. After that the process is one thread in one
//! blocking wait, which costs nothing while the volumes are up.
//!
//! The Job Object is the safety net under the supervisor: with
//! `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` a supervisor that dies (a crash, Task
//! Manager, a logoff that does not deliver Ctrl+C) takes its children with it,
//! so no mount outlives the process that was supposed to report on it.
//!
//! Testability is why [`Spawner`], [`Child`] and [`Probe`] exist: the policy
//! above -- who is spawned, when a start counts as failed, which exit code comes
//! out -- is exercised with fakes, and the Windows half is the thin part.

#![allow(unsafe_code)]

mod system;
#[cfg(test)]
mod tests;

pub use system::SystemSpawner;

use std::path::Path;
use std::time::{Duration, Instant};

use crate::error::CliError;
use crate::recovery::Recovery;
use crate::stop;

/// Longest a mount may take to show its letter before the supervisor stops
/// waiting for it. A mount that settles a full journal can legitimately take
/// seconds; a mount that is not going to appear at all is worth reporting
/// rather than waiting on forever.
pub const START_BUDGET: Duration = Duration::from_secs(30);

/// How often the start-up check looks. It only decides how quickly the report
/// is complete, never whether a mount works.
pub const START_STEP: Duration = Duration::from_millis(100);

/// Most mounts one supervisor can hold.
///
/// `WaitForMultipleObjects` accepts `MAXIMUM_WAIT_OBJECTS` (64) handles per call
/// and nothing on Windows documents a higher limit for WinFsp volumes. 63 leaves
/// the design room for one more handle without changing the shape of the wait.
pub const MAX_MOUNTS: usize = 63;

/// One mount the supervisor manages.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    /// `[mounts.<name>]`.
    pub name: String,
    /// The letter it will take, for the report.
    pub letter: String,
}

/// A child process, as the supervisor needs to see it.
pub trait Child {
    /// The mount name it was started for.
    fn name(&self) -> &str;
    /// Its process id, for the report.
    fn pid(&self) -> u32;
    /// `Some(code)` once it is gone, `None` while it runs.
    ///
    /// # Errors
    ///
    /// the wait itself fails.
    fn poll(&mut self) -> Result<Option<i32>, CliError>;
    /// The exit code of a process that is already gone.
    ///
    /// # Errors
    ///
    /// the wait itself fails.
    fn exit_code(&mut self) -> Result<i32, CliError>;
    /// An opaque wait handle, so one call can cover all of them.
    fn wait_handle(&self) -> usize;
}

/// Starts children and waits for them, in one call.
pub trait Spawner {
    /// Start one mount.
    ///
    /// # Errors
    ///
    /// the process could not be started, or it could not be put into the job.
    fn spawn(&self, target: &Target) -> Result<Box<dyn Child>, CliError>;

    /// Block until every handle signalled.
    ///
    /// # Errors
    ///
    /// the wait itself fails.
    fn wait_all(&self, handles: &[usize]) -> Result<(), CliError>;
}

/// Whether a mount is already live in this session.
pub trait Probe {
    /// True when somebody holds this mount's stop event.
    fn is_listening(&self, name: &str) -> bool;
}

/// The real probe: the same event `s3drive unmount` trips.
pub struct EventProbe;

impl Probe for EventProbe {
    fn is_listening(&self, name: &str) -> bool {
        stop::is_listening(name)
    }
}

/// What the supervisor reports when it returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Summary {
    /// The closing line.
    pub text: String,
    /// The exit code: 0 every mount came up and ended with 0, 4 something did
    /// not reach its target, 1 nothing could be started at all.
    pub code: u8,
}

/// Where a child is in the start-up check.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    Waiting,
    Up,
    Gone,
}

/// The policy: spawn, check once for a bounded while, then wait once.
pub struct Supervisor<'a> {
    spawner: &'a dyn Spawner,
    probe: &'a dyn Probe,
    budget: Duration,
    step: Duration,
}

impl<'a> Supervisor<'a> {
    /// The production budgets.
    #[must_use]
    pub fn system(spawner: &'a dyn Spawner, probe: &'a dyn Probe) -> Self {
        Self {
            spawner,
            probe,
            budget: START_BUDGET,
            step: START_STEP,
        }
    }

    /// The same thing with the start-up budget spelled out, for tests.
    #[must_use]
    pub fn with_budget(spawner: &'a dyn Spawner, probe: &'a dyn Probe, budget: Duration) -> Self {
        Self {
            spawner,
            probe,
            budget,
            step: Duration::from_millis(1),
        }
    }

    /// Start every target that is not up already, wait for the mounts to
    /// appear, then wait for the children to end.
    ///
    /// # Errors
    ///
    /// nothing to mount, more targets than one wait call covers, or a wait that
    /// failed (the handle was closed underneath it).
    pub fn run(&self, targets: &[Target]) -> Result<Summary, CliError> {
        if targets.is_empty() {
            return Err(CliError::message(
                "nothing to mount: the document has no enabled mount",
            ));
        }
        if targets.len() > MAX_MOUNTS {
            return Err(CliError::message(format!(
                "{} mounts at once is more than one supervisor can wait on ({MAX_MOUNTS}); \
                 mount the extra volumes by name instead",
                targets.len()
            )));
        }

        let mut children: Vec<Box<dyn Child>> = Vec::with_capacity(targets.len());
        let mut already = 0_usize;

        for target in targets {
            if self.probe.is_listening(&target.name) {
                print_line(&format!(
                    "{} on {} already up\n",
                    target.name, target.letter
                ));
                already += 1;
                continue;
            }
            match self.spawner.spawn(target) {
                Ok(child) => {
                    print_line(&format!(
                        "{} on {} starting (pid {})\n",
                        target.name,
                        target.letter,
                        child.pid()
                    ));
                    children.push(child);
                }
                Err(error) => {
                    print_line(&format!("{} on {} {error}\n", target.name, target.letter));
                }
            }
        }

        let mut place = vec![Place::Waiting; children.len()];
        self.await_start(&mut children, &mut place);

        let came_up = already + place.iter().filter(|place| **place == Place::Up).count();
        let mut text = String::new();
        let mut ended_badly = 0_usize;
        if !children.is_empty() {
            // only worth saying when something is actually up to supervise: a
            // start-up where every child already died would read as if a
            // volume were running
            if place.iter().any(|place| *place != Place::Gone) {
                print_line(&format!(
                    "supervising {} mounts; `s3drive unmount --all` or Ctrl+C takes them down\n",
                    children.len()
                ));
            }
            let handles: Vec<usize> = children.iter().map(|child| child.wait_handle()).collect();
            self.spawner.wait_all(&handles)?;

            for child in children.iter_mut() {
                let code = child.exit_code()?;
                if code != 0 {
                    ended_badly += 1;
                }
                text.push_str(&format!(
                    "{} (pid {}): ended with {code}\n",
                    child.name(),
                    child.pid()
                ));
            }
        }
        text.push_str(&closing(came_up, targets.len(), ended_badly));

        let code = if came_up == 0 && children.is_empty() {
            // nothing ran at all: no spawn succeeded and nobody was up already
            crate::EXIT_FAILURE
        } else if came_up < targets.len() || ended_badly > 0 {
            crate::EXIT_INCOMPLETE_STEPS
        } else {
            0
        };
        Ok(Summary { text, code })
    }

    /// The one bounded loop: look every [`START_STEP`] for at most `budget`,
    /// and stop as soon as every child is either up or gone.
    fn await_start(&self, children: &mut [Box<dyn Child>], place: &mut [Place]) {
        let deadline = Instant::now() + self.budget;
        loop {
            let mut waiting = 0;
            for (index, child) in children.iter_mut().enumerate() {
                if place[index] != Place::Waiting {
                    continue;
                }
                if self.probe.is_listening(child.name()) {
                    place[index] = Place::Up;
                    print_line(&format!("{}: up\n", child.name()));
                    continue;
                }
                match child.poll() {
                    Ok(Some(code)) => {
                        place[index] = Place::Gone;
                        print_line(&format!(
                            "{}: the mount process ended with {code} before the volume appeared\n",
                            child.name()
                        ));
                    }
                    // a wait that fails is not something this loop can fix, and
                    // the mount's real error comes back from `exit_code`
                    Err(error) => {
                        place[index] = Place::Gone;
                        print_line(&format!("{}: {error}\n", child.name()));
                    }
                    Ok(None) => waiting += 1,
                }
            }
            if waiting == 0 || Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(self.step);
        }
        for (index, child) in children.iter().enumerate() {
            if place[index] == Place::Waiting {
                print_line(&format!(
                    "{}: no volume after {}s; it may still be settling\n",
                    child.name(),
                    self.budget.as_secs()
                ));
            }
        }
    }
}

/// The last line of the run.
fn closing(came_up: usize, targets: usize, ended_badly: usize) -> String {
    if came_up == targets && ended_badly == 0 {
        return format!("all {targets} mounts came up and ended cleanly\n");
    }
    let errors = if ended_badly == 0 {
        String::new()
    } else {
        format!(", {ended_badly} ended with an error")
    };
    format!(
        "{came_up} of {targets} mounts came up{errors}; run `s3drive mounts` to see what is live\n"
    )
}

/// One line out, flushed: a supervisor that is about to block has to say what
/// it started before it does.
pub(crate) fn print_line(text: &str) {
    use std::io::Write as _;

    print!("{text}");
    let _ = std::io::stdout().flush();
}

/// The argument vector one child is started with.
///
/// `--config` is absolute because the child inherits whatever the supervisor was
/// started with (a logon task starts in `System32`), and a relative document
/// path would then point at nothing.
#[must_use]
pub fn mount_args(config: &Path, target: &Target, recovery: Recovery) -> Vec<String> {
    let mut args = vec![
        "--config".to_owned(),
        config.display().to_string(),
        "mount".to_owned(),
        target.name.clone(),
    ];
    if !recovery.settles() {
        args.push("--no-recover".to_owned());
    } else if recovery.sweeps() {
        args.push("--sweep".to_owned());
    }
    args
}
