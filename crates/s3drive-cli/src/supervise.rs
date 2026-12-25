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

use std::path::{Path, PathBuf};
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
                    "{} on {}: already up\n",
                    target.name, target.letter
                ));
                already += 1;
                continue;
            }
            match self.spawner.spawn(target) {
                Ok(child) => {
                    print_line(&format!(
                        "{} on {}: starting (pid {})\n",
                        target.name,
                        target.letter,
                        child.pid()
                    ));
                    children.push(child);
                }
                Err(error) => {
                    print_line(&format!("{} on {}: {error}\n", target.name, target.letter));
                }
            }
        }

        let mut place = vec![Place::Waiting; children.len()];
        self.await_start(&mut children, &mut place);

        let came_up = already + place.iter().filter(|place| **place == Place::Up).count();
        let mut text = String::new();
        let mut ended_badly = 0_usize;
        if !children.is_empty() {
            print_line(&format!(
                "supervising {} mounts; `s3drive unmount --all` or Ctrl+C takes them down\n",
                children.len()
            ));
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

/// The Windows supervisor: `std::process::Child` values in one job object.
pub struct SystemSpawner {
    exe: PathBuf,
    config: PathBuf,
    recovery: Recovery,
    job: Job,
}

impl SystemSpawner {
    /// Bind the spawner to this executable and one document.
    ///
    /// # Errors
    ///
    /// the document path cannot be made absolute, this executable cannot be
    /// found, or the job object could not be created or configured.
    pub fn new(config: &Path, recovery: Recovery) -> Result<Self, CliError> {
        Ok(Self {
            exe: std::env::current_exe()?,
            config: std::path::absolute(config)?,
            recovery,
            job: Job::create()?,
        })
    }
}

impl Spawner for SystemSpawner {
    fn spawn(&self, target: &Target) -> Result<Box<dyn Child>, CliError> {
        let mut command = std::process::Command::new(&self.exe);
        command.args(mount_args(&self.config, target, self.recovery));
        // stdout and stderr are inherited on purpose: prefixing a volume's
        // output with the name it already prints costs a pipe and a thread per
        // mount, and buys a reader nothing
        let child = command.spawn().map_err(|error| {
            CliError::message(format!("could not start `{}`: {error}", self.exe.display()))
        })?;
        if let Err(error) = self.job.assign(&child) {
            // a child the job does not hold would outlive its supervisor
            let mut child = child;
            let _ = child.kill();
            let _ = child.wait();
            return Err(error);
        }
        Ok(Box::new(SystemChild {
            name: target.name.clone(),
            child,
        }))
    }

    fn wait_all(&self, handles: &[usize]) -> Result<(), CliError> {
        wait_for_all(handles)
    }
}

/// One `s3drive mount <name>` process.
struct SystemChild {
    name: String,
    child: std::process::Child,
}

impl Child for SystemChild {
    fn name(&self) -> &str {
        &self.name
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn poll(&mut self) -> Result<Option<i32>, CliError> {
        let status = self.child.try_wait()?;
        Ok(status.map(|status| status.code().unwrap_or(crate::EXIT_FAILURE.into())))
    }

    fn exit_code(&mut self) -> Result<i32, CliError> {
        let status = self.child.wait()?;
        Ok(status.code().unwrap_or(crate::EXIT_FAILURE.into()))
    }

    fn wait_handle(&self) -> usize {
        use std::os::windows::io::AsRawHandle as _;

        self.child.as_raw_handle() as usize
    }
}

/// The job object every child is assigned to.
struct Job(windows::Win32::Foundation::HANDLE);

impl Job {
    fn create() -> Result<Self, CliError> {
        use windows::Win32::System::JobObjects::{
            CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
            SetInformationJobObject,
        };
        use windows::core::PCWSTR;

        let job = unsafe { CreateJobObjectW(None, PCWSTR::null()) }.map_err(|error| {
            CliError::message(format!(
                "could not create the job object the mounts would live in: {error}"
            ))
        })?;
        let job = Self(job);
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        unsafe {
            SetInformationJobObject(
                job.0,
                JobObjectExtendedLimitInformation,
                &limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION as *const core::ffi::c_void,
                u32::try_from(std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>())
                    .unwrap_or(u32::MAX),
            )
        }
        .map_err(|error| {
            CliError::message(format!(
                "could not make the job object kill its mounts when this process ends: {error}"
            ))
        })?;
        Ok(job)
    }

    fn assign(&self, child: &std::process::Child) -> Result<(), CliError> {
        use std::os::windows::io::AsRawHandle as _;
        use windows::Win32::Foundation::HANDLE;
        use windows::Win32::System::JobObjects::AssignProcessToJobObject;

        let process = HANDLE(child.as_raw_handle() as _);
        unsafe { AssignProcessToJobObject(self.0, process) }.map_err(|error| {
            CliError::message(format!(
                "could not put mount pid {} into the job object: {error}",
                child.id()
            ))
        })
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        use windows::Win32::Foundation::CloseHandle;

        if !self.0.is_invalid() {
            unsafe {
                let _ = CloseHandle(self.0);
            }
        }
    }
}

/// One blocking wait for every child.
fn wait_for_all(handles: &[usize]) -> Result<(), CliError> {
    use windows::Win32::Foundation::{HANDLE, WAIT_OBJECT_0};
    use windows::Win32::System::Threading::{INFINITE, WaitForMultipleObjects};

    if handles.is_empty() {
        return Ok(());
    }
    let handles: Vec<HANDLE> = handles.iter().map(|handle| HANDLE(*handle as _)).collect();
    let event = unsafe { WaitForMultipleObjects(&handles, true, INFINITE) };
    if event == WAIT_OBJECT_0 {
        Ok(())
    } else {
        Err(CliError::message(format!(
            "waiting for {} mount processes failed: {}",
            handles.len(),
            windows::core::Error::from_thread()
        )))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::sync::Mutex;

    use super::*;

    /// The names a mount would report as listening. The fake spawner adds a
    /// name here when it starts one, which is what a real mount does by taking
    /// its event.
    #[derive(Default)]
    struct Live(Mutex<Vec<String>>);

    struct FakeChild {
        name: String,
        pid: u32,
        code: i32,
        ended: bool,
    }

    impl Child for FakeChild {
        fn name(&self) -> &str {
            &self.name
        }

        fn pid(&self) -> u32 {
            self.pid
        }

        fn poll(&mut self) -> Result<Option<i32>, CliError> {
            Ok(if self.ended { Some(self.code) } else { None })
        }

        fn exit_code(&mut self) -> Result<i32, CliError> {
            Ok(self.code)
        }

        fn wait_handle(&self) -> usize {
            usize::try_from(self.pid).unwrap_or_default()
        }
    }

    struct FakeSpawner {
        live: std::sync::Arc<Live>,
        spawned: Mutex<Vec<String>>,
        waited: Mutex<Vec<usize>>,
        fail: bool,
        /// The exit code every started child reports.
        code: i32,
        /// Whether a started child ends immediately.
        ends: bool,
        /// Whether starting one makes its name report as listening.
        comes_up: bool,
    }

    impl FakeSpawner {
        fn of(live: std::sync::Arc<Live>) -> Self {
            Self {
                live,
                spawned: Mutex::new(Vec::new()),
                waited: Mutex::new(Vec::new()),
                fail: false,
                code: 0,
                ends: false,
                comes_up: true,
            }
        }

        /// A mount that appears and then ends with `code`.
        fn ending(live: std::sync::Arc<Live>, code: i32) -> Self {
            Self {
                code,
                ends: true,
                ..Self::of(live)
            }
        }

        /// A mount that ends before its letter ever appears.
        fn dying(live: std::sync::Arc<Live>, code: i32) -> Self {
            Self {
                comes_up: false,
                ..Self::ending(live, code)
            }
        }

        /// A mount that is still starting when the budget runs out.
        fn slow(live: std::sync::Arc<Live>) -> Self {
            Self {
                comes_up: false,
                ..Self::of(live)
            }
        }

        fn failing(live: std::sync::Arc<Live>) -> Self {
            Self {
                fail: true,
                ..Self::of(live)
            }
        }

        fn spawned(&self) -> Vec<String> {
            self.spawned.lock().unwrap().clone()
        }

        fn waited(&self) -> Vec<usize> {
            self.waited.lock().unwrap().clone()
        }
    }

    impl Spawner for FakeSpawner {
        fn spawn(&self, target: &Target) -> Result<Box<dyn Child>, CliError> {
            if self.fail {
                return Err(CliError::message(
                    "could not start `s3drive.exe`: access is denied",
                ));
            }
            self.spawned.lock().unwrap().push(target.name.clone());
            if self.comes_up {
                self.live.0.lock().unwrap().push(target.name.clone());
            }
            let pid = u32::try_from(self.spawned.lock().unwrap().len()).unwrap_or_default();
            Ok(Box::new(FakeChild {
                name: target.name.clone(),
                pid,
                code: self.code,
                ended: self.ends,
            }))
        }

        fn wait_all(&self, handles: &[usize]) -> Result<(), CliError> {
            self.waited.lock().unwrap().extend_from_slice(handles);
            Ok(())
        }
    }

    struct FakeProbe(std::sync::Arc<Live>);

    impl FakeProbe {
        /// Somebody is already up under these names.
        fn already(live: &std::sync::Arc<Live>, names: &[&str]) {
            live.0
                .lock()
                .unwrap()
                .extend(names.iter().map(|name| (*name).to_owned()));
        }
    }

    impl Probe for FakeProbe {
        fn is_listening(&self, name: &str) -> bool {
            self.0.0.lock().unwrap().iter().any(|live| live == name)
        }
    }

    /// A live set, a spawner and the probe that reads it.
    fn stage() -> (std::sync::Arc<Live>, FakeSpawner, FakeProbe) {
        let live = std::sync::Arc::new(Live::default());
        let spawner = FakeSpawner::of(std::sync::Arc::clone(&live));
        (std::sync::Arc::clone(&live), spawner, FakeProbe(live))
    }

    fn targets(names: &[&str]) -> Vec<Target> {
        names
            .iter()
            .enumerate()
            .map(|(index, name)| Target {
                name: (*name).to_owned(),
                letter: format!("{}:", char::from(b'S' + u8::try_from(index).unwrap())),
            })
            .collect()
    }

    #[test]
    fn one_child_per_mount_and_one_wait_for_all_of_them() {
        let (live, _spawner, probe) = stage();
        let spawner = FakeSpawner::ending(live, 0);
        let supervisor = Supervisor::with_budget(&spawner, &probe, START_BUDGET);
        let summary = supervisor.run(&targets(&["work", "archive"])).unwrap();

        assert_eq!(
            spawner.spawned(),
            vec!["work".to_owned(), "archive".to_owned()]
        );
        assert_eq!(spawner.waited(), vec![1, 2], "one wait call, both handles");
        assert_eq!(summary.code, 0, "{}", summary.text);
        assert!(summary.text.contains("ended with 0"), "{}", summary.text);
        assert!(summary.text.contains("all 2 mounts"), "{}", summary.text);
    }

    /// The logon task may run twice (a second logon, a repair). A mount that is
    /// already listening is reported and not started again: a second process on
    /// one name would share one event and the letter would fight.
    #[test]
    fn a_mount_that_is_already_up_is_not_started_again() {
        let (live, _spawner, probe) = stage();
        FakeProbe::already(&live, &["work"]);
        let spawner = FakeSpawner::ending(live, 0);
        let supervisor = Supervisor::with_budget(&spawner, &probe, START_BUDGET);
        let summary = supervisor.run(&targets(&["work", "archive"])).unwrap();

        assert_eq!(spawner.spawned(), vec!["archive".to_owned()]);
        assert_eq!(spawner.waited(), vec![1]);
        assert_eq!(summary.code, 0, "{}", summary.text);
    }

    #[test]
    fn a_child_that_dies_before_its_letter_is_a_failed_start() {
        let (live, _spawner, probe) = stage();
        let spawner = FakeSpawner::dying(live, 3);
        let supervisor = Supervisor::with_budget(&spawner, &probe, START_BUDGET);
        let summary = supervisor.run(&targets(&["work"])).unwrap();

        assert_eq!(
            summary.code,
            crate::EXIT_INCOMPLETE_STEPS,
            "{}",
            summary.text
        );
        assert!(summary.text.contains("0 of 1 mounts"), "{}", summary.text);
        assert!(summary.text.contains("ended with 3"), "{}", summary.text);
    }

    #[test]
    fn a_mount_that_never_appears_is_reported_after_the_budget() {
        let (live, _spawner, probe) = stage();
        let spawner = FakeSpawner::slow(live);
        let supervisor = Supervisor::with_budget(&spawner, &probe, Duration::from_millis(20));
        let summary = supervisor.run(&targets(&["work"])).unwrap();

        assert_eq!(
            summary.code,
            crate::EXIT_INCOMPLETE_STEPS,
            "{}",
            summary.text
        );
        assert!(
            summary.text.contains("0 of 1 mounts came up"),
            "{}",
            summary.text
        );
    }

    /// A mount that came up but exited non-zero (a panic, a kill) is not a
    /// clean run: the wrapper has to see it.
    #[test]
    fn a_mount_that_ends_badly_makes_the_run_incomplete() {
        let (live, _spawner, probe) = stage();
        let spawner = FakeSpawner::ending(live, 2);
        let supervisor = Supervisor::with_budget(&spawner, &probe, START_BUDGET);
        let summary = supervisor.run(&targets(&["work"])).unwrap();

        assert_eq!(
            summary.code,
            crate::EXIT_INCOMPLETE_STEPS,
            "{}",
            summary.text
        );
        assert!(
            summary.text.contains("1 ended with an error"),
            "{}",
            summary.text
        );
    }

    #[test]
    fn nothing_could_be_started_is_exit_one() {
        let (live, _spawner, probe) = stage();
        let spawner = FakeSpawner::failing(live);
        let supervisor = Supervisor::with_budget(&spawner, &probe, START_BUDGET);
        let summary = supervisor.run(&targets(&["work", "archive"])).unwrap();

        assert_eq!(summary.code, crate::EXIT_FAILURE, "{}", summary.text);
        assert!(spawner.spawned().is_empty());
        assert!(summary.text.contains("0 of 2 mounts"), "{}", summary.text);
    }

    #[test]
    fn nothing_to_mount_and_too_many_mounts_are_refused() {
        let (_live, spawner, probe) = stage();
        let supervisor = Supervisor::with_budget(&spawner, &probe, START_BUDGET);
        assert!(supervisor.run(&[]).is_err());

        let many: Vec<Target> = (0..=MAX_MOUNTS)
            .map(|index| Target {
                name: format!("m{index}"),
                letter: "S:".to_owned(),
            })
            .collect();
        let error = supervisor.run(&many).unwrap_err();
        assert!(error.to_string().contains("63"), "{error}");
        assert_eq!(error.exit_code(), crate::EXIT_FAILURE);
    }

    #[test]
    fn a_child_is_started_with_an_absolute_document_and_its_name() {
        let target = Target {
            name: "work".to_owned(),
            letter: "S:".to_owned(),
        };
        let args = mount_args(
            Path::new("C:/ProgramData/S3Drive/config.toml"),
            &target,
            Recovery::default(),
        );
        assert_eq!(
            args,
            vec![
                "--config",
                "C:/ProgramData/S3Drive/config.toml",
                "mount",
                "work"
            ]
        );
        let sweeping = mount_args(
            Path::new("C:/c.toml"),
            &target,
            Recovery::from_flags(false, true),
        );
        assert_eq!(sweeping.last().map(String::as_str), Some("--sweep"));
        let skipping = mount_args(
            Path::new("C:/c.toml"),
            &target,
            Recovery::from_flags(true, false),
        );
        assert_eq!(skipping.last().map(String::as_str), Some("--no-recover"));
    }
}
