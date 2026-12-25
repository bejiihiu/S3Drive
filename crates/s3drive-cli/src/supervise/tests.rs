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

    /// A mount that is still starting when the budget runs out and then fails.
    fn slow_then_failing(live: std::sync::Arc<Live>, code: i32) -> Self {
        Self {
            comes_up: false,
            code,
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

/// A run that started nothing has no volume of its own to boast about: every
/// target was already up, so "came up" would credit this process with somebody
/// else's work.
#[test]
fn a_run_where_everything_was_already_up_says_so() {
    let (live, _spawner, probe) = stage();
    FakeProbe::already(&live, &["work", "archive"]);
    let spawner = FakeSpawner::ending(live, 0);
    let supervisor = Supervisor::with_budget(&spawner, &probe, START_BUDGET);
    let summary = supervisor.run(&targets(&["work", "archive"])).unwrap();

    assert!(spawner.spawned().is_empty(), "nothing needed starting");
    assert_eq!(summary.code, 0, "{}", summary.text);
    assert!(
        summary.text.contains("all 2 mounts were already up"),
        "{}",
        summary.text
    );
    assert!(
        !summary.text.contains("came up and ended cleanly"),
        "no volume of this run came up: {}",
        summary.text
    );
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

/// The start-up check is progress, not a verdict. A mount that is still
/// settling when the budget runs out and then ends cleanly *did* come up --
/// `mount` only exits 0 after a volume served -- so the run must not report a
/// volume that was working as a failed start.
#[test]
fn a_mount_that_is_still_starting_when_the_budget_runs_out_is_not_a_failure() {
    let (live, _spawner, probe) = stage();
    let spawner = FakeSpawner::slow(live);
    let supervisor = Supervisor::with_budget(&spawner, &probe, Duration::ZERO);
    let summary = supervisor.run(&targets(&["work"])).unwrap();

    assert_eq!(summary.code, 0, "{}", summary.text);
    assert!(
        summary.text.contains("this run never saw its volume"),
        "the check's blind spot is said, not hidden: {}",
        summary.text
    );
    assert!(
        summary
            .text
            .contains("all 1 mounts came up (1 that the start check never saw)"),
        "{}",
        summary.text
    );
}

/// The other half of the same rule: a mount the check never saw and that ends
/// with an error is a failed start, however long it took to die.
#[test]
fn a_mount_that_dies_after_the_start_check_is_still_a_failed_start() {
    let (live, _spawner, probe) = stage();
    let spawner = FakeSpawner::slow_then_failing(live, 3);
    let supervisor = Supervisor::with_budget(&spawner, &probe, Duration::ZERO);
    let summary = supervisor.run(&targets(&["work"])).unwrap();

    assert_eq!(
        summary.code,
        crate::EXIT_INCOMPLETE_STEPS,
        "{}",
        summary.text
    );
    assert!(
        summary
            .text
            .contains("ended with 3 and this run never saw a volume"),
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
