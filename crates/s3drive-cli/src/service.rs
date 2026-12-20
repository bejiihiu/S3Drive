//! `s3drive service ...` -- drive the SCM and the logon task.
//!
//! Thin on purpose: every decision lives in `s3drive-service` (which verbs,
//! which quotes, what a missing service means). This module resolves the
//! binary, calls one method and words the result for a person.

use std::path::Path;

use s3drive_service::{
    Autostart, Installation, MOUNT_TASK_ARGS, ServiceManager, ServiceStart, ServiceStatus,
};

use crate::error::CliError;

/// Arguments the SCM hands the binary when it starts the service. `main`
/// recognises them and enters the dispatcher instead of the CLI.
pub const SERVICE_ARGS: &str = "service run";

pub fn install(
    service: &ServiceManager,
    autostart: &Autostart,
    binary: &Path,
    start: ServiceStart,
    with_autostart: bool,
) -> Result<String, CliError> {
    let installation =
        service.install(binary, SERVICE_ARGS, s3drive_service::DISPLAY_NAME, start)?;
    let mut out = match installation {
        Installation::Created => format!(
            "installed service {} pointing at {}\n",
            service.name(),
            binary.display()
        ),
        Installation::AlreadyPresent => format!(
            "service {} was already installed; its registration still points at \
             whatever it was created with (this binary is {})\n",
            service.name(),
            binary.display()
        ),
    };
    if with_autostart {
        autostart.enable(binary, MOUNT_TASK_ARGS)?;
        out.push_str(&format!(
            "installed logon task {} (runs `{}` at sign-in)\n",
            autostart.task_name(),
            MOUNT_TASK_ARGS
        ));
    }
    Ok(out)
}

pub fn uninstall(service: &ServiceManager, autostart: &Autostart) -> Result<String, CliError> {
    let removed = service.uninstall()?;
    let task_removed = autostart.disable()?;
    let mut out = if removed {
        format!("removed service {}\n", service.name())
    } else {
        format!("service {} was not installed\n", service.name())
    };
    out.push_str(&format!(
        "{} logon task {}\n",
        if task_removed { "removed" } else { "no" },
        autostart.task_name()
    ));
    Ok(out)
}

pub fn start(service: &ServiceManager) -> Result<String, CliError> {
    match service.status()? {
        ServiceStatus::NotInstalled => Err(not_installed(service)),
        _ => {
            service.start()?;
            Ok(format!("started service {}\n", service.name()))
        }
    }
}

pub fn stop(service: &ServiceManager) -> Result<String, CliError> {
    match service.status()? {
        ServiceStatus::NotInstalled => Err(not_installed(service)),
        ServiceStatus::Stopped => Ok(format!("service {} is already stopped\n", service.name())),
        _ => {
            service.stop()?;
            Ok(format!("stopped service {}\n", service.name()))
        }
    }
}

pub fn status(service: &ServiceManager) -> Result<String, CliError> {
    let state = service.status()?;
    Ok(format!("service {}: {state}\n", service.name()))
}

pub fn autostart_status(autostart: &Autostart) -> Result<String, CliError> {
    let enabled = autostart.is_enabled()?;
    Ok(format!(
        "logon task {}: {}\n",
        autostart.task_name(),
        if enabled { "enabled" } else { "not installed" }
    ))
}

pub fn autostart_enable(autostart: &Autostart, binary: &Path) -> Result<String, CliError> {
    autostart.enable(binary, MOUNT_TASK_ARGS)?;
    Ok(format!(
        "enabled logon task {} (runs `{}` at sign-in)\n",
        autostart.task_name(),
        MOUNT_TASK_ARGS
    ))
}

pub fn autostart_disable(autostart: &Autostart) -> Result<String, CliError> {
    let removed = autostart.disable()?;
    Ok(format!(
        "{} logon task {}\n",
        if removed { "removed" } else { "no" },
        autostart.task_name()
    ))
}

fn not_installed(service: &ServiceManager) -> CliError {
    CliError::Message(format!(
        "service {} is not installed; run `s3drive service install` first",
        service.name()
    ))
}

/// A manager and autostart that talk to the real SCM. One place for the
/// Windows-only construction so the rest of the module stays testable.
pub fn system() -> (ServiceManager, Autostart) {
    (
        ServiceManager::system(s3drive_service::SERVICE_NAME),
        Autostart::system(),
    )
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_service::{CommandOutput, CommandRunner, ServiceError};
    use std::sync::{Arc, Mutex};

    /// Answers from a queue-free reply and records what was asked.
    struct Fake {
        reply: CommandOutput,
        calls: Mutex<Vec<(String, Vec<String>)>>,
    }

    impl Fake {
        fn new(reply: CommandOutput) -> Arc<Self> {
            Arc::new(Self {
                reply,
                calls: Mutex::new(Vec::new()),
            })
        }
    }

    impl CommandRunner for Fake {
        fn run(&self, program: &str, raw_args: &[String]) -> Result<CommandOutput, ServiceError> {
            self.calls
                .lock()
                .unwrap()
                .push((program.to_owned(), raw_args.to_vec()));
            Ok(self.reply.clone())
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

    fn missing() -> CommandOutput {
        CommandOutput {
            success: false,
            exit_code: Some(1060),
            stdout: String::new(),
            stderr: "[SC] OpenService FAILED 1060:".to_owned(),
        }
    }

    fn manager(fake: &Arc<Fake>) -> ServiceManager {
        let runner: Arc<Fake> = Arc::clone(fake);
        ServiceManager::new("S3Drive", runner)
    }

    fn autostart(fake: &Arc<Fake>) -> Autostart {
        let runner: Arc<Fake> = Arc::clone(fake);
        Autostart::new(s3drive_service::MOUNT_TASK_NAME, runner)
    }

    #[test]
    fn install_registers_the_service_with_the_run_arguments() {
        let fake = Fake::new(ok("SUCCESS"));
        let task = Fake::new(ok(""));
        let binary = std::env::current_exe().unwrap();
        let text = install(
            &manager(&fake),
            &autostart(&task),
            &binary,
            ServiceStart::Auto,
            false,
        )
        .unwrap();
        assert!(text.contains("installed service"), "{text}");
        let calls = fake.calls.lock().unwrap();
        let args = &calls[0].1;
        assert_eq!(args[0], "create");
        assert!(args[2].ends_with("\" service run\""), "{:?}", args[2]);
        // no logon task unless asked for
        assert!(task.calls.lock().unwrap().is_empty());
    }

    #[test]
    fn install_can_also_install_the_logon_task() {
        let service = Fake::new(ok("SUCCESS"));
        let task = Fake::new(ok("SUCCESS"));
        let binary = std::env::current_exe().unwrap();
        let text = install(
            &manager(&service),
            &autostart(&task),
            &binary,
            ServiceStart::Demand,
            true,
        )
        .unwrap();
        assert!(text.contains("logon task"), "{text}");
        let calls = task.calls.lock().unwrap();
        assert_eq!(calls[0].0, "schtasks.exe");
        assert_eq!(calls[0].1[0], "/Create");
    }

    #[test]
    fn a_repeated_install_says_the_registration_stayed_as_it_was() {
        let exists = CommandOutput {
            success: false,
            exit_code: Some(1073),
            stdout: String::new(),
            stderr: "[SC] CreateService FAILED 1073:".to_owned(),
        };
        let fake = Fake::new(exists);
        let binary = std::env::current_exe().unwrap();
        let text = install(
            &manager(&fake),
            &autostart(&Fake::new(ok(""))),
            &binary,
            ServiceStart::Auto,
            false,
        )
        .unwrap();
        assert!(text.contains("already installed"), "{text}");
        assert!(
            !text.starts_with("installed service"),
            "a no-op install must not claim it registered anything: {text}"
        );
    }

    #[test]
    fn uninstall_reports_both_halves() {
        let service = Fake::new(missing());
        let task = Fake::new(missing());
        let text = uninstall(&manager(&service), &autostart(&task)).unwrap();
        assert!(text.contains("was not installed"), "{text}");
        assert!(text.contains("no logon task"), "{text}");
    }

    #[test]
    fn start_refuses_an_uninstalled_service_instead_of_shelling_out() {
        let fake = Fake::new(missing());
        let err = start(&manager(&fake)).unwrap_err();
        assert!(err.to_string().contains("not installed"), "{err}");
        // only the status query happened, no `sc start`
        assert_eq!(fake.calls.lock().unwrap().len(), 1);
    }

    #[test]
    fn stop_of_a_stopped_service_is_a_no_op() {
        let fake = Fake::new(ok("STATE : 1  STOPPED"));
        let text = stop(&manager(&fake)).unwrap();
        assert!(text.contains("already stopped"), "{text}");
        assert_eq!(fake.calls.lock().unwrap().len(), 1);
    }

    #[test]
    fn status_prints_the_scm_state() {
        let fake = Fake::new(ok("STATE              : 4  RUNNING"));
        let text = status(&manager(&fake)).unwrap();
        assert!(text.contains("running"), "{text}");
    }

    #[test]
    fn autostart_status_reads_the_scheduler() {
        let fake = Fake::new(ok("TaskName: S3Drive-Mount"));
        let text = autostart_status(&autostart(&fake)).unwrap();
        assert!(text.contains("enabled"), "{text}");
    }

    #[test]
    fn autostart_disable_reports_a_missing_task() {
        let fake = Fake::new(missing());
        let text = autostart_disable(&autostart(&fake)).unwrap();
        assert!(text.contains("no logon task"), "{text}");
    }
}
