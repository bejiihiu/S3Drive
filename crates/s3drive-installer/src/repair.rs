//! Repair: check what setup left behind, and put back what went missing.
//!
//! Repair never rewrites the configuration or the keys: those are a person's
//! answers, and guessing them would be worse than reporting them. It restores
//! the mechanical parts -- the binary, the service, the logon task -- and says
//! plainly when the answer is "run reconfigure".

use s3drive_service::{DISPLAY_NAME, MOUNT_TASK_ARGS, ServiceStart, ServiceStatus};

use crate::error::InstallerError;
use crate::fsutil;
use crate::install::Context;
use crate::manifest::Manifest;
use crate::plan::AutostartMode;
use crate::report::{Report, State};
use crate::secret;

pub fn repair(ctx: &Context) -> Result<Report, InstallerError> {
    let manifest_path = ctx.layout.manifest();
    if !manifest_path.is_file() {
        return Err(InstallerError::NotInstalled {
            path: ctx.layout.data_dir().to_path_buf(),
        });
    }
    let manifest = Manifest::load(&manifest_path)?;
    let mut report = Report::default();

    check_binary(ctx, &mut report)?;
    check_winfsp(ctx, &mut report)?;
    check_config(ctx, &mut report)?;
    check_credentials(ctx, &mut report)?;
    match manifest.autostart_mode() {
        AutostartMode::Service => {
            check_service(ctx, &mut report)?;
            report.push(
                State::Warn,
                "autostart",
                "the service mounts no drive: the volume appears when you run `s3drive mount`. \
                 Switch to the logon task with `s3drive setup reconfigure` to get it at sign-in",
            );
        }
        AutostartMode::LogonTask => check_logon_task(ctx, &mut report)?,
        AutostartMode::None => report.push(
            State::Skipped,
            "autostart",
            "off; run `s3drive mount --all` when you want the drive",
        ),
    }
    if manifest.version != crate::VERSION {
        report.push(
            State::Skipped,
            "version",
            format!(
                "installed by {0}, this installer is {1}; run install to update",
                manifest.version,
                crate::VERSION
            ),
        );
    }
    Ok(report)
}

fn check_binary(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    let target = ctx.layout.binary();
    if target.is_file() {
        report.push(State::Done, "binary", target.display().to_string());
        return Ok(());
    }
    match fsutil::copy_atomic(&ctx.source_binary, &target) {
        Ok(_) => {
            report.push(
                State::Repaired,
                "binary",
                format!("was missing, restored at {}", target.display()),
            );
            Ok(())
        }
        Err(error) => {
            report.push(State::Failed, "binary", error.to_string());
            Ok(())
        }
    }
}

/// The runtime DLL is part of the install: put it back from the machine's
/// WinFsp runtime when it went missing, and say plainly when there is no
/// runtime to put back.
fn check_winfsp(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    match crate::winfsp::sync(&ctx.layout, ctx.winfsp.as_ref()) {
        Ok(crate::winfsp::Placement::Already { target }) => {
            report.push(State::Done, "winfsp runtime", target.display().to_string());
        }
        Ok(crate::winfsp::Placement::Copied { target, .. }) => report.push(
            State::Repaired,
            "winfsp runtime",
            format!(
                "was missing or outdated, restored at {} from the installed WinFsp runtime",
                target.display()
            ),
        ),
        Err(error) => report.push(State::Failed, "winfsp runtime", error.to_string()),
    }
    Ok(())
}

fn check_config(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    let path = ctx.layout.config();
    match s3drive_config::Config::load(&path) {
        Ok(config) => {
            report.push(
                State::Done,
                "config",
                format!("{} ({} mounts)", path.display(), config.mounts.len()),
            );
            Ok(())
        }
        Err(error) => {
            report.push(
                State::Failed,
                "config",
                format!("{error}; run `s3drive setup reconfigure` to write it again"),
            );
            Ok(())
        }
    }
}

fn check_credentials(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    match secret::read(&ctx.layout) {
        Ok(_) => {
            report.push(State::Done, "credentials", "decrypt with this account");
            Ok(())
        }
        Err(error) => {
            report.push(
                State::Failed,
                "credentials",
                format!("{error}; run `s3drive setup reconfigure` to store the keys again"),
            );
            Ok(())
        }
    }
}

fn check_service(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    let service = ctx.service();
    let status = service.status()?;
    if status == ServiceStatus::Running {
        report.push(
            State::Done,
            "service",
            format!("{} is running", service.name()),
        );
        return Ok(());
    }
    let outcome = if status == ServiceStatus::NotInstalled {
        service
            .install(
                &ctx.layout.binary(),
                crate::install::SERVICE_ARGS,
                DISPLAY_NAME,
                ServiceStart::Auto,
            )
            .and_then(|_| service.start())
    } else {
        service.start()
    };
    match outcome {
        Ok(()) => report.push(
            State::Repaired,
            "service",
            format!("{} was {status}, registered and started", service.name()),
        ),
        Err(error) => report.push(State::Failed, "service", error.to_string()),
    }
    Ok(())
}

fn check_logon_task(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    let autostart = ctx.autostart();
    if autostart.is_enabled()? {
        report.push(
            State::Done,
            "logon task",
            format!("{} is in the scheduler", autostart.task_name()),
        );
        return Ok(());
    }
    match autostart.enable(&ctx.layout.binary(), MOUNT_TASK_ARGS) {
        Ok(()) => report.push(
            State::Repaired,
            "logon task",
            format!("{} was missing, created again", autostart.task_name()),
        ),
        Err(error) => {
            let detail = match error {
                s3drive_service::ServiceError::Command { .. } => InstallerError::LogonTask {
                    detail: error.to_string(),
                }
                .to_string(),
                other => other.to_string(),
            };
            report.push(State::Failed, "logon task", detail);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::install::{InstallRequest, install};
    use crate::plan::Credentials;
    use crate::testkit::{FakeHost, context, sample_plan, temp_layout};
    use std::sync::Arc;

    fn installed(
        name: &str,
        autostart: AutostartMode,
    ) -> (
        s3drive_testkit::TestDir,
        crate::Layout,
        std::path::PathBuf,
        Arc<FakeHost>,
    ) {
        let (dir, layout, source) = temp_layout(name);
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let request = InstallRequest {
            plan: sample_plan(autostart),
            credentials: Credentials::new("AKIAEXAMPLE", "secret-value"),
            replace_existing: true,
        };
        install(&ctx, &request).unwrap();
        (dir, layout, source, host)
    }

    #[test]
    fn a_machine_with_no_autostart_repairs_only_its_files() {
        let (_dir, layout, source, host) = installed("repair-no-autostart", AutostartMode::None);
        let ctx = context(&layout, &source, &host, false);
        let report = repair(&ctx).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("autostart"), Some(State::Skipped));
        // repair restores what the manifest names and invents no autostart
        assert!(!*host.task_present.lock().unwrap());
        assert_eq!(host.count("sc.exe", "create"), 0, "{:?}", host.verbs());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_service_install_is_repaired_with_the_warning_it_carries() {
        let (_dir, layout, source, host) = installed("repair-service-warn", AutostartMode::Service);
        let ctx = context(&layout, &source, &host, true);
        let report = repair(&ctx).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("service"), Some(State::Done));
        assert_eq!(report.state_of("autostart"), Some(State::Warn));
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_healthy_install_repairs_nothing() {
        let (_dir, layout, source, host) = installed("repair-healthy", AutostartMode::Service);
        let ctx = context(&layout, &source, &host, true);
        let report = repair(&ctx).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        for name in ["binary", "config", "credentials", "service"] {
            assert_eq!(report.state_of(name), Some(State::Done), "{}", name);
        }
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_deleted_binary_is_restored_from_the_installer() {
        let (_dir, layout, source, host) = installed("repair-binary", AutostartMode::LogonTask);
        std::fs::remove_file(layout.binary()).unwrap();
        let ctx = context(&layout, &source, &host, true);
        let report = repair(&ctx).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("binary"), Some(State::Repaired));
        assert!(layout.binary().is_file());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// Repair restores the one file the manifest names, and nothing else: the
    /// answer to "where is the binary" is `bin\s3drive.exe` whatever setup ran
    /// from.
    #[test]
    fn repair_restores_the_single_named_binary() {
        let (_dir, layout, source, host) = installed("repair-one-binary", AutostartMode::LogonTask);
        let manifest = Manifest::load(&layout.manifest()).unwrap();
        assert_eq!(manifest.binary, layout.binary());
        std::fs::remove_file(layout.binary()).unwrap();
        let ctx = context(&layout, &source, &host, true);
        let report = repair(&ctx).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("binary"), Some(State::Repaired));
        let names: Vec<String> = std::fs::read_dir(layout.bin_dir())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            names.len(),
            2,
            "the binary and the WinFsp runtime DLL: {names:?}"
        );
        assert!(names.iter().any(|name| name == "s3drive.exe"), "{names:?}");
        assert!(
            names.iter().any(|name| name == "winfsp-x64.dll"),
            "{names:?}"
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn repair_re_copies_the_winfsp_runtime_when_absent() {
        let (_dir, layout, source, host) = installed("repair-winfsp", AutostartMode::LogonTask);
        let runtime = crate::testkit::fake_winfsp(&layout);
        std::fs::remove_file(layout.winfsp_dll()).unwrap();
        let ctx = context(&layout, &source, &host, true);
        let report = repair(&ctx).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("winfsp runtime"), Some(State::Repaired));
        assert_eq!(
            std::fs::read(layout.winfsp_dll()).unwrap(),
            std::fs::read(&runtime).unwrap()
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn repair_without_a_winfsp_runtime_fails_with_the_remedy() {
        let (_dir, layout, source, host) = installed("repair-no-winfsp", AutostartMode::LogonTask);
        let mut ctx = context(&layout, &source, &host, true);
        ctx.winfsp = Arc::new(crate::testkit::FakeWinFsp::missing());
        let report = repair(&ctx).unwrap();
        assert!(!report.all_ok());
        assert_eq!(report.state_of("winfsp runtime"), Some(State::Failed));
        let line = report
            .lines()
            .iter()
            .find(|line| line.name == "winfsp runtime")
            .unwrap();
        assert!(line.detail.contains("winfsp.dev"), "{}", line.detail);
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_stopped_service_is_started_again() {
        let (_dir, layout, source, host) = installed("repair-service", AutostartMode::Service);
        *host.running.lock().unwrap() = false;
        let ctx = context(&layout, &source, &host, true);
        let report = repair(&ctx).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("service"), Some(State::Repaired));
        assert!(*host.running.lock().unwrap());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_missing_logon_task_is_put_back() {
        let (_dir, layout, source, host) = installed("repair-task", AutostartMode::LogonTask);
        *host.task_present.lock().unwrap() = false;
        let ctx = context(&layout, &source, &host, true);
        let report = repair(&ctx).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("logon task"), Some(State::Repaired));
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// The gap an interrupted install left: the manifest says logon-task but the
    /// scheduler has no task. Repair has to notice the claim without the task
    /// and create it, even from a non-elevated console whose scheduler refuses
    /// `/RL HIGHEST`.
    #[test]
    fn a_manifest_claiming_the_logon_task_without_one_is_detected_and_fixed() {
        let (_dir, layout, source, _host) = installed("repair-task-gap", AutostartMode::LogonTask);
        let manifest = Manifest::load(&layout.manifest()).unwrap();
        assert_eq!(manifest.autostart_mode(), AutostartMode::LogonTask);
        let host = Arc::new(FakeHost::new().refusing_highest());
        assert!(
            !*host.task_present.lock().unwrap(),
            "no task on the machine"
        );
        let ctx = context(&layout, &source, &host, false);
        let report = repair(&ctx).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("logon task"), Some(State::Repaired));
        assert!(*host.task_present.lock().unwrap());
        let create = host
            .calls()
            .into_iter()
            .find(|(program, args)| {
                program == "schtasks.exe" && args.first().map(String::as_str) == Some("/Create")
            })
            .unwrap();
        assert!(!create.1.iter().any(|arg| arg == "/RL"), "{:?}", create.1);
        assert_eq!(
            Manifest::load(&layout.manifest()).unwrap().autostart_mode(),
            AutostartMode::LogonTask
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// An existing document with managed + empty prefix used to pass validation
    /// and only failed at mount. Repair reports it against the config step,
    /// naming the field, instead of pretending the config is fine.
    #[test]
    fn a_managed_mount_with_an_empty_prefix_is_reported_not_mounted() {
        let (_dir, layout, source, host) =
            installed("repair-managed-prefix", AutostartMode::LogonTask);
        let config_text = std::fs::read_to_string(layout.config()).unwrap();
        let broken = config_text.replace("prefix = \"s3drive\"", "prefix = \"\"");
        assert_ne!(
            broken, config_text,
            "the sample install is managed + s3drive"
        );
        std::fs::write(layout.config(), broken).unwrap();
        let ctx = context(&layout, &source, &host, true);
        let report = repair(&ctx).unwrap();
        assert!(!report.all_ok());
        assert_eq!(report.state_of("config"), Some(State::Failed));
        let line = report
            .lines()
            .iter()
            .find(|line| line.name == "config")
            .unwrap();
        assert!(
            line.detail.contains("mounts.default.prefix"),
            "{}",
            line.detail
        );
        assert!(line.detail.contains("managed"), "{}", line.detail);
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_broken_config_is_reported_not_guessed() {
        let (_dir, layout, source, host) = installed("repair-config", AutostartMode::LogonTask);
        std::fs::write(layout.config(), "not = [toml").unwrap();
        let ctx = context(&layout, &source, &host, true);
        let report = repair(&ctx).unwrap();
        assert!(!report.all_ok());
        assert_eq!(report.state_of("config"), Some(State::Failed));
        let line = report
            .lines()
            .iter()
            .find(|line| line.name == "config")
            .unwrap();
        assert!(line.detail.contains("reconfigure"), "{}", line.detail);
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn missing_credentials_are_reported_not_guessed() {
        let (_dir, layout, source, host) = installed("repair-creds", AutostartMode::LogonTask);
        std::fs::remove_file(layout.credentials()).unwrap();
        let ctx = context(&layout, &source, &host, true);
        let report = repair(&ctx).unwrap();
        assert!(!report.all_ok());
        assert_eq!(report.state_of("credentials"), Some(State::Failed));
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_repair_that_cannot_restore_the_task_reports_it() {
        let (_dir, layout, source, _host) = installed("repair-refused", AutostartMode::LogonTask);
        let refusing = Arc::new(FakeHost::new().refusing_tasks());
        let ctx = context(&layout, &source, &refusing, false);
        let report = repair(&ctx).unwrap();
        assert!(!report.all_ok());
        assert_eq!(report.state_of("logon task"), Some(State::Failed));
        let line = report
            .lines()
            .iter()
            .find(|line| line.name == "logon task")
            .unwrap();
        assert!(line.detail.contains("administrator"), "{}", line.detail);
        assert!(
            line.detail.contains("keys are installed"),
            "{}",
            line.detail
        );
        assert!(
            line.detail.contains("logon task does not exist"),
            "{}",
            line.detail
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn repairing_a_machine_without_a_manifest_is_refused() {
        let (_dir, layout, source) = temp_layout("repair-absent");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let error = repair(&ctx).unwrap_err();
        assert!(
            matches!(error, InstallerError::NotInstalled { .. }),
            "{error}"
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }
}
