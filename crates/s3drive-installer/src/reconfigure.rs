//! Reconfigure: change the plan on a machine that is already installed.
//!
//! Same writes as install minus the binary copy (the installed binary is the
//! thing we are running), plus what install never has to do: switch the
//! autostart mode. Going service -> logon-task means the service registration
//! has to go, the other way round means the logon task has to go, and going to
//! `none` means both, or the machine ends up mounting the same bucket twice.

use s3drive_service::ServiceStatus;

use crate::error::InstallerError;
use crate::install::{Context, InstallRequest, start_logon_task, start_service, write_config};
use crate::manifest::Manifest;
use crate::plan::AutostartMode;
use crate::report::{Report, State};
use crate::secret;

pub fn reconfigure(ctx: &Context, request: &InstallRequest) -> Result<Report, InstallerError> {
    if !ctx.layout.config().is_file() && !ctx.layout.manifest().is_file() {
        return Err(InstallerError::NotInstalled {
            path: ctx.layout.data_dir().to_path_buf(),
        });
    }
    let plan = &request.plan;
    plan.validate()?;
    if plan.autostart == AutostartMode::Service && !ctx.is_admin {
        return Err(InstallerError::AdminRequired);
    }

    ctx.layout.create_dirs()?;
    let mut report = Report::default();
    report.push(
        State::Skipped,
        "binary",
        format!("kept at {}", ctx.layout.binary().display()),
    );
    crate::install::place_winfsp(ctx, &mut report)?;
    write_config(ctx, plan, &mut report)?;
    secret::write(
        &ctx.layout,
        &request.credentials,
        secret::scope_for(plan.autostart),
        ctx.runner.as_ref(),
    )?;
    report.push(
        State::Done,
        "credentials",
        format!(
            "encrypted with DPAPI at {}",
            ctx.layout.credentials().display()
        ),
    );
    match plan.autostart {
        AutostartMode::Service => {
            let removed = ctx.autostart().disable()?;
            if removed {
                report.push(
                    State::Done,
                    "logon task",
                    "removed; the service is the autostart now (it mounts no drive yet)",
                );
            }
            start_service(ctx, &mut report)?;
        }
        AutostartMode::LogonTask => {
            remove_service_if_present(ctx, &mut report)?;
            start_logon_task(ctx, &mut report)?;
        }
        AutostartMode::None => {
            let removed = ctx.autostart().disable()?;
            report.push(
                if removed { State::Done } else { State::Skipped },
                "logon task",
                if removed {
                    "removed; no autostart from now on"
                } else {
                    "was not in the scheduler"
                },
            );
            remove_service_if_present(ctx, &mut report)?;
        }
    }
    for warning in plan.warnings() {
        report.push(State::Warn, "autostart", warning);
    }
    Manifest::for_plan(plan, &ctx.layout).save(&ctx.layout.manifest())?;
    report.push(
        State::Done,
        "manifest",
        ctx.layout.manifest().display().to_string(),
    );
    Ok(report)
}

/// Drop the SCM registration when there is one. A standard user cannot do this,
/// so an install that only ever used the logon task is the clean path; when a
/// service is really there, say what is missing instead of half-finishing.
fn remove_service_if_present(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    let service = ctx.service();
    match service.status()? {
        ServiceStatus::NotInstalled => {
            report.push(State::Skipped, "service", "not registered");
            Ok(())
        }
        status if !ctx.is_admin => {
            report.push(
                State::Failed,
                "service",
                format!(
                    "{status}; removing it needs an elevated console -- rerun as administrator"
                ),
            );
            Ok(())
        }
        status => {
            if status.is_running() {
                service.stop()?;
            }
            service.uninstall()?;
            report.push(
                State::Done,
                "service",
                "stopped and unregistered; the logon task takes over the mount",
            );
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::install::install;
    use crate::plan::Credentials;
    use crate::testkit::{FakeHost, context, sample_plan, temp_layout};
    use std::sync::Arc;

    fn request(autostart: AutostartMode) -> InstallRequest {
        InstallRequest {
            plan: sample_plan(autostart),
            credentials: Credentials::new("AKIAEXAMPLE", "secret-value"),
            replace_existing: true,
        }
    }

    #[test]
    fn reconfiguring_an_installed_machine_rewrites_the_config() {
        let (_dir, layout, source) = temp_layout("reconfigure");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        install(&ctx, &request(AutostartMode::LogonTask)).unwrap();

        let mut request = request(AutostartMode::LogonTask);
        request.plan.bucket = "other-bucket".to_owned();
        request.plan.drive_letter = "T:".to_owned();
        let report = reconfigure(&ctx, &request).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        let config = s3drive_config::Config::load(&layout.config()).unwrap();
        assert_eq!(config.mounts["default"].bucket, "other-bucket");
        assert_eq!(config.mounts["default"].drive_letter, "T:");
        // the binary is not copied again -- it is what we are running
        assert_eq!(report.state_of("binary"), Some(State::Skipped));
        assert!(layout.winfsp_dll().is_file());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn reconfigure_puts_the_winfsp_runtime_back() {
        let (_dir, layout, source) = temp_layout("reconfigure-winfsp");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        install(&ctx, &request(AutostartMode::LogonTask)).unwrap();
        std::fs::remove_file(layout.winfsp_dll()).unwrap();
        let report = reconfigure(&ctx, &request(AutostartMode::LogonTask)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("winfsp runtime"), Some(State::Done));
        assert!(layout.winfsp_dll().is_file());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn reconfiguring_without_a_winfsp_runtime_is_a_named_failure() {
        let (_dir, layout, source) = temp_layout("reconfigure-no-winfsp");
        let host = Arc::new(FakeHost::new());
        let mut ctx = context(&layout, &source, &host, true);
        install(&ctx, &request(AutostartMode::LogonTask)).unwrap();
        std::fs::remove_file(layout.winfsp_dll()).unwrap();
        ctx.winfsp = Arc::new(crate::testkit::FakeWinFsp::missing());
        let error = reconfigure(&ctx, &request(AutostartMode::LogonTask)).unwrap_err();
        assert!(
            matches!(error, InstallerError::WinFspRuntimeMissing),
            "{error:?}"
        );
        assert!(error.to_string().contains("winfsp.dev"), "{error}");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn switching_to_logon_task_removes_the_service_registration() {
        let (_dir, layout, source) = temp_layout("reconfigure-to-task");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        install(&ctx, &request(AutostartMode::Service)).unwrap();
        assert!(*host.installed.lock().unwrap());

        let report = reconfigure(&ctx, &request(AutostartMode::LogonTask)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(!*host.installed.lock().unwrap());
        assert!(!*host.running.lock().unwrap());
        assert!(*host.task_present.lock().unwrap());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn switching_to_service_removes_the_logon_task() {
        let (_dir, layout, source) = temp_layout("reconfigure-to-service");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        install(&ctx, &request(AutostartMode::LogonTask)).unwrap();
        assert!(*host.task_present.lock().unwrap());

        let report = reconfigure(&ctx, &request(AutostartMode::Service)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(!*host.task_present.lock().unwrap());
        assert!(*host.installed.lock().unwrap());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn switching_to_no_autostart_removes_the_service_and_the_task() {
        let (_dir, layout, source) = temp_layout("reconfigure-to-none");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        install(&ctx, &request(AutostartMode::Service)).unwrap();
        assert!(*host.installed.lock().unwrap());

        let report = reconfigure(&ctx, &request(AutostartMode::None)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(!*host.installed.lock().unwrap());
        assert!(!*host.running.lock().unwrap());
        assert!(!*host.task_present.lock().unwrap());
        assert_eq!(report.state_of("autostart"), Some(State::Warn));
        assert_eq!(
            Manifest::load(&layout.manifest()).unwrap().autostart_mode(),
            AutostartMode::None
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn reconfiguring_a_machine_that_was_never_installed_is_refused() {
        let (_dir, layout, source) = temp_layout("reconfigure-absent");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let error = reconfigure(&ctx, &request(AutostartMode::LogonTask)).unwrap_err();
        assert!(
            matches!(error, InstallerError::NotInstalled { .. }),
            "{error}"
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }
}
