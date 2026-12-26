//! Uninstall: stop the mount, take the autostart away, forget the keys.
//!
//! The config and the cache are the two things that cost a person something to
//! recreate, so they are kept unless the caller asked otherwise. Removal of the
//! cache is limited to a folder under the install root: a cache directory
//! pointed at `D:\` is not this program's to delete.

use s3drive_service::ServiceStatus;

use crate::error::InstallerError;
use crate::install::Context;
use crate::report::{Report, State};
use crate::secret;

/// What to keep. The default (`false`/`false`) removes everything the installer
/// put down, which is what "uninstall" means to most people.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UninstallOptions {
    pub keep_config: bool,
    pub keep_cache: bool,
}

pub fn uninstall(ctx: &Context, options: &UninstallOptions) -> Result<Report, InstallerError> {
    let mut report = Report::default();
    stop_and_remove_service(ctx, &mut report)?;
    remove_logon_task(ctx, &mut report)?;
    remove_credentials(ctx, &mut report)?;

    let cache_dir = configured_cache_dir(ctx);
    remove_config(ctx, options, &mut report)?;
    remove_cache(ctx, options, cache_dir, &mut report)?;
    remove_manifest(ctx, &mut report)?;
    remove_binary(ctx, &mut report)?;
    Ok(report)
}

fn stop_and_remove_service(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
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
            report.push(State::Done, "service", "stopped and unregistered");
            Ok(())
        }
    }
}

fn remove_logon_task(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    let autostart = ctx.autostart();
    if autostart.disable()? {
        report.push(
            State::Done,
            "logon task",
            format!("{} removed", autostart.task_name()),
        );
    } else {
        report.push(State::Skipped, "logon task", "was not in the scheduler");
    }
    Ok(())
}

fn remove_credentials(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    if secret::remove(&ctx.layout)? {
        report.push(State::Done, "credentials", "removed");
    } else {
        report.push(State::Skipped, "credentials", "were not there");
    }
    Ok(())
}

/// The cache folder the installed config points at, before that config is
/// removed. Unreadable config means "no cache known", not an error.
fn configured_cache_dir(ctx: &Context) -> Option<std::path::PathBuf> {
    s3drive_config::Config::load(&ctx.layout.config())
        .ok()
        .map(|config| config.cache.directory)
}

fn remove_config(
    ctx: &Context,
    options: &UninstallOptions,
    report: &mut Report,
) -> Result<(), InstallerError> {
    let path = ctx.layout.config();
    if options.keep_config {
        report.push(
            State::Skipped,
            "config",
            format!("kept at {}", path.display()),
        );
        return Ok(());
    }
    if !path.exists() {
        report.push(State::Skipped, "config", "was not there");
        return Ok(());
    }
    std::fs::remove_file(&path).map_err(|e| InstallerError::io("could not remove", &path, e))?;
    report.push(State::Done, "config", "removed");
    Ok(())
}

fn remove_cache(
    ctx: &Context,
    options: &UninstallOptions,
    cache_dir: Option<std::path::PathBuf>,
    report: &mut Report,
) -> Result<(), InstallerError> {
    if options.keep_cache {
        report.push(State::Skipped, "cache", "kept");
        return Ok(());
    }
    let mut removed = 0;
    for dir in [cache_dir, Some(ctx.layout.default_cache_dir())]
        .into_iter()
        .flatten()
    {
        // only a folder under the install root belongs to this program
        if !dir.starts_with(ctx.layout.data_dir()) || !dir.is_dir() {
            continue;
        }
        std::fs::remove_dir_all(&dir)
            .map_err(|e| InstallerError::io("could not remove", &dir, e))?;
        removed += 1;
    }
    if removed == 0 {
        report.push(State::Skipped, "cache", "nothing to remove");
    } else {
        report.push(State::Done, "cache", "removed");
    }
    Ok(())
}

fn remove_manifest(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    let path = ctx.layout.manifest();
    if !path.exists() {
        report.push(State::Skipped, "manifest", "was not there");
        return Ok(());
    }
    std::fs::remove_file(&path).map_err(|e| InstallerError::io("could not remove", &path, e))?;
    report.push(State::Done, "manifest", "removed");
    Ok(())
}

/// The installed binary cannot delete itself while it runs, so a locked file is
/// a note, not a failure: the mount is already gone and the file is harmless.
fn remove_binary(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    let path = ctx.layout.binary();
    if !path.exists() {
        report.push(State::Skipped, "binary", "was not there");
    } else {
        match std::fs::remove_file(&path) {
            Ok(()) => {
                report.push(State::Done, "binary", "removed");
            }
            Err(_) => report.push(
                State::Skipped,
                "binary",
                format!(
                    "{} is in use by this window; delete it once the console closes",
                    path.display()
                ),
            ),
        }
    }
    // the copy of the WinFsp DLL setup put in bin\ is ours to remove; WinFsp
    // itself stays installed
    let runtime = ctx.layout.winfsp_dll();
    if runtime.exists() {
        match std::fs::remove_file(&runtime) {
            Ok(()) => report.push(State::Done, "winfsp runtime", "removed the copy from bin"),
            Err(_) => report.push(
                State::Skipped,
                "winfsp runtime",
                format!(
                    "{} is in use by this window; delete it once the console closes",
                    runtime.display()
                ),
            ),
        }
    }
    // whatever an older release left behind goes with it
    for legacy in ctx.layout.remove_legacy_binaries() {
        report.push(
            State::Done,
            "legacy binary",
            format!("removed {}", legacy.display()),
        );
    }
    let _ = std::fs::remove_dir(ctx.layout.bin_dir());
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::install::{InstallRequest, install};
    use crate::plan::{AutostartMode, Credentials};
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
        let mut plan = sample_plan(autostart);
        plan.cache_dir = layout.default_cache_dir();
        let request = InstallRequest {
            plan,
            credentials: Credentials::new("AKIAEXAMPLE", "secret-value"),
            replace_existing: true,
        };
        install(&ctx, &request).unwrap();
        std::fs::create_dir_all(layout.default_cache_dir()).unwrap();
        (dir, layout, source, host)
    }

    #[test]
    fn uninstall_removes_the_service_the_task_the_keys_and_the_config() {
        let (_dir, layout, source, host) = installed("uninstall-full", AutostartMode::Service);
        let ctx = context(&layout, &source, &host, true);
        let report = uninstall(&ctx, &UninstallOptions::default()).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(!*host.installed.lock().unwrap());
        assert!(!layout.config().exists());
        assert!(!layout.credentials().exists());
        assert!(!layout.manifest().exists());
        assert!(!layout.default_cache_dir().exists());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn uninstall_can_keep_the_config_and_the_cache() {
        let (_dir, layout, source, host) = installed("uninstall-keep", AutostartMode::LogonTask);
        let ctx = context(&layout, &source, &host, true);
        let options = UninstallOptions {
            keep_config: true,
            keep_cache: true,
        };
        let report = uninstall(&ctx, &options).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(layout.config().is_file());
        assert!(layout.default_cache_dir().is_dir());
        assert_eq!(report.state_of("config"), Some(State::Skipped));
        assert_eq!(report.state_of("cache"), Some(State::Skipped));
        // the keys go either way
        assert!(!layout.credentials().exists());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn uninstall_sweeps_the_per_program_copies_of_older_releases() {
        let (_dir, layout, source, host) = installed("uninstall-legacy", AutostartMode::LogonTask);
        std::fs::write(layout.bin_dir().join("installer.exe"), b"old setup").unwrap();
        std::fs::write(layout.bin_dir().join("updater.exe"), b"old updater").unwrap();
        let ctx = context(&layout, &source, &host, true);
        let report = uninstall(&ctx, &UninstallOptions::default()).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(!layout.bin_dir().exists(), "nothing is left in bin");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn uninstall_removes_only_the_copy_of_the_winfsp_runtime() {
        let (_dir, layout, source, host) = installed("uninstall-winfsp", AutostartMode::LogonTask);
        let runtime = crate::testkit::fake_winfsp(&layout);
        assert!(layout.winfsp_dll().is_file());
        let ctx = context(&layout, &source, &host, true);
        let report = uninstall(&ctx, &UninstallOptions::default()).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("winfsp runtime"), Some(State::Done));
        assert!(
            !layout.winfsp_dll().exists(),
            "the copy in bin\\ outlived the uninstall"
        );
        assert!(!layout.bin_dir().exists(), "bin\\ was left behind");
        // the WinFsp runtime we copied from is not ours to delete
        assert!(runtime.is_file(), "uninstall touched the installed WinFsp");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn uninstall_of_an_uninstalled_machine_is_a_no_op() {
        let (_dir, layout, source) = temp_layout("uninstall-absent");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let report = uninstall(&ctx, &UninstallOptions::default()).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(
            report
                .lines()
                .iter()
                .all(|line| line.state == State::Skipped)
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_cache_outside_the_install_root_is_never_deleted() {
        let (_dir, layout, source, host) =
            installed("uninstall-foreign-cache", AutostartMode::LogonTask);
        let outside = std::env::temp_dir().join("s3drive-installer-foreign-cache");
        let _ = std::fs::remove_dir_all(&outside);
        std::fs::create_dir_all(&outside).unwrap();
        // point the installed config at a folder this program does not own
        let mut config = s3drive_config::Config::load(&layout.config()).unwrap();
        config.cache.directory = outside.clone();
        std::fs::write(layout.config(), config.to_toml_string().unwrap()).unwrap();

        let ctx = context(&layout, &source, &host, true);
        uninstall(&ctx, &UninstallOptions::default()).unwrap();
        assert!(outside.is_dir(), "the foreign cache folder was deleted");
        let _ = std::fs::remove_dir_all(&outside);
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_service_uninstall_without_elevation_reports_what_is_missing() {
        let (_dir, layout, source, host) = installed("uninstall-no-admin", AutostartMode::Service);
        let ctx = context(&layout, &source, &host, false);
        let report = uninstall(&ctx, &UninstallOptions::default()).unwrap();
        assert!(!report.all_ok());
        assert_eq!(report.state_of("service"), Some(State::Failed));
        // the rest still happened: keys and config are gone
        assert!(!layout.credentials().exists());
        assert!(!layout.config().exists());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }
}
