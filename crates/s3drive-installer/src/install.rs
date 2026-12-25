//! Install: put the binary, the config, the keys and the autostart in place.
//!
//! Every step is "reach the desired state", never "do it again": a second run
//! finds the service registered and the task present and leaves them alone, and
//! an existing configuration is only overwritten when the caller said so.

use std::path::PathBuf;
use std::sync::Arc;

use s3drive_service::{
    Autostart, CommandRunner, DISPLAY_NAME, MOUNT_TASK_ARGS, MOUNT_TASK_NAME, SERVICE_NAME,
    ServiceManager, ServiceStart, ServiceStatus,
};

use crate::error::InstallerError;
use crate::fsutil;
use crate::layout::Layout;
use crate::manifest::Manifest;
use crate::plan::{AutostartMode, Credentials, InstallPlan};
use crate::report::{Report, State};
use crate::secret;

/// Arguments the SCM hands the binary when it starts the service. The CLI
/// recognises the same two words and enters the dispatcher.
pub const SERVICE_ARGS: &str = "service run";

/// What a probe is asked about. It carries the keys, so the `Debug` impl is
/// redacted on purpose: nothing here may reach a log line.
pub struct ProbeQuestion<'a> {
    pub endpoint: &'a str,
    pub region: &'a str,
    pub bucket: &'a str,
    pub prefix: &'a str,
    pub access_key: &'a str,
    pub secret_key: &'a str,
}

impl std::fmt::Debug for ProbeQuestion<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProbeQuestion")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

/// What a probe answered: the profile to write, and the lines to show.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeAnswer {
    pub capabilities: s3drive_config::CapabilitiesConfig,
    pub summary: Vec<String>,
}

impl ProbeAnswer {
    /// The one answer an install needs: can this volume save at all?
    pub fn confirms_writes(&self) -> bool {
        !self.capabilities.is_unproven()
    }
}

/// The one thing setup needs that it cannot do itself: talk to the endpoint.
///
/// Injected on purpose. This crate carries no S3 client, no async runtime and no
/// TLS stack -- the program that embeds the wizard hands in the real probe, and
/// a test hands in an answer.
pub trait Prober: Send + Sync {
    fn probe(&self, question: &ProbeQuestion<'_>) -> Result<ProbeAnswer, String>;
}

/// The honest default for a build that has no probe to hand: say so, and name
/// the command that does the measurement instead of pretending it happened.
#[derive(Debug, Default)]
pub struct Unavailable;

impl Prober for Unavailable {
    fn probe(&self, _question: &ProbeQuestion<'_>) -> Result<ProbeAnswer, String> {
        Err(
            "this program carries no endpoint probe; run `s3drive probe --mount <name> --write` \
             afterwards to record what the bucket supports"
                .to_owned(),
        )
    }
}

/// What a scenario needs from the machine. Injected on purpose: tests drive the
/// real file system (in a temp folder) but never `sc.exe`, `schtasks.exe` or
/// the real ProgramData.
pub struct Context {
    pub layout: Layout,
    pub runner: Arc<dyn CommandRunner>,
    pub is_admin: bool,
    pub source_binary: PathBuf,
    /// How the wizard measures the endpoint before it writes the document.
    pub probe: Arc<dyn Prober>,
}

impl Context {
    /// The real thing: the SCM/scheduler as the process runner, the elevation
    /// this process actually has, and `source_binary` for the binary to install.
    ///
    /// The probe starts as [`Unavailable`]: whoever knows how to reach an S3
    /// endpoint (the `s3drive` binary) replaces it.
    #[cfg(windows)]
    pub fn system(layout: Layout, source_binary: PathBuf) -> Self {
        Self {
            layout,
            runner: Arc::new(s3drive_service::SystemRunner),
            is_admin: crate::privilege::is_admin(),
            source_binary,
            probe: Arc::new(Unavailable),
        }
    }

    pub fn service(&self) -> ServiceManager {
        ServiceManager::new(SERVICE_NAME, Arc::clone(&self.runner))
    }

    pub fn autostart(&self) -> Autostart {
        Autostart::new(MOUNT_TASK_NAME, Arc::clone(&self.runner))
    }
}

/// One install run.
pub struct InstallRequest {
    pub plan: InstallPlan,
    pub credentials: Credentials,
    /// Overwrite a configuration that is already on the machine. Set by
    /// `--replace` and by the wizard once the user confirmed the summary.
    pub replace_existing: bool,
}

pub fn install(ctx: &Context, request: &InstallRequest) -> Result<Report, InstallerError> {
    let plan = &request.plan;
    plan.validate()?;
    if plan.autostart == AutostartMode::Service && !ctx.is_admin {
        return Err(InstallerError::AdminRequired);
    }
    let config_path = ctx.layout.config();
    if config_path.exists() && !request.replace_existing {
        return Err(InstallerError::AlreadyConfigured { path: config_path });
    }

    ctx.layout.create_dirs()?;
    let mut report = Report::default();

    place_binary(ctx, &mut report)?;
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
    // the manifest goes down before the autostart step: an autostart that the
    // machine refuses (no elevation) leaves a state repair can finish, instead
    // of an install nobody can recognise.
    Manifest::for_plan(plan, &ctx.layout).save(&ctx.layout.manifest())?;
    report.push(
        State::Done,
        "manifest",
        ctx.layout.manifest().display().to_string(),
    );
    match plan.autostart {
        AutostartMode::Service => start_service(ctx, &mut report)?,
        AutostartMode::LogonTask => start_logon_task(ctx, &mut report)?,
    }
    Ok(report)
}

/// Copy the release binary into place. Running setup from the installed
/// location is not an error: there is nothing to copy, the file is already it.
///
/// The copy always lands on `bin\s3drive.exe`, whatever the file being run is
/// called -- that is what makes one exe (also the one named `installer.exe`)
/// enough, and what leaves the SCM and the logon task pointing at one name.
pub(crate) fn place_binary(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    let target = ctx.layout.binary();
    match fsutil::copy_atomic(&ctx.source_binary, &target)? {
        true => report.push(
            State::Done,
            "binary",
            format!("installed at {}", target.display()),
        ),
        false => report.push(State::Skipped, "binary", "already the running binary"),
    }
    // an install made by an older release left one file per program here
    for path in ctx.layout.remove_legacy_binaries() {
        report.push(
            State::Repaired,
            "legacy binary",
            format!("removed the old per-program copy at {}", path.display()),
        );
    }
    Ok(())
}

pub(crate) fn write_config(
    ctx: &Context,
    plan: &InstallPlan,
    report: &mut Report,
) -> Result<(), InstallerError> {
    let path = ctx.layout.config();
    let text = plan.to_config()?.to_toml_string()?;
    fsutil::write_atomic(&path, text.as_bytes())?;
    report.push(State::Done, "config", path.display().to_string());
    Ok(())
}

/// Register the service with the SCM (if it is not there yet) and make sure it
/// runs. `start= auto` is what brings the mount back at boot.
pub(crate) fn start_service(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    let service = ctx.service();
    let binary = ctx.layout.binary();
    match service.status()? {
        ServiceStatus::NotInstalled => {
            service.install(&binary, SERVICE_ARGS, DISPLAY_NAME, ServiceStart::Auto)?;
            service.start()?;
            report.push(
                State::Done,
                "service",
                format!("registered as {SERVICE_NAME} (automatic) and started"),
            );
        }
        status if status.is_running() => report.push(
            State::Skipped,
            "service",
            format!("{SERVICE_NAME} is already registered and running"),
        ),
        status => {
            service.start()?;
            report.push(
                State::Repaired,
                "service",
                format!("{SERVICE_NAME} was {status}, started"),
            );
        }
    }
    Ok(())
}

/// The per-user fallback: a Task Scheduler entry with a logon trigger.
pub(crate) fn start_logon_task(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    let autostart = ctx.autostart();
    let binary = ctx.layout.binary();
    if autostart.is_enabled()? {
        report.push(
            State::Skipped,
            "logon task",
            format!("{MOUNT_TASK_NAME} is already in the scheduler"),
        );
        return Ok(());
    }
    autostart
        .enable(&binary, MOUNT_TASK_ARGS)
        .map_err(|source| InstallerError::LogonTask {
            detail: source.to_string(),
        })?;
    report.push(
        State::Done,
        "logon task",
        format!("{MOUNT_TASK_NAME} runs `{MOUNT_TASK_ARGS}` at sign-in"),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::testkit::{FakeHost, context, credentials, sample_plan, temp_layout};
    use std::path::Path;

    fn request(autostart: AutostartMode) -> InstallRequest {
        InstallRequest {
            plan: sample_plan(autostart),
            credentials: credentials(),
            replace_existing: true,
        }
    }

    #[test]
    fn a_fresh_install_lays_down_everything() {
        let (layout, source) = temp_layout("install-fresh");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let report = install(&ctx, &request(AutostartMode::Service)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(layout.binary().is_file());
        assert!(layout.config().is_file());
        assert!(layout.credentials().is_file());
        assert!(layout.manifest().is_file());
        assert!(*host.installed.lock().unwrap());
        assert!(*host.running.lock().unwrap());
        // config is the document the service reads, with the plan in it
        let config = s3drive_config::Config::load(&layout.config()).unwrap();
        assert_eq!(config.mounts["default"].bucket, "my-bucket");
        assert_eq!(config.mounts["default"].drive_letter, "S:");
        // manifest remembers the mode
        let manifest = Manifest::load(&layout.manifest()).unwrap();
        assert_eq!(manifest.autostart_mode(), AutostartMode::Service);
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// One exe is the whole install: whatever the running file is called, the
    /// SCM, the logon task and the manifest all name `bin\s3drive.exe` and
    /// nothing else sits next to it.
    #[test]
    fn the_install_holds_one_binary_and_the_manifest_names_it() {
        let (layout, source) = temp_layout("install-one-binary");
        // stand in for a copy named installer.exe: the bytes are what matters
        let source_as_installer = layout.data_dir().join("installer.exe");
        std::fs::copy(&source, &source_as_installer).unwrap();
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source_as_installer, &host, true);
        install(&ctx, &request(AutostartMode::Service)).unwrap();

        let mut names: Vec<String> = std::fs::read_dir(layout.bin_dir())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        assert_eq!(names, vec!["s3drive.exe".to_owned()]);
        assert_eq!(
            std::fs::read(layout.binary()).unwrap(),
            std::fs::read(&source).unwrap(),
            "the installed file is the bytes setup ran from"
        );
        let manifest = Manifest::load(&layout.manifest()).unwrap();
        assert_eq!(manifest.binary, layout.binary());
        // and the SCM was pointed at that one path
        assert!(host.calls().iter().any(|(program, args)| {
            program == "sc.exe"
                && args.first().map(String::as_str) == Some("create")
                && args
                    .iter()
                    .any(|arg| arg.to_lowercase().contains("bin\\s3drive.exe"))
        }));
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn an_old_install_loses_its_per_program_copies() {
        let (layout, source) = temp_layout("install-legacy");
        // what a machine installed by an older release still has
        std::fs::write(layout.bin_dir().join("installer.exe"), b"old setup").unwrap();
        std::fs::write(layout.bin_dir().join("updater.exe"), b"old updater").unwrap();
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let report = install(&ctx, &request(AutostartMode::LogonTask)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("legacy binary"), Some(State::Repaired));
        assert!(!layout.bin_dir().join("installer.exe").exists());
        assert!(!layout.bin_dir().join("updater.exe").exists());
        assert!(layout.binary().is_file());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn running_install_twice_does_not_duplicate_anything() {
        let (layout, source) = temp_layout("install-twice");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        install(&ctx, &request(AutostartMode::Service)).unwrap();
        let report = install(&ctx, &request(AutostartMode::Service)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("service"), Some(State::Skipped));
        assert_eq!(host.count("sc.exe", "create"), 1, "{:?}", host.verbs());
        assert_eq!(host.count("sc.exe", "start"), 1, "{:?}", host.verbs());
        // one config, one credentials file, one manifest -- never a second copy
        let files: Vec<_> = std::fs::read_dir(layout.data_dir())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            files.iter().filter(|name| *name == "config.toml").count(),
            1
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_logon_task_install_needs_no_elevation_and_leaves_the_service_alone() {
        let (layout, source) = temp_layout("install-task");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let report = install(&ctx, &request(AutostartMode::LogonTask)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(*host.task_present.lock().unwrap());
        assert_eq!(host.count("sc.exe", "create"), 0);
        // second run: the task is there, nothing is re-created
        let report = install(&ctx, &request(AutostartMode::LogonTask)).unwrap();
        assert_eq!(report.state_of("logon task"), Some(State::Skipped));
        assert_eq!(host.count("schtasks.exe", "/Create"), 1);
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn service_mode_without_elevation_is_refused_before_anything_is_written() {
        let (layout, source) = temp_layout("install-no-admin");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let error = install(&ctx, &request(AutostartMode::Service)).unwrap_err();
        assert!(matches!(error, InstallerError::AdminRequired));
        assert!(error.to_string().contains("administrator"), "{error}");
        assert!(!layout.config().exists());
        assert!(host.calls().is_empty());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn an_existing_config_is_only_replaced_on_request() {
        let (layout, source) = temp_layout("install-existing");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let mut request = request(AutostartMode::LogonTask);
        request.replace_existing = false;
        install(&ctx, &request).unwrap();
        std::fs::write(layout.config(), "hand edited").unwrap();

        let error = install(&ctx, &request).unwrap_err();
        assert!(matches!(error, InstallerError::AlreadyConfigured { .. }));
        assert_eq!(
            std::fs::read_to_string(layout.config()).unwrap(),
            "hand edited"
        );

        request.replace_existing = true;
        install(&ctx, &request).unwrap();
        let text = std::fs::read_to_string(layout.config()).unwrap();
        assert!(text.contains("my-bucket"), "{text}");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_refused_logon_task_says_what_to_do() {
        let (layout, source) = temp_layout("install-task-refused");
        let host = Arc::new(FakeHost::new().refusing_tasks());
        let ctx = context(&layout, &source, &host, false);
        let error = install(&ctx, &request(AutostartMode::LogonTask)).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("Task Scheduler"), "{text}");
        assert!(text.contains("administrator"), "{text}");
        // the binary, config and keys are already down: repair can finish this
        assert!(layout.config().is_file());
        assert!(layout.credentials().is_file());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_missing_release_binary_is_an_error_not_an_empty_install() {
        let (layout, _source) = temp_layout("install-no-source");
        let host = Arc::new(FakeHost::new());
        let ctx = Context {
            layout: layout.clone(),
            runner: Arc::clone(&host) as Arc<dyn CommandRunner>,
            is_admin: false,
            source_binary: Path::new("C:/nope/s3drive.exe").to_path_buf(),
            probe: Arc::new(crate::install::Unavailable),
        };
        let error = install(&ctx, &request(AutostartMode::LogonTask)).unwrap_err();
        assert!(error.to_string().contains("nope"), "{error}");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }
}
