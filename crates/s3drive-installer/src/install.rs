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
    /// Who owns the data directory, and which account this process is. Injected
    /// because the real answer needs Win32 and a test cannot create a directory
    /// owned by another account.
    pub ownership: Arc<dyn crate::datadir::Ownership>,
    /// Where the WinFsp runtime DLL comes from. Injected so a test never reads
    /// the machine's real WinFsp installation.
    pub winfsp: Arc<dyn crate::winfsp::WinFspLocator>,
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
            ownership: Arc::new(crate::datadir::SystemOwnership),
            winfsp: Arc::new(crate::winfsp::SystemWinFsp),
        }
    }

    pub fn service(&self) -> ServiceManager {
        ServiceManager::new(SERVICE_NAME, Arc::clone(&self.runner))
    }

    pub fn autostart(&self) -> Autostart {
        Autostart::new(MOUNT_TASK_NAME, Arc::clone(&self.runner)).with_elevation(self.is_admin)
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
    install_with(ctx, request, &[])
}

/// The same install, plus one sealed credentials file per pool member.
///
/// A pool has no single mount to hold a key file for, so the members replace it:
/// either `request.credentials` lands in `credentials.dpapi`, or every member
/// lands in its own file under `credentials\`. Never both -- writing both would
/// put every provider's keys behind one file again, which is the thing the
/// per-member layout exists to prevent.
pub fn install_with(
    ctx: &Context,
    request: &InstallRequest,
    members: &[secret::MemberCredentials],
) -> Result<Report, InstallerError> {
    let plan = &request.plan;
    plan.validate()?;
    if plan.autostart == AutostartMode::Service && !ctx.is_admin {
        return Err(InstallerError::AdminRequired);
    }
    let config_path = ctx.layout.config();
    if config_path.exists() && !request.replace_existing {
        return Err(InstallerError::AlreadyConfigured { path: config_path });
    }

    let mut report = Report::default();
    // the directory comes first: it is the boundary the keys, the config and
    // (soon) the pool state live behind, and a directory we are not allowed to
    // own is a reason to write nothing at all, not a warning
    crate::datadir::adopt(ctx, secret::scope_for(plan.autostart), &mut report)?;

    place_binary(ctx, &mut report)?;
    place_winfsp(ctx, &mut report)?;
    write_config(ctx, plan, &mut report)?;
    let scope = secret::scope_for(plan.autostart);
    if members.is_empty() {
        secret::write(
            &ctx.layout,
            &request.credentials,
            scope,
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
    } else {
        let written = secret::write_members(&ctx.layout, members, scope, ctx.runner.as_ref())?;
        report.push(
            State::Done,
            "credentials",
            format!(
                "{} sealed file(s), one per member: {}",
                written.len(),
                written
                    .iter()
                    .map(|path| path.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        );
    }
    // the manifest goes down before the autostart step: an autostart that the
    // machine refuses (no elevation) leaves a state repair can finish, instead
    // of an install nobody can recognise. If the autostart does fail, the
    // manifest is rolled back to `none` before the error leaves -- it must not
    // claim an autostart that does not exist.
    let mut manifest = Manifest::for_plan(plan, &ctx.layout);
    manifest.save(&ctx.layout.manifest())?;
    report.push(
        State::Done,
        "manifest",
        ctx.layout.manifest().display().to_string(),
    );
    let autostart_result = match plan.autostart {
        AutostartMode::Service => start_service(ctx, &mut report),
        AutostartMode::LogonTask => start_logon_task(ctx, &mut report),
        AutostartMode::None => {
            report.push(
                State::Skipped,
                "autostart",
                "off; start the mount yourself with `s3drive mount --all`",
            );
            Ok(())
        }
    };
    if let Err(error) = autostart_result {
        manifest.autostart = AutostartMode::None.as_str().to_owned();
        let _ = manifest.save(&ctx.layout.manifest());
        return Err(error);
    }
    // a mode whose promise stops short of a drive says so in the report, not
    // only in the docs
    for warning in plan.warnings() {
        report.push(State::Warn, "autostart", warning);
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

/// Put the WinFsp runtime DLL next to the installed binary. The mount host
/// imports it at load time, so bin\ without it is a binary that cannot start.
///
/// Shared by install and reconfigure: both reach the same desired state (a
/// copy in bin\), and a machine with no WinFsp runtime is a named failure at
/// this step rather than a silent skip.
pub(crate) fn place_winfsp(ctx: &Context, report: &mut Report) -> Result<(), InstallerError> {
    match crate::winfsp::sync(&ctx.layout, ctx.winfsp.as_ref())? {
        crate::winfsp::Placement::Copied { target, .. } => report.push(
            State::Done,
            "winfsp runtime",
            format!(
                "{} (copied from the installed WinFsp runtime)",
                target.display()
            ),
        ),
        crate::winfsp::Placement::Already { target } => report.push(
            State::Skipped,
            "winfsp runtime",
            format!("{} is already the installed runtime", target.display()),
        ),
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
/// runs. `start= auto` is what makes the service come up at boot; it does not
/// put a drive on the machine -- nothing runs in a user session from session 0
/// -- which is why the report carries a warning and the logon task is the
/// default.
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

/// The per-user fallback. It runs `mount --all` in the user's own session at
/// sign-in, and tries to start it right away so the drive is there without a
/// sign-out.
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
    // a run now means the drive is there before the next sign-in; the scheduler
    // can refuse (the task is elevated, this console may not be), and a refusal
    // is no reason to fail the install -- the logon still runs it
    match autostart.run_now() {
        Ok(()) => report.push(State::Done, "mount", "started through the logon task"),
        Err(error) => report.push(
            State::Skipped,
            "mount",
            format!("starts at your next sign-in ({error})"),
        ),
    }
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
        let (_dir, layout, source) = temp_layout("install-fresh");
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

    /// The default plan is the one a person gets when they answer nothing: the
    /// logon task, because that is what puts the drive back.
    #[test]
    fn the_default_plan_registers_the_logon_task_and_not_the_service() {
        let (_dir, layout, source) = temp_layout("install-default");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let report = install(&ctx, &request(AutostartMode::default())).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(*host.task_present.lock().unwrap());
        assert_eq!(host.count("sc.exe", "create"), 0, "{:?}", host.verbs());
        assert_eq!(report.state_of("logon task"), Some(State::Done));
        // and the mount is asked for right away, so there is no wait for a
        // sign-out
        assert_eq!(report.state_of("mount"), Some(State::Done));
        let manifest = Manifest::load(&layout.manifest()).unwrap();
        assert_eq!(manifest.autostart_mode(), AutostartMode::LogonTask);
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// `service` is still a real mode -- it registers and starts the service --
    /// but it does not mount, and the report says so instead of implying a drive.
    #[test]
    fn a_service_install_says_the_volume_will_not_appear_on_its_own() {
        let (_dir, layout, source) = temp_layout("install-service-warn");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let report = install(&ctx, &request(AutostartMode::Service)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("service"), Some(State::Done));
        assert_eq!(report.state_of("autostart"), Some(State::Warn));
        let line = report
            .lines()
            .iter()
            .find(|line| line.name == "autostart")
            .unwrap();
        assert!(line.detail.contains("mounts no drive"), "{}", line.detail);
        assert!(line.detail.contains("logon task"), "{}", line.detail);
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// An elevated task cannot always be started from a console that is not
    /// elevated; the sign-in trigger is still the promise, so the report points
    /// at it and the install stays green.
    #[test]
    fn a_refused_start_now_leaves_the_task_for_the_next_sign_in() {
        let (_dir, layout, source) = temp_layout("install-run-refused");
        let host = Arc::new(FakeHost::new().refusing_run());
        let ctx = context(&layout, &source, &host, false);
        let report = install(&ctx, &request(AutostartMode::LogonTask)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("logon task"), Some(State::Done));
        assert_eq!(report.state_of("mount"), Some(State::Skipped));
        let line = report
            .lines()
            .iter()
            .find(|line| line.name == "mount")
            .unwrap();
        assert!(line.detail.contains("sign-in"), "{}", line.detail);
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn running_the_default_install_twice_creates_one_task_and_one_run() {
        let (_dir, layout, source) = temp_layout("install-default-twice");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        install(&ctx, &request(AutostartMode::default())).unwrap();
        let report = install(&ctx, &request(AutostartMode::default())).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("logon task"), Some(State::Skipped));
        assert_eq!(
            host.count("schtasks.exe", "/Create"),
            1,
            "{:?}",
            host.verbs()
        );
        assert_eq!(host.count("schtasks.exe", "/Run"), 1, "{:?}", host.verbs());
        assert_eq!(host.count("sc.exe", "create"), 0, "{:?}", host.verbs());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn no_autostart_registers_nothing_and_needs_no_elevation() {
        let (_dir, layout, source) = temp_layout("install-no-autostart");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let report = install(&ctx, &request(AutostartMode::None)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(!*host.task_present.lock().unwrap());
        assert_eq!(host.count("sc.exe", "create"), 0, "{:?}", host.verbs());
        assert_eq!(report.state_of("autostart"), Some(State::Skipped));
        let manifest = Manifest::load(&layout.manifest()).unwrap();
        assert_eq!(manifest.autostart_mode(), AutostartMode::None);
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// One exe is the whole install: whatever the running file is called, the
    /// SCM, the logon task and the manifest all name `bin\s3drive.exe` and
    /// nothing else sits next to it.
    #[test]
    fn the_install_holds_one_binary_and_the_manifest_names_it() {
        let (_dir, layout, source) = temp_layout("install-one-binary");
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
        assert_eq!(
            names,
            vec!["s3drive.exe".to_owned(), "winfsp-x64.dll".to_owned()]
        );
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

    /// The WinFsp runtime in its default x86 install folder is found, and the
    /// DLL lands next to the binary: the mount host imports it at load time.
    #[test]
    fn winfsp_in_the_default_location_lands_next_to_the_binary() {
        let (_dir, layout, source) = temp_layout("install-winfsp");
        let host = Arc::new(FakeHost::new());
        let mut ctx = context(&layout, &source, &host, false);
        let x86 = layout.data_dir().join("Program Files (x86)");
        let bin = x86.join("WinFsp").join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let runtime = bin.join(crate::winfsp::RUNTIME_DLL_NAME);
        std::fs::write(&runtime, b"fake winfsp runtime").unwrap();
        // the real lookup finds it under %ProgramFiles(x86)%
        let located = crate::winfsp::find_runtime(Some(x86.as_os_str()), None, None)
            .expect("the default location is found");
        assert_eq!(located, runtime);
        ctx.winfsp = Arc::new(crate::testkit::FakeWinFsp::at(located));
        let report = install(&ctx, &request(AutostartMode::LogonTask)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("winfsp runtime"), Some(State::Done));
        assert_eq!(
            std::fs::read(layout.winfsp_dll()).unwrap(),
            std::fs::read(&runtime).unwrap(),
            "bin\\winfsp-x64.dll is a copy of the installed runtime"
        );
        let line = report
            .lines()
            .iter()
            .find(|line| line.name == "winfsp runtime")
            .unwrap();
        assert!(
            line.detail
                .contains(&layout.winfsp_dll().display().to_string()),
            "{}",
            line.detail
        );
        // a second run finds the same bytes and copies nothing over a DLL a
        // running mount may have loaded
        let report = install(&ctx, &request(AutostartMode::LogonTask)).unwrap();
        assert_eq!(report.state_of("winfsp runtime"), Some(State::Skipped));
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// No WinFsp runtime means no DLL to copy, and an exe that cannot start:
    /// the install stops with a named failure that names the fix.
    #[test]
    fn install_without_a_winfsp_runtime_fails_with_the_remedy() {
        let (_dir, layout, source) = temp_layout("install-no-winfsp");
        let host = Arc::new(FakeHost::new());
        let mut ctx = context(&layout, &source, &host, false);
        ctx.winfsp = Arc::new(crate::testkit::FakeWinFsp::missing());
        let error = install(&ctx, &request(AutostartMode::LogonTask)).unwrap_err();
        assert!(
            matches!(error, InstallerError::WinFspRuntimeMissing),
            "{error:?}"
        );
        let text = error.to_string();
        assert!(text.contains("WinFsp 2.x"), "{text}");
        assert!(text.contains("winfsp.dev"), "{text}");
        assert!(!layout.winfsp_dll().exists());
        assert!(!layout.config().exists(), "no config over a broken install");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn an_old_install_loses_its_per_program_copies() {
        let (_dir, layout, source) = temp_layout("install-legacy");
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
        let (_dir, layout, source) = temp_layout("install-twice");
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
        let (_dir, layout, source) = temp_layout("install-task");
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
        let (_dir, layout, source) = temp_layout("install-no-admin");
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
        let (_dir, layout, source) = temp_layout("install-existing");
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
        let (_dir, layout, source) = temp_layout("install-task-refused");
        let host = Arc::new(FakeHost::new().refusing_tasks());
        let ctx = context(&layout, &source, &host, false);
        let error = install(&ctx, &request(AutostartMode::LogonTask)).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("Task Scheduler"), "{text}");
        assert!(text.contains("administrator"), "{text}");
        assert!(text.contains("keys are installed"), "{text}");
        assert!(text.contains("logon task does not exist"), "{text}");
        assert!(
            text.contains("`s3drive setup install` from an administrator console"),
            "{text}"
        );
        // the binary, config and keys are already down: repair can finish this
        assert!(layout.config().is_file());
        assert!(layout.credentials().is_file());
        // and the manifest does not claim an autostart that is not there
        assert_eq!(
            Manifest::load(&layout.manifest()).unwrap().autostart_mode(),
            AutostartMode::None
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// A non-elevated setup cannot create an elevated task: the scheduler
    /// answers access denied for `/RL HIGHEST`. The per-user logon task runs in
    /// the user's own session without that request, so the install succeeds.
    #[test]
    fn a_non_elevated_logon_task_install_does_not_ask_for_highest() {
        let (_dir, layout, source) = temp_layout("install-task-non-elevated");
        let host = Arc::new(FakeHost::new().refusing_highest());
        let ctx = context(&layout, &source, &host, false);
        let report = install(&ctx, &request(AutostartMode::LogonTask)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(*host.task_present.lock().unwrap());
        let creates: Vec<_> = host
            .calls()
            .into_iter()
            .filter(|(program, args)| {
                program == "schtasks.exe" && args.first().map(String::as_str) == Some("/Create")
            })
            .collect();
        assert_eq!(creates.len(), 1);
        assert!(
            !creates[0].1.iter().any(|arg| arg == "/RL"),
            "{:?}",
            creates[0].1
        );
        assert_eq!(
            Manifest::load(&layout.manifest()).unwrap().autostart_mode(),
            AutostartMode::LogonTask
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// An elevated caller can still ask for the highest run level, which is
    /// what the task used to request unconditionally.
    #[test]
    fn an_elevated_logon_task_install_still_requests_the_highest_run_level() {
        let (_dir, layout, source) = temp_layout("install-task-elevated");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let report = install(&ctx, &request(AutostartMode::LogonTask)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        let create = host
            .calls()
            .into_iter()
            .find(|(program, args)| {
                program == "schtasks.exe" && args.first().map(String::as_str) == Some("/Create")
            })
            .unwrap();
        let position = create
            .1
            .iter()
            .position(|arg| arg == "/RL")
            .expect("an elevated task still requests HIGHEST");
        assert_eq!(create.1[position + 1], "HIGHEST");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_missing_release_binary_is_an_error_not_an_empty_install() {
        let (_dir, layout, _source) = temp_layout("install-no-source");
        let host = Arc::new(FakeHost::new());
        let ctx = Context {
            layout: layout.clone(),
            runner: Arc::clone(&host) as Arc<dyn CommandRunner>,
            is_admin: false,
            source_binary: Path::new("C:/nope/s3drive.exe").to_path_buf(),
            probe: Arc::new(crate::install::Unavailable),
            ownership: Arc::new(crate::testkit::TestOwnership::default()),
            winfsp: Arc::new(crate::testkit::FakeWinFsp::missing()),
        };
        let error = install(&ctx, &request(AutostartMode::LogonTask)).unwrap_err();
        assert!(error.to_string().contains("nope"), "{error}");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// A pool install seals one file per member and no single key file: the
    /// point of the layout is that a leaked copy is one provider, not all of
    /// them.
    #[test]
    fn a_pool_install_writes_one_sealed_file_per_member() {
        let (_dir, layout, source) = temp_layout("install-pool-members");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let members = [
            crate::secret::MemberCredentials::new(
                "aws-primary",
                "https://s3.example",
                credentials(),
            ),
            crate::secret::MemberCredentials::new(
                "r2-secondary",
                "https://r2.example",
                crate::plan::Credentials::new("AKIAR2", "r2-secret"),
            ),
        ];
        let report = install_with(&ctx, &request(AutostartMode::LogonTask), &members).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(
            !layout.credentials().exists(),
            "a pool installed one file with every member's keys"
        );
        for member in &members {
            let path = layout.member_credentials(&member.member).unwrap();
            assert!(path.is_file(), "{} was not written", path.display());
            assert_eq!(
                crate::secret::read_member(&layout, &member.member, &member.endpoint).unwrap(),
                member.keys
            );
            assert!(
                report.render().contains(&path.display().to_string()),
                "the report does not say which files hold keys: {}",
                report.render()
            );
        }
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// C4 at the install level: a directory another account created is refused
    /// before the binary, the config or the keys are written, so a squatter
    /// never gets to see them.
    #[test]
    fn a_squatted_data_directory_stops_the_install_before_anything_is_written() {
        let (_dir, layout, source) = temp_layout("install-squatted");
        let host = Arc::new(FakeHost::new());
        let mut ctx = context(&layout, &source, &host, true);
        ctx.ownership = crate::testkit::squatting_ownership("S-1-5-21-11-22-33-1001");
        let error = install(&ctx, &request(AutostartMode::Service)).unwrap_err();
        assert!(
            matches!(error, InstallerError::DataDirectorySquatted { .. }),
            "{error:?}"
        );
        assert!(!layout.config().exists(), "the document was written anyway");
        assert!(
            !layout.credentials().exists(),
            "the keys were written into a directory we do not control"
        );
        assert!(!layout.binary().exists(), "the binary was written anyway");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// C3 at the install level: if the directory cannot be restricted, there is
    /// no second place to put the keys and nothing is written.
    #[test]
    fn a_directory_that_cannot_be_secured_stops_the_install() {
        let (_dir, layout, source) = temp_layout("install-acl-refused");
        let mut host = FakeHost::new();
        host.fail_acl = true;
        let host = Arc::new(host);
        let ctx = context(&layout, &source, &host, false);
        let error = install(&ctx, &request(AutostartMode::LogonTask)).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("elevated"), "{text}");
        assert!(!layout.config().exists(), "{text}");
        assert!(!layout.credentials().exists(), "{text}");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }
}
