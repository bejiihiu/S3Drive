//! The interactive wizard: a full-screen cmd UI over the four scenarios.
//!
//! Drawing is plain ANSI (clear, colour, a reversed bar for the current choice),
//! input is the console's own line editing for text and key events for menus, so
//! the arrow keys work and a pasted path with spaces in it does not. Nothing
//! here talks to Windows directly -- [`Terminal`] is the seam, which is how the
//! whole flow is exercised from tests without a console.
//!
//! Non-interactive sessions (redirected stdin, or `--yes`) get the same questions
//! as plain numbered lines instead of screens: scripts and support calls still
//! work, and the answers go through the same validation.

use std::path::PathBuf;

use crate::console::{Key, Terminal, Theme};
use crate::error::InstallerError;
use crate::install::{Context, InstallRequest, ProbeQuestion, install};
use crate::manifest::Manifest;
use crate::plan::{
    AutostartMode, Credentials, InstallPlan, TelemetryLevel, cache_mode_name, consistency_for,
    consistency_name, format_bytes, namespace_name, parse_autostart, parse_bucket, parse_cache_dir,
    parse_cache_mode, parse_count, parse_drive_letter, parse_endpoint, parse_namespace,
    parse_prefix, parse_region, parse_size, parse_telemetry,
};
use crate::reconfigure::reconfigure;
use crate::repair::repair;
use crate::report::{Report, State};
use crate::secret;
use crate::unattended;
use crate::uninstall::{UninstallOptions, uninstall};
use s3drive_config::BUCKET_ROOT_PLACEHOLDER;

/// What the program was asked to do, or what the menu picked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scenario {
    Install,
    Reconfigure,
    Repair,
    Uninstall,
    /// Install from a file, nobody at the keyboard.
    Unattended,
    Quit,
}

impl Scenario {
    fn label(self) -> &'static str {
        match self {
            Self::Install => "Install S3Drive",
            Self::Reconfigure => "Change the configuration",
            Self::Repair => "Repair the installation",
            Self::Uninstall => "Uninstall S3Drive",
            Self::Unattended => "Install from an unattended file",
            Self::Quit => "Quit",
        }
    }

    fn detail(self) -> &'static str {
        match self {
            Self::Install => "set up a bucket, a drive letter and autostart",
            Self::Reconfigure => "new endpoint, bucket, letter, cache or autostart mode",
            Self::Repair => "check what is installed and restore what went missing",
            Self::Uninstall => "stop the mount and take the autostart away",
            Self::Unattended => "read every answer from a TOML file",
            Self::Quit => "leave without touching anything",
        }
    }

    /// The menu order. `Quit` sits last so a stray Enter does nothing.
    const MENU: [Self; 6] = [
        Self::Install,
        Self::Reconfigure,
        Self::Repair,
        Self::Uninstall,
        Self::Unattended,
        Self::Quit,
    ];
}

/// One text answer or choice on the way to a plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Field {
    Endpoint,
    Region,
    Bucket,
    Prefix,
    DriveLetter,
    Namespace,
    CacheDir,
    CacheSize,
    CacheMode,
    PartSize,
    Concurrency,
    Retries,
    Autostart,
    Telemetry,
}

impl Field {
    const ALL: [Self; 14] = [
        Self::Endpoint,
        Self::Region,
        Self::Bucket,
        Self::Prefix,
        Self::DriveLetter,
        Self::Namespace,
        Self::CacheDir,
        Self::CacheSize,
        Self::CacheMode,
        Self::PartSize,
        Self::Concurrency,
        Self::Retries,
        Self::Autostart,
        Self::Telemetry,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::Endpoint => "Endpoint",
            Self::Region => "Region",
            Self::Bucket => "Bucket",
            Self::Prefix => "Prefix",
            Self::DriveLetter => "Drive letter",
            Self::Namespace => "Namespace",
            Self::CacheDir => "Cache folder",
            Self::CacheSize => "Cache size",
            Self::CacheMode => "Cache mode",
            Self::PartSize => "Part size",
            Self::Concurrency => "Uploads at once",
            Self::Retries => "Retry attempts",
            Self::Autostart => "Autostart",
            Self::Telemetry => "Telemetry",
        }
    }

    fn hint(self) -> &'static str {
        match self {
            Self::Endpoint => {
                "https://account.r2.cloudflarestorage.com -- for R2, from the bucket page"
            }
            Self::Region => "auto for R2, a region name for AWS, anything the provider calls it",
            Self::Bucket => "the bucket name as the provider shows it",
            Self::Prefix => {
                "key prefix inside the bucket; managed needs a name, native may be empty \
                 (bucket root)"
            }
            Self::DriveLetter => "one letter; setup checks it is free before installing",
            Self::Namespace => {
                "managed keeps S3Drive metadata in the bucket (one writer per bucket), native \
                 shows keys as they are (several writers allowed)"
            }
            Self::CacheDir => "a full path on a local disk with room for the cache",
            Self::CacheSize => "for example 10GiB or 50GB",
            Self::CacheMode => "how much of the bucket stays on disk",
            Self::PartSize => "multipart part size, 5MiB to 5GiB",
            Self::Concurrency => "parallel uploads; 8 is a good default",
            Self::Retries => "tries per request before the operation fails",
            Self::Autostart => "only the logon task brings the drive back after a reboot",
            Self::Telemetry => "how much goes into the log",
        }
    }

    fn value(self, plan: &InstallPlan) -> String {
        match self {
            Self::Endpoint => plan.endpoint.clone(),
            Self::Region => plan.region.clone(),
            Self::Bucket => plan.bucket.clone(),
            Self::Prefix => {
                if plan.prefix.is_empty() {
                    BUCKET_ROOT_PLACEHOLDER.to_owned()
                } else {
                    plan.prefix.clone()
                }
            }
            Self::DriveLetter => plan.drive_letter.clone(),
            Self::Namespace => format!(
                "{} ({})",
                namespace_name(plan.namespace),
                consistency_name(plan.consistency)
            ),
            Self::CacheDir => plan.cache_dir.display().to_string(),
            Self::CacheSize => format_bytes(plan.cache_size.as_bytes()),
            Self::CacheMode => cache_mode_name(plan.cache_mode).to_owned(),
            Self::PartSize => format_bytes(plan.part_size.as_bytes()),
            Self::Concurrency => plan.part_concurrency.to_string(),
            Self::Retries => plan.retry_attempts.to_string(),
            Self::Autostart => plan.autostart.to_string(),
            Self::Telemetry => plan.telemetry.to_string(),
        }
    }

    /// Choices for the four pick-one fields, `None` for free text.
    fn choices(self) -> Option<&'static [&'static str]> {
        match self {
            Self::Namespace => Some(&["native", "managed"]),
            Self::CacheMode => Some(&["minimal", "standard", "aggressive", "offline"]),
            Self::Autostart => Some(&[
                "logon task (mounts the drive when you sign in)",
                "service (starts at boot, needs an administrator; mounts no drive yet)",
                "none (you start the mount yourself)",
            ]),
            Self::Telemetry => Some(&["off", "error", "warn", "info", "debug"]),
            _ => None,
        }
    }

    /// Index of the current value in [`Field::choices`].
    fn current(self, plan: &InstallPlan) -> usize {
        match self {
            Self::Namespace => match plan.namespace {
                s3drive_config::NamespaceMode::Native => 0,
                s3drive_config::NamespaceMode::Managed => 1,
            },
            Self::CacheMode => match plan.cache_mode {
                s3drive_config::CacheMode::Minimal => 0,
                s3drive_config::CacheMode::Standard => 1,
                s3drive_config::CacheMode::Aggressive => 2,
                s3drive_config::CacheMode::Offline => 3,
            },
            Self::Autostart => match plan.autostart {
                AutostartMode::LogonTask => 0,
                AutostartMode::Service => 1,
                AutostartMode::None => 2,
            },
            Self::Telemetry => match plan.telemetry {
                TelemetryLevel::Off => 0,
                TelemetryLevel::Error => 1,
                TelemetryLevel::Warn => 2,
                TelemetryLevel::Info => 3,
                TelemetryLevel::Debug => 4,
            },
            _ => 0,
        }
    }

    fn choose(self, plan: &mut InstallPlan, index: usize) {
        match self {
            Self::Namespace => {
                plan.namespace = if index == 0 {
                    s3drive_config::NamespaceMode::Native
                } else {
                    s3drive_config::NamespaceMode::Managed
                };
                // the writers follow the namespace; anything else is the pair
                // that diverges silently (see `InstallPlan::validate_writers`)
                plan.consistency = consistency_for(plan.namespace);
            }
            Self::CacheMode => {
                plan.cache_mode = [
                    s3drive_config::CacheMode::Minimal,
                    s3drive_config::CacheMode::Standard,
                    s3drive_config::CacheMode::Aggressive,
                    s3drive_config::CacheMode::Offline,
                ][index.min(3)];
            }
            Self::Autostart => {
                plan.autostart = match index {
                    0 => AutostartMode::LogonTask,
                    1 => AutostartMode::Service,
                    _ => AutostartMode::None,
                };
            }
            Self::Telemetry => {
                plan.telemetry = TelemetryLevel::ALL[index.min(TelemetryLevel::ALL.len() - 1)];
            }
            _ => {}
        }
    }

    /// Parse one typed answer into the plan. Kept per field so the message names
    /// the thing the user just typed.
    fn set(self, plan: &mut InstallPlan, input: &str) -> Result<(), InstallerError> {
        match self {
            Self::Endpoint => plan.endpoint = parse_endpoint(input)?,
            Self::Region => plan.region = parse_region(input)?,
            Self::Bucket => plan.bucket = parse_bucket(input)?,
            Self::Prefix => plan.prefix = parse_prefix(input)?,
            Self::DriveLetter => plan.drive_letter = parse_drive_letter(input)?,
            Self::Namespace => {
                plan.namespace = parse_namespace(input)?;
                plan.consistency = consistency_for(plan.namespace);
            }
            Self::CacheDir => plan.cache_dir = parse_cache_dir(input)?,
            Self::CacheSize => plan.cache_size = parse_size(input)?,
            Self::CacheMode => plan.cache_mode = parse_cache_mode(input)?,
            Self::PartSize => plan.part_size = parse_size(input)?,
            Self::Concurrency => {
                plan.part_concurrency = parse_count(input, "uploads at once", 64)?;
            }
            Self::Retries => plan.retry_attempts = parse_count(input, "retry attempts", 20)?,
            Self::Autostart => plan.autostart = parse_autostart(input)?,
            Self::Telemetry => plan.telemetry = parse_telemetry(input)?,
        }
        Ok(())
    }
}

/// A plan whose endpoint was checked (or deliberately not), plus what the check
/// did not manage to do. `failed` is `Some` only when the plan asked for a
/// measurement and got no answer.
struct Checked {
    plan: InstallPlan,
    failed: Option<String>,
}

/// The wizard itself. Holds the terminal and the machine context; the caller
/// owns the exit code.
pub struct Wizard<'a> {
    terminal: &'a mut dyn Terminal,
    ctx: &'a Context,
    theme: Theme,
    assume_yes: bool,
}

impl<'a> Wizard<'a> {
    pub fn new(terminal: &'a mut dyn Terminal, ctx: &'a Context, assume_yes: bool) -> Self {
        let theme = Theme::from_env(terminal.interactive());
        Self {
            terminal,
            ctx,
            theme,
            assume_yes,
        }
    }

    /// Draw with a theme of the caller's choosing instead of the one the console
    /// implies. Only the screen preview uses this: it wants the coloured frames
    /// whatever the environment around the test says.
    #[cfg(test)]
    pub(crate) fn use_theme(&mut self, theme: Theme) {
        self.theme = theme;
    }

    /// Ask for a scenario when `start` is `None`, then run it. Returns the
    /// report of the work done; a quit returns an empty one.
    pub fn run(&mut self, start: Option<Scenario>) -> Result<Report, InstallerError> {
        let scenario = match start {
            Some(scenario) => scenario,
            None => match self.main_menu()? {
                Some(scenario) => scenario,
                None => return Ok(Report::default()),
            },
        };
        match scenario {
            Scenario::Install => self.install_scenario(None, false),
            Scenario::Reconfigure => self.reconfigure_scenario(),
            Scenario::Repair => self.repair_scenario(),
            Scenario::Uninstall => self.uninstall_scenario(),
            Scenario::Unattended => {
                let Some(path) = self.ask_unattended_path()? else {
                    return Ok(Report::default());
                };
                self.install_scenario(Some(path), true)
            }
            Scenario::Quit => Ok(Report::default()),
        }
    }

    /// The `--unattended` path: the file names everything, nobody is asked.
    pub fn run_unattended(&mut self, path: PathBuf) -> Result<Report, InstallerError> {
        self.install_scenario(Some(path), true)
    }

    fn main_menu(&mut self) -> Result<Option<Scenario>, InstallerError> {
        let options: Vec<String> = Scenario::MENU
            .iter()
            .map(|scenario| format!("{} -- {}", scenario.label(), scenario.detail()))
            .collect();
        let pick = self.menu(
            "What should setup do?",
            &[],
            &options,
            Scenario::MENU.len() - 1,
            &["arrow keys or the number, then Enter"],
        )?;
        Ok(pick.map(|index| Scenario::MENU[index]))
    }

    // -- scenarios ---------------------------------------------------------

    fn install_scenario(
        &mut self,
        unattended_path: Option<PathBuf>,
        from_file: bool,
    ) -> Result<Report, InstallerError> {
        let (plan, credentials) = match unattended_path {
            Some(path) => {
                let parsed = unattended::load(&path, &self.ctx.layout.default_cache_dir())?;
                (parsed.plan, parsed.credentials)
            }
            None => {
                let base = self.starting_plan();
                let Some(plan) = self.ask_plan(base, "Install")? else {
                    return Ok(self.cancelled());
                };
                let Some(credentials) = self.ask_credentials(None)? else {
                    return Ok(self.cancelled());
                };
                (plan, credentials)
            }
        };
        if from_file {
            self.terminal.draw(&frame(
                &self.theme,
                "Unattended install",
                &["Everything came from the file; nothing is asked.".to_owned()],
                &[],
            ))?;
        }
        let Some(checked) = self.check_endpoint(plan, &credentials)? else {
            return Ok(self.cancelled());
        };
        let plan = checked.plan;
        if !self.confirm(&plan, &credentials)? {
            return Ok(self.cancelled());
        }
        self.working(
            "Installing",
            &[
                "copying the binary and the WinFsp runtime, writing the configuration",
                "storing the keys and registering the autostart",
                "starting the mount",
            ],
        )?;
        let request = InstallRequest {
            plan,
            credentials,
            // the summary above is the confirmation, and the configuration is
            // what the user just reviewed
            replace_existing: true,
        };
        let mut report = install(self.ctx, &request)?;
        if from_file && let Some(reason) = checked.failed {
            // nobody was watching a screen: a file that asked for a measurement
            // and did not get one says so in the report, and the run answers
            // "finished with failed steps"
            report.push(State::Failed, "probe", reason);
        }
        self.show_report("Installed", &report)?;
        Ok(report)
    }

    fn reconfigure_scenario(&mut self) -> Result<Report, InstallerError> {
        let config_path = self.ctx.layout.config();
        let existing = if config_path.is_file() {
            s3drive_config::Config::load(&config_path)?
        } else {
            return Err(InstallerError::NotInstalled {
                path: self.ctx.layout.data_dir().to_path_buf(),
            });
        };
        let Some(mut base) = InstallPlan::from_config(&existing, None) else {
            return Err(InstallerError::invalid(
                "configuration",
                "the installed config has no mount to change; run install instead",
            ));
        };
        if let Ok(manifest) = Manifest::load(&self.ctx.layout.manifest()) {
            base.autostart = manifest.autostart_mode();
        }
        let stored = secret::read(&self.ctx.layout).ok();
        let Some(plan) = self.ask_plan(base, "Change the configuration")? else {
            return Ok(self.cancelled());
        };
        let Some(credentials) = self.ask_credentials(stored.as_ref())? else {
            return Ok(self.cancelled());
        };
        let Some(checked) = self.check_endpoint(plan, &credentials)? else {
            return Ok(self.cancelled());
        };
        let plan = checked.plan;
        if !self.confirm(&plan, &credentials)? {
            return Ok(self.cancelled());
        }
        self.working(
            "Applying the configuration",
            &[
                "writing the configuration and storing the keys",
                "checking the WinFsp runtime next to the binary",
                "switching the autostart to the mode you picked",
            ],
        )?;
        let request = InstallRequest {
            plan,
            credentials,
            replace_existing: true,
        };
        let report = reconfigure(self.ctx, &request)?;
        // an interactive reconfigure already showed the endpoint screen; the
        // report is about the machine, and the install did reach its target
        self.show_report("Configuration changed", &report)?;
        Ok(report)
    }

    fn repair_scenario(&mut self) -> Result<Report, InstallerError> {
        self.working(
            "Repairing",
            &[
                "checking the binary, the WinFsp runtime, the configuration and the keys",
                "putting back the autostart if it went missing",
            ],
        )?;
        let report = repair(self.ctx)?;
        self.show_report("Repair", &report)?;
        Ok(report)
    }

    fn uninstall_scenario(&mut self) -> Result<Report, InstallerError> {
        let keep_config = self.yes_no("Keep the configuration file?", false)?;
        let keep_cache = self.yes_no("Keep the cached blocks on disk?", true)?;
        let body = vec![
            format!(
                "Configuration: {}",
                if keep_config { "kept" } else { "removed" }
            ),
            format!("Cache: {}", if keep_cache { "kept" } else { "removed" }),
            "Service and logon task: removed if present".to_owned(),
            "Stored keys: removed".to_owned(),
        ];
        if !self.confirm_action("Uninstall", &body)? {
            return Ok(self.cancelled());
        }
        self.working(
            "Uninstalling",
            &[
                "stopping the mount",
                "removing the autostart and the stored keys",
            ],
        )?;
        let options = UninstallOptions {
            keep_config,
            keep_cache,
        };
        let report = uninstall(self.ctx, &options)?;
        self.show_report("Uninstalled", &report)?;
        Ok(report)
    }

    /// Measure the endpoint the plan names and put what it answered into the
    /// plan, before the document is written.
    ///
    /// The order matters: `[mounts.<name>.capabilities]` decides whether the
    /// volume can save at all, so an install that writes it empty hands over a
    /// volume that mounts and refuses the first save. A probe that cannot run
    /// (no network, no keys accepted, a provider that answers nothing usable) is
    /// the operator's call: a read-only volume is a legitimate result, and a
    /// silent one is not.
    fn check_endpoint(
        &mut self,
        mut plan: InstallPlan,
        credentials: &Credentials,
    ) -> Result<Option<Checked>, InstallerError> {
        if !plan.probe {
            self.terminal.draw(&frame(
                &self.theme,
                "Endpoint check",
                &[
                    "Skipped: this plan does not measure the endpoint (probe = false).".to_owned(),
                    format!("Provider: {}", plan.provider_summary()),
                ],
                &[],
            ))?;
            return Ok(Some(Checked { plan, failed: None }));
        }
        self.working(
            "Checking the endpoint",
            &[
                "reaching the bucket and asking whether it is there",
                "a conditional create on a scratch key, then a ranged read",
                "the scratch object is deleted again",
            ],
        )?;
        let question = ProbeQuestion {
            endpoint: &plan.endpoint,
            region: &plan.region,
            bucket: &plan.bucket,
            prefix: &plan.prefix,
            access_key: credentials.access_key(),
            secret_key: credentials.secret_key(),
        };
        match self.ctx.probe.probe(&question) {
            Ok(answer) => {
                let conditional_delete = answer.capabilities.conditional_delete;
                plan.capabilities = answer.capabilities.clone();
                let confirms = answer.confirms_writes();
                if !confirms {
                    plan.without_writer_lock();
                }
                let mut body = answer.summary;
                body.push(String::new());
                body.push(plan.provider_summary());
                if !confirms {
                    body.push(
                        "The endpoint does not guard writes: the volume will mount and refuse to \
                         save, and `s3drive probe --write` records that as a deliberate answer."
                            .to_owned(),
                    );
                    if plan.namespace == s3drive_config::NamespaceMode::Managed {
                        body.push(
                            "A managed namespace needs one writer, and one writer needs the lock \
                             this endpoint cannot take: the mount is written as readonly."
                                .to_owned(),
                        );
                    }
                }
                // a guarded delete is a separate axis from the put conditions:
                // the install still works, but the exclusive lock's release (and
                // garbage collection on a pool member) is refused without it
                if confirms && conditional_delete != s3drive_config::CapabilityState::Confirmed {
                    body.push(format!(
                        "Conditional delete is {}: releasing an exclusive lock (or garbage \
                         collection on a pool member) is refused until `s3drive probe --mount {} \
                         --write` confirms it, or `conditional_delete = \"confirmed\"` is set \
                         once it is proven.",
                        conditional_delete.as_str(),
                        plan.mount_name
                    ));
                }
                self.terminal
                    .draw(&frame(&self.theme, "Endpoint check", &body, &[]))?;
                Ok(Some(Checked { plan, failed: None }))
            }
            Err(reason) => {
                // nothing is claimed: an empty profile is what the document
                // gets, and the mount says so at start-up. A managed namespace
                // still needs one writer or none, and the lock needs the
                // profile: no writer, then.
                plan.capabilities = s3drive_config::CapabilitiesConfig::default();
                plan.without_writer_lock();
                let body = vec![
                    format!("The endpoint was not checked: {reason}"),
                    String::new(),
                    "Without a profile the volume mounts and refuses to write.".to_owned(),
                ];
                let failed = Some(format!(
                    "not checked ({reason}); the volume is read-only until `s3drive probe --mount \
                     {} --write` records a profile",
                    plan.mount_name
                ));
                if self.assume_yes {
                    self.terminal.draw(&frame(
                        &self.theme,
                        "Endpoint check",
                        &body,
                        &["--yes: continuing; the volume will be read-only"],
                    ))?;
                    return Ok(Some(Checked { plan, failed }));
                }
                let options = [
                    "Continue: the volume will be read-only until it is probed".to_owned(),
                    "Stop: fix the endpoint first".to_owned(),
                ];
                let hints = ["the install still works; only saving is refused"];
                match self.menu("The endpoint was not checked", &body, &options, 0, &hints)? {
                    Some(0) => Ok(Some(Checked { plan, failed })),
                    Some(_) | None => Ok(None),
                }
            }
        }
    }

    fn ask_unattended_path(&mut self) -> Result<Option<PathBuf>, InstallerError> {
        let Some(answer) = self.ask_line(
            "Unattended install",
            &[],
            "Path to the unattended file",
            "",
            &["the file names the bucket and points at a credentials file"],
            false,
        )?
        else {
            return Ok(None);
        };
        if answer.trim().is_empty() {
            return Ok(None);
        }
        Ok(Some(PathBuf::from(answer)))
    }

    // -- questions ---------------------------------------------------------

    fn starting_plan(&self) -> InstallPlan {
        // the logon task whatever the elevation: it is the only autostart that
        // puts a drive letter back, and the service mounts nothing yet
        let mut plan = InstallPlan::blank(
            self.ctx.layout.default_cache_dir(),
            AutostartMode::LogonTask,
        );
        if let Some(existing) = s3drive_config::Config::load(&self.ctx.layout.config())
            .ok()
            .and_then(|config| InstallPlan::from_config(&config, None))
        {
            plan = existing;
        }
        plan
    }

    fn ask_plan(
        &mut self,
        mut plan: InstallPlan,
        title: &str,
    ) -> Result<Option<InstallPlan>, InstallerError> {
        let mut index = 0;
        let mut error: Option<String> = None;
        loop {
            while index < Field::ALL.len() {
                let field = Field::ALL[index];
                let body = self.field_lines(&plan, index);
                let header = format!("{title}  {}/{}", index + 1, Field::ALL.len());
                let hint = format!("{}: {}", field.label(), field.hint());
                let mut hints: Vec<String> = vec![hint];
                if let Some(error) = &error {
                    hints.insert(0, self.theme.error(error));
                }
                let hint_refs: Vec<&str> = hints.iter().map(String::as_str).collect();
                match field.choices() {
                    Some(choices) => {
                        let options: Vec<String> =
                            choices.iter().map(|choice| (*choice).to_owned()).collect();
                        let pick =
                            self.menu(&header, &body, &options, field.current(&plan), &hint_refs)?;
                        let Some(pick) = pick else {
                            return Ok(None);
                        };
                        field.choose(&mut plan, pick);
                        // the service cannot be registered from an unelevated
                        // console: say it here, where the choice is, instead of
                        // failing at the end of the wizard
                        if field == Field::Autostart
                            && plan.autostart == AutostartMode::Service
                            && !self.ctx.is_admin
                        {
                            error = Some(
                                "this console is not elevated, so the service cannot be \
                                 registered; pick the logon task, or close this and run setup as \
                                 administrator"
                                    .to_owned(),
                            );
                            continue;
                        }
                    }
                    None => {
                        let Some(answer) = self.ask_line(
                            &header,
                            &body,
                            field.label(),
                            &field.value(&plan),
                            &hint_refs,
                            false,
                        )?
                        else {
                            return Ok(None);
                        };
                        match field.set(&mut plan, &answer) {
                            Ok(()) => error = None,
                            Err(failure) => {
                                error = Some(failure.to_string());
                                continue;
                            }
                        }
                    }
                }
                index += 1;
            }
            match plan.validate() {
                Ok(()) => return Ok(Some(plan)),
                Err(failure) => {
                    // managed refuses an empty prefix: put the user back on the
                    // prefix question with the reason, rather than failing after
                    // all fourteen screens with nothing written
                    let prefix_field = matches!(
                        &failure,
                        InstallerError::InvalidField { field, .. } if *field == "prefix"
                    );
                    if prefix_field
                        && let Some(position) = Field::ALL.iter().position(|f| *f == Field::Prefix)
                    {
                        error = Some(failure.to_string());
                        index = position;
                        continue;
                    }
                    return Err(failure);
                }
            }
        }
    }

    fn field_lines(&self, plan: &InstallPlan, active: usize) -> Vec<String> {
        Field::ALL
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let label = format!("{:<16}", field.label());
                let row = format!("{label} {}", field.value(plan));
                if index == active {
                    self.theme.selected(&format!("> {row}"))
                } else {
                    format!("  {row}")
                }
            })
            .collect()
    }

    fn ask_credentials(
        &mut self,
        existing: Option<&Credentials>,
    ) -> Result<Option<Credentials>, InstallerError> {
        let body = vec![
            "The keys are stored encrypted next to the config, never inside it.".to_owned(),
            format!("Stored at: {}", self.ctx.layout.credentials().display()),
        ];
        let access_hints = ["the access key id from the provider's token page"];
        let Some(access) = self.ask_line(
            "S3 credentials",
            &body,
            "Access key",
            existing.map(Credentials::access_key).unwrap_or(""),
            &access_hints,
            false,
        )?
        else {
            return Ok(None);
        };
        let secret_hints = [
            "the secret is not echoed while you type it",
            "Enter keeps the stored secret",
        ];
        let Some(secret) = self.ask_line(
            "S3 credentials",
            &body,
            "Secret key",
            "",
            &secret_hints,
            true,
        )?
        else {
            return Ok(None);
        };
        let secret = match (secret.is_empty(), existing) {
            (true, Some(existing)) => existing.secret_key().to_owned(),
            (_, _) => secret,
        };
        let credentials = Credentials::new(access, secret);
        match credentials.validate() {
            Ok(()) => Ok(Some(credentials)),
            Err(failure) => {
                self.terminal.draw(&frame(
                    &self.theme,
                    "S3 credentials",
                    &[self.theme.error(&failure.to_string())],
                    &["pick the credentials again"],
                ))?;
                self.ask_credentials(existing)
            }
        }
    }

    fn confirm(
        &mut self,
        plan: &InstallPlan,
        credentials: &Credentials,
    ) -> Result<bool, InstallerError> {
        let mut body: Vec<String> = plan
            .summary(credentials)
            .into_iter()
            .map(|(name, value)| format!("{name:<14} {value}"))
            .collect();
        // the catch in the chosen autostart belongs next to the answers, not in
        // a doc the person will not open
        for warning in plan.warnings() {
            body.push(String::new());
            body.push(self.theme.warn(&format!("! {warning}")));
        }
        self.confirm_action("Ready to go", &body)
    }

    fn confirm_action(&mut self, title: &str, body: &[String]) -> Result<bool, InstallerError> {
        if self.assume_yes {
            self.terminal.draw(&frame(
                &self.theme,
                title,
                body,
                &["--yes: proceeding without asking"],
            ))?;
            return Ok(true);
        }
        let options = ["No, go back".to_owned(), "Yes, do it".to_owned()];
        let pick = self.menu(title, body, &options, 0, &["the detailed summary is above"])?;
        Ok(pick == Some(1))
    }

    fn yes_no(&mut self, question: &str, default_yes: bool) -> Result<bool, InstallerError> {
        let options = ["No".to_owned(), "Yes".to_owned()];
        let current = usize::from(default_yes);
        if self.assume_yes {
            return Ok(default_yes);
        }
        Ok(self.menu(question, &[], &options, current, &[])? == Some(1))
    }

    // -- drawing -----------------------------------------------------------

    /// The gap between the last question and the report: the machine is being
    /// changed and there is nothing to report while it happens, so the screen
    /// says what setup is doing instead of sitting on the answer the user just
    /// gave.
    fn working(&mut self, title: &str, doing: &[&str]) -> Result<(), InstallerError> {
        let body: Vec<String> = doing.iter().map(|line| (*line).to_owned()).collect();
        self.terminal.draw(&frame(
            &self.theme,
            title,
            &body,
            &["this runs on its own; the result follows"],
        ))
    }

    /// A list of choices with a bar on the current one. Returns `None` when the
    /// user backs out (Escape, `q`, end of input).
    fn menu(
        &mut self,
        title: &str,
        body: &[String],
        options: &[String],
        current: usize,
        hints: &[&str],
    ) -> Result<Option<usize>, InstallerError> {
        let mut selected = current.min(options.len().saturating_sub(1));
        let mut notice: Option<String> = None;
        loop {
            let mut lines = body.to_vec();
            if !lines.is_empty() {
                lines.push(String::new());
            }
            for (index, option) in options.iter().enumerate() {
                let row = format!("{}. {option}", index + 1);
                if index == selected {
                    lines.push(self.theme.selected(&format!("> {row}")));
                } else {
                    lines.push(format!("  {row}"));
                }
            }
            if let Some(notice) = &notice {
                lines.push(String::new());
                lines.push(self.theme.error(notice));
            }
            let extra = if self.terminal.interactive() {
                ["up/down moves, Enter picks, q quits"]
            } else {
                ["type the number and press Enter; Enter keeps the default"]
            };
            let mut hint_refs: Vec<&str> = hints.to_vec();
            hint_refs.extend(extra);
            self.terminal
                .draw(&frame(&self.theme, title, &lines, &hint_refs))?;

            if !self.terminal.interactive() {
                let Some(answer) = self.terminal.read_line()? else {
                    return Ok(None);
                };
                let answer = answer.trim();
                if answer.is_empty() {
                    return Ok(Some(selected));
                }
                if answer.eq_ignore_ascii_case("q") {
                    return Ok(None);
                }
                return match answer.parse::<usize>() {
                    Ok(number) if (1..=options.len()).contains(&number) => Ok(Some(number - 1)),
                    _ => {
                        notice = Some(format!("{answer:?} is not one of the choices"));
                        continue;
                    }
                };
            }

            match self.terminal.read_key()? {
                Key::Up => selected = selected.checked_sub(1).unwrap_or(options.len() - 1),
                Key::Down => selected = (selected + 1) % options.len(),
                Key::Enter => return Ok(Some(selected)),
                Key::Escape | Key::Interrupt => return Ok(None),
                Key::Digit(digit) => {
                    let index = usize::from(digit);
                    if (1..=options.len()).contains(&index) {
                        return Ok(Some(index - 1));
                    }
                    notice = Some(format!("there is no choice {digit}"));
                }
                Key::Other => {}
            }
        }
    }

    /// One text question. Empty input keeps what is on screen; `q` cancels.
    fn ask_line(
        &mut self,
        title: &str,
        body: &[String],
        label: &str,
        current: &str,
        hints: &[&str],
        secret: bool,
    ) -> Result<Option<String>, InstallerError> {
        let mut notice: Option<String> = None;
        loop {
            let mut lines = body.to_vec();
            if !lines.is_empty() {
                lines.push(String::new());
            }
            if !current.trim().is_empty() {
                let shown = if secret { "(stored)" } else { current };
                lines.push(format!("{label}: {}", self.theme.strong(shown)));
            }
            if let Some(notice) = &notice {
                lines.push(self.theme.error(notice));
            }
            let mut hint_refs: Vec<&str> = hints.to_vec();
            hint_refs.push(if current.trim().is_empty() {
                "type the value, or q to go back"
            } else {
                "Enter keeps the value shown, or q to go back"
            });
            self.terminal
                .draw(&frame(&self.theme, title, &lines, &hint_refs))?;

            let answer = if secret {
                self.terminal.read_secret_line()?
            } else {
                self.terminal.read_line()?
            };
            let Some(answer) = answer else {
                return Ok(None);
            };
            let answer = answer.trim().to_owned();
            if answer.eq_ignore_ascii_case("q") {
                return Ok(None);
            }
            if answer.is_empty() {
                if current.trim().is_empty() {
                    notice = Some(format!("{label} cannot be empty"));
                    continue;
                }
                return Ok(Some(current.to_owned()));
            }
            return Ok(Some(answer));
        }
    }

    fn show_report(&mut self, title: &str, report: &Report) -> Result<(), InstallerError> {
        let mut lines = Vec::new();
        for line in report.lines() {
            let mark = match line.state {
                crate::State::Done => self.theme.ok("ok  "),
                crate::State::Repaired => self.theme.warn("fix "),
                crate::State::Skipped => self.theme.dim("skip"),
                crate::State::Warn => self.theme.warn("warn"),
                crate::State::Failed => self.theme.error("FAIL"),
            };
            lines.push(format!("{mark} {:<12} {}", line.name, line.detail));
        }
        let hints = if report.all_ok() {
            vec!["press Enter to close"]
        } else {
            vec![
                "some steps failed; the details above are what the service reports",
                "press Enter to close",
            ]
        };
        self.terminal
            .draw(&frame(&self.theme, title, &lines, &hints))?;
        if self.terminal.interactive() {
            let _ = self.terminal.read_key()?;
        }
        Ok(())
    }

    fn cancelled(&mut self) -> Report {
        let _ = self.terminal.draw(&frame(
            &self.theme,
            "Cancelled",
            &["Nothing was changed.".to_owned()],
            &[],
        ));
        Report::default()
    }
}

/// A plain frame: title bar, body lines, dim hints. No box drawing, because a
/// cmd window at 80 columns is already a box.
fn frame(theme: &Theme, title: &str, body: &[String], hints: &[&str]) -> String {
    let mut out = String::new();
    out.push_str(&theme.title(&format!("S3Drive Setup {}", crate::VERSION)));
    out.push_str("\n\n");
    if !title.is_empty() {
        out.push_str(&theme.strong(title));
        out.push_str("\n\n");
    }
    for line in body {
        out.push_str("  ");
        out.push_str(line);
        out.push('\n');
    }
    if !hints.is_empty() {
        out.push('\n');
        for hint in hints {
            out.push_str("  ");
            out.push_str(&theme.dim(hint));
            out.push('\n');
        }
    }
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::console::Key;
    use crate::testkit::{
        FakeHost, FakeProber, Scripted, context, context_with_probe, temp_layout,
    };
    use std::sync::Arc;

    fn write_lines(interactive: bool, lines: &[&str]) -> Scripted {
        Scripted::new(interactive, lines, &[])
    }

    // the fourteen answers, in the order the wizard asks them
    const ANSWERS: [&str; 14] = [
        "https://account.r2.cloudflarestorage.com", // endpoint
        "auto",                                     // region
        "my-bucket",                                // bucket
        "workspace",                                // prefix
        "s",                                        // drive letter -> S:
        "1",         // namespace: managed (choice 1 is native, 2 managed)
        "C:\\cache", // cache folder -- overridden below for the temp root
        "10GiB",     // cache size
        "2",         // cache mode: standard
        "128MiB",    // part size: the smallest cut that fills a 1 TiB volume
        "2",         // uploads at once
        "5",         // retries
        "1",         // autostart: logon task, the default
        "4",         // telemetry: info
    ];

    #[test]
    fn the_linear_wizard_asks_every_field_and_installs() {
        let (_dir, layout, source) = temp_layout("wizard-linear");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let cache = layout.default_cache_dir();
        let cache_text = cache.display().to_string();
        let mut answers: Vec<&str> = ANSWERS.to_vec();
        answers[6] = &cache_text;
        answers.push("AKIAEXAMPLE"); // access key
        answers.push("secret-value"); // secret
        let mut terminal = write_lines(false, &answers);

        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        // --yes: no confirm question, so the two credential lines are the tail
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(layout.config().is_file());
        assert!(layout.binary().is_file());
        assert!(*host.task_present.lock().unwrap());

        let config = s3drive_config::Config::load(&layout.config()).unwrap();
        let mount = &config.mounts["default"];
        assert_eq!(mount.bucket, "my-bucket");
        assert_eq!(mount.prefix, "workspace");
        assert_eq!(mount.drive_letter, "S:");
        assert_eq!(config.global.log_level, "info");
        assert_eq!(config.cache.max_size.as_bytes(), 10 * 1024 * 1024 * 1024);
        let stored = secret::read(&layout).unwrap();
        assert_eq!(stored.access_key(), "AKIAEXAMPLE");
        assert!(!terminal.drawn_text().contains("secret-value"));
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn the_wizard_measures_the_endpoint_before_the_document_is_written() {
        let (_dir, layout, source) = temp_layout("wizard-probe");
        let host = Arc::new(FakeHost::new());
        let probe = Arc::new(FakeProber::confirming());
        let ctx = context_with_probe(&layout, &source, &host, false, Arc::clone(&probe));
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = ANSWERS.to_vec();
        answers[6] = &cache_text;
        answers.push("AKIAEXAMPLE");
        answers.push("secret-value");
        let mut terminal = write_lines(false, &answers);

        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(
            probe.asked(),
            1,
            "the wizard asks the endpoint exactly once"
        );

        let config = s3drive_config::Config::load(&layout.config()).unwrap();
        let profile = &config.mounts["default"].capabilities;
        assert_eq!(
            profile.conditional_writes,
            s3drive_config::CapabilityState::Confirmed
        );
        assert_eq!(
            profile.multipart,
            s3drive_config::CapabilityState::Confirmed
        );
        assert!(!profile.is_unproven(), "the volume can save");
        assert!(
            terminal.drawn_text().contains("conditional create"),
            "{}",
            terminal.drawn_text()
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn the_endpoint_check_notes_an_unconfirmed_conditional_delete_without_blocking() {
        let (_dir, layout, source) = temp_layout("wizard-cdel");
        let host = Arc::new(FakeHost::new());
        let probe = Arc::new(FakeProber::confirming());
        let ctx = context_with_probe(&layout, &source, &host, false, Arc::clone(&probe));
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = ANSWERS.to_vec();
        answers[6] = &cache_text;
        answers.push("AKIAEXAMPLE");
        answers.push("secret-value");
        let mut terminal = write_lines(false, &answers);

        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(
            report.all_ok(),
            "an unconfirmed delete does not block the install: {}",
            report.render()
        );
        let config = s3drive_config::Config::load(&layout.config()).unwrap();
        let profile = &config.mounts["default"].capabilities;
        assert!(!profile.is_unproven(), "the volume can save");
        assert_eq!(
            profile.conditional_delete,
            s3drive_config::CapabilityState::Unknown,
            "the read-side probe did not ask the delete question"
        );
        let drawn = terminal.drawn_text();
        assert!(drawn.contains("Conditional delete is unknown"), "{drawn}");
        assert!(
            drawn.contains("s3drive probe --mount default --write"),
            "{drawn}"
        );
        assert!(
            drawn.contains("conditional delete unknown"),
            "the provider line shows the real value: {drawn}"
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_probe_that_cannot_run_asks_and_installs_a_read_only_volume() {
        let (_dir, layout, source) = temp_layout("wizard-probe-failed");
        let host = Arc::new(FakeHost::new());
        let probe = Arc::new(FakeProber::failing("connection refused"));
        let ctx = context_with_probe(&layout, &source, &host, false, Arc::clone(&probe));
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = ANSWERS.to_vec();
        answers[6] = &cache_text;
        answers.push("AKIAEXAMPLE");
        answers.push("secret-value");
        // the probe question (Enter keeps "Continue") and the confirmation ("2")
        answers.push("");
        answers.push("2");
        let mut terminal = write_lines(false, &answers);

        let mut wizard = Wizard::new(&mut terminal, &ctx, false);
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(probe.asked(), 1);

        let config = s3drive_config::Config::load(&layout.config()).unwrap();
        assert!(
            config.mounts["default"].capabilities.is_unproven(),
            "no answer was invented for the endpoint"
        );
        let drawn = terminal.drawn_text();
        assert!(drawn.contains("connection refused"), "{drawn}");
        assert!(drawn.contains("read-only"), "{drawn}");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn stopping_at_the_probe_question_installs_nothing() {
        let (_dir, layout, source) = temp_layout("wizard-probe-stop");
        let host = Arc::new(FakeHost::new());
        let probe = Arc::new(FakeProber::failing("timed out"));
        let ctx = context_with_probe(&layout, &source, &host, false, Arc::clone(&probe));
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = ANSWERS.to_vec();
        answers[6] = &cache_text;
        answers.push("AKIAEXAMPLE");
        answers.push("secret-value");
        answers.push("2"); // "Stop: fix the endpoint first"
        let mut terminal = write_lines(false, &answers);

        let mut wizard = Wizard::new(&mut terminal, &ctx, false);
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(!layout.config().exists(), "nothing was written");
        assert!(!layout.binary().exists());
        assert!(report.lines().is_empty(), "{}", report.render());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn a_bad_answer_re_asks_the_same_field_only() {
        let (_dir, layout, source) = temp_layout("wizard-retry");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = Vec::new();
        answers.push("s3.example.com"); // bad endpoint, refused
        answers.extend(ANSWERS.iter().copied());
        answers[7] = &cache_text;
        answers.push("AKIAEXAMPLE");
        answers.push("secret-value");
        let mut terminal = write_lines(false, &answers);
        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        let text = terminal.drawn_text();
        assert!(text.contains("must start with https://"), "{text}");
        let config = s3drive_config::Config::load(&layout.config()).unwrap();
        assert_eq!(
            config.mounts["default"].endpoint,
            "https://account.r2.cloudflarestorage.com"
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn the_main_menu_uses_the_arrow_keys() {
        let (_dir, layout, source) = temp_layout("wizard-keys");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        // start on Quit: up, up, down, down brings the bar back to Quit
        let keys = [Key::Up, Key::Up, Key::Down, Key::Down, Key::Enter];
        let mut terminal = Scripted::new(true, &[], &keys);
        let mut wizard = Wizard::new(&mut terminal, &ctx, false);
        let report = wizard.run(None).unwrap();
        assert!(report.lines().is_empty());
        let text = terminal.drawn_text();
        assert!(text.contains("What should setup do?"), "{text}");
        assert!(text.contains("> 6. Quit"), "{text}");
        assert!(host.calls().is_empty());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn the_main_menu_can_pick_by_number() {
        let (_dir, layout, source) = temp_layout("wizard-number");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        // 4 = uninstall; keep config: No (1); keep cache: Yes (2); confirm: Yes (2)
        let mut terminal = write_lines(false, &["4", "1", "2", "2"]);
        let mut wizard = Wizard::new(&mut terminal, &ctx, false);
        let report = wizard.run(None).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(terminal.drawn_text().contains("Uninstalled"));
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn saying_no_at_the_summary_installs_nothing() {
        let (_dir, layout, source) = temp_layout("wizard-cancel");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = ANSWERS.to_vec();
        answers[6] = &cache_text;
        answers.push("AKIAEXAMPLE");
        answers.push("secret-value");
        answers.push("1"); // No, go back
        let mut terminal = write_lines(false, &answers);
        let mut wizard = Wizard::new(&mut terminal, &ctx, false);
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(report.lines().is_empty());
        assert!(terminal.drawn_text().contains("Nothing was changed"));
        assert!(!layout.config().exists());
        assert!(host.calls().is_empty());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn repair_and_reconfigure_run_from_the_menu() {
        let (_dir, layout, source) = temp_layout("wizard-repair");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        // install through the library, then repair through the wizard
        let request = InstallRequest {
            plan: crate::testkit::sample_plan(AutostartMode::LogonTask),
            credentials: crate::testkit::credentials(),
            replace_existing: true,
        };
        install(&ctx, &request).unwrap();
        std::fs::remove_file(layout.binary()).unwrap();

        let mut terminal = write_lines(false, &["3"]);
        let mut wizard = Wizard::new(&mut terminal, &ctx, false);
        let report = wizard.run(None).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.state_of("binary"), Some(crate::State::Repaired));
        assert!(layout.binary().is_file());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn the_unattended_scenario_reads_its_answers_from_a_file() {
        let (_dir, layout, source) = temp_layout("wizard-unattended");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let keys = layout.data_dir().join("keys.toml");
        std::fs::write(&keys, "access_key = \"from-file\"\nsecret_key = \"s\"\n").unwrap();
        let file = layout.data_dir().join("unattended.toml");
        std::fs::write(
            &file,
            format!(
                "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nautostart = \"logon-task\"\n\
                 consistency = \"readonly\"\n\n\
                 [cache]\ndirectory = '{}'\n\n[credentials]\nfile = \"keys.toml\"\n",
                layout.default_cache_dir().display()
            ),
        )
        .unwrap();

        let file_text = file.display().to_string();
        let mut terminal = write_lines(false, &[&file_text]);
        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        let report = wizard.run(Some(Scenario::Unattended)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        let stored = secret::read(&layout).unwrap();
        assert_eq!(stored.access_key(), "from-file");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn an_unattended_file_that_asks_for_a_probe_gets_the_measured_profile() {
        let (_dir, layout, source) = temp_layout("wizard-unattended-probe");
        let host = Arc::new(FakeHost::new());
        let probe = Arc::new(FakeProber::confirming());
        let ctx = context_with_probe(&layout, &source, &host, true, Arc::clone(&probe));
        let keys = layout.data_dir().join("keys.toml");
        std::fs::write(&keys, "access_key = \"from-file\"\nsecret_key = \"s\"\n").unwrap();
        let file = layout.data_dir().join("unattended.toml");
        std::fs::write(
            &file,
            format!(
                "probe = true\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
                 autostart = \"logon-task\"\n\n[cache]\ndirectory = '{}'\n\n\
                 [credentials]\nfile = \"keys.toml\"\n",
                layout.default_cache_dir().display()
            ),
        )
        .unwrap();

        let mut terminal = write_lines(false, &[]);
        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        let report = wizard.run_unattended(file.clone()).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(probe.asked(), 1);
        let config = s3drive_config::Config::load(&layout.config()).unwrap();
        assert_eq!(
            config.mounts["default"].capabilities.conditional_writes,
            s3drive_config::CapabilityState::Confirmed
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn an_unattended_probe_that_fails_is_a_failed_step_not_a_silent_install() {
        let (_dir, layout, source) = temp_layout("wizard-unattended-probe-failed");
        let host = Arc::new(FakeHost::new());
        let probe = Arc::new(FakeProber::failing("no route to host"));
        let ctx = context_with_probe(&layout, &source, &host, true, Arc::clone(&probe));
        let keys = layout.data_dir().join("keys.toml");
        std::fs::write(&keys, "access_key = \"from-file\"\nsecret_key = \"s\"\n").unwrap();
        let file = layout.data_dir().join("unattended.toml");
        std::fs::write(
            &file,
            format!(
                "probe = true\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
                 autostart = \"logon-task\"\n\n[cache]\ndirectory = '{}'\n\n\
                 [credentials]\nfile = \"keys.toml\"\n",
                layout.default_cache_dir().display()
            ),
        )
        .unwrap();

        let mut terminal = write_lines(false, &[]);
        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        let report = wizard.run_unattended(file).unwrap();
        assert_eq!(report.failed(), 1, "{}", report.render());
        assert!(
            report.render().contains("no route to host"),
            "{}",
            report.render()
        );
        // the install itself still landed: the machine is usable read-only
        assert!(layout.config().is_file());
        let config = s3drive_config::Config::load(&layout.config()).unwrap();
        assert!(config.mounts["default"].capabilities.is_unproven());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn service_mode_without_elevation_is_offered_the_logon_task_instead() {
        let (_dir, layout, source) = temp_layout("wizard-no-admin");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = ANSWERS.to_vec();
        answers[6] = &cache_text;
        // the autostart answer (#13) says logon task first, then service, then
        // none; service is refused here because the console is not elevated
        answers[12] = "2";
        answers.insert(13, "1");
        answers.push("AKIAEXAMPLE");
        answers.push("secret-value");
        let mut terminal = write_lines(false, &answers);
        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        let text = terminal.drawn_text();
        assert!(text.contains("not elevated"), "{text}");
        // the refused choice was not written into the config
        let config = s3drive_config::Config::load(&layout.config()).unwrap();
        assert!(config.mounts.contains_key("default"));
        let manifest = Manifest::load(&layout.manifest()).unwrap();
        assert_eq!(manifest.autostart_mode(), AutostartMode::LogonTask);
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    /// On an elevated console the old default was the service, which mounts
    /// nothing. Answering nothing to the autostart question now keeps the logon
    /// task, whatever the elevation.
    #[test]
    fn the_default_autostart_is_the_logon_task_even_when_elevated() {
        let (_dir, layout, source) = temp_layout("wizard-default-task");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = ANSWERS.to_vec();
        answers[6] = &cache_text;
        answers[12] = ""; // Enter: keep the default
        answers.push("AKIAEXAMPLE");
        answers.push("secret-value");
        let mut terminal = write_lines(false, &answers);
        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        let manifest = Manifest::load(&layout.manifest()).unwrap();
        assert_eq!(manifest.autostart_mode(), AutostartMode::LogonTask);
        assert!(*host.task_present.lock().unwrap());
        assert_eq!(host.count("sc.exe", "create"), 0, "{:?}", host.verbs());
        // the screen explains what each mode does to the drive
        let text = terminal.drawn_text();
        assert!(
            text.contains("logon task (mounts the drive when you sign in)"),
            "{text}"
        );
        assert!(text.contains("mounts no drive yet"), "{text}");
        assert!(
            text.contains("none (you start the mount yourself)"),
            "{text}"
        );
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn picking_the_service_warns_before_and_after_the_install() {
        let (_dir, layout, source) = temp_layout("wizard-service-warn");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = ANSWERS.to_vec();
        answers[6] = &cache_text;
        answers[12] = "2"; // service
        answers.push("AKIAEXAMPLE");
        answers.push("secret-value");
        let mut terminal = write_lines(false, &answers);
        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        let text = terminal.drawn_text();
        assert!(text.contains("mounts no drive"), "{text}");
        assert!(text.contains("The drive appears only"), "{text}");
        assert!(text.contains("warn"), "{text}");
        assert!(*host.installed.lock().unwrap());
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn no_autostart_installs_the_files_and_says_the_drive_waits_for_a_manual_mount() {
        let (_dir, layout, source) = temp_layout("wizard-no-autostart");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = ANSWERS.to_vec();
        answers[6] = &cache_text;
        answers[12] = "3"; // none
        answers.push("AKIAEXAMPLE");
        answers.push("secret-value");
        let mut terminal = write_lines(false, &answers);
        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        assert!(!*host.task_present.lock().unwrap());
        assert_eq!(report.state_of("autostart"), Some(crate::State::Skipped));
        assert!(terminal.drawn_text().contains("s3drive mount --all"));
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn managed_installs_with_the_default_named_prefix() {
        let (_dir, layout, source) = temp_layout("wizard-managed-default");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = ANSWERS.to_vec();
        answers[3] = ""; // Enter keeps the shown default: s3drive
        answers[5] = "2"; // managed
        answers[6] = &cache_text;
        answers.push("AKIAEXAMPLE");
        answers.push("secret-value");
        let mut terminal = write_lines(false, &answers);
        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        let config = s3drive_config::Config::load(&layout.config()).unwrap();
        let mount = &config.mounts["default"];
        assert_eq!(mount.namespace, s3drive_config::NamespaceMode::Managed);
        assert_eq!(mount.prefix, s3drive_config::DEFAULT_MANAGED_PREFIX);
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn managed_with_the_bucket_root_is_refused_at_the_prefix_question() {
        let (_dir, layout, source) = temp_layout("wizard-managed-root");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = ANSWERS.to_vec();
        answers[3] = "(bucket root)";
        answers[5] = "2"; // managed
        answers[6] = &cache_text;
        answers.push("q"); // quit on the re-asked prefix question
        let mut terminal = write_lines(false, &answers);
        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(report.lines().is_empty(), "{}", report.render());
        assert!(!layout.config().exists(), "nothing was written");
        let text = terminal.drawn_text();
        assert!(text.contains("invalid prefix"), "{text}");
        assert!(
            text.contains("managed keeps its metadata in a named prefix"),
            "{text}"
        );
        assert!(text.contains("native"), "{text}");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn native_accepts_the_bucket_root_label_as_an_empty_prefix() {
        let (_dir, layout, source) = temp_layout("wizard-native-root");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = ANSWERS.to_vec();
        answers[3] = "(bucket root)";
        answers[5] = "1"; // native
        answers[6] = &cache_text;
        answers.push("AKIAEXAMPLE");
        answers.push("secret-value");
        let mut terminal = write_lines(false, &answers);
        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        let report = wizard.run(Some(Scenario::Install)).unwrap();
        assert!(report.all_ok(), "{}", report.render());
        let config_text = std::fs::read_to_string(layout.config()).unwrap();
        assert!(config_text.contains("prefix = \"\""), "{config_text}");
        assert!(!config_text.contains("(bucket root)"), "{config_text}");
        let config = s3drive_config::Config::load(&layout.config()).unwrap();
        assert_eq!(config.mounts["default"].prefix, "");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn accepting_the_shown_bucket_root_default_stores_the_empty_prefix() {
        let mut plan = InstallPlan::blank(
            std::path::PathBuf::from("C:\\ProgramData\\S3Drive\\cache"),
            AutostartMode::LogonTask,
        );
        plan.namespace = s3drive_config::NamespaceMode::Native;
        plan.prefix = String::new();
        let shown = Field::Prefix.value(&plan);
        assert_eq!(shown, BUCKET_ROOT_PLACEHOLDER);
        Field::Prefix.set(&mut plan, &shown).unwrap();
        assert_eq!(plan.prefix, "");
    }

    #[test]
    fn reconfigure_reports_an_existing_document_that_cannot_mount() {
        let (_dir, layout, source) = temp_layout("wizard-reconfigure-broken");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, true);
        let request = InstallRequest {
            plan: crate::testkit::sample_plan(AutostartMode::LogonTask),
            credentials: crate::testkit::credentials(),
            replace_existing: true,
        };
        install(&ctx, &request).unwrap();
        let config_text = std::fs::read_to_string(layout.config()).unwrap();
        let broken = config_text.replace("prefix = \"s3drive\"", "prefix = \"\"");
        assert_ne!(broken, config_text);
        std::fs::write(layout.config(), broken).unwrap();

        let mut terminal = write_lines(false, &[]);
        let mut wizard = Wizard::new(&mut terminal, &ctx, false);
        let error = wizard.run(Some(Scenario::Reconfigure)).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("mounts.default.prefix"), "{text}");
        assert!(text.contains("managed"), "{text}");
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }

    #[test]
    fn the_secret_is_asked_without_echo() {
        let (_dir, layout, source) = temp_layout("wizard-secret");
        let host = Arc::new(FakeHost::new());
        let ctx = context(&layout, &source, &host, false);
        let cache_text = layout.default_cache_dir().display().to_string();
        let mut answers: Vec<&str> = Vec::new();
        answers.extend(ANSWERS.iter().copied());
        answers[6] = &cache_text;
        answers.push("AKIAEXAMPLE");
        answers.push("secret-value");
        let mut terminal = Scripted::new(false, &answers, &[]);
        let mut wizard = Wizard::new(&mut terminal, &ctx, true);
        wizard.run(Some(Scenario::Install)).unwrap();
        assert_eq!(terminal.secret_reads, 1);
        let _ = std::fs::remove_dir_all(layout.data_dir());
    }
}
