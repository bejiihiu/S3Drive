//! The setup command line, in the library rather than only in the binary.
//!
//! The release ships one `s3drive.exe`. A copy named `installer.exe` has to keep
//! behaving exactly as setup always did, and `s3drive setup` is the same program
//! under another name, so the grammar and the run live here and both entry
//! points are thin.

use std::path::{Path, PathBuf};

use clap::{Args, Parser, Subcommand};

use crate::error::InstallerError;
use crate::layout::Layout;
use crate::unattended::{self, Unattended};
use crate::winfsp::{SystemWinFsp, WinFspLocator};
use crate::wizard::Scenario;

/// The setup command line: an optional scenario plus the flags every scenario
/// understands.
#[derive(Debug, Args)]
pub struct SetupArgs {
    /// What setup should do; nothing means the menu.
    #[command(subcommand)]
    pub scenario: Option<ScenarioCommand>,

    /// Install everything from this file, asking nothing.
    #[arg(long, global = true, value_name = "PATH")]
    pub unattended: Option<PathBuf>,

    /// Read the answers, validate them and print the plan; touch nothing.
    #[arg(long, global = true)]
    pub dry_run: bool,

    /// Answer yes to the final confirmation (the questions are still asked).
    #[arg(long, global = true)]
    pub yes: bool,

    /// Install root; defaults to %ProgramData%\S3Drive.
    #[arg(long, global = true, value_name = "PATH")]
    pub data_dir: Option<PathBuf>,

    /// The binary to install; defaults to the one next to this program.
    #[arg(long, global = true, value_name = "PATH")]
    pub exe: Option<PathBuf>,
}

impl SetupArgs {
    /// The install root this run would use.
    pub fn layout(&self) -> Layout {
        match &self.data_dir {
            Some(root) => Layout::rooted(root.clone()),
            None => Layout::machine(),
        }
    }
}

/// The scenarios a person can name on the command line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Subcommand)]
pub enum ScenarioCommand {
    /// Install S3Drive on this machine.
    Install,
    /// Change the configuration of an installed machine.
    Reconfigure,
    /// Check the installation and restore what went missing.
    Repair,
    /// Remove the service, the logon task and the stored keys.
    Uninstall,
}

impl ScenarioCommand {
    pub fn scenario(self) -> Scenario {
        match self {
            Self::Install => Scenario::Install,
            Self::Reconfigure => Scenario::Reconfigure,
            Self::Repair => Scenario::Repair,
            Self::Uninstall => Scenario::Uninstall,
        }
    }
}

/// `installer.exe` on its own: the setup grammar under the binary's own name.
#[derive(Debug, Parser)]
#[command(
    name = "installer",
    version,
    about = "Set up S3Drive: a bucket as a Windows drive, back after every reboot",
    disable_help_subcommand = true
)]
pub struct InstallerCli {
    #[command(flatten)]
    pub setup: SetupArgs,
}

/// Run setup and report how many steps failed.
///
/// `0` is "everything done"; any other count means the run finished but that
/// many report lines are failures. The caller turns a non-zero count into its
/// own exit code (`s3drive` answers `4`), which is why this returns the count
/// instead of a code.
pub fn run(args: &SetupArgs) -> Result<usize, InstallerError> {
    run_with_prober(args, std::sync::Arc::new(crate::install::Unavailable))
}

/// The same run with the endpoint probe the caller supplies.
///
/// This crate carries no S3 client and no runtime: the program that embeds the
/// wizard (the `s3drive` binary) hands in the real probe. A stand-alone build
/// gets [`crate::install::Unavailable`], which says so out loud and names
/// `s3drive probe` instead of pretending it checked the bucket.
pub fn run_with_prober(
    args: &SetupArgs,
    prober: std::sync::Arc<dyn crate::install::Prober>,
) -> Result<usize, InstallerError> {
    let layout = args.layout();
    if args.dry_run {
        return dry_run(&layout, args);
    }
    run_scenarios(&layout, args, prober)
}

/// `--dry-run` needs a file: a dry run has nobody to answer the questions.
fn dry_run(layout: &Layout, args: &SetupArgs) -> Result<usize, InstallerError> {
    let Some(path) = &args.unattended else {
        return Err(InstallerError::invalid(
            "--dry-run",
            "a dry run needs --unattended <path> to know what would be installed",
        ));
    };
    let parsed = unattended::load(path, &layout.default_cache_dir())?;
    parsed.plan.validate()?;
    print!(
        "{}",
        preview(layout, &parsed, SystemWinFsp.locate().as_deref())
    );
    Ok(0)
}

/// What a dry run prints: the summary the confirmation screen would show, plus
/// the paths the install would touch and any warning the chosen autostart
/// carries. No secret is ever in it.
fn preview(layout: &Layout, parsed: &Unattended, winfsp_source: Option<&Path>) -> String {
    let mut out = format!(
        "Dry run: nothing will be changed.\n\n  {:<14} {}\n",
        "Binary",
        layout.binary().display()
    );
    let runtime = layout.winfsp_dll();
    match winfsp_source {
        Some(source) => out.push_str(&format!(
            "  {:<14} {} (copied from {})\n",
            "WinFsp runtime",
            runtime.display(),
            source.display()
        )),
        None => out.push_str(&format!(
            "  {:<14} {} (needs WinFsp 2.x from winfsp.dev; the install fails without it)\n",
            "WinFsp runtime",
            runtime.display()
        )),
    }
    for (name, value) in parsed.plan.summary(&parsed.credentials) {
        out.push_str(&format!("  {name:<14} {value}\n"));
    }
    for warning in parsed.plan.warnings() {
        out.push_str(&format!("\nWarning: {warning}\n"));
    }
    out
}

#[cfg(windows)]
fn run_scenarios(
    layout: &Layout,
    args: &SetupArgs,
    prober: std::sync::Arc<dyn crate::install::Prober>,
) -> Result<usize, InstallerError> {
    let source = resolve_source(args.exe.clone())?;
    let mut ctx = crate::install::Context::system(layout.clone(), source);
    ctx.probe = prober;
    let mut terminal = crate::console::CmdTerminal::new();
    let mut wizard = crate::wizard::Wizard::new(&mut terminal, &ctx, args.yes);
    let report = match (&args.unattended, args.scenario) {
        (Some(path), Some(ScenarioCommand::Install) | None) => {
            wizard.run_unattended(path.clone())?
        }
        (Some(_), Some(_)) => {
            return Err(InstallerError::invalid(
                "--unattended",
                "an unattended file installs; it does not reconfigure, repair or uninstall",
            ));
        }
        (None, scenario) => wizard.run(scenario.map(ScenarioCommand::scenario))?,
    };
    Ok(report.failed())
}

#[cfg(not(windows))]
fn run_scenarios(
    _layout: &Layout,
    _args: &SetupArgs,
    _prober: std::sync::Arc<dyn crate::install::Prober>,
) -> Result<usize, InstallerError> {
    Err(InstallerError::invalid(
        "platform",
        "S3Drive setup runs on Windows only",
    ))
}

/// The binary to install: the one named on the command line, else the
/// `s3drive.exe` next to this program, else this very executable -- which is
/// exactly right for the single multi-call exe, where setup and the thing it
/// installs are the same file.
pub fn resolve_source(explicit: Option<PathBuf>) -> Result<PathBuf, InstallerError> {
    if let Some(path) = explicit {
        if !path.is_file() {
            return Err(InstallerError::io(
                "could not find the binary to install at",
                path,
                std::io::Error::from(std::io::ErrorKind::NotFound),
            ));
        }
        return Ok(path);
    }
    let current = std::env::current_exe()
        .map_err(|source| InstallerError::io("could not locate", "<this executable>", source))?;
    let beside = current
        .parent()
        .map(|dir| dir.join(crate::layout::BINARY_NAME))
        .unwrap_or_else(|| PathBuf::from(crate::layout::BINARY_NAME));
    if beside.is_file() {
        return Ok(beside);
    }
    if current.is_file() {
        return Ok(current);
    }
    Err(InstallerError::MissingSourceBinary)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use clap::CommandFactory;

    fn flags(dry_run: bool) -> SetupArgs {
        SetupArgs {
            scenario: None,
            unattended: None,
            dry_run,
            yes: false,
            data_dir: None,
            exe: None,
        }
    }

    fn temp_root(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("s3drive-installer-cli-{name}"));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("create root");
        root
    }

    #[test]
    fn the_command_tree_is_consistent() {
        InstallerCli::command().debug_assert();
    }

    #[test]
    fn no_subcommand_means_the_menu() {
        let cli = InstallerCli::try_parse_from(["installer"]).unwrap();
        assert!(cli.setup.scenario.is_none());
        assert!(!cli.setup.yes);
        assert!(!cli.setup.dry_run);
    }

    #[test]
    fn scenarios_parse_with_the_global_flags_after_them() {
        let cli = InstallerCli::try_parse_from([
            "installer",
            "install",
            "--yes",
            "--data-dir",
            "D:/s3drive",
            "--unattended",
            "setup.toml",
        ])
        .unwrap();
        assert!(cli.setup.yes);
        assert_eq!(cli.setup.data_dir, Some(PathBuf::from("D:/s3drive")));
        assert_eq!(cli.setup.unattended, Some(PathBuf::from("setup.toml")));
        assert_eq!(
            cli.setup.scenario.map(ScenarioCommand::scenario),
            Some(Scenario::Install)
        );
    }

    #[test]
    fn every_scenario_is_reachable() {
        for (name, expected) in [
            ("install", Scenario::Install),
            ("reconfigure", Scenario::Reconfigure),
            ("repair", Scenario::Repair),
            ("uninstall", Scenario::Uninstall),
        ] {
            let cli = InstallerCli::try_parse_from(["installer", name]).unwrap();
            assert_eq!(
                cli.setup.scenario.map(ScenarioCommand::scenario),
                Some(expected)
            );
        }
    }

    #[test]
    fn an_explicit_missing_binary_is_refused() {
        let error = resolve_source(Some(PathBuf::from("C:/nope/s3drive.exe"))).unwrap_err();
        assert!(error.to_string().contains("nope"), "{error}");
    }

    #[test]
    fn a_dry_run_without_a_file_says_what_it_needs() {
        let root = temp_root("dry-runation");
        let mut args = flags(true);
        args.data_dir = Some(root.clone());
        let error = run(&args).unwrap_err();
        assert!(error.to_string().contains("--unattended"), "{error}");
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_dry_run_reads_the_file_and_writes_nothing() {
        let root = temp_root("dry-run");
        let layout = Layout::rooted(&root);
        let keys = root.join("keys.toml");
        std::fs::write(&keys, "access_key = \"from-file\"\nsecret_key = \"s\"\n").unwrap();
        let file = root.join("unattended.toml");
        std::fs::write(
            &file,
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nautostart = \"logon-task\"\n\
             consistency = \"readonly\"\n\n\
             [credentials]\nfile = \"keys.toml\"\n",
        )
        .unwrap();

        let mut args = flags(true);
        args.data_dir = Some(root.clone());
        args.unattended = Some(file);
        assert_eq!(run(&args).unwrap(), 0, "a valid plan is a clean dry run");
        // nothing was created: no config, no keys, no manifest, no binary
        assert!(!layout.config().exists());
        assert!(!layout.credentials().exists());
        assert!(!layout.manifest().exists());
        assert!(!layout.binary().exists());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_dry_run_shows_the_autostart_warning_a_service_install_carries() {
        let root = temp_root("dry-run-service");
        let layout = Layout::rooted(&root);
        let file = root.join("unattended.toml");
        std::fs::write(
            &file,
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nautostart = \"service\"\n\
             consistency = \"readonly\"\n\n\
             [credentials]\naccess_key = \"k\"\nsecret_key = \"shhh\"\n",
        )
        .unwrap();
        let parsed = unattended::load(&file, &layout.default_cache_dir()).unwrap();
        let text = preview(&layout, &parsed, None);
        assert!(text.contains("mounts no drive"), "{text}");
        assert!(!text.contains("shhh"), "the secret reached the preview");

        // the default the file says nothing about carries no warning
        let default_file = root.join("default.toml");
        std::fs::write(
            &default_file,
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
             consistency = \"readonly\"\n\n\
             [credentials]\naccess_key = \"k\"\nsecret_key = \"shhh\"\n",
        )
        .unwrap();
        let parsed = unattended::load(&default_file, &layout.default_cache_dir()).unwrap();
        let text = preview(&layout, &parsed, None);
        assert!(!text.contains("Warning"), "{text}");
        assert!(
            text.contains("logon task: the drive mounts when you sign in"),
            "{text}"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_dry_run_lists_the_winfsp_runtime_it_installs() {
        let root = temp_root("dry-run-winfsp");
        let layout = Layout::rooted(&root);
        let file = root.join("unattended.toml");
        std::fs::write(
            &file,
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nconsistency = \"readonly\"\n\n\
             [credentials]\naccess_key = \"k\"\nsecret_key = \"shhh\"\n",
        )
        .unwrap();
        let parsed = unattended::load(&file, &layout.default_cache_dir()).unwrap();
        let source = PathBuf::from(r"C:\Program Files (x86)\WinFsp\bin\winfsp-x64.dll");
        let text = preview(&layout, &parsed, Some(&source));
        let destination = layout.winfsp_dll().display().to_string();
        assert!(text.contains("WinFsp runtime"), "{text}");
        assert!(text.contains(&destination), "{text}");
        assert!(text.contains("Program Files (x86)"), "{text}");

        // the same preview on a machine without WinFsp says so instead of
        // promising a copy that cannot happen
        let missing = preview(&layout, &parsed, None);
        assert!(missing.contains(&destination), "{missing}");
        assert!(missing.contains("winfsp.dev"), "{missing}");
        assert!(!missing.contains("shhh"), "the secret reached the preview");
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_dry_run_refuses_an_unattended_file_that_does_not_parse() {
        let root = temp_root("dry-run-bad");
        let file = root.join("unattended.toml");
        std::fs::write(&file, "endpiont = \"https://s3.example.com\"\n").unwrap();
        let mut args = flags(true);
        args.data_dir = Some(root.clone());
        args.unattended = Some(file);
        let error = run(&args).unwrap_err();
        assert!(error.to_string().contains("endpiont"), "{error}");
        let _ = std::fs::remove_dir_all(root);
    }
}
