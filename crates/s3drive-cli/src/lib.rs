//! The `s3drive` command line.
//!
//! One module per surface (`config`, `cache`, `status`, `doctor`, `service`,
//! `mount`), a clap tree that only parses, and a dispatcher that turns the
//! parsed command into an exit code. Nothing here holds a live mount or a
//! background thread -- the binary is a short-lived process that talks to the
//! SCM, the cache directory and the config document.

pub mod bundle;
pub mod cache;
pub mod cli;
pub mod config;
pub mod conflicts;
pub mod credentials;
pub mod dispatch;
pub mod doctor;
pub mod engine;
pub mod engine_state;
pub mod error;
pub mod exclusive;
pub mod metrics;
pub mod mount;
pub mod namespace;
pub mod paths;
pub mod pins;
pub mod pool;
pub mod presence;
pub mod probe;
pub mod provider;
pub mod recovery;
pub mod service;
pub mod status;
pub mod stop;
pub mod supervise;

pub use cli::{
    AutostartCommand, CacheCommand, Cli, Command, ConfigCommand, ConflictKeep, ConflictsCommand,
    MetricsArgs, NamespaceCommand, ServiceCommand, StartMode,
};
#[cfg(feature = "update")]
pub use cli::{UpdateArgs, UpdateCommand};
pub use error::{CliError, EXIT_ENGINE_NOT_LINKED, EXIT_FAILURE, Outcome};

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use s3drive_service::{ServiceManager, ServiceStart};

use cli::Command as Cmd;
use recovery::Recovery;

/// How long the doctor waits for an endpoint before calling it dead.
const ENDPOINT_TIMEOUT: Duration = Duration::from_secs(3);

/// Exit code for "the run finished, but some steps did not reach their target".
///
/// Deliberately not `2`: that is what clap answers a command line it could not
/// parse, and a wrapper script (or a person reading `$LASTEXITCODE`) has to be
/// able to tell "you typed it wrong" apart from "it ran and something failed".
/// `3` is the "engine not linked" code. See the exit-code table in `docs/cli.md`.
pub const EXIT_INCOMPLETE_STEPS: u8 = 4;

/// Run one parsed command. Output goes to stdout; a failure comes back as
/// [`CliError`] and the binary turns its exit code into its own.
pub fn run(cli: Cli) -> Result<Outcome, CliError> {
    let config_path = paths::config_path(cli.config.as_deref());
    match cli.command {
        #[cfg(feature = "setup")]
        Cmd::Setup(args) => run_setup(&args),
        #[cfg(feature = "update")]
        Cmd::Update(args) => run_update(args.command),
        Cmd::Config(command) => run_config(command, &config_path),
        Cmd::Cache(command) => run_cache(command, &config_path),
        Cmd::Conflicts(command) => conflicts::run(command, &config_path),
        Cmd::Status { name, json } => run_status(&config_path, name.as_deref(), json),
        Cmd::Doctor { bundle } => run_doctor(&config_path, bundle.as_deref()),
        Cmd::Probe { mount, write } => probe::run(&config_path, mount.as_deref(), write),
        Cmd::Pool(command) => pool::run(&pool::Context::machine(config_path.clone()), command),
        Cmd::Mounts => run_mounts(&config_path),
        Cmd::Namespace(command) => namespace::run(&config_path, command),
        Cmd::Metrics(args) => metrics::run(&args),
        Cmd::Service(command) => run_service(command),
        Cmd::Mount {
            name,
            all,
            readonly,
            cache,
            no_recover,
            sweep,
            rebuild_index,
            metrics_listen,
            allow_remote,
        } => run_mount(
            name.as_deref(),
            mount::Options {
                all,
                readonly,
                cache: cache.as_deref(),
            },
            Recovery::from_flags(no_recover, sweep),
            rebuild_index,
            metrics_listen.map(|addr| crate::metrics::ListenOptions { addr, allow_remote }),
            &config_path,
        ),
        Cmd::Unmount { name, all } => run_unmount(name.as_deref(), all, &config_path),
    }
}

/// The setup wizard, which keeps its own exit codes: 0 done, 4 finished with
/// failed steps.
#[cfg(feature = "setup")]
fn run_setup(args: &s3drive_installer::cli::SetupArgs) -> Result<Outcome, CliError> {
    // the wizard carries no S3 client; this binary does, so the endpoint check
    // the install depends on is handed in rather than compiled in twice
    let failed =
        s3drive_installer::cli::run_with_prober(args, std::sync::Arc::new(probe::EndpointProber))?;
    Ok(if failed == 0 {
        Outcome::DONE
    } else {
        Outcome::new(EXIT_INCOMPLETE_STEPS)
    })
}

/// The updater keeps its own contract, including exit code 10 for "a newer
/// release exists"; that code travels through untouched.
#[cfg(feature = "update")]
fn run_update(command: UpdateCommand) -> Result<Outcome, CliError> {
    let options = match command {
        UpdateCommand::Check { config } => {
            s3drive_updater::cli::Options::check().with_config(config)
        }
        UpdateCommand::Apply { config, dry_run } => {
            s3drive_updater::cli::Options::apply(dry_run).with_config(config)
        }
    };
    Ok(Outcome::new(s3drive_updater::cli::execute(&options)?))
}

fn run_config(command: ConfigCommand, config_path: &Path) -> Result<Outcome, CliError> {
    match command {
        ConfigCommand::Validate => print!("{}", config::validate_report(config_path)?),
        ConfigCommand::Show => print!("{}", config::show_report(config_path)?),
    }
    Ok(Outcome::DONE)
}

fn run_cache(command: CacheCommand, config_path: &Path) -> Result<Outcome, CliError> {
    match command {
        CacheCommand::Inspect { dir } => {
            let root = cache_root(dir.as_deref(), config_path)?;
            print!("{}", cache::inspect_report(&root)?);
            Ok(Outcome::DONE)
        }
        CacheCommand::Clear { dir, yes } => {
            let root = cache_root(dir.as_deref(), config_path)?;
            print!("{}", cache::clear_report(&root, yes)?);
            Ok(Outcome::DONE)
        }
        CacheCommand::Pin { path, mount } => run_pin(&path, mount.as_deref(), true, config_path),
        CacheCommand::Unpin { path, mount } => run_pin(&path, mount.as_deref(), false, config_path),
        CacheCommand::Prefetch { path, mount } => {
            run_prefetch(&path, mount.as_deref(), config_path)
        }
    }
}

/// The mount a cache verb acts on: the named one, or the only one configured.
pub(crate) fn pick_mount(
    config: &s3drive_config::Config,
    config_path: &Path,
    name: Option<&str>,
) -> Result<(String, s3drive_config::MountConfig), CliError> {
    if let Some(name) = name {
        return match config.mounts.get(name) {
            Some(mount) => Ok((name.to_owned(), mount.clone())),
            None => Err(CliError::message(format!(
                "no mount named {name:?} in {}; configured: {}",
                config_path.display(),
                configured_names(config)
            ))),
        };
    }
    match config.mounts.len() {
        0 => Err(CliError::message(format!(
            "{} has no mounts configured",
            config_path.display()
        ))),
        1 => {
            let (name, mount) = config
                .mounts
                .iter()
                .next()
                .map(|(name, mount)| (name.clone(), mount.clone()))
                .ok_or_else(|| {
                    CliError::message(format!(
                        "{} has no mounts configured",
                        config_path.display()
                    ))
                })?;
            Ok((name, mount))
        }
        _ => Err(CliError::message(format!(
            "several mounts are configured ({}); name the one to act on with --mount",
            configured_names(config)
        ))),
    }
}

fn configured_names(config: &s3drive_config::Config) -> String {
    if config.mounts.is_empty() {
        return "none".to_owned();
    }
    config.mounts.keys().cloned().collect::<Vec<_>>().join(", ")
}

/// Print and flush: a long pass has to say what it is doing before it blocks
/// on the next listing, or the terminal looks dead.
pub(crate) fn print_flushed(text: &str) {
    use std::io::Write as _;

    print!("{text}");
    let _ = std::io::stdout().flush();
}

/// `cache pin` / `cache unpin`. Both work straight on the block directory, so
/// a volume does not have to be mounted -- which is the moment somebody has
/// time to decide what to keep.
///
/// A pin that matched no cached block ends with the "incomplete steps" code:
/// the command ran, but the file is not kept, and a script has to be able to
/// tell that from success. Unpinning nothing is a success: there is nothing to
/// undo.
fn run_pin(
    path: &str,
    mount: Option<&str>,
    pin: bool,
    config_path: &Path,
) -> Result<Outcome, CliError> {
    let config = config::load(config_path)?;
    let (name, mount) = pick_mount(&config, config_path, mount)?;
    let root = cache::resolve_root(None, Some(&config.cache.directory));
    let layout = engine::Layout::machine();
    let action = if pin {
        s3drive_cache::PinAction::Pin
    } else {
        s3drive_cache::PinAction::Unpin
    };
    let (text, complete) = pins::offline(&name, &mount, &layout, &root, path, action)?;
    print!("{text}");
    Ok(if complete {
        Outcome::DONE
    } else {
        Outcome::new(EXIT_INCOMPLETE_STEPS)
    })
}

/// `cache prefetch`. Needs the bucket, so it opens the store and a cache engine
/// for the length of the run: the same fetcher, block size and budgets a mount
/// would use, driven once and cancellable by Ctrl+C.
fn run_prefetch(path: &str, mount: Option<&str>, config_path: &Path) -> Result<Outcome, CliError> {
    let config = config::load(config_path)?;
    let (name, mount) = pick_mount(&config, config_path, mount)?;
    let layout = engine::Layout::machine();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| {
            CliError::message(format!("the local runtime could not start: {error}"))
        })?;
    let cancel = tokio_util::sync::CancellationToken::new();
    let tripped = cancel.clone();
    runtime.spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        tripped.cancel();
    });
    let (text, complete) = runtime.block_on(pins::prefetch(
        &name, &mount, &config, &layout, path, &cancel,
    ))?;
    print!("{text}");
    Ok(if complete {
        Outcome::DONE
    } else {
        Outcome::new(EXIT_INCOMPLETE_STEPS)
    })
}

/// Both `status` shapes: the engine block comes from the on-disk state, so a
/// mount that nobody is running still answers "what did it leave behind". The
/// pool block reads the pool catalog under the same data directory.
fn run_status(config_path: &Path, name: Option<&str>, json: bool) -> Result<Outcome, CliError> {
    let layout = engine::Layout::machine();
    let data_dir = paths::data_dir();
    let service = service_manager()?;
    let now_ms = pool::now_ms();
    let text = if json {
        status::report_json(config_path, &layout, &data_dir, &service, name, now_ms)?
    } else {
        status::report(config_path, &layout, &data_dir, &service, name, now_ms)?
    };
    print!("{text}");
    Ok(Outcome::DONE)
}

fn run_mounts(config_path: &Path) -> Result<Outcome, CliError> {
    print!("{}", presence::mounts_report(config_path)?);
    Ok(Outcome::DONE)
}

fn run_doctor(config_path: &Path, bundle: Option<&Path>) -> Result<Outcome, CliError> {
    let layout = engine::Layout::machine();
    let data_dir = paths::data_dir();
    let report = doctor::run(
        config_path,
        &doctor::Probes {
            drive_letter_free: &|letter| !doctor::drive_letter_in_use(letter),
            probe_endpoint: &|endpoint| doctor::probe_endpoint(endpoint, ENDPOINT_TIMEOUT),
            engine_state: &|name, mount, cache_root| {
                engine_state::collect(name, mount, &layout, cache_root, SystemTime::now())
            },
            data_dir: &data_dir,
            now_ms: pool::now_ms(),
            legacy_journal: &|config, pool, data_dir| {
                doctor::probe_legacy_journal(config, pool, data_dir)
            },
        },
    );
    print!("{}", report.render());
    // the bundle is written before the exit code is decided: the machine that
    // needs one most is the one whose checks failed. The service is only asked
    // for here, because only the `status --json` file needs it.
    if let Some(dir) = bundle {
        let service = service_manager()?;
        let data_dir = paths::data_dir();
        let written = bundle::write(
            dir,
            &bundle::Inputs {
                config_path,
                data_dir: &data_dir,
                layout: &layout,
                service: &service,
                drive_letter_free: &|letter| !doctor::drive_letter_in_use(letter),
                probe_endpoint: &|endpoint| doctor::probe_endpoint(endpoint, ENDPOINT_TIMEOUT),
                engine_state: &|name, mount, cache_root| {
                    engine_state::collect(name, mount, &layout, cache_root, SystemTime::now())
                },
                legacy_journal: &|config, pool, data_dir| {
                    doctor::probe_legacy_journal(config, pool, data_dir)
                },
            },
        )?;
        print!("{}", written.render());
    }
    if report.all_ok() {
        Ok(Outcome::DONE)
    } else {
        Err(CliError::message(format!(
            "doctor found {} problem(s)",
            report.failures()
        )))
    }
}

fn run_service(command: ServiceCommand) -> Result<Outcome, CliError> {
    let (manager, autostart) = service::system();
    let text = match command {
        ServiceCommand::Install {
            binary,
            start,
            autostart: with_task,
        } => service::install(
            &manager,
            &autostart,
            &binary_or_current(binary)?,
            to_service_start(start),
            with_task,
        )?,
        ServiceCommand::Uninstall => service::uninstall(&manager, &autostart)?,
        ServiceCommand::Start => service::start(&manager)?,
        ServiceCommand::Stop => service::stop(&manager)?,
        ServiceCommand::Status => service::status(&manager)?,
        ServiceCommand::Autostart(AutostartCommand::Enable { binary }) => {
            service::autostart_enable(&autostart, &binary_or_current(binary)?)?
        }
        ServiceCommand::Autostart(AutostartCommand::Disable) => {
            service::autostart_disable(&autostart)?
        }
        ServiceCommand::Autostart(AutostartCommand::Status) => {
            service::autostart_status(&autostart)?
        }
        // `main` sends this straight to the service dispatcher, so reaching
        // here means somebody ran the verb by hand
        ServiceCommand::Run => {
            return Err(CliError::message(
                "`service run` is the SCM entry point; start the service with \
                 `s3drive service start`",
            ));
        }
    };
    print!("{text}");
    Ok(Outcome::DONE)
}

fn run_mount(
    name: Option<&str>,
    options: mount::Options<'_>,
    recovery: Recovery,
    rebuild_index: bool,
    listen: Option<crate::metrics::ListenOptions>,
    config_path: &Path,
) -> Result<Outcome, CliError> {
    // a mount is the one long-running thing this binary does, so it is the one
    // worth counting; the recorder goes up before the engine does, or the
    // first samples have nowhere to go
    #[cfg(feature = "metrics")]
    metrics::start_best_effort();
    let report = mount::mount(config_path, name, options, recovery, rebuild_index, listen)?;
    print!("{}", report.text);
    Ok(report.outcome)
}

fn run_unmount(name: Option<&str>, all: bool, config_path: &Path) -> Result<Outcome, CliError> {
    let report = mount::unmount(config_path, name, all)?;
    print!("{}", report.text);
    // a mount that did not let go is "ran, did not reach the target": the same
    // code the rest of the CLI uses for a partial run, so a wrapper script can
    // tell it apart from a refusal before any work started
    Ok(if report.incomplete() {
        Outcome::new(EXIT_INCOMPLETE_STEPS)
    } else {
        Outcome::DONE
    })
}

fn to_service_start(mode: StartMode) -> ServiceStart {
    match mode {
        StartMode::Auto => ServiceStart::Auto,
        StartMode::Demand => ServiceStart::Demand,
    }
}

fn binary_or_current(explicit: Option<PathBuf>) -> Result<PathBuf, CliError> {
    match explicit {
        Some(path) => Ok(path),
        None => std::env::current_exe().map_err(CliError::from),
    }
}

/// Where the cache actually lives for this invocation. An explicit `--dir`
/// skips the config file on purpose: a broken document must not stop an
/// operator from looking at (or trimming) a cache they named themselves.
fn cache_root(dir: Option<&Path>, config_path: &Path) -> Result<PathBuf, CliError> {
    let from_config = if dir.is_some() {
        None
    } else {
        match config::load(config_path) {
            Ok(config) => Some(config.cache.directory),
            Err(CliError::ConfigMissing { .. }) => None,
            Err(error) => return Err(error),
        }
    };
    Ok(cache::resolve_root(dir, from_config.as_deref()))
}

fn service_manager() -> Result<ServiceManager, CliError> {
    #[cfg(windows)]
    {
        Ok(ServiceManager::system(s3drive_service::SERVICE_NAME))
    }
    #[cfg(not(windows))]
    {
        Err(CliError::message(
            "service control is only available on Windows",
        ))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    /// Every exit code this binary can answer has to stay distinguishable: a
    /// wrapper branches on the number, so "a bad command line" (clap's 2),
    /// "not supported in this build" (3) and "ran with failed steps" (4) cannot
    /// share a value with each other or with the plain failure (1).
    #[test]
    fn exit_codes_stay_apart() {
        let mut seen = std::collections::HashSet::new();
        for code in [
            EXIT_FAILURE,
            2,
            EXIT_ENGINE_NOT_LINKED,
            EXIT_INCOMPLETE_STEPS,
            crate::probe::EXIT_PROFILE_UNPROVEN,
        ] {
            assert!(seen.insert(code), "{code} is claimed by two outcomes");
            assert_ne!(code, 0, "{code} would read as success");
        }
        assert_eq!(Outcome::new(EXIT_INCOMPLETE_STEPS).code(), 4);
    }

    /// The updater's "a newer release exists" rides through untouched, so it
    /// has to stay clear of the codes above as well.
    #[cfg(feature = "update")]
    #[test]
    fn the_update_available_code_is_its_own() {
        let available = s3drive_updater::cli::EXIT_UPDATE_AVAILABLE;
        for code in [
            EXIT_FAILURE,
            2,
            EXIT_ENGINE_NOT_LINKED,
            EXIT_INCOMPLETE_STEPS,
        ] {
            assert_ne!(available, code, "update check and {code} collide");
        }
    }

    /// `main` routes this verb to the dispatcher; a caller who reaches it
    /// through the CLI gets a sentence, not a panic.
    #[test]
    fn the_service_run_verb_is_refused_with_a_message() {
        let cli = Cli {
            config: None,
            command: Cmd::Service(ServiceCommand::Run),
        };
        let error = run(cli).unwrap_err();
        assert!(error.to_string().contains("service start"), "{error}");
        assert_eq!(error.exit_code(), EXIT_FAILURE);
    }

    /// `doctor --bundle` writes the folder and answers with the doctor's own
    /// code: 0 when every check passed, 1 when one failed -- with the bundle on
    /// disk in both cases, because the run that needs it most is the failing
    /// one. The endpoint is a loopback port this test holds open, so nothing
    /// leaves the machine and nothing has to be mocked.
    #[test]
    fn a_bundle_run_answers_with_the_doctors_code() {
        let dir = scrub("bundle-ok");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let out = dir.join("report");
        let cli = Cli {
            config: Some(bundle_config(&dir, &format!("http://127.0.0.1:{port}"))),
            command: Cmd::Doctor {
                bundle: Some(out.clone()),
            },
        };
        let outcome = run(cli).expect("a healthy machine is a clean run");
        assert_eq!(outcome.code(), 0);
        assert!(out.join("doctor.txt").is_file(), "{:?}", out);
        drop(listener);

        // the same document against a port nobody listens on: a failed check,
        // exit 1, and still a folder to send
        let failed_out = dir.join("failed");
        let cli = Cli {
            config: Some(bundle_config(&dir, "http://127.0.0.1:1")),
            command: Cmd::Doctor {
                bundle: Some(failed_out.clone()),
            },
        };
        let error = run(cli).expect_err("a dead endpoint is a failed check");
        assert_eq!(error.exit_code(), EXIT_FAILURE);
        assert!(failed_out.join("doctor.txt").is_file(), "{:?}", failed_out);
        assert!(
            std::fs::read_to_string(failed_out.join("doctor.txt"))
                .unwrap()
                .contains("FAIL endpoint")
        );
    }

    /// A scratch directory per test, removed when the guard drops.
    fn scrub(tag: &str) -> s3drive_testkit::TestDir {
        s3drive_testkit::TestDir::new(&format!("cli-run-{tag}"))
    }

    /// One mount on a free drive letter, pointed at `endpoint`.
    fn bundle_config(dir: &Path, endpoint: &str) -> PathBuf {
        let letter = ('D'..='Z')
            .rev()
            .map(|letter| format!("{letter}:"))
            .find(|letter| !doctor::drive_letter_in_use(letter))
            .unwrap_or_else(|| "S:".to_owned());
        let path = dir.join("config.toml");
        std::fs::write(
            &path,
            format!(
                "[mounts.work]\nendpoint = \"{endpoint}\"\nbucket = \"b\"\n\
                 drive_letter = \"{letter}\"\nnamespace = \"native\"\n"
            ),
        )
        .unwrap();
        path
    }

    /// A dry run nobody can answer stays a typed setup failure, with the
    /// installer's own sentence and the plain failure exit code.
    #[cfg(feature = "setup")]
    #[test]
    fn a_setup_dry_run_without_a_file_is_a_typed_error() {
        let cli = Cli {
            config: None,
            command: Cmd::Setup(s3drive_installer::cli::SetupArgs {
                scenario: None,
                unattended: None,
                dry_run: true,
                yes: false,
                data_dir: None,
                exe: None,
            }),
        };
        let error = run(cli).unwrap_err();
        assert!(matches!(error, CliError::Setup(_)), "{error:?}");
        assert!(error.to_string().contains("--unattended"), "{error}");
        assert_eq!(error.exit_code(), EXIT_FAILURE);
    }
}
