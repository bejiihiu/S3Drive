//! The clap tree. Parsing only -- no IO, no side effects, so the shape of the
//! command line can be asserted in tests without touching the machine.

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

/// Command line entry point.
#[derive(Debug, Parser)]
#[command(
    name = "s3drive",
    version,
    about = "Mount S3 buckets as Windows drives",
    disable_help_subcommand = true,
    // `s3drive setup --version` has to answer: a release check runs it, and a
    // copy named installer.exe reaches setup through the same subcommand
    propagate_version = true
)]
pub struct Cli {
    /// Configuration file to use instead of the machine-wide default.
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    // hidden: the release ships one exe, so a new user runs `s3drive`; setup
    // arrives here through `s3drive setup` or through a copy named
    // installer.exe
    /// Set up, repair or remove S3Drive on this machine.
    #[cfg(feature = "setup")]
    #[command(hide = true)]
    Setup(s3drive_installer::cli::SetupArgs),
    /// Ask GitHub for a newer release, or install one.
    #[cfg(feature = "update")]
    #[command(hide = true)]
    Update(UpdateArgs),
    /// Check the configuration document and print its summary.
    #[command(subcommand)]
    Config(ConfigCommand),
    /// Look at or trim the on-disk block cache.
    #[command(subcommand)]
    Cache(CacheCommand),
    /// See and decide the writes that found somebody else's version.
    #[command(subcommand)]
    Conflicts(ConflictsCommand),
    /// Config, service, cache and engine state on one screen.
    Status {
        /// Mount to look at; every configured one by default.
        name: Option<String>,
        /// Print the report as JSON instead of text.
        #[arg(long)]
        json: bool,
    },
    /// Pre-flight: config, drive letters, endpoints, on-disk engine state.
    Doctor {
        /// Also write a support bundle into this directory: version, the config
        /// without its secrets, `status --json`, the report above, the mount
        /// list, logs, metrics and the install manifest.
        #[arg(long, value_name = "DIR")]
        bundle: Option<PathBuf>,
    },
    /// The pool document and the pool catalog: one federated volume.
    #[command(subcommand)]
    Pool(crate::pool::PoolCommand),
    /// Measure what this endpoint supports, and record the answer.
    Probe {
        /// Mount to probe; optional when only one is configured.
        #[arg(long, value_name = "NAME")]
        mount: Option<String>,
        /// Also probe the write side: a SHA256 round-trip and a two-part
        /// multipart upload (about 10 MiB written and deleted again), and put
        /// the measured profile into the configuration.
        #[arg(long)]
        write: bool,
    },
    /// What is mounted in this session: one line per configured mount.
    Mounts,
    /// Look after the namespace index: import what the bucket holds, or
    /// recover the tree from the catalog in the bucket.
    #[command(subcommand)]
    Namespace(NamespaceCommand),
    /// Print this process's metric surface, or serve it for a scraper.
    Metrics(MetricsArgs),
    /// Install, remove and drive the Windows service.
    #[command(subcommand)]
    Service(ServiceCommand),
    /// Mount a configured bucket as a drive letter.
    Mount {
        /// Mount name from the configuration; optional when only one exists.
        name: Option<String>,
        /// Every configured mount.
        #[arg(long)]
        all: bool,
        /// Mount the volume read-only for this process, whatever its document
        /// says a writer may do (`[pool]` only; a mount table states its own
        /// `consistency`).
        #[arg(long)]
        readonly: bool,
        /// Refused: the cache is one budget for the whole product, configured
        /// under `[cache]`, never per volume.
        #[arg(long, value_name = "SIZE")]
        cache: Option<String>,
        /// Mount without settling what a crash left behind. Diagnostics only:
        /// a volume that comes up this way can show sizes older than the bytes
        /// on disk.
        #[arg(long, conflicts_with = "sweep")]
        no_recover: bool,
        /// Remove the staging leftovers and abandoned uploads the start-up
        /// sweep finds instead of only counting them.
        #[arg(long)]
        sweep: bool,
        /// Walk the bucket and import what the index does not know yet, before
        /// recovery and before the drive letter exists. Explicit because a
        /// large bucket means a slow mount; `s3drive namespace rebuild` does
        /// the same pass on its own and can be re-run after Ctrl+C.
        #[arg(long)]
        rebuild_index: bool,
        /// Serve this volume's metric surface at `/metrics` on this address,
        /// from inside the mounting process. Needs a build with the `metrics`
        /// feature; loopback only unless `--allow-remote` is given.
        #[arg(long, value_name = "ADDR")]
        metrics_listen: Option<SocketAddr>,
        /// Let `--metrics-listen` bind an address other machines can reach.
        #[arg(long, requires = "metrics_listen")]
        allow_remote: bool,
    },
    /// Take a mounted drive down again.
    Unmount {
        /// Mount name from the configuration; optional when only one exists.
        name: Option<String>,
        /// Every configured mount.
        #[arg(long)]
        all: bool,
    },
}

/// `s3drive namespace`: the two directions between the index and the bucket.
#[derive(Debug, Subcommand)]
pub enum NamespaceCommand {
    /// Walk the bucket and import what the index does not know yet.
    Rebuild {
        /// Mount to rebuild; optional when only one is configured.
        name: Option<String>,
        /// Print one JSON object instead of the text report (no progress).
        #[arg(long)]
        json: bool,
    },
    /// Rebuild a managed tree from the catalog in the bucket. Writes into an
    /// empty index only; `mount --rebuild-index` covers the native direction.
    Restore {
        /// Mount to restore; optional when only one is configured.
        name: Option<String>,
    },
}

/// `s3drive metrics`: what the metric surface offers.
#[derive(Debug, Args)]
pub struct MetricsArgs {
    /// Serve `/metrics` over HTTP on this address instead of printing the
    /// scrape once. Needs a build with the `metrics` feature; loopback only
    /// unless `--allow-remote` is given.
    #[arg(long, value_name = "ADDR")]
    pub serve: Option<SocketAddr>,

    /// Let `--serve` bind an address other machines can reach.
    #[arg(long, requires = "serve")]
    pub allow_remote: bool,
}

#[derive(Debug, Args)]
pub struct UpdateArgs {
    #[command(subcommand)]
    pub command: UpdateCommand,
}

#[derive(Debug, Subcommand)]
pub enum UpdateCommand {
    /// Ask GitHub for the latest release; exit 10 when one is newer.
    Check {
        /// JSON document overriding the updater's defaults.
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },
    /// Download, verify, stop the service, swap the binary, start it again.
    Apply {
        /// JSON document overriding the updater's defaults.
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
        /// Print what would happen and touch nothing.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum ServiceCommand {
    /// Register the background service with the SCM.
    Install {
        /// Binary to register; defaults to this executable.
        #[arg(long, value_name = "PATH")]
        binary: Option<PathBuf>,
        /// Whether the SCM starts it at boot or only on demand.
        #[arg(long, value_enum, default_value_t = StartMode::Auto)]
        start: StartMode,
        /// Also install the logon task that mounts drives for the user.
        #[arg(long)]
        autostart: bool,
    },
    /// Remove the service and the logon task.
    Uninstall,
    /// Ask the SCM to start the service.
    Start,
    /// Ask the SCM to stop the service.
    Stop,
    /// Print the state the SCM reports.
    Status,
    /// Turn the logon autostart task on or off.
    #[command(subcommand)]
    Autostart(AutostartCommand),
    /// SCM entry point: the service control manager starts the binary with
    /// these arguments, nobody types them.
    #[command(hide = true)]
    Run,
}

#[derive(Debug, Subcommand)]
pub enum AutostartCommand {
    /// Create or update the logon task.
    Enable {
        /// Binary the task launches; defaults to this executable.
        #[arg(long, value_name = "PATH")]
        binary: Option<PathBuf>,
    },
    /// Remove the logon task.
    Disable,
    /// Say whether the logon task exists.
    Status,
}

/// Start mode as the command line spells it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum StartMode {
    /// Start with Windows.
    Auto,
    /// Installed, started by hand.
    Demand,
}

#[derive(Debug, Subcommand)]
pub enum CacheCommand {
    /// Show what the cache directory holds. Read-only.
    Inspect {
        /// Cache root to use instead of the configured one.
        #[arg(long, value_name = "PATH")]
        dir: Option<PathBuf>,
    },
    /// Remove clean blocks. Dirty (staged) and pinned blocks are always kept.
    Clear {
        /// Cache root to use instead of the configured one.
        #[arg(long, value_name = "PATH")]
        dir: Option<PathBuf>,
        /// Confirm that the clean blocks may go.
        #[arg(long)]
        yes: bool,
    },
    /// Keep a path's cached blocks: eviction stops at them.
    Pin {
        /// Path inside the mount (a file, or a directory for every file under
        /// it). Logical paths use `/`: `photos/2024`.
        path: String,
        /// Mount to act on; optional when only one is configured.
        #[arg(long, value_name = "NAME")]
        mount: Option<String>,
    },
    /// Hand a path's pinned blocks back to eviction.
    Unpin {
        /// Path inside the mount, as spelled for `pin`.
        path: String,
        /// Mount to act on; optional when only one is configured.
        #[arg(long, value_name = "NAME")]
        mount: Option<String>,
    },
    /// Fetch a path's blocks into the cache before something reads them.
    Prefetch {
        /// Path inside the mount, as spelled for `pin`.
        path: String,
        /// Mount to act on; optional when only one is configured.
        #[arg(long, value_name = "NAME")]
        mount: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum ConfigCommand {
    /// Parse the document and report the first problem, if any.
    Validate,
    /// Print the effective configuration: defaults, then the file, then the
    /// environment.
    Show,
}

/// `s3drive conflicts`: the files a commit could not publish, and the decision
/// a person makes about them.
#[derive(Debug, Subcommand)]
pub enum ConflictsCommand {
    /// List the conflicts still waiting for a decision.
    List {
        /// Mount to look at; optional when only one is configured.
        name: Option<String>,
        /// Print the list as JSON instead of text.
        #[arg(long)]
        json: bool,
    },
    /// Keep one side of a conflict and settle the file.
    Resolve {
        /// Mount the conflict belongs to.
        name: String,
        /// Record id, as `conflicts list` prints it.
        id: String,
        /// Which version to keep.
        #[arg(long, value_enum)]
        keep: ConflictKeep,
    },
}

/// Which side of a conflict a person chose.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum ConflictKeep {
    /// Keep the edit made on this machine; upload it over the object.
    Local,
    /// Keep the version in the bucket; drop the local staging bytes.
    Remote,
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use clap::CommandFactory;
    use clap::error::ErrorKind;

    #[test]
    fn config_validate_parses() {
        let cli = Cli::try_parse_from(["s3drive", "config", "validate"]).unwrap();
        assert!(cli.config.is_none());
        assert!(matches!(
            cli.command,
            Command::Config(ConfigCommand::Validate)
        ));
    }

    #[test]
    fn config_show_parses() {
        let cli = Cli::try_parse_from(["s3drive", "config", "show"]).unwrap();
        assert!(matches!(cli.command, Command::Config(ConfigCommand::Show)));
    }

    #[test]
    fn config_path_override_works_before_and_after_the_subcommand() {
        let before = Cli::try_parse_from(["s3drive", "--config", "d:/x.toml", "config", "show"]);
        let after =
            Cli::try_parse_from(["s3drive", "config", "show", "--config", "d:/x.toml"]).unwrap();
        assert_eq!(before.unwrap().config, after.config);
        assert_eq!(after.config.unwrap(), PathBuf::from("d:/x.toml"));
    }

    #[test]
    fn a_command_is_required() {
        assert!(Cli::try_parse_from(["s3drive"]).is_err());
        assert!(Cli::try_parse_from(["s3drive", "config"]).is_err());
    }

    #[test]
    fn the_tree_is_internally_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn metrics_prints_by_default_even_in_a_build_without_the_feature() {
        let cli = Cli::try_parse_from(["s3drive", "metrics"]).unwrap();
        match cli.command {
            Command::Metrics(args) => {
                assert!(args.serve.is_none());
                assert!(!args.allow_remote);
            }
            other => panic!("expected metrics, got {other:?}"),
        }
    }

    #[test]
    fn metrics_serve_takes_an_address() {
        let cli = Cli::try_parse_from(["s3drive", "metrics", "--serve", "127.0.0.1:9099"]).unwrap();
        match cli.command {
            Command::Metrics(args) => {
                assert_eq!(args.serve, Some("127.0.0.1:9099".parse().unwrap()));
                assert!(!args.allow_remote);
            }
            other => panic!("expected metrics, got {other:?}"),
        }
        let cli = Cli::try_parse_from([
            "s3drive",
            "metrics",
            "--serve",
            "0.0.0.0:9099",
            "--allow-remote",
        ])
        .unwrap();
        match cli.command {
            Command::Metrics(args) => assert!(args.allow_remote),
            other => panic!("expected metrics, got {other:?}"),
        }
    }

    /// `--allow-remote` alone says nothing: it only qualifies `--serve`.
    #[test]
    fn allow_remote_without_serve_is_a_usage_error() {
        let error = Cli::try_parse_from(["s3drive", "metrics", "--allow-remote"]).unwrap_err();
        assert_eq!(
            error.kind(),
            clap::error::ErrorKind::MissingRequiredArgument
        );
    }

    #[test]
    fn a_serve_address_has_to_parse() {
        let error =
            Cli::try_parse_from(["s3drive", "metrics", "--serve", "not-an-address"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[cfg(feature = "setup")]
    #[test]
    fn setup_parses_under_s3drive() {
        let cli = Cli::try_parse_from(["s3drive", "setup", "repair"]).unwrap();
        match cli.command {
            Command::Setup(args) => assert_eq!(
                args.scenario,
                Some(s3drive_installer::cli::ScenarioCommand::Repair)
            ),
            other => panic!("expected setup, got {other:?}"),
        }
    }

    #[cfg(feature = "setup")]
    #[test]
    fn setup_help_is_a_clean_exit() {
        let error = Cli::try_parse_from(["s3drive", "setup", "--help"]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DisplayHelp);
        assert_eq!(error.exit_code(), 0);
    }

    /// A release check runs `--version` on the shipped file, so a copy named
    /// `installer.exe` has to answer it from inside the setup subcommand.
    #[cfg(feature = "setup")]
    #[test]
    fn setup_version_is_a_clean_exit() {
        let error = Cli::try_parse_from(["s3drive", "setup", "--version"]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DisplayVersion);
        assert_eq!(error.exit_code(), 0);
    }

    #[cfg(feature = "setup")]
    #[test]
    fn an_unknown_setup_scenario_is_a_usage_error() {
        let error = Cli::try_parse_from(["s3drive", "setup", "frobnicate"]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidSubcommand);
        assert_eq!(error.exit_code(), 2);
    }

    /// The release smoke also runs `update --version` on the shipped file, so
    /// the answer is pinned here as well: a copy named `updater.exe` reaches
    /// the same verb, and `--version` has to print and exit 0, not be taken for
    /// a misspelled subcommand.
    #[cfg(feature = "update")]
    #[test]
    fn update_version_is_a_clean_exit() {
        let error = Cli::try_parse_from(["s3drive", "update", "--version"]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DisplayVersion);
        assert_eq!(error.exit_code(), 0);
    }

    /// The version flag is a root-level flag and also answers under the hidden
    /// verbs: the same file is checked both ways on a release.
    #[test]
    fn the_bare_binary_answers_version() {
        let error = Cli::try_parse_from(["s3drive", "--version"]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DisplayVersion);
        assert_eq!(error.exit_code(), 0);
    }

    #[cfg(feature = "update")]
    #[test]
    fn update_check_and_apply_parse() {
        let check = Cli::try_parse_from(["s3drive", "update", "check"]).unwrap();
        assert!(matches!(
            check.command,
            Command::Update(UpdateArgs {
                command: UpdateCommand::Check { config: None }
            })
        ));
        let apply = Cli::try_parse_from([
            "s3drive",
            "update",
            "apply",
            "--dry-run",
            "--config",
            "u.json",
        ])
        .unwrap();
        match apply.command {
            Command::Update(UpdateArgs {
                command: UpdateCommand::Apply { config, dry_run },
            }) => {
                assert!(dry_run);
                assert_eq!(config, Some(PathBuf::from("u.json")));
            }
            other => panic!("expected update apply, got {other:?}"),
        }
    }

    /// Hidden means hidden: `s3drive --help` is the screen a person reads, and
    /// setup/update arrive there through their own entry point.
    #[test]
    fn the_hidden_verbs_stay_out_of_the_help_screen() {
        let help = Cli::command().render_help().to_string();
        assert!(!help.contains("setup"), "{help}");
        assert!(!help.contains("update"), "{help}");
    }

    #[test]
    fn status_takes_a_mount_name_and_a_json_flag() {
        let plain = Cli::try_parse_from(["s3drive", "status"]).unwrap();
        assert!(matches!(
            plain.command,
            Command::Status {
                name: None,
                json: false
            }
        ));
        let one = Cli::try_parse_from(["s3drive", "status", "production", "--json"]).unwrap();
        match one.command {
            Command::Status { name, json } => {
                assert_eq!(name.as_deref(), Some("production"));
                assert!(json);
            }
            other => panic!("expected status, got {other:?}"),
        }
    }

    #[test]
    fn doctor_takes_an_optional_bundle_directory() {
        let plain = Cli::try_parse_from(["s3drive", "doctor"]).unwrap();
        assert!(matches!(plain.command, Command::Doctor { bundle: None }));
        let bundled = Cli::try_parse_from(["s3drive", "doctor", "--bundle", "d:/report"]).unwrap();
        match bundled.command {
            Command::Doctor { bundle } => {
                assert_eq!(bundle, Some(PathBuf::from("d:/report")));
            }
            other => panic!("expected doctor, got {other:?}"),
        }
    }

    #[test]
    fn mounts_is_a_verb_of_its_own() {
        let cli = Cli::try_parse_from(["s3drive", "mounts"]).unwrap();
        assert!(matches!(cli.command, Command::Mounts));
    }

    #[test]
    fn cache_inspect_and_clear_parse() {
        let inspect = Cli::try_parse_from(["s3drive", "cache", "inspect"]).unwrap();
        assert!(matches!(
            inspect.command,
            Command::Cache(CacheCommand::Inspect { dir: None })
        ));
        let clear =
            Cli::try_parse_from(["s3drive", "cache", "clear", "--yes", "--dir", "d:/c"]).unwrap();
        match clear.command {
            Command::Cache(CacheCommand::Clear { dir, yes }) => {
                assert!(yes);
                assert_eq!(dir, Some(PathBuf::from("d:/c")));
            }
            other => panic!("expected cache clear, got {other:?}"),
        }
    }

    /// The three pinning verbs take a logical path and an optional mount name:
    /// the name is only needed when the document holds several mounts.
    #[test]
    fn cache_pin_unpin_prefetch_parse() {
        let pin = Cli::try_parse_from(["s3drive", "cache", "pin", "photos/2024"]).unwrap();
        match pin.command {
            Command::Cache(CacheCommand::Pin { path, mount }) => {
                assert_eq!(path, "photos/2024");
                assert!(mount.is_none());
            }
            other => panic!("expected cache pin, got {other:?}"),
        }

        let unpin =
            Cli::try_parse_from(["s3drive", "cache", "unpin", "docs/a.pdf", "--mount", "work"])
                .unwrap();
        match unpin.command {
            Command::Cache(CacheCommand::Unpin { path, mount }) => {
                assert_eq!(path, "docs/a.pdf");
                assert_eq!(mount.as_deref(), Some("work"));
            }
            other => panic!("expected cache unpin, got {other:?}"),
        }

        let prefetch =
            Cli::try_parse_from(["s3drive", "cache", "prefetch", "docs", "--mount", "work"])
                .unwrap();
        match prefetch.command {
            Command::Cache(CacheCommand::Prefetch { path, mount }) => {
                assert_eq!(path, "docs");
                assert_eq!(mount.as_deref(), Some("work"));
            }
            other => panic!("expected cache prefetch, got {other:?}"),
        }

        // the path is the point of the verb: no path, no parse
        assert_eq!(
            Cli::try_parse_from(["s3drive", "cache", "pin"])
                .unwrap_err()
                .kind(),
            ErrorKind::MissingRequiredArgument
        );
    }

    #[test]
    fn the_mount_flags_say_what_the_start_up_does() {
        let plain = Cli::try_parse_from(["s3drive", "mount", "work"]).unwrap();
        match plain.command {
            Command::Mount {
                name,
                all,
                readonly,
                cache,
                no_recover,
                sweep,
                metrics_listen,
                allow_remote,
                rebuild_index,
            } => {
                assert_eq!(name.as_deref(), Some("work"));
                assert!(!all, "one volume at a time stays the default");
                assert!(
                    !readonly,
                    "a mount writes unless its document says otherwise"
                );
                assert!(cache.is_none(), "no per-volume cache budget exists");
                assert!(!no_recover);
                assert!(!sweep);
                assert!(metrics_listen.is_none(), "no endpoint unless asked");
                assert!(!allow_remote);
                assert!(!rebuild_index, "indexing a bucket is opt-in");
            }
            other => panic!("expected mount, got {other:?}"),
        }

        // both flags parse; `--readonly` is honoured for a pool and `--cache`
        // is refused by the command, not by clap
        let flags =
            Cli::try_parse_from(["s3drive", "mount", "bulk", "--readonly", "--cache", "2GiB"])
                .unwrap();
        match flags.command {
            Command::Mount {
                readonly, cache, ..
            } => {
                assert!(readonly);
                assert_eq!(cache.as_deref(), Some("2GiB"));
            }
            other => panic!("expected mount, got {other:?}"),
        }

        let indexing = Cli::try_parse_from(["s3drive", "mount", "--rebuild-index"]).unwrap();
        assert!(matches!(
            indexing.command,
            Command::Mount {
                rebuild_index: true,
                ..
            }
        ));

        let sweeping = Cli::try_parse_from(["s3drive", "mount", "--sweep"]).unwrap();
        assert!(matches!(
            sweeping.command,
            Command::Mount {
                sweep: true,
                no_recover: false,
                ..
            }
        ));

        let diagnostics = Cli::try_parse_from(["s3drive", "mount", "--no-recover"]).unwrap();
        assert!(matches!(
            diagnostics.command,
            Command::Mount {
                no_recover: true,
                sweep: false,
                ..
            }
        ));
    }

    /// `--allow-remote` alone says nothing: it only qualifies `--metrics-listen`.
    #[test]
    fn mount_allow_remote_without_a_listen_address_is_a_usage_error() {
        let error = Cli::try_parse_from(["s3drive", "mount", "--allow-remote"]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
        assert_eq!(error.exit_code(), 2);
    }

    #[test]
    fn mount_takes_a_metrics_address() {
        let cli = Cli::try_parse_from([
            "s3drive",
            "mount",
            "work",
            "--metrics-listen",
            "127.0.0.1:9100",
        ])
        .unwrap();
        match cli.command {
            Command::Mount {
                metrics_listen,
                allow_remote,
                ..
            } => {
                assert_eq!(metrics_listen, Some("127.0.0.1:9100".parse().unwrap()));
                assert!(!allow_remote);
            }
            other => panic!("expected mount, got {other:?}"),
        }
        let public = Cli::try_parse_from([
            "s3drive",
            "mount",
            "--metrics-listen",
            "0.0.0.0:9100",
            "--allow-remote",
        ])
        .unwrap();
        match public.command {
            Command::Mount { allow_remote, .. } => assert!(allow_remote),
            other => panic!("expected mount, got {other:?}"),
        }
    }

    #[test]
    fn namespace_rebuild_and_restore_parse() {
        let rebuild = Cli::try_parse_from(["s3drive", "namespace", "rebuild"]).unwrap();
        match rebuild.command {
            Command::Namespace(NamespaceCommand::Rebuild { name, json }) => {
                assert!(name.is_none());
                assert!(!json);
            }
            other => panic!("expected namespace rebuild, got {other:?}"),
        }
        let named =
            Cli::try_parse_from(["s3drive", "namespace", "rebuild", "work", "--json"]).unwrap();
        match named.command {
            Command::Namespace(NamespaceCommand::Rebuild { name, json }) => {
                assert_eq!(name.as_deref(), Some("work"));
                assert!(json);
            }
            other => panic!("expected namespace rebuild, got {other:?}"),
        }
        let restore = Cli::try_parse_from(["s3drive", "namespace", "restore", "work"]).unwrap();
        match restore.command {
            Command::Namespace(NamespaceCommand::Restore { name }) => {
                assert_eq!(name.as_deref(), Some("work"));
            }
            other => panic!("expected namespace restore, got {other:?}"),
        }
        // a verb that is neither is a usage error, not a silent rebuild
        assert_eq!(
            Cli::try_parse_from(["s3drive", "namespace", "frobnicate"])
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidSubcommand
        );
    }

    #[test]
    fn probe_takes_a_mount_and_the_write_flag() {
        let plain = Cli::try_parse_from(["s3drive", "probe"]).unwrap();
        assert!(matches!(
            plain.command,
            Command::Probe {
                mount: None,
                write: false
            }
        ));
        let writing =
            Cli::try_parse_from(["s3drive", "probe", "--mount", "work", "--write"]).unwrap();
        match writing.command {
            Command::Probe { mount, write } => {
                assert_eq!(mount.as_deref(), Some("work"));
                assert!(write);
            }
            other => panic!("expected probe, got {other:?}"),
        }
    }

    #[test]
    fn a_mount_metrics_address_has_to_parse() {
        let error = Cli::try_parse_from(["s3drive", "mount", "--metrics-listen", "not-an-address"])
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ValueValidation);
    }

    /// Removing leftovers on top of a journal nobody settled is not a thing:
    /// the sweep would act on work no pass has looked at. clap answers 2, the
    /// same code every other malformed command line gets.
    #[test]
    fn sweep_without_recovery_is_a_usage_error() {
        let error =
            Cli::try_parse_from(["s3drive", "mount", "--no-recover", "--sweep"]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ArgumentConflict);
        assert_eq!(error.exit_code(), 2);
    }
}
