//! The `s3drive pool` clap tree. Parsing only: no IO, no clock, so the shape of
//! the command line can be asserted without a document or a catalog.

use std::path::PathBuf;

use clap::{Args, Subcommand};

/// `s3drive pool`: the pool document and the pool catalog.
#[derive(Debug, Subcommand)]
pub enum PoolCommand {
    /// Write a `[pool]` table into the configuration document.
    ///
    /// A pool needs at least one member, so the first one is described here;
    /// the rest arrive with `pool member add`.
    Create(Box<CreateArgs>),
    /// Members, capacity, journal and replication on one screen.
    Status {
        /// Pool to look at; optional because a document holds one.
        name: Option<String>,
        /// Print the report as JSON on one stable schema.
        #[arg(long)]
        json: bool,
        /// One line per member's numbers as well as the pool's.
        #[arg(long)]
        verbose: bool,
    },
    /// The member set, as the document and the catalog have it.
    Members {
        /// Pool to look at; optional because a document holds one.
        name: Option<String>,
        /// Print the list as JSON instead of text.
        #[arg(long)]
        json: bool,
    },
    /// The four capacity numbers per member and for the pool.
    Capacity {
        /// Pool to look at; optional because a document holds one.
        name: Option<String>,
        /// Re-read the stored provider figures. Those are reports with an age,
        /// and this build cannot fetch a new one: no provider usage API is
        /// wired in, so nothing is invented and the age says how old the number
        /// is.
        #[arg(long)]
        refresh: bool,
        /// Print the numbers as JSON instead of text.
        #[arg(long)]
        json: bool,
    },
    /// Usage history and the modelled cost of the members' stated prices.
    Analytics {
        /// Pool to look at; optional because a document holds one.
        name: Option<String>,
        /// How many days of stored history to print, today included.
        #[arg(long, value_name = "DAYS", default_value_t = 30)]
        days: u32,
        /// Print the report as JSON instead of text.
        #[arg(long)]
        json: bool,
    },
    /// Add, change, probe or drop one member of the document.
    #[command(subcommand)]
    Member(MemberCommand),
    /// The pool catalog: a snapshot document, or a catalog rebuilt from one.
    #[command(subcommand)]
    Catalog(CatalogCommand),
    /// Move objects between members to even the pool out.
    ///
    /// Not wired into this build: the operation needs the pool store.
    Rebalance(StoreArgs),
    /// Put the promised copies back where they are missing.
    ///
    /// Not wired into this build: the operation needs the pool store.
    Repair(StoreArgs),
    /// Ask the members what they really hold and compare it with the catalog.
    ///
    /// Not wired into this build: the operation needs the pool store.
    Verify(StoreArgs),
    /// Take an existing bucket into the pool's layout.
    ///
    /// Not wired into this build: the operation needs the pool store.
    Import(StoreArgs),
}

/// Arguments of a verb this build refuses.
///
/// They are swallowed rather than parsed: a flag that nothing reads would be a
/// knob that lies, and rejecting `--dry-run` with "unexpected argument" would
/// read as a typo instead of "not here yet".
#[derive(Debug, Args)]
pub struct StoreArgs {
    /// Whatever the verb takes; nothing is read before the refusal.
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    pub args: Vec<String>,
}

#[derive(Debug, Subcommand)]
pub enum MemberCommand {
    /// Describe one more member. Validates always, writes with --write-config.
    Add(Box<MemberArgs>),
    /// Change what the document says about a member that is already there.
    Update(Box<UpdateArgs>),
    /// Drop a member from the document. Refused while it still holds copies.
    Remove {
        /// Pool to edit.
        pool: String,
        /// Member to drop.
        id: String,
    },
    /// Measure a member's endpoint and record what it supports.
    Probe(ProbeArgs),
    /// Change a member's lifecycle from attached to draining.
    ///
    /// Not wired into this build: the operation needs the pool store.
    Drain(StoreArgs),
    /// Let an emptied, verified member go.
    ///
    /// Not wired into this build: the operation needs the pool store.
    Detach(StoreArgs),
}

#[derive(Debug, Subcommand)]
pub enum CatalogCommand {
    /// Write the catalog as a snapshot document to a local file.
    Snapshot {
        /// Pool whose catalog is read.
        name: String,
        /// Where the document goes; defaults to `snapshot-<seq>.json` next to
        /// the catalog.
        #[arg(long, value_name = "PATH")]
        out: Option<PathBuf>,
    },
    /// Rebuild a catalog file from a snapshot document. Writes a fresh file
    /// only: an existing catalog is never overwritten.
    Restore {
        /// Pool the catalog belongs to.
        name: String,
        /// The snapshot document to read.
        #[arg(long, value_name = "PATH")]
        from: PathBuf,
        /// Where the catalog file goes; defaults to the one `mount` uses.
        #[arg(long, value_name = "PATH")]
        into: Option<PathBuf>,
    },
}

/// `s3drive pool create`: the pool and its first member.
#[derive(Debug, Args)]
pub struct CreateArgs {
    /// The pool's name; also its catalog directory and its volume label.
    pub name: String,
    /// The drive letter `s3drive mount` uses unless told otherwise.
    #[arg(long, value_name = "LETTER", default_value = "S:")]
    pub drive_letter: String,
    /// `exclusive` (default) or `readonly`. A pool addresses objects by catalog
    /// id, so `optimistic` is not a pool setting.
    #[arg(long, value_name = "MODE", default_value = "exclusive")]
    pub consistency: String,
    /// Member that holds the control area (the lock and the off-machine
    /// recovery records); defaults to the member described here.
    #[arg(long, value_name = "ID")]
    pub control_member: Option<String>,
    #[command(flatten)]
    pub member: NewMember,
}

/// One member as the command line describes it.
#[derive(Debug, Clone, Args)]
pub struct NewMember {
    /// The member's stable name: `[a-z0-9._-]`, at most 32 bytes.
    pub id: String,
    /// `s3`, `r2`, `b2`, `minio` or `custom` (`aws` is accepted for `s3`).
    #[arg(long)]
    pub provider: String,
    /// The member's endpoint URL.
    #[arg(long, value_name = "URL")]
    pub endpoint: String,
    /// The bucket this member writes into.
    #[arg(long)]
    pub bucket: String,
    /// Key prefix inside the bucket; empty is the bucket root.
    #[arg(long, default_value = "")]
    pub prefix: String,
    /// Region label; `auto` is a real answer for R2.
    #[arg(long, default_value = "auto")]
    pub region: String,
    /// `managed` (default), `attach` or `import`.
    #[arg(long, default_value = "managed")]
    pub mode: String,
    /// The limit this pool will not exceed on this member, e.g. `500GB`.
    #[arg(long, value_name = "SIZE")]
    pub capacity_limit: Option<String>,
    /// Relative weight for the weighted placement strategy.
    #[arg(long, default_value_t = 1)]
    pub weight: u32,
    /// A declared failure domain: `provider:aws`, `bucket:host/name`,
    /// `named:label`. Absent derives one from the provider.
    #[arg(long, value_name = "DOMAIN")]
    pub failure_domain: Option<String>,
    /// Allow plain `http` to a loopback address (a local MinIO).
    #[arg(long)]
    pub allow_insecure: bool,
    /// Allow a private (RFC1918 / unique-local) address.
    #[arg(long)]
    pub allow_private_addresses: bool,
    /// What this endpoint was confirmed to do with `If-Match` /
    /// `If-None-Match`: `confirmed`, `unavailable`, or `unknown` (default).
    /// `pool member probe` measures it; this is the operator's statement.
    #[arg(long, value_name = "STATE", default_value = "unknown")]
    pub conditional_writes: String,
}

/// `s3drive pool member add`: the member, and whether to write it.
#[derive(Debug, Clone, Args)]
pub struct MemberArgs {
    /// Pool to edit.
    pub pool: String,
    #[command(flatten)]
    pub member: NewMember,
    /// Write the member into the document. Without it the command validates and
    /// prints what it would write, and touches nothing.
    #[arg(long)]
    pub write_config: bool,
}

/// `s3drive pool member update`: only the flags that are given move.
#[derive(Debug, Args)]
pub struct UpdateArgs {
    /// Pool to edit.
    pub pool: String,
    /// Member to change.
    pub id: String,
    /// `s3`, `r2`, `b2`, `minio` or `custom`.
    #[arg(long)]
    pub provider: Option<String>,
    /// The member's endpoint URL.
    #[arg(long, value_name = "URL")]
    pub endpoint: Option<String>,
    /// The bucket this member writes into.
    #[arg(long)]
    pub bucket: Option<String>,
    /// Key prefix inside the bucket; `""` is the bucket root.
    #[arg(long)]
    pub prefix: Option<String>,
    /// Region label.
    #[arg(long)]
    pub region: Option<String>,
    /// `managed`, `attach` or `import`.
    #[arg(long)]
    pub mode: Option<String>,
    /// The limit this pool will not exceed on this member.
    #[arg(long, value_name = "SIZE")]
    pub capacity_limit: Option<String>,
    /// Relative weight for the weighted placement strategy.
    #[arg(long)]
    pub weight: Option<u32>,
    /// A declared failure domain, or `derive` to go back to the provider's.
    #[arg(long, value_name = "DOMAIN")]
    pub failure_domain: Option<String>,
}

/// `s3drive pool member probe`: measure one member, or every member.
#[derive(Debug, Args)]
pub struct ProbeArgs {
    /// Pool to work on.
    pub pool: String,
    /// Member to measure; every member of the document is measured otherwise.
    pub id: Option<String>,
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use clap::{CommandFactory, Parser, error::ErrorKind};

    use super::*;
    use crate::Cli;

    fn pool(argv: &[&str]) -> crate::pool::PoolCommand {
        let mut full = vec!["s3drive", "pool"];
        full.extend_from_slice(argv);
        match Cli::try_parse_from(full).map(|cli| cli.command) {
            Ok(crate::Command::Pool(command)) => command,
            other => panic!("expected a pool verb, got {other:?}"),
        }
    }

    #[test]
    fn create_takes_a_member_and_the_pool_s_flags() {
        let command = pool(&[
            "create",
            "prod",
            "aws",
            "--provider",
            "s3",
            "--endpoint",
            "https://s3.example.com",
            "--bucket",
            "assets",
            "--capacity-limit",
            "500GB",
        ]);
        match command {
            PoolCommand::Create(args) => {
                assert_eq!(args.name, "prod");
                assert_eq!(args.drive_letter, "S:", "the documented default");
                assert_eq!(args.consistency, "exclusive");
                assert!(args.control_member.is_none());
                assert_eq!(args.member.id, "aws");
                assert_eq!(args.member.capacity_limit.as_deref(), Some("500GB"));
                assert_eq!(args.member.weight, 1);
                assert!(!args.member.allow_insecure);
            }
            other => panic!("expected create, got {other:?}"),
        }
    }

    #[test]
    fn member_add_is_a_dry_run_until_write_config() {
        let command = pool(&[
            "member",
            "add",
            "prod",
            "r2",
            "--provider",
            "r2",
            "--endpoint",
            "https://r2.example.com",
            "--bucket",
            "cold",
        ]);
        match command {
            PoolCommand::Member(MemberCommand::Add(args)) => {
                assert_eq!(args.pool, "prod");
                assert_eq!(args.member.id, "r2");
                assert!(!args.write_config, "writing is opt-in");
            }
            other => panic!("expected member add, got {other:?}"),
        }
        let writing = pool(&[
            "member",
            "add",
            "prod",
            "r2",
            "--provider",
            "r2",
            "--endpoint",
            "https://r2.example.com",
            "--bucket",
            "cold",
            "--write-config",
        ]);
        match writing {
            PoolCommand::Member(MemberCommand::Add(args)) => assert!(args.write_config),
            other => panic!("expected member add, got {other:?}"),
        }
    }

    /// A missing member id is a usage error: the member is the point of the verb.
    #[test]
    fn member_add_without_an_id_is_a_usage_error() {
        let error = Cli::try_parse_from([
            "s3drive",
            "pool",
            "member",
            "add",
            "prod",
            "--provider",
            "s3",
        ])
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
        assert_eq!(error.exit_code(), 2);
    }

    #[test]
    fn status_and_the_read_verbs_take_an_optional_pool_name() {
        assert!(matches!(
            pool(&["status"]),
            PoolCommand::Status {
                name: None,
                json: false,
                verbose: false
            }
        ));
        match pool(&["status", "prod", "--json", "--verbose"]) {
            PoolCommand::Status {
                name,
                json,
                verbose,
            } => {
                assert_eq!(name.as_deref(), Some("prod"));
                assert!(json && verbose);
            }
            other => panic!("expected status, got {other:?}"),
        }
        assert!(matches!(
            pool(&["members"]),
            PoolCommand::Members {
                name: None,
                json: false
            }
        ));
        match pool(&["capacity", "--refresh"]) {
            PoolCommand::Capacity {
                refresh,
                json,
                name,
            } => {
                assert!(refresh);
                assert!(!json);
                assert!(name.is_none());
            }
            other => panic!("expected capacity, got {other:?}"),
        }
        assert!(matches!(
            pool(&["analytics", "prod", "--days", "7"]),
            PoolCommand::Analytics {
                days: 7,
                json: false,
                ..
            }
        ));
    }

    #[test]
    fn the_catalog_verbs_take_a_file_each() {
        match pool(&["catalog", "snapshot", "prod", "--out", "d:/snap.json"]) {
            PoolCommand::Catalog(CatalogCommand::Snapshot { name, out }) => {
                assert_eq!(name, "prod");
                assert_eq!(out.as_deref(), Some(std::path::Path::new("d:/snap.json")));
            }
            other => panic!("expected catalog snapshot, got {other:?}"),
        }
        match pool(&["catalog", "restore", "prod", "--from", "d:/snap.json"]) {
            PoolCommand::Catalog(CatalogCommand::Restore { name, from, into }) => {
                assert_eq!(name, "prod");
                assert_eq!(from, std::path::PathBuf::from("d:/snap.json"));
                assert!(into.is_none(), "the mount's catalog path is the default");
            }
            other => panic!("expected catalog restore, got {other:?}"),
        }
        assert_eq!(
            Cli::try_parse_from(["s3drive", "pool", "catalog", "snapshot"])
                .unwrap_err()
                .kind(),
            ErrorKind::MissingRequiredArgument
        );
    }

    /// The store verbs parse and swallow their flags, so the refusal is this
    /// build's sentence and not clap's "unexpected argument".
    #[test]
    fn the_store_verbs_swallow_their_arguments() {
        match pool(&["rebalance", "prod", "--dry-run", "--max-moves", "5"]) {
            PoolCommand::Rebalance(args) => {
                assert_eq!(args.args.first().map(String::as_str), Some("prod"));
                assert_eq!(args.args.len(), 4);
            }
            other => panic!("expected rebalance, got {other:?}"),
        }
        assert!(matches!(
            pool(&["member", "drain", "prod", "aws"]),
            PoolCommand::Member(MemberCommand::Drain(_))
        ));
        match pool(&["import", "prod", "r2", "--adopt"]) {
            PoolCommand::Import(args) => assert_eq!(args.args.len(), 3),
            other => panic!("expected import, got {other:?}"),
        }
    }

    #[test]
    fn the_tree_is_internally_consistent() {
        Cli::command().debug_assert();
    }
}
