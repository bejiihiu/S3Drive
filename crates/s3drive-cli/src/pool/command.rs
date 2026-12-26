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
    /// Plans against the capacity ledger and the catalog, prints the plan with a
    /// reason for every object it leaves alone, and — unless `--dry-run` — runs
    /// the moves under the byte throttle.
    Rebalance(RebalanceArgs),
    /// Put the promised copies back where they are missing.
    ///
    /// Replicates a missing copy from a verified one, in a different failure
    /// domain, through the same mover a rebalance uses.
    Repair(RepairArgs),
    /// Ask the members what they really hold and compare it with the catalog.
    ///
    /// Reports copies that are gone, copies that changed, calls that got no
    /// answer and keys the catalog does not know. Writes nothing.
    Verify(VerifyArgs),
    /// Take an existing bucket into the pool's layout.
    ///
    /// Scans a member, creates the catalog rows and reports every path two
    /// members both hold. The member's mode in the document changes to `import`;
    /// the document is only written with `--write-config`.
    Import(ImportArgs),
    /// Adopt what the pool catalog holds into the volume's index.
    ///
    /// A pool mount lists its own index, and an object the catalog knows by a
    /// member key (imported, attached, restored, written from another host)
    /// has no entry there. This pass walks the catalog and binds every key to
    /// an entry at its logical path, without moving a byte. Idempotent, bounded
    /// and local: a second run adopts nothing, and a path the index already
    /// holds for a different key is reported, never overwritten.
    RebuildIndex(RebuildIndexArgs),
}

/// `s3drive pool rebalance <name>`.
#[derive(Debug, Args)]
pub struct RebalanceArgs {
    /// The pool to even out; a document holds one.
    pub name: String,
    /// Print the plan and change nothing.
    #[arg(long)]
    pub dry_run: bool,
    /// Continue the moves an earlier run left open in the journal instead of
    /// planning from the catalog.
    #[arg(long)]
    pub resume: bool,
    /// Byte budget for this run; the default is 50 GiB of egress. There is no
    /// `[pool.rebalancer]` section in the document: these two flags are the only home
    /// for the budget, and one run's numbers never describe another's.
    #[arg(long, value_name = "BYTES", value_parser = size_arg)]
    pub max_bytes: Option<u64>,
    /// Operation budget for this run (moves plus drops); the default is 1000. A flag
    /// rather than a document key for the same reason as `--max-bytes`.
    #[arg(long, value_name = "N")]
    pub max_moves: Option<usize>,
}

/// `s3drive pool repair <name>`.
#[derive(Debug, Args)]
pub struct RepairArgs {
    /// The pool whose copies are checked.
    pub name: String,
    /// Print the repair tasks and change nothing.
    #[arg(long)]
    pub dry_run: bool,
    /// Repair this object only.
    #[arg(long, value_name = "KEY")]
    pub object: Option<String>,
    /// Byte budget for this run.
    #[arg(long, value_name = "BYTES", value_parser = size_arg)]
    pub max_bytes: Option<u64>,
    /// Operation budget for this run.
    #[arg(long, value_name = "N")]
    pub max_moves: Option<usize>,
}

/// `s3drive pool verify <name>`.
#[derive(Debug, Args)]
pub struct VerifyArgs {
    /// The pool whose member is checked; a document holds one.
    pub name: String,
    /// The member to ask; every member of the pool otherwise.
    #[arg(long, value_name = "ID")]
    pub member: Option<String>,
    /// Check at most this many of the member's copies, drawn by a fixed rule.
    #[arg(long, value_name = "N", conflicts_with = "full")]
    pub sample: Option<u32>,
    /// Walk the member's whole bucket as well, which is the only scope a detach
    /// may rest on. The default.
    #[arg(long)]
    pub full: bool,
    /// Read every copy whole and compare the digest the catalog recorded. Off by
    /// default because a full pass then reads every object; only this depth can
    /// back a detach, since size and etag are not the bytes.
    #[arg(long)]
    pub deep: bool,
    /// Print the report as JSON on one stable schema.
    #[arg(long)]
    pub json: bool,
}

/// `s3drive pool import <pool> <member>`.
#[derive(Debug, Args)]
pub struct ImportArgs {
    /// Pool the member belongs to.
    pub pool: String,
    /// Member whose keys become pool objects.
    pub member: String,
    /// Adopt a managed member's foreign prefix, which turns the pass into an
    /// import. Without it a managed member with foreign keys is refused.
    #[arg(long)]
    pub adopt: bool,
    /// Copy the bytes into the pool layout instead of adopting them where they
    /// lie (costs the network once).
    #[arg(long)]
    pub copy: bool,
    /// How a path two members both hold is resolved.
    #[arg(
        long,
        value_name = "POLICY",
        default_value = "namespace",
        value_parser = ["namespace", "rename", "conflict-area"]
    )]
    pub policy: String,
    /// Report what would be imported and write nothing.
    #[arg(long)]
    pub dry_run: bool,
    /// Write the member's new mode into the document. Without it the change is
    /// printed and nothing is edited.
    #[arg(long)]
    pub write_config: bool,
}

/// `s3drive pool rebuild-index <pool>`.
#[derive(Debug, Args)]
pub struct RebuildIndexArgs {
    /// Pool whose namespace index is rebuilt; a document holds one.
    pub pool: String,
}

/// A byte figure on the command line (`8MiB`, `50GiB`, `1048576`).
fn size_arg(raw: &str) -> Result<u64, String> {
    s3drive_utils::parse_byte_size(raw).map_err(|error| error.to_string())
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
    /// Moves every object off the member, verifies it, and stops at `verifying`:
    /// `detach` is the step that lets it go.
    Drain(DrainArgs),
    /// Let an emptied, verified member go.
    ///
    /// Refused while the member still holds locations (exit 23).
    Detach(DetachArgs),
}

/// `s3drive pool member drain <pool> <id>`.
#[derive(Debug, Args)]
pub struct DrainArgs {
    /// Pool the member belongs to.
    pub pool: String,
    /// Member to empty.
    pub id: String,
    /// Byte budget for this run; the member stops draining when it is spent and
    /// the next run continues. A flag, not a document key: like `pool rebalance`,
    /// the drain budget is this run's, and the document has no `[pool.rebalancer]`.
    #[arg(long, value_name = "BYTES", value_parser = size_arg)]
    pub max_bytes: Option<u64>,
    /// Operation budget for this run; the default is 1000. A flag for the same reason.
    #[arg(long, value_name = "N")]
    pub max_moves: Option<usize>,
    /// Print the plan and what would move, and change nothing.
    #[arg(long)]
    pub dry_run: bool,
}

/// `s3drive pool member detach <pool> <id>`.
#[derive(Debug, Args)]
pub struct DetachArgs {
    /// Pool the member belongs to.
    pub pool: String,
    /// Member to let go.
    pub id: String,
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
    /// only; an existing catalog is replaced only with `--force`.
    Restore {
        /// Pool the catalog belongs to.
        name: String,
        /// A snapshot document on this machine to read, instead of the bucket.
        #[arg(long, value_name = "PATH", conflicts_with = "from_bucket")]
        from: Option<PathBuf>,
        /// Read the snapshot and the records past it from the control area in
        /// the bucket. This is the default when `--from` is not given.
        #[arg(long, conflicts_with = "from")]
        from_bucket: bool,
        /// Where the catalog file goes; defaults to the one `mount` uses.
        #[arg(long, value_name = "PATH")]
        into: Option<PathBuf>,
        /// Report what would be restored and replayed, and write nothing.
        #[arg(long)]
        dry_run: bool,
        /// Replace an existing catalog; the old file is kept as `catalog.db.bak`.
        #[arg(long)]
        force: bool,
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
            PoolCommand::Catalog(CatalogCommand::Restore {
                name,
                from,
                from_bucket,
                into,
                dry_run,
                force,
            }) => {
                assert_eq!(name, "prod");
                assert_eq!(from.as_deref(), Some(std::path::Path::new("d:/snap.json")));
                assert!(!from_bucket);
                assert!(into.is_none(), "the mount's catalog path is the default");
                assert!(!dry_run && !force);
            }
            other => panic!("expected catalog restore, got {other:?}"),
        }
        match pool(&["catalog", "restore", "prod", "--from-bucket", "--dry-run"]) {
            PoolCommand::Catalog(CatalogCommand::Restore {
                name,
                from,
                from_bucket,
                dry_run,
                force,
                ..
            }) => {
                assert_eq!(name, "prod");
                assert!(from.is_none());
                assert!(from_bucket);
                assert!(dry_run && !force);
            }
            other => panic!("expected catalog restore, got {other:?}"),
        }
        // no --from is the bucket: the restore reads the control area by default
        match pool(&["catalog", "restore", "prod", "--force"]) {
            PoolCommand::Catalog(CatalogCommand::Restore {
                from,
                from_bucket,
                force,
                ..
            }) => {
                assert!(from.is_none());
                assert!(!from_bucket);
                assert!(force);
            }
            other => panic!("expected catalog restore, got {other:?}"),
        }
        assert_eq!(
            Cli::try_parse_from([
                "s3drive",
                "pool",
                "catalog",
                "restore",
                "prod",
                "--from",
                "d:/snap.json",
                "--from-bucket",
            ])
            .unwrap_err()
            .kind(),
            ErrorKind::ArgumentConflict,
            "a restore has one source, not two"
        );
        assert_eq!(
            Cli::try_parse_from(["s3drive", "pool", "catalog", "snapshot"])
                .unwrap_err()
                .kind(),
            ErrorKind::MissingRequiredArgument
        );
    }

    /// Every store verb parses its own flags: a flag nothing reads would be a
    /// knob that lies, so the tree is asserted here rather than discovered from a
    /// refusal sentence.
    #[test]
    fn the_store_verbs_take_their_documented_flags() {
        match pool(&["rebalance", "prod", "--dry-run", "--max-moves", "5"]) {
            PoolCommand::Rebalance(args) => {
                assert_eq!(args.name, "prod");
                assert!(args.dry_run);
                assert!(!args.resume);
                assert_eq!(args.max_moves, Some(5));
                assert_eq!(args.max_bytes, None, "the default applies");
            }
            other => panic!("expected rebalance, got {other:?}"),
        }
        match pool(&["rebalance", "prod", "--resume", "--max-bytes", "2GiB"]) {
            PoolCommand::Rebalance(args) => {
                assert!(args.resume);
                assert_eq!(args.max_bytes, Some(2 * 1024 * 1024 * 1024));
            }
            other => panic!("expected rebalance, got {other:?}"),
        }
        match pool(&["repair", "prod", "--object", "a/b.bin"]) {
            PoolCommand::Repair(args) => {
                assert!(!args.dry_run);
                assert_eq!(args.object.as_deref(), Some("a/b.bin"));
            }
            other => panic!("expected repair, got {other:?}"),
        }
        match pool(&["verify", "prod", "--member", "r2", "--json"]) {
            PoolCommand::Verify(args) => {
                assert_eq!(args.member.as_deref(), Some("r2"));
                assert!(args.json);
                assert!(!args.full);
                assert_eq!(args.sample, None, "the full pass is the default");
            }
            other => panic!("expected verify, got {other:?}"),
        }
        assert!(matches!(
            pool(&["verify", "prod", "--sample", "10"]),
            PoolCommand::Verify(VerifyArgs {
                sample: Some(10),
                full: false,
                ..
            })
        ));
        match pool(&[
            "import",
            "prod",
            "r2",
            "--adopt",
            "--policy",
            "conflict-area",
            "--dry-run",
        ]) {
            PoolCommand::Import(args) => {
                assert_eq!(args.pool, "prod");
                assert_eq!(args.member, "r2");
                assert!(args.adopt && args.dry_run && !args.copy);
                assert_eq!(args.policy, "conflict-area");
                assert!(!args.write_config, "editing the document is opt-in");
            }
            other => panic!("expected import, got {other:?}"),
        }
        assert!(matches!(
            pool(&["member", "drain", "prod", "aws", "--max-moves", "2"]),
            PoolCommand::Member(MemberCommand::Drain(DrainArgs {
                max_moves: Some(2),
                ..
            }))
        ));
        match pool(&["rebuild-index", "prod"]) {
            PoolCommand::RebuildIndex(args) => assert_eq!(args.pool, "prod"),
            other => panic!("expected rebuild-index, got {other:?}"),
        }
        assert_eq!(
            Cli::try_parse_from(["s3drive", "pool", "rebuild-index"])
                .unwrap_err()
                .kind(),
            ErrorKind::MissingRequiredArgument
        );
        match pool(&["member", "detach", "prod", "aws"]) {
            PoolCommand::Member(MemberCommand::Detach(args)) => {
                assert_eq!(args.pool, "prod");
                assert_eq!(args.id, "aws");
            }
            other => panic!("expected member detach, got {other:?}"),
        }
    }

    /// `--full` and `--sample N` are two answers to one question, and a command
    /// line that gives both is refused before anything is read.
    #[test]
    fn a_sample_and_a_full_pass_do_not_combine() {
        let error = Cli::try_parse_from([
            "s3drive", "pool", "verify", "prod", "--sample", "5", "--full",
        ])
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ArgumentConflict);
        assert_eq!(error.exit_code(), 2);
    }

    /// A byte figure a person mistyped is a usage error (2), the same as any
    /// other argument clap cannot read.
    #[test]
    fn a_mistyped_byte_budget_is_a_usage_error() {
        let error = Cli::try_parse_from([
            "s3drive",
            "pool",
            "rebalance",
            "prod",
            "--max-bytes",
            "lots",
        ])
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ValueValidation);
        assert_eq!(error.exit_code(), 2);
    }

    #[test]
    fn the_tree_is_internally_consistent() {
        Cli::command().debug_assert();
    }
}
