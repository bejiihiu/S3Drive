//! The `s3drive pool` clap tree, flat on the chunk storage model.
//!
//! Parsing only: no IO, no clock, so the shape of the command line can be
//! asserted without a document or a catalog. There is no separate chunks
//! subtree: the storage is the pool, so its verbs live directly on `s3drive pool`.

use std::path::PathBuf;

use clap::{Args, Subcommand};

/// `s3drive pool`: the pool document and the pool catalog.
#[derive(Debug, Subcommand)]
pub enum PoolCommand {
    /// Write a `[pool]` table into the configuration document and create the
    /// fresh v3 chunk catalog.
    ///
    /// A pool needs at least one member, so the first one is described here;
    /// the rest arrive with `pool member add`.
    Create(Box<CreateArgs>),
    /// Convert an existing whole-object (v2) pool to the chunk catalog (v3).
    ///
    /// Offline and resumable: reads the old objects, writes chunked
    /// generations, verifies them, deletes the old copies and renames the
    /// catalog.
    Migrate(MigrateArgs),
    /// Chunk usage, capacity, journal and member state on one screen.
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
    /// The four capacity numbers per member and for the pool, plus the
    /// allocation numbers Windows sees under the default protection.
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
    /// Move pieces between members to even the pool out.
    Rebalance(RebalanceArgs),
    /// Put the promised pieces back where they are missing.
    Repair(RepairArgs),
    /// Check the control plane, the catalog and the members' pieces against
    /// each other. Writes nothing.
    Verify(VerifyArgs),
    /// Mark unreachable chunks and collect them after the grace period.
    Gc(GcArgs),
    /// Pin live generations into snapshots, list them, show one or drop one.
    #[command(subcommand)]
    Snapshot(SnapshotCommand),
    /// The head record of one logical file: file_ref, generation, manifest
    /// key/sha, etag and state.
    Head(RefArgs),
    /// Decode one manifest generation of a logical file: chunk table, sizes,
    /// encodings and the verified manifest digest.
    Manifest(ManifestArgs),
    /// The pool catalog: a chunk catalog snapshot envelope, or a catalog
    /// rebuilt from the control plane.
    #[command(subcommand)]
    Catalog(CatalogCommand),
    /// Ingest foreign whole objects into chunked pool files.
    Import(ImportArgs),
    /// Adopt `chunk_files` live rows into the mount index and refresh sizes
    /// and revisions.
    RebuildIndex(RebuildIndexArgs),
}

/// `s3drive pool migrate <name>`.
#[derive(Debug, Args)]
pub struct MigrateArgs {
    /// The pool to convert; a document holds one.
    pub name: String,
    /// Report what would migrate and write nothing.
    #[arg(long)]
    pub dry_run: bool,
    /// Stop between files once this many source bytes have been read.
    #[arg(long, value_name = "BYTES", value_parser = size_arg)]
    pub max_bytes: Option<u64>,
    /// Continue a run an earlier invocation left unfinished.
    #[arg(long)]
    pub resume: bool,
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
    /// Byte budget for this run.
    #[arg(long, value_name = "BYTES", value_parser = size_arg)]
    pub max_bytes: Option<u64>,
    /// Operation budget for this run (moves plus drops).
    #[arg(long, value_name = "N")]
    pub max_moves: Option<usize>,
    /// Byte-rate cap for this run, e.g. `50MB/s`, `50MiB/s` or bytes/s.
    #[arg(long, value_name = "RATE", value_parser = bandwidth_arg)]
    pub max_bandwidth: Option<u64>,
    /// Simultaneous piece operations for this run.
    #[arg(long, value_name = "N")]
    pub max_concurrency: Option<usize>,
}

/// `s3drive pool repair <name>`.
#[derive(Debug, Args)]
pub struct RepairArgs {
    /// The pool whose pieces are checked.
    pub name: String,
    /// Print the repair tasks and change nothing.
    #[arg(long)]
    pub dry_run: bool,
    /// Repair this chunk only.
    #[arg(long, value_name = "ID")]
    pub chunk: Option<String>,
    /// Byte budget for this run.
    #[arg(long, value_name = "BYTES", value_parser = size_arg)]
    pub max_bytes: Option<u64>,
    /// Operation budget for this run.
    #[arg(long, value_name = "N")]
    pub max_moves: Option<usize>,
    /// Byte-rate cap for this run.
    #[arg(long, value_name = "RATE", value_parser = bandwidth_arg)]
    pub max_bandwidth: Option<u64>,
    /// Simultaneous piece operations for this run.
    #[arg(long, value_name = "N")]
    pub max_concurrency: Option<usize>,
    /// Print the report as JSON on one stable schema.
    #[arg(long)]
    pub json: bool,
}

/// `s3drive pool verify <name>`.
#[derive(Debug, Args)]
pub struct VerifyArgs {
    /// The pool whose pieces are checked.
    pub name: String,
    /// Re-read every chunk and shard whole and verify its digest.
    #[arg(long)]
    pub deep: bool,
    /// Check at most this many chunks, drawn by a fixed rule.
    #[arg(long, value_name = "N")]
    pub sample: Option<u32>,
    /// Verify this chunk only.
    #[arg(long, value_name = "ID")]
    pub chunk: Option<String>,
    /// Restrict the check to one member.
    #[arg(long, value_name = "ID")]
    pub member: Option<String>,
    /// Print the report as JSON on one stable schema.
    #[arg(long)]
    pub json: bool,
}

/// `s3drive pool gc <name>`.
#[derive(Debug, Args)]
pub struct GcArgs {
    /// The pool whose garbage is collected.
    pub name: String,
    /// Mark only; print what a sweep would delete and change nothing.
    #[arg(long)]
    pub dry_run: bool,
    /// Override the grace period, in hours.
    #[arg(long, value_name = "HOURS")]
    pub grace: Option<u32>,
    /// Byte budget for this run.
    #[arg(long, value_name = "BYTES", value_parser = size_arg)]
    pub max_bytes: Option<u64>,
    /// Print the report as JSON on one stable schema.
    #[arg(long)]
    pub json: bool,
}

/// `s3drive pool snapshot ...`.
#[derive(Debug, Subcommand)]
pub enum SnapshotCommand {
    /// Pin live generations into a snapshot.
    Create(SnapshotCreateArgs),
    /// List the snapshots of a pool.
    List(SnapshotListArgs),
    /// Show one snapshot's pinned generations.
    Show(SnapshotShowArgs),
    /// Drop a snapshot; its chunks become GC candidates after the grace.
    Delete(SnapshotDeleteArgs),
}

/// `s3drive pool snapshot create <pool>`.
#[derive(Debug, Args)]
pub struct SnapshotCreateArgs {
    /// Pool to snapshot.
    pub pool: String,
    /// Human-readable name for the snapshot.
    #[arg(long, value_name = "NAME")]
    pub name: Option<String>,
    /// Pin the current generation of this file key; repeatable.
    #[arg(long, value_name = "KEY")]
    pub file: Vec<String>,
}

/// `s3drive pool snapshot list <pool>`.
#[derive(Debug, Args)]
pub struct SnapshotListArgs {
    /// Pool whose snapshots are listed.
    pub pool: String,
    /// Print the list as JSON instead of text.
    #[arg(long)]
    pub json: bool,
}

/// `s3drive pool snapshot show <pool> <id|name>`.
#[derive(Debug, Args)]
pub struct SnapshotShowArgs {
    /// Pool the snapshot belongs to.
    pub pool: String,
    /// Snapshot id or name.
    pub id: String,
    /// Print the snapshot as JSON instead of text.
    #[arg(long)]
    pub json: bool,
}

/// `s3drive pool snapshot delete <pool> <id|name>`.
#[derive(Debug, Args)]
pub struct SnapshotDeleteArgs {
    /// Pool the snapshot belongs to.
    pub pool: String,
    /// Snapshot id or name.
    pub id: String,
}

/// `s3drive pool head <name?> <KEY>`.
#[derive(Debug, Args)]
pub struct RefArgs {
    /// The pool name and then the file key, or just the file key when the
    /// document holds one pool.
    #[arg(value_name = "NAME_OR_KEY")]
    pub first: String,
    /// The file key, when a pool name was given before it.
    #[arg(value_name = "KEY")]
    pub second: Option<String>,
    /// Print the head record as JSON instead of text.
    #[arg(long)]
    pub json: bool,
}

impl RefArgs {
    /// Split the two positional forms: `<name> <key>` or just `<key>`.
    pub fn name_and_key(&self) -> (Option<&str>, &str) {
        match &self.second {
            Some(key) => (Some(self.first.as_str()), key.as_str()),
            None => (None, self.first.as_str()),
        }
    }
}

/// `s3drive pool manifest <name?> <KEY> [--generation N]`.
#[derive(Debug, Args)]
pub struct ManifestArgs {
    /// The pool name and then the file key, or just the file key when the
    /// document holds one pool.
    #[arg(value_name = "NAME_OR_KEY")]
    pub first: String,
    /// The file key, when a pool name was given before it.
    #[arg(value_name = "KEY")]
    pub second: Option<String>,
    /// Generation to decode; the current generation otherwise.
    #[arg(long, value_name = "N")]
    pub generation: Option<u64>,
    /// Print the manifest summary as JSON instead of text.
    #[arg(long)]
    pub json: bool,
}

impl ManifestArgs {
    /// Split the two positional forms: `<name> <key>` or just `<key>`.
    pub fn name_and_key(&self) -> (Option<&str>, &str) {
        match &self.second {
            Some(key) => (Some(self.first.as_str()), key.as_str()),
            None => (None, self.first.as_str()),
        }
    }
}

/// `s3drive pool import <pool> <member>`.
#[derive(Debug, Args)]
pub struct ImportArgs {
    /// Pool the member belongs to.
    pub pool: String,
    /// Member whose foreign keys are ingested into chunked pool files.
    pub member: String,
    /// Only keys under this prefix are ingested.
    #[arg(long, value_name = "PREFIX")]
    pub prefix: Option<String>,
    /// Delete the source object under its etag after the chunked commit.
    #[arg(long)]
    pub remove_source: bool,
    /// Report what would be ingested and write nothing.
    #[arg(long)]
    pub dry_run: bool,
    /// Print the report as JSON on one stable schema.
    #[arg(long)]
    pub json: bool,
}

/// `s3drive pool rebuild-index <pool>`.
#[derive(Debug, Args)]
pub struct RebuildIndexArgs {
    /// Pool whose namespace index is rebuilt; a document holds one.
    pub name: String,
}

/// A byte figure on the command line (`8MiB`, `50GiB`, `1048576`).
fn size_arg(raw: &str) -> Result<u64, String> {
    s3drive_utils::parse_byte_size(raw).map_err(|error| error.to_string())
}

/// A bandwidth rate on the command line (`50MB/s`, `50MiB/s`, `50MB` or
/// bytes per second).
fn bandwidth_arg(raw: &str) -> Result<u64, String> {
    s3drive_utils::parse_bandwidth(raw).map_err(|error| error.to_string())
}

/// `s3drive pool member ...`.
#[derive(Debug, Subcommand)]
pub enum MemberCommand {
    /// Describe one more member. Validates always, writes with --write-config.
    Add(Box<MemberArgs>),
    /// Change what the document says about a member that is already there.
    Update(Box<UpdateArgs>),
    /// Drop a member from the document. Refused while it still holds pieces.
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
    /// Moves every piece off the member, verifies it, and stops at `verifying`:
    /// `detach` is the step that lets it go.
    Drain(DrainArgs),
    /// Let an emptied, verified member go.
    ///
    /// Refused while the member still holds pieces (exit 23).
    Detach(DetachArgs),
}

/// `s3drive pool member drain <pool> <id>`.
#[derive(Debug, Args)]
pub struct DrainArgs {
    /// Pool the member belongs to.
    pub pool: String,
    /// Member to empty.
    pub id: String,
    /// Byte budget for this run.
    #[arg(long, value_name = "BYTES", value_parser = size_arg)]
    pub max_bytes: Option<u64>,
    /// Operation budget for this run.
    #[arg(long, value_name = "N")]
    pub max_moves: Option<usize>,
    /// Byte-rate cap for this run.
    #[arg(long, value_name = "RATE", value_parser = bandwidth_arg)]
    pub max_bandwidth: Option<u64>,
    /// Simultaneous piece operations for this run.
    #[arg(long, value_name = "N")]
    pub max_concurrency: Option<usize>,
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

/// `s3drive pool catalog ...`.
#[derive(Debug, Subcommand)]
pub enum CatalogCommand {
    /// Write the chunk catalog snapshot envelope to a local file.
    Snapshot {
        /// Pool whose catalog is read.
        name: String,
        /// Where the envelope goes; defaults to `snapshot-<seq>.json` next to
        /// the catalog.
        #[arg(long, value_name = "PATH")]
        out: Option<PathBuf>,
    },
    /// Rebuild a chunk catalog file from the signed snapshot and records on the
    /// control member. Writes a fresh file only; an existing catalog is
    /// replaced only with `--force`.
    Restore {
        /// Pool the catalog belongs to.
        name: String,
        /// A snapshot envelope file on this machine. The chunk restore rebuilds
        /// from the control plane; a local envelope is not a restore source.
        #[arg(long, value_name = "PATH", conflicts_with = "from_bucket")]
        from: Option<PathBuf>,
        /// Read the signed snapshot and the records past it from the control
        /// area in the bucket. This is the default when `--from` is not given.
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

/// `s3drive pool create`: the pool, its first member and its chunk policy.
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
    /// Member that holds the control area (the lock and the chunk control
    /// plane); defaults to the member described here.
    #[arg(long, value_name = "ID")]
    pub control_member: Option<String>,
    /// Chunk size profile: 4MiB, 8MiB, 16MiB (default), 32MiB or 64MiB.
    #[arg(long, value_name = "SIZE")]
    pub chunk_size: Option<String>,
    /// Default protection: single (default), mirror-2 or ec-4-2.
    #[arg(long, value_name = "MODE", default_value = "single")]
    pub protection: String,
    /// Content dedup inside this pool: off (default) or pool.
    #[arg(long, value_name = "MODE", default_value = "off")]
    pub dedup: String,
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
    /// `managed` (default) or `import`.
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
    /// `If-None-Match` on a put: `confirmed`, `unavailable`, or `unknown`
    /// (default). `pool member probe` measures it; this is the operator's
    /// statement.
    #[arg(long, value_name = "STATE", default_value = "unknown")]
    pub conditional_writes: String,
    /// What this endpoint was confirmed to do with `If-Match` on a delete:
    /// `confirmed`, `unavailable`, or `unknown` (default). A separate axis
    /// from conditional writes; an explicit `confirmed` is an operator opt-in.
    #[arg(long, value_name = "STATE", default_value = "unknown")]
    pub conditional_delete: String,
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
    /// `managed` or `import`.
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
    /// The conditional-delete answer: `confirmed`, `unavailable` or `unknown`.
    #[arg(long, value_name = "STATE")]
    pub conditional_delete: Option<String>,
}

/// `s3drive pool member probe`: measure one member, or every member.
#[derive(Debug, Args)]
pub struct ProbeArgs {
    /// Pool to work on.
    pub pool: String,
    /// Member to measure; every member of the document is measured otherwise.
    pub id: Option<String>,
    /// Also run the write-side checks (a checksum round-trip, a two-part
    /// multipart upload and a conditional delete): uploads and deletes about
    /// 10 MiB under the member's prefix. Without it `conditional_delete` stays
    /// unknown and the document keeps whatever answer it already carries.
    #[arg(long)]
    pub write: bool,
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
    fn create_takes_a_member_and_the_chunk_flags() {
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
            "--chunk-size",
            "32MiB",
            "--protection",
            "mirror-2",
            "--dedup",
            "pool",
            "--conditional-delete",
            "confirmed",
        ]);
        match command {
            PoolCommand::Create(args) => {
                assert_eq!(args.name, "prod");
                assert_eq!(args.drive_letter, "S:", "the documented default");
                assert_eq!(args.consistency, "exclusive");
                assert!(args.control_member.is_none());
                assert_eq!(args.chunk_size.as_deref(), Some("32MiB"));
                assert_eq!(args.protection, "mirror-2");
                assert_eq!(args.dedup, "pool");
                assert_eq!(args.member.id, "aws");
                assert_eq!(args.member.capacity_limit.as_deref(), Some("500GB"));
                assert_eq!(args.member.weight, 1);
                assert_eq!(args.member.conditional_delete, "confirmed");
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
                assert_eq!(args.member.conditional_delete, "unknown");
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

    #[test]
    fn member_probe_asks_for_writes_opt_in() {
        match pool(&["member", "probe", "prod"]) {
            PoolCommand::Member(MemberCommand::Probe(args)) => {
                assert_eq!(args.pool, "prod");
                assert!(args.id.is_none());
                assert!(!args.write, "write-side checks are opt-in");
            }
            other => panic!("expected probe, got {other:?}"),
        }
        match pool(&["member", "probe", "prod", "aws", "--write"]) {
            PoolCommand::Member(MemberCommand::Probe(args)) => {
                assert_eq!(args.id.as_deref(), Some("aws"));
                assert!(args.write);
            }
            other => panic!("expected probe, got {other:?}"),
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

    /// There is no second command tree under `pool`: `chunks` is not a verb.
    #[test]
    fn there_is_no_pool_chunks_subtree() {
        let error = Cli::try_parse_from(["s3drive", "pool", "chunks", "status"]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidSubcommand);
        assert_eq!(error.exit_code(), 2);
    }

    /// `head` and `manifest` take `<name?> <KEY>`: the pool name is optional
    /// when the document holds one pool.
    #[test]
    fn head_and_manifest_take_an_optional_pool_name() {
        match pool(&["head", "s3drive/data/a"]) {
            PoolCommand::Head(args) => {
                assert_eq!(args.name_and_key(), (None, "s3drive/data/a"));
                assert!(!args.json);
            }
            other => panic!("expected head, got {other:?}"),
        }
        match pool(&["head", "prod", "s3drive/data/a", "--json"]) {
            PoolCommand::Head(args) => {
                assert_eq!(args.name_and_key(), (Some("prod"), "s3drive/data/a"));
                assert!(args.json);
            }
            other => panic!("expected head, got {other:?}"),
        }
        assert_eq!(
            Cli::try_parse_from(["s3drive", "pool", "head"])
                .unwrap_err()
                .kind(),
            ErrorKind::MissingRequiredArgument
        );
        match pool(&[
            "manifest",
            "prod",
            "s3drive/data/a",
            "--generation",
            "2",
            "--json",
        ]) {
            PoolCommand::Manifest(args) => {
                assert_eq!(args.name_and_key(), (Some("prod"), "s3drive/data/a"));
                assert_eq!(args.generation, Some(2));
                assert!(args.json);
            }
            other => panic!("expected manifest, got {other:?}"),
        }
        match pool(&["manifest", "s3drive/data/a"]) {
            PoolCommand::Manifest(args) => {
                assert_eq!(args.name_and_key(), (None, "s3drive/data/a"));
                assert_eq!(args.generation, None, "current generation by default");
            }
            other => panic!("expected manifest, got {other:?}"),
        }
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
        match pool(&[
            "rebalance",
            "prod",
            "--dry-run",
            "--max-moves",
            "5",
            "--max-bandwidth",
            "50MB/s",
            "--max-concurrency",
            "2",
        ]) {
            PoolCommand::Rebalance(args) => {
                assert_eq!(args.name, "prod");
                assert!(args.dry_run);
                assert!(!args.resume);
                assert_eq!(args.max_moves, Some(5));
                assert_eq!(args.max_bandwidth, Some(50_000_000));
                assert_eq!(args.max_concurrency, Some(2));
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
        match pool(&[
            "repair",
            "prod",
            "--chunk",
            "ab",
            "--json",
            "--max-bandwidth",
            "1MiB/s",
        ]) {
            PoolCommand::Repair(args) => {
                assert!(!args.dry_run);
                assert_eq!(args.chunk.as_deref(), Some("ab"));
                assert!(args.json);
                assert_eq!(args.max_bandwidth, Some(1024 * 1024));
            }
            other => panic!("expected repair, got {other:?}"),
        }
        match pool(&["verify", "prod", "--member", "r2", "--deep", "--json"]) {
            PoolCommand::Verify(args) => {
                assert_eq!(args.member.as_deref(), Some("r2"));
                assert!(args.json);
                assert!(args.deep);
                assert_eq!(args.sample, None);
                assert_eq!(args.chunk, None);
            }
            other => panic!("expected verify, got {other:?}"),
        }
        assert!(matches!(
            pool(&["verify", "prod", "--sample", "10", "--chunk", "abcd"]),
            PoolCommand::Verify(VerifyArgs {
                sample: Some(10),
                ..
            })
        ));
        match pool(&[
            "gc",
            "prod",
            "--dry-run",
            "--grace",
            "48",
            "--max-bytes",
            "1GiB",
        ]) {
            PoolCommand::Gc(args) => {
                assert!(args.dry_run);
                assert_eq!(args.grace, Some(48));
                assert_eq!(args.max_bytes, Some(1 << 30));
                assert!(!args.json);
            }
            other => panic!("expected gc, got {other:?}"),
        }
        match pool(&[
            "snapshot", "create", "prod", "--name", "before", "--file", "a", "--file", "b",
        ]) {
            PoolCommand::Snapshot(SnapshotCommand::Create(args)) => {
                assert_eq!(args.pool, "prod");
                assert_eq!(args.name.as_deref(), Some("before"));
                assert_eq!(args.file, vec!["a".to_owned(), "b".to_owned()]);
            }
            other => panic!("expected snapshot create, got {other:?}"),
        }
        match pool(&["snapshot", "show", "prod", "before", "--json"]) {
            PoolCommand::Snapshot(SnapshotCommand::Show(args)) => {
                assert_eq!(args.pool, "prod");
                assert_eq!(args.id, "before");
                assert!(args.json);
            }
            other => panic!("expected snapshot show, got {other:?}"),
        }
        assert!(matches!(
            pool(&["snapshot", "list", "prod"]),
            PoolCommand::Snapshot(SnapshotCommand::List(_))
        ));
        assert!(matches!(
            pool(&["snapshot", "delete", "prod", "before"]),
            PoolCommand::Snapshot(SnapshotCommand::Delete(_))
        ));
        match pool(&[
            "migrate",
            "prod",
            "--dry-run",
            "--max-bytes",
            "10MiB",
            "--resume",
        ]) {
            PoolCommand::Migrate(args) => {
                assert_eq!(args.name, "prod");
                assert!(args.dry_run && args.resume);
                assert_eq!(args.max_bytes, Some(10 << 20));
            }
            other => panic!("expected migrate, got {other:?}"),
        }
        match pool(&[
            "import",
            "prod",
            "r2",
            "--prefix",
            "media/",
            "--remove-source",
            "--dry-run",
            "--json",
        ]) {
            PoolCommand::Import(args) => {
                assert_eq!(args.pool, "prod");
                assert_eq!(args.member, "r2");
                assert_eq!(args.prefix.as_deref(), Some("media/"));
                assert!(args.remove_source && args.dry_run && args.json);
            }
            other => panic!("expected import, got {other:?}"),
        }
        assert!(matches!(
            pool(&[
                "member",
                "drain",
                "prod",
                "aws",
                "--max-moves",
                "2",
                "--max-bandwidth",
                "5MB/s"
            ]),
            PoolCommand::Member(MemberCommand::Drain(DrainArgs {
                max_moves: Some(2),
                max_bandwidth: Some(5_000_000),
                ..
            }))
        ));
        match pool(&["rebuild-index", "prod"]) {
            PoolCommand::RebuildIndex(args) => assert_eq!(args.name, "prod"),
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
    fn a_mistyped_bandwidth_rate_is_a_usage_error() {
        let error_rate = Cli::try_parse_from([
            "s3drive",
            "pool",
            "rebalance",
            "prod",
            "--max-bandwidth",
            "fast",
        ])
        .unwrap_err();
        assert_eq!(error_rate.kind(), ErrorKind::ValueValidation);
        assert_eq!(error_rate.exit_code(), 2);
        let zero = Cli::try_parse_from(["s3drive", "pool", "gc", "prod", "--max-bytes", "lots"])
            .unwrap_err();
        assert_eq!(zero.kind(), ErrorKind::ValueValidation);
    }

    #[test]
    fn the_tree_is_internally_consistent() {
        Cli::command().debug_assert();
    }
}
