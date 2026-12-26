//! `s3drive pool`: the pool document and the pool catalog, from the command line.
//!
//! Two halves, one command tree.
//!
//! The **document** half (`create`, `member add|update|remove|probe`) edits the
//! `[pool]` region of the operator's configuration file surgically: the region
//! is re-rendered from the parsed table, everything around it keeps its bytes,
//! the file is copied to `.bak` first and the new text lands by rename. Nothing
//! is written before the result reads back as a valid document with only the
//! pool changed -- see the `document` module.
//!
//! The **read** half (`status`, `members`, `capacity`, `analytics`,
//! `catalog snapshot|restore`) opens the pool catalog the way a mount does and
//! prints what it holds. Every number that leaves here carries where it came
//! from: `Total` is a claim the mode states, `Used` is the larger of our ledger
//! and the provider's figure, `Free` is our admission budget, and a figure that
//! does not exist prints as words and never as a zero.
//!
//! The **store** half (`rebalance`, `repair`, `verify`, `import`,
//! `member drain|detach`) talks to the members: it moves bytes, asks buckets what
//! they hold, and drives the member lifecycle to `detached`.
//!
//! Nothing in here needs a mount. Each verb takes a [`Context`] (the document
//! path, the data directory, the clock) and returns its own report string, so
//! every report is unit-testable against a fixture document and a fixture
//! catalog.
//!
//! The verbs that need the store are assembled over a real one (`store::Store`)
//! through the same door a mount uses (`engine::pool::open`): the catalog, one
//! adapter per member, the live capacity view and the federated store are built
//! once, and the verb adds only its mover context. One seam (`store::Adapters`)
//! lets a test replace the member adapters with a fake fleet.

mod capacity;
mod catalog;
mod command;
mod document;
#[cfg(test)]
mod edit_tests;
mod error;
#[cfg(test)]
mod fixtures;
mod gc;
mod head;
mod manifest;
mod member;
mod members;
mod migrate;
mod rebalance;
mod repair;
mod restore;
mod snapshot;
mod status;
mod store;
#[cfg(test)]
mod tests;
mod verify;

pub use command::{CatalogCommand, MemberCommand, PoolCommand};
pub use error::PoolError;
pub use head::HeadReport;
pub use manifest::ManifestSummary;
pub use status::STATUS_SCHEMA;

pub(crate) use crate::engine::pool::{Adapters, Providers};

impl CliError {
    /// An integrity refusal (exit 25): a manifest, digest or piece disagrees
    /// with what the catalog recorded.
    pub(crate) fn integrity(text: impl Into<String>) -> Self {
        Self::Pool(PoolError::Integrity(text.into()))
    }
}

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use s3drive_config::{Config, PoolConfig};

use crate::error::{CliError, Outcome};

/// What one verb did: the text to print and the code to leave with.
#[derive(Debug, Clone)]
pub(crate) struct Report {
    pub text: String,
    pub outcome: Outcome,
}

impl Report {
    /// A report that leaves with 0.
    pub(crate) fn done(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            outcome: Outcome::DONE,
        }
    }
}

/// Everything a `pool` verb needs from the machine, handed in rather than read.
///
/// `now_ms` is an argument for the same reason it is in the crates: a report
/// that reads its own clock cannot be tested against a fixture.
pub struct Context {
    /// The configuration document the verb reads and (sometimes) writes.
    pub config_path: PathBuf,
    /// `%ProgramData%\S3Drive`: where `pools/<name>/catalog.db` and
    /// `credentials/<member>.dpapi` live.
    pub data_dir: PathBuf,
    /// Milliseconds since the unix epoch.
    pub now_ms: u64,
}

impl Context {
    /// The machine-wide context: the document the service reads and the data
    /// directory it writes.
    pub fn machine(config_path: PathBuf) -> Self {
        Self {
            config_path,
            data_dir: crate::paths::data_dir(),
            now_ms: now_ms(),
        }
    }

    /// The pool catalog file, `pools/<name>/catalog.db` under the data
    /// directory.
    pub fn catalog_path(&self, pool: &str) -> PathBuf {
        self.data_dir.join("pools").join(pool).join("catalog.db")
    }
}

/// The runtime the store verbs run on.
///
/// One current-thread runtime per command, the way every other short-lived
/// command in this binary does it: the verbs await member calls and the mover's
/// blocking catalog work, and nothing outlives the command. A current-thread
/// runtime is enough — the caterpillar of `spawn_blocking` calls the store makes
/// gets a blocking pool either way.
///
/// # Errors
///
/// the runtime could not start.
#[allow(dead_code)]
pub(crate) fn runtime() -> Result<tokio::runtime::Runtime, CliError> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| CliError::message(format!("the local runtime could not start: {error}")))
}

/// The clock, in the one spelling the catalog takes.
pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Run one `pool` verb: print its report and answer with its exit code.
pub fn run(context: &Context, command: PoolCommand) -> Result<Outcome, CliError> {
    let report = run_report(context, command)?;
    crate::print_flushed(&report.text);
    Ok(report.outcome)
}

/// The same, without printing: what the tests read.
pub(crate) fn run_report(context: &Context, command: PoolCommand) -> Result<Report, CliError> {
    run_report_with(context, command, &Providers)
}

/// The same, over member adapters the caller supplies.
///
/// Production passes [`Providers`]; a test passes a fake fleet, which is the
/// only way to exercise a member that lost a piece without a network.
pub(crate) fn run_report_with(
    context: &Context,
    command: PoolCommand,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    match command {
        PoolCommand::Create(args) => member::create(context, &args),
        PoolCommand::Migrate(args) => migrate::run(context, &args, adapters),
        PoolCommand::Status {
            name,
            json,
            verbose,
        } => status::run(context, name.as_deref(), json, verbose),
        PoolCommand::Members { name, json } => members::list(context, name.as_deref(), json),
        PoolCommand::Capacity {
            name,
            refresh,
            json,
        } => capacity::run(context, name.as_deref(), refresh, json),
        PoolCommand::Analytics { .. } => pending("analytics"),
        PoolCommand::Member(command) => member::run(context, command, adapters),
        PoolCommand::Rebalance(args) => rebalance::run(context, &args, adapters),
        PoolCommand::Repair(args) => repair::run(context, &args, adapters),
        PoolCommand::Verify(args) => verify::run(context, &args, adapters),
        PoolCommand::Gc(args) => gc::run(context, &args, adapters),
        PoolCommand::Snapshot(_) => pending("snapshot"),
        PoolCommand::Head(args) => head::run(context, &args, adapters),
        PoolCommand::Manifest(args) => manifest::run(context, &args, adapters),
        PoolCommand::Catalog(command) => snapshot::run(context, command, adapters),
        PoolCommand::Import(_) => pending("import"),
        PoolCommand::RebuildIndex(_) => pending("rebuild-index"),
    }
}

/// A verb whose store half still talks the removed whole-object model.
///
/// It is refused with the chunk-refusal code (exit 26) and says what it did
/// not do: a silent success or a quiet fall back to the old path would be a
/// lie about what the pool holds.
pub(crate) fn pending(verb: &str) -> Result<Report, CliError> {
    Err(CliError::Pool(PoolError::ChunkRefusal(format!(
        "`s3drive pool {verb}` has not been converted to the chunk storage model yet; it is \
         refused instead of running the removed whole-object path, and nothing was changed"
    ))))
}

/// The assembly a `pool` verb opens: the same door the mount goes through, with
/// the verb's exit codes on each refusal.
pub(crate) fn open_assembly(
    context: &Context,
    document: &PoolConfig,
    config: &Config,
    adapters: &dyn Adapters,
) -> Result<crate::engine::pool::Assembly, CliError> {
    let layout = crate::engine::Layout::under(context.data_dir.clone());
    crate::engine::pool::open(
        &document.name,
        document,
        config,
        &layout,
        context.now_ms,
        adapters,
    )
    .map_err(|error| match error {
        crate::engine::pool::AssemblyError::Document(text) => {
            CliError::Pool(PoolError::Document(text))
        }
        crate::engine::pool::AssemblyError::Refused(text) => {
            CliError::Pool(PoolError::ChunkRefusal(text))
        }
        crate::engine::pool::AssemblyError::Unavailable(text) => CliError::message(text),
    })
}

/// Load the document. Missing and unreadable are the two errors a person can
/// act on, and they are the ones this returns.
///
/// A document that does not parse or does not validate is exit 20 for a `pool`
/// verb: "the pool document is invalid, and the message names the
/// key" is the only code the product has for a document a pool lives in, and the
/// config layer's own wording already names the key.
pub(crate) fn load_document(context: &Context) -> Result<Config, CliError> {
    let path = &context.config_path;
    if !path.is_file() {
        return Err(CliError::ConfigMissing { path: path.clone() });
    }
    Config::load(path).map_err(|error| CliError::Pool(PoolError::Document(error.to_string())))
}

/// The pool the verb acts on: the one the document holds, and only that name.
pub(crate) fn pool_of(
    config: &Config,
    context: &Context,
    name: Option<&str>,
) -> Result<PoolConfig, CliError> {
    let Some(pool) = config.pool.clone() else {
        return Err(CliError::message(format!(
            "{} has no [pool] table; `s3drive pool create <name> ...` writes one",
            context.config_path.display()
        )));
    };
    if let Some(name) = name
        && name != pool.name
    {
        return Err(CliError::message(format!(
            "{} holds the pool {:?}, not {name:?}; a document holds one pool",
            context.config_path.display(),
            pool.name
        )));
    }
    Ok(pool)
}

/// Load the document and answer with its pool.
pub(crate) fn pool_of_document(
    context: &Context,
    name: Option<&str>,
) -> Result<PoolConfig, CliError> {
    let config = load_document(context)?;
    pool_of(&config, context, name)
}

/// One report as JSON, on one line-ending and with the trailing newline every
/// other `--json` surface prints.
pub(crate) fn json<T: serde::Serialize>(value: &T) -> Result<String, CliError> {
    let mut text = serde_json::to_string_pretty(value)
        .map_err(|error| CliError::message(error.to_string()))?;
    text.push('\n');
    Ok(text)
}

/// An age in milliseconds, as a person reads it.
pub(crate) fn age_ms(age: Option<u64>) -> String {
    age.map_or_else(
        || "not recorded".to_owned(),
        |ms| format!("{} ago", crate::engine_state::human_age(ms / 1_000)),
    )
}

/// A byte figure as a person reads it.
pub(crate) fn bytes_of(value: Option<u64>) -> String {
    value.map_or_else(|| "not stated".to_owned(), crate::cache::human_bytes)
}

/// How old a stored figure is, in words. A figure with no timestamp is a figure
/// whose age nobody recorded, which is what the line says.
pub(crate) fn age_of(at_ms: Option<u64>, now_ms: u64) -> String {
    match at_ms {
        Some(at) => format!(
            "{} ago",
            crate::engine_state::human_age(seconds_between(at, now_ms))
        ),
        None => "age not recorded".to_owned(),
    }
}

fn seconds_between(at_ms: u64, now_ms: u64) -> u64 {
    now_ms.saturating_sub(at_ms) / 1_000
}

/// A path as the screen shows it.
pub(crate) fn shown(path: &Path) -> String {
    path.display().to_string()
}
