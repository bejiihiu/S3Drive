//! `s3drive status` -- one screen that answers "is this machine set up, is the
//! thing running, and what did the engine leave unfinished".
//!
//! The first three lines are the probes this command always had: the
//! configuration document, the service, the cache directory. The `engine`
//! block is what a mount leaves on disk -- journal, staging, conflicts, cache
//! shard -- read without opening an engine (see [`crate::engine_state`]). The
//! `pool` block is the other half of the same question when the document
//! describes a storage pool: the members, the ledger's four numbers with their
//! source, the journal and the copies an object is short of, all read from the
//! pool catalog without a mount (see [`pool`]).
//! Everything a probe cannot learn is printed as unknown rather than guessed
//! at, and every failure of the engine block is reported in place: only an
//! invalid configuration document or an unusable name argument makes `status`
//! itself fail, with exit 1.

use std::path::Path;
use std::time::SystemTime;

use s3drive_cache::inspect_cache_dir;
use s3drive_config::Config;
use s3drive_service::{ServiceManager, ServiceStatus};
use serde::Serialize;

use crate::cache::{human_bytes, resolve_root};
use crate::config;
use crate::engine::Layout;
use crate::engine_state::{self, STATUS_SCHEMA};
use crate::error::CliError;
use crate::presence::Presence;

pub mod pool;

/// The whole document `status --json` prints.
#[derive(Debug, Clone, Serialize)]
pub struct StatusReport {
    /// Version of this schema.
    pub schema: u32,
    /// The configuration document.
    pub config: ConfigLine,
    /// The service as the SCM reports it.
    pub service: ServiceLine,
    /// The machine-wide cache root, before the per-mount shards.
    pub cache: CacheLine,
    /// One block per mount, sorted by name.
    pub engine: Vec<engine_state::MountState>,
    /// The pool the document describes, when it describes one.
    pub pool: Option<pool::PoolBlock>,
}

/// How the configuration document read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigState {
    /// Read and valid.
    Ok,
    /// Not created on this machine yet.
    Missing,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConfigLine {
    pub path: String,
    pub state: ConfigState,
    pub problem: Option<String>,
    pub mounts: Vec<MountLine>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MountLine {
    pub name: String,
    pub endpoint: String,
    pub bucket: String,
    pub drive_letter: String,
    /// Whether the mount is live in this session: `up`, `not mounted` or
    /// `broken`. The same three answers `s3drive mounts` prints.
    pub presence: String,
    /// Whether `mount --all` starts it.
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ServiceLine {
    /// One of `running`, `stopped`, `start_pending`, `stop_pending`, `paused`,
    /// `not_installed`, `unknown`.
    pub state: String,
    pub problem: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CacheLine {
    pub root: String,
    pub present: bool,
    pub entries: usize,
    pub total_bytes: u64,
    pub problem: Option<String>,
}

/// Build the report. Fails on an invalid configuration document and on a name
/// no mount (and no pool) answers to; everything else is reported inline.
///
/// `data_dir` is where `pools/<pool>/catalog.db` lives -- the pool block reads it
/// there, the same file a mount would open. `now_ms` is an argument because the
/// age of a provider figure is part of the report and a test cannot wait for a
/// clock.
///
/// # Errors
///
/// [`CliError::Config`] when the document exists and does not parse,
/// [`CliError::Message`] for an unknown mount name.
pub fn collect(
    config_path: &Path,
    layout: &Layout,
    data_dir: &Path,
    service: &ServiceManager,
    only: Option<&str>,
    now_ms: u64,
) -> Result<StatusReport, CliError> {
    let config = match config::load(config_path) {
        Ok(config) => config,
        Err(CliError::ConfigMissing { .. }) => {
            return Ok(StatusReport {
                schema: STATUS_SCHEMA,
                config: ConfigLine {
                    path: config_path.display().to_string(),
                    state: ConfigState::Missing,
                    problem: None,
                    mounts: Vec::new(),
                },
                service: service_line(service),
                cache: cache_line(&resolve_root(None, None)),
                engine: Vec::new(),
                pool: None,
            });
        }
        Err(error) => return Err(error),
    };

    let names = mount_names(&config, only)?;
    Ok(StatusReport {
        schema: STATUS_SCHEMA,
        config: config_line(config_path, &config),
        service: service_line(service),
        cache: cache_line(&resolve_root(None, Some(&config.cache.directory))),
        engine: engine_states(&config, layout, &names),
        pool: pool_block(&config, data_dir, only, now_ms),
    })
}

/// The text screen.
///
/// # Errors
///
/// as [`collect`].
pub fn report(
    config_path: &Path,
    layout: &Layout,
    data_dir: &Path,
    service: &ServiceManager,
    only: Option<&str>,
    now_ms: u64,
) -> Result<String, CliError> {
    Ok(render(&collect(
        config_path,
        layout,
        data_dir,
        service,
        only,
        now_ms,
    )?))
}

/// The same report as JSON, on one stable schema.
///
/// # Errors
///
/// as [`collect`], plus a serialization failure (which would be a bug).
pub fn report_json(
    config_path: &Path,
    layout: &Layout,
    data_dir: &Path,
    service: &ServiceManager,
    only: Option<&str>,
    now_ms: u64,
) -> Result<String, CliError> {
    let report = collect(config_path, layout, data_dir, service, only, now_ms)?;
    let mut text = serde_json::to_string_pretty(&report)
        .map_err(|error| CliError::message(error.to_string()))?;
    text.push('\n');
    Ok(text)
}

/// Which mounts the screen shows, and whether the name was one at all. A name
/// the pool answers to shows the pool block and no mount, which is why this
/// answers with an empty list rather than an error.
fn mount_names(config: &Config, only: Option<&str>) -> Result<Vec<String>, CliError> {
    let Some(name) = only else {
        return Ok(config.mounts.keys().cloned().collect());
    };
    if config.mounts.contains_key(name) {
        return Ok(vec![name.to_owned()]);
    }
    if config.pool.as_ref().is_some_and(|pool| pool.name == name) {
        return Ok(Vec::new());
    }
    let configured: Vec<&str> = config.mounts.keys().map(String::as_str).collect();
    let mounts = if configured.is_empty() {
        "none".to_owned()
    } else {
        configured.join(", ")
    };
    Err(CliError::message(match &config.pool {
        Some(pool) => format!(
            "no mount named {name:?} and the pool is not called that either; configured mounts: \
             {mounts}; the pool is {:?}",
            pool.name
        ),
        None => format!("no mount named {name:?}; configured: {mounts}"),
    }))
}

/// The pool block, when the document has a pool and the name asked for it.
/// Reading a pool catalog costs a pass over the live objects, so a `status` for
/// one mount by name does not do it.
fn pool_block(
    config: &Config,
    data_dir: &Path,
    only: Option<&str>,
    now_ms: u64,
) -> Option<pool::PoolBlock> {
    let pool = config.pool.as_ref()?;
    if only.is_some_and(|name| name != pool.name) {
        return None;
    }
    let facts = pool::facts::read(pool, data_dir, now_ms);
    Some(pool::block(pool, &facts, now_ms))
}

fn engine_states(
    config: &Config,
    layout: &Layout,
    names: &[String],
) -> Vec<engine_state::MountState> {
    let cache_root = resolve_root(None, Some(&config.cache.directory));
    let now = SystemTime::now();
    let mut states = Vec::with_capacity(names.len());
    for name in names {
        if let Some(mount) = config.mounts.get(name) {
            states.push(engine_state::collect(name, mount, layout, &cache_root, now));
        }
    }
    states
}

fn config_line(config_path: &Path, config: &Config) -> ConfigLine {
    ConfigLine {
        path: config_path.display().to_string(),
        state: ConfigState::Ok,
        problem: None,
        mounts: config
            .mounts
            .iter()
            .map(|(name, mount)| {
                let drive_letter = mount.normalized_drive_letter();
                MountLine {
                    name: name.clone(),
                    endpoint: mount.endpoint.clone(),
                    bucket: mount.bucket.clone(),
                    presence: Presence::of(name, &drive_letter).as_str().to_owned(),
                    enabled: mount.enabled,
                    drive_letter,
                }
            })
            .collect(),
    }
}

fn service_line(service: &ServiceManager) -> ServiceLine {
    match service.status() {
        Ok(status) => ServiceLine {
            state: slug(&status),
            problem: None,
        },
        Err(error) => ServiceLine {
            state: "unknown".to_owned(),
            problem: Some(error.to_string()),
        },
    }
}

fn slug(status: &ServiceStatus) -> String {
    match status {
        ServiceStatus::NotInstalled => "not_installed",
        ServiceStatus::Stopped => "stopped",
        ServiceStatus::StartPending => "start_pending",
        ServiceStatus::StopPending => "stop_pending",
        ServiceStatus::Running => "running",
        ServiceStatus::Paused => "paused",
        ServiceStatus::Other(_) => "other",
    }
    .to_owned()
}

fn cache_line(root: &Path) -> CacheLine {
    let mut line = CacheLine {
        root: root.display().to_string(),
        present: false,
        entries: 0,
        total_bytes: 0,
        problem: None,
    };
    match inspect_cache_dir(root) {
        Ok(report) => {
            line.present = report.exists;
            line.entries = report.entries;
            line.total_bytes = report.total_bytes;
        }
        Err(error) => line.problem = Some(error.to_string()),
    }
    line
}

/// The text screen, line by line. Each mount gets its own engine block.
pub fn render(report: &StatusReport) -> String {
    let mut out = String::new();
    match report.config.state {
        ConfigState::Missing => out.push_str(&format!(
            "config:   {} (not created yet)\n",
            report.config.path
        )),
        ConfigState::Ok => {
            out.push_str(&format!(
                "config:   {} ({} mounts{})\n",
                report.config.path,
                report.config.mounts.len(),
                if report.pool.is_some() {
                    " and the pool"
                } else {
                    ""
                }
            ));
            for mount in &report.config.mounts {
                out.push_str(&format!(
                    "          {name}: {endpoint} -> {letter} ({presence}{disabled})\n",
                    name = mount.name,
                    endpoint = mount.endpoint,
                    letter = mount.drive_letter,
                    presence = mount.presence,
                    disabled = if mount.enabled {
                        String::new()
                    } else {
                        ", disabled".to_owned()
                    }
                ));
            }
        }
    }

    match &report.service.problem {
        Some(problem) => out.push_str(&format!("service:  unknown ({problem})\n")),
        None => out.push_str(&format!(
            "service:  {}\n",
            report.service.state.replace('_', " ")
        )),
    }

    out.push_str(&format!("cache:    {}\n", cache_text(&report.cache)));

    if let Some(pool) = &report.pool {
        out.push_str(&pool::render(pool));
    }

    for state in &report.engine {
        out.push_str(&format!("engine:   {}\n", state.mount));
        out.push_str(&format!("          index:     {}\n", index_text(state)));
        out.push_str(&format!("          journal:   {}\n", journal_text(state)));
        out.push_str(&format!("          staging:   {}\n", staging_text(state)));
        out.push_str(&format!("          conflicts: {}\n", conflict_text(state)));
        out.push_str(&format!("          cache:     {}\n", shard_text(state)));
        out.push_str(&format!("          recovery:  {}\n", recovery_text(state)));
    }
    out
}

fn cache_text(line: &CacheLine) -> String {
    if let Some(problem) = &line.problem {
        return format!("{} (unknown: {problem})", line.root);
    }
    if !line.present {
        return format!("{} (empty)", line.root);
    }
    format!(
        "{} ({} blocks, {})",
        line.root,
        line.entries,
        human_bytes(line.total_bytes)
    )
}

fn index_text(state: &engine_state::MountState) -> String {
    if let Some(problem) = &state.index.problem {
        return format!("{} (unreadable: {problem})", state.index.path);
    }
    if !state.index.present {
        return format!("{} (not created yet)", state.index.path);
    }
    match state.index.entries {
        Some(entries) => format!("{} ({entries} entries)", state.index.path),
        None => state.index.path.clone(),
    }
}

fn journal_text(state: &engine_state::MountState) -> String {
    let journal = &state.journal;
    if let Some(problem) = &journal.problem {
        return format!("unknown ({problem})");
    }
    if !state.index.present {
        return "no journal (this mount has never run)".to_owned();
    }
    if journal.open == 0 {
        return "no open operations".to_owned();
    }
    let mut parts = vec![format!("{} open", journal.open)];
    let by_state = [
        (journal.pending, "pending"),
        (journal.staged, "staged"),
        (journal.uploading, "uploading"),
        (journal.committed, "committed"),
    ]
    .into_iter()
    .filter(|(count, _)| *count > 0)
    .map(|(count, name)| format!("{count} {name}"))
    .collect::<Vec<_>>();
    if !by_state.is_empty() {
        parts.push(by_state.join(", "));
    }
    if let Some(age) = journal.oldest_age_seconds {
        parts.push(format!("oldest {}", engine_state::human_age(age)));
    }
    parts.join(", ")
}

fn staging_text(state: &engine_state::MountState) -> String {
    let staging = &state.staging;
    if let Some(problem) = &staging.problem {
        return format!("unknown ({problem})");
    }
    let mut parts = Vec::new();
    if staging.dirty_files > 0 {
        parts.push(format!(
            "{} dirty {}, {}",
            staging.dirty_files,
            plural(staging.dirty_files, "file", "files"),
            human_bytes(staging.dirty_bytes)
        ));
    }
    if staging.pinned_files > 0 {
        parts.push(format!("{} pinned", staging.pinned_files));
    }
    if let Some(age) = staging.oldest_dirty_age_seconds {
        parts.push(format!("oldest {}", engine_state::human_age(age)));
    }
    if staging.corrupt > 0 {
        parts.push(format!(
            "{} corrupt ({})",
            staging.corrupt,
            staging.corrupt_examples.join("; ")
        ));
    }
    if parts.is_empty() {
        return "nothing staged".to_owned();
    }
    parts.join(", ")
}

fn conflict_text(state: &engine_state::MountState) -> String {
    let conflicts = &state.conflicts;
    if let Some(problem) = &conflicts.problem {
        return format!("unknown ({problem})");
    }
    let mut parts = Vec::new();
    if conflicts.open > 0 {
        parts.push(format!("{} open", conflicts.open));
        if let Some(age) = conflicts.oldest_open_age_seconds {
            parts.push(format!("oldest {}", engine_state::human_age(age)));
        }
    } else {
        parts.push("no open conflicts".to_owned());
    }
    if conflicts.total > conflicts.open {
        parts.push(format!("{} decided", conflicts.total - conflicts.open));
    }
    if conflicts.corrupt > 0 {
        parts.push(format!("{} unreadable", conflicts.corrupt));
    }
    parts.join(", ")
}

fn shard_text(state: &engine_state::MountState) -> String {
    let cache = &state.cache;
    if let Some(problem) = &cache.problem {
        return format!(
            "degraded ({problem}): reads run from L1 and the network, \
             nothing read-through is persisted"
        );
    }
    if !cache.present {
        return "no block cache yet".to_owned();
    }
    let mut text = format!(
        "disk layer ok ({} blocks, {})",
        cache.entries,
        human_bytes(cache.total_bytes)
    );
    if cache.dirty_entries > 0 || cache.pinned_entries > 0 {
        text.push_str(&format!(
            ", {} dirty, {} pinned ({})",
            cache.dirty_entries,
            cache.pinned_entries,
            human_bytes(cache.pinned_bytes)
        ));
    }
    if cache.malformed_entries > 0 || cache.orphan_data_files > 0 {
        text.push_str(&format!(
            ", {} malformed, {} orphaned data files",
            cache.malformed_entries, cache.orphan_data_files
        ));
    }
    text
}

fn recovery_text(state: &engine_state::MountState) -> String {
    let recovery = &state.recovery;
    if !state.index.present || recovery.retried == 0 {
        return "no recovery pass recorded".to_owned();
    }
    let mut text = format!(
        "{} {} retried by a pass",
        recovery.retried,
        plural(recovery.retried, "operation", "operations")
    );
    if recovery.max_retries > 1 {
        text.push_str(&format!(" (up to {} passes)", recovery.max_retries));
    }
    if let Some(age) = recovery.newest_retry_age_seconds {
        text.push_str(&format!(", last {}", engine_state::human_age(age)));
    }
    text
}

fn plural<'a>(count: usize, one: &'a str, many: &'a str) -> &'a str {
    if count == 1 { one } else { many }
}

#[cfg(test)]
mod tests;
