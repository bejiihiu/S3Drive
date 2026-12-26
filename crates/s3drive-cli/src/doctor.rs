//! `s3drive doctor` -- the pre-flight check before someone blames the mount.
//!
//! Every probe is injected so the checks can be exercised without a network,
//! a real drive map or an admin token. The one thing doctor does on its own is
//! read the config document, because that is the document it is reporting on.
//!
//! On the endpoint check: it opens a TCP connection to the endpoint's host and
//! port with a timeout. A full `HEAD` would need an HTTP client and a TLS
//! stack in the CLI crate, i.e. the provider's dependency tree in a `--help`
//! program; reachability is what this check can honestly answer today.
//!
//! The engine checks are the state probes from [`crate::engine_state`], each
//! turned into one line: pending journal operations, staged bytes nobody has
//! touched in a day, staging files that lost bytes, a degraded block cache, and
//! conflicts waiting for a decision. A warning means "this mount is telling you
//! something"; a failure means something is damaged or unreadable, and that is
//! the only thing that makes the command exit 1.
//!
//! The pool checks answer the same question for a storage pool on the chunk
//! model, in `pool`: the document and the local catalog are the whole input
//! (the one bucket question, old `.s3drive/journal/` records, goes through an
//! injected probe). They cover the schema this build reads (v2 fails naming
//! `pool migrate`), the control member's sealed key and confirmed conditional
//! writes, the declared domains against the protection, open chunk
//! transactions/piece intents, GC candidates past grace, `indexed_used` against
//! the piece rows, the local ref chain, and legacy journal records (harmless,
//! warned).

use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::{Duration, Instant};

use s3drive_config::{Config, MountConfig, PoolConfig};

use crate::engine_state::{self, MountState, STALE_STAGING};

mod pool;

pub(crate) use pool::probe_legacy_journal;

/// What the injected legacy-journal probe found (or why it could not ask).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyJournalProbe {
    /// Whether the control member's bucket was actually listed.
    pub checked: bool,
    /// Old `.s3drive/journal/` records are there; only meaningful when checked.
    pub present: bool,
    /// One phrase for the report: what was listed, or why it was not.
    pub detail: String,
}

impl LegacyJournalProbe {
    /// The probe could not ask; the report says "not checked" and why.
    pub fn unchecked(detail: impl Into<String>) -> Self {
        Self {
            checked: false,
            present: false,
            detail: detail.into(),
        }
    }

    /// The probe listed the prefix and knows whether anything is there.
    pub fn checked(present: bool, detail: impl Into<String>) -> Self {
        Self {
            checked: true,
            present,
            detail: detail.into(),
        }
    }
}

/// How serious one finding is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    /// Nothing to do.
    Pass,
    /// Worth knowing, the mount still works.
    Warn,
    /// Something is damaged or unreadable.
    Fail,
}

/// One line of the report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Check {
    pub name: String,
    pub detail: String,
    pub level: Level,
}

impl Check {
    fn pass(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            detail: detail.into(),
            level: Level::Pass,
        }
    }

    fn warn(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            detail: detail.into(),
            level: Level::Warn,
        }
    }

    fn fail(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            detail: detail.into(),
            level: Level::Fail,
        }
    }
}

/// What a connectivity probe found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndpointProbe {
    pub ok: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    pub checks: Vec<Check>,
}

impl Report {
    pub fn failures(&self) -> usize {
        self.checks
            .iter()
            .filter(|check| check.level == Level::Fail)
            .count()
    }

    pub fn warnings(&self) -> usize {
        self.checks
            .iter()
            .filter(|check| check.level == Level::Warn)
            .count()
    }

    /// Nothing failed. Warnings do not fail a run: a staged file waiting for
    /// its upload is normal on a machine somebody just used.
    pub fn all_ok(&self) -> bool {
        self.failures() == 0
    }

    pub fn render(&self) -> String {
        let mut out = String::new();
        for check in &self.checks {
            let mark = match check.level {
                Level::Pass => "ok  ",
                Level::Warn => "warn",
                Level::Fail => "FAIL",
            };
            out.push_str(&format!("{mark} {}: {}\n", check.name, check.detail));
        }
        out.push_str(&format!(
            "{} checks, {} failed, {} warnings\n",
            self.checks.len(),
            self.failures(),
            self.warnings()
        ));
        out
    }
}

/// The probes doctor needs from the outside world.
pub struct Probes<'a> {
    /// `true` when this drive letter is not taken on this machine.
    pub drive_letter_free: &'a dyn Fn(&str) -> bool,
    /// Reach out to an endpoint and say what happened.
    pub probe_endpoint: &'a dyn Fn(&str) -> EndpointProbe,
    /// What one mount left on disk, read without opening an engine. The third
    /// argument is the machine-wide cache directory from the document.
    pub engine_state: &'a dyn Fn(&str, &MountConfig, &Path) -> MountState,
    /// `%ProgramData%\S3Drive`, where `pools/<pool>/catalog.db` lives. The pool
    /// checks read that file directly: it is local, so nothing has to be
    /// injected to keep a test off the network.
    pub data_dir: &'a Path,
    /// Milliseconds since the unix epoch, for the ages of journal rows and GC
    /// candidates.
    pub now_ms: u64,
    /// Whether the control member's bucket still holds old `.s3drive/journal/`
    /// records. Injected because the check is the one pool question that needs
    /// the network; production lists one page with a timeout.
    pub legacy_journal: &'a dyn Fn(&Config, &PoolConfig, &Path) -> LegacyJournalProbe,
}

pub fn run(config_path: &Path, probes: &Probes<'_>) -> Report {
    let mut checks = Vec::new();
    checks.push(Check::pass("version", env!("CARGO_PKG_VERSION")));

    let config = match Config::load(config_path) {
        Ok(config) => {
            checks.push(Check::pass(
                "config",
                format!("{} ({} mounts)", config_path.display(), config.mounts.len()),
            ));
            Some(config)
        }
        Err(error) => {
            checks.push(Check::fail(
                "config",
                format!("{}: {error}", config_path.display()),
            ));
            None
        }
    };

    let Some(config) = config else {
        return Report { checks };
    };

    for (name, mount) in &config.mounts {
        let letter = mount.normalized_drive_letter();
        let free = (probes.drive_letter_free)(&letter);
        let check = if free {
            Check::pass(format!("drive letter {letter} ({name})"), "free")
        } else {
            Check::fail(
                format!("drive letter {letter} ({name})"),
                "already in use on this machine",
            )
        };
        checks.push(check);
    }

    for (name, mount) in &config.mounts {
        checks.push(capabilities_check(name, mount));
    }

    for (name, mount) in &config.mounts {
        let probe = (probes.probe_endpoint)(&mount.endpoint);
        let detail = format!("{}: {}", mount.endpoint, probe.detail);
        let label = format!("endpoint ({name})");
        checks.push(if probe.ok {
            Check::pass(label, detail)
        } else {
            Check::fail(label, detail)
        });
    }

    for (name, mount) in &config.mounts {
        let state = (probes.engine_state)(name, mount, &config.cache.directory);
        checks.extend(engine_checks(name, &state));
    }

    if let Some(pool) = &config.pool {
        let legacy = (probes.legacy_journal)(&config, pool, probes.data_dir);
        checks.extend(pool::checks(pool, probes.data_dir, probes.now_ms, &legacy));
    }

    Report { checks }
}

/// Does the document say what this endpoint supports? Everything about a commit
/// depends on that answer: an unproven profile refuses every conditional write,
/// which is how a volume ends up mounted and unable to save.
///
/// A warning, not a failure: a read-only volume is a legitimate setup (an
/// archive bucket, a drive somebody only reads), and doctor cannot tell that
/// from an install nobody finished. The line names the command that settles it.
fn capabilities_check(name: &str, mount: &MountConfig) -> Check {
    let label = format!("capabilities ({name})");
    let profile = &mount.capabilities;
    if !profile.is_unproven() {
        // a guarded delete is its own axis: garbage collection, piece moves and
        // releasing an exclusive lock all send If-Match on DeleteObject
        if mount.consistency != s3drive_config::ConsistencyMode::Readonly
            && profile.conditional_delete != s3drive_config::CapabilityState::Confirmed
        {
            return Check::warn(
                label,
                format!(
                    "conditional writes {}: a commit can be guarded, but conditional delete is {}: \
                     guarded deletes (garbage collection, piece moves, releasing an exclusive lock) \
                     are refused on this endpoint. Run `s3drive probe --mount {name} --write` to \
                     measure the delete condition, or set `capabilities.conditional_delete = \
                     \"confirmed\"` there once it is proven",
                    profile.conditional_writes.as_str(),
                    profile.conditional_delete.as_str(),
                ),
            );
        }
        return Check::pass(
            label,
            format!(
                "conditional writes {}: a commit can be guarded",
                profile.conditional_writes.as_str()
            ),
        );
    }
    if mount.consistency == s3drive_config::ConsistencyMode::Readonly {
        return Check::pass(label, "no profile, and the mount is read-only anyway");
    }
    if mount.unconditional_commits {
        return Check::pass(
            label,
            "no profile, but unconditional_commits = true: saves go out unguarded",
        );
    }
    Check::warn(
        label,
        format!(
            "no profile: the volume will mount and refuse to write. Run `s3drive probe --mount \
             {name} --write` to measure the endpoint, or set `unconditional_commits = true` to \
             accept last-writer-wins"
        ),
    )
}

/// The five state probes, as PASS/WARN/FAIL lines.
fn engine_checks(name: &str, state: &MountState) -> Vec<Check> {
    vec![
        journal_check(name, state),
        staging_age_check(name, state),
        staging_integrity_check(name, state),
        cache_check(name, state),
        conflict_check(name, state),
    ]
}

fn journal_check(name: &str, state: &MountState) -> Check {
    let label = format!("journal ({name})");
    if let Some(problem) = &state.index.problem {
        return Check::fail(
            label,
            format!("{} is unreadable: {problem}", state.index.path),
        );
    }
    if !state.index.present {
        return Check::pass(label, "no index yet, this mount has never run");
    }
    let journal = &state.journal;
    if let Some(problem) = &journal.problem {
        return Check::fail(label, format!("the journal cannot be read: {problem}"));
    }
    if journal.open == 0 {
        return Check::pass(label, "no open operations");
    }
    let mut detail = format!(
        "{} open ({} pending, {} staged, {} uploading, {} committed)",
        journal.open, journal.pending, journal.staged, journal.uploading, journal.committed
    );
    if let Some(age) = journal.oldest_age_seconds {
        detail.push_str(&format!(", oldest {}", engine_state::human_age(age)));
    }
    if state.recovery.retried > 0 {
        detail.push_str(&format!(
            "; a recovery pass has retried {} of them, and none finished",
            state.recovery.retried
        ));
    }
    Check::warn(label, detail)
}

fn staging_age_check(name: &str, state: &MountState) -> Check {
    let label = format!("staging age ({name})");
    let staging = &state.staging;
    if staging.problem.is_some() {
        // the integrity check owns the message
        return Check::pass(label, "registry unreadable, see the integrity check");
    }
    if staging.dirty_files == 0 {
        return Check::pass(label, "nothing staged");
    }
    let oldest = staging.oldest_dirty_age_seconds.unwrap_or(0);
    let detail = format!(
        "{} dirty files hold {} (oldest {})",
        staging.dirty_files,
        crate::cache::human_bytes(staging.dirty_bytes),
        engine_state::human_age(oldest)
    );
    if Duration::from_secs(oldest) >= STALE_STAGING {
        Check::warn(
            label,
            format!(
                "{detail}: nobody has touched these in over {}",
                engine_state::human_age(STALE_STAGING.as_secs())
            ),
        )
    } else {
        Check::pass(label, detail)
    }
}

fn staging_integrity_check(name: &str, state: &MountState) -> Check {
    let label = format!("staging integrity ({name})");
    let staging = &state.staging;
    if let Some(problem) = &staging.problem {
        return Check::fail(label, format!("the registry cannot be read: {problem}"));
    }
    if staging.corrupt == 0 {
        return Check::pass(label, "every registered staging file matches its row");
    }
    Check::fail(
        label,
        format!(
            "{} staging files lost bytes: {}",
            staging.corrupt,
            staging.corrupt_examples.join("; ")
        ),
    )
}

fn cache_check(name: &str, state: &MountState) -> Check {
    let label = format!("block cache ({name})");
    let cache = &state.cache;
    if let Some(problem) = &cache.problem {
        return Check::warn(
            label,
            format!(
                "degraded, the block directory is unusable ({problem}); reads run from \
                 L1 and the network and nothing read-through is persisted"
            ),
        );
    }
    if !cache.present {
        return Check::pass(label, "no block cache yet");
    }
    let detail = format!(
        "{} blocks, {}",
        cache.entries,
        crate::cache::human_bytes(cache.total_bytes)
    );
    if cache.malformed_entries > 0 || cache.orphan_data_files > 0 {
        return Check::warn(
            label,
            format!(
                "{detail}; {} malformed entries and {} orphaned data files need a look",
                cache.malformed_entries, cache.orphan_data_files
            ),
        );
    }
    Check::pass(label, detail)
}

fn conflict_check(name: &str, state: &MountState) -> Check {
    let label = format!("conflicts ({name})");
    let conflicts = &state.conflicts;
    if let Some(problem) = &conflicts.problem {
        return Check::fail(
            label,
            format!("{} cannot be read: {problem}", conflicts.area),
        );
    }
    if conflicts.open == 0 && conflicts.corrupt == 0 {
        return Check::pass(label, "no open conflicts");
    }
    if conflicts.open == 0 {
        return Check::warn(
            label,
            format!("{} conflict records are unreadable", conflicts.corrupt),
        );
    }
    let mut detail = format!("{} waiting for a decision", conflicts.open);
    if let Some(age) = conflicts.oldest_open_age_seconds {
        detail.push_str(&format!(", oldest {}", engine_state::human_age(age)));
    }
    detail.push_str(&format!("; the copies are in {}", conflicts.area));
    Check::warn(label, detail)
}

/// Default drive-letter probe: a drive root that resolves is a letter in use.
pub fn drive_letter_in_use(letter: &str) -> bool {
    Path::new(&format!("{letter}\\")).exists()
}

/// Default endpoint probe: TCP connect with a timeout.
pub fn probe_endpoint(endpoint: &str, timeout: Duration) -> EndpointProbe {
    let Some((host, port)) = host_port(endpoint) else {
        return EndpointProbe {
            ok: false,
            detail: "could not read a host and port out of the endpoint".to_owned(),
        };
    };
    let addresses = match (host.as_str(), port).to_socket_addrs() {
        Ok(addresses) => addresses.collect::<Vec<_>>(),
        Err(error) => {
            return EndpointProbe {
                ok: false,
                detail: format!("could not resolve {host}: {error}"),
            };
        }
    };
    if addresses.is_empty() {
        return EndpointProbe {
            ok: false,
            detail: format!("{host} did not resolve to any address"),
        };
    }
    let mut last_error = None;
    for address in addresses {
        let started = Instant::now();
        match TcpStream::connect_timeout(&address, timeout) {
            Ok(_) => {
                return EndpointProbe {
                    ok: true,
                    detail: format!(
                        "{host}:{port} reachable in {} ms",
                        started.elapsed().as_millis()
                    ),
                };
            }
            Err(error) => last_error = Some(error),
        }
    }
    EndpointProbe {
        ok: false,
        detail: match last_error {
            Some(error) => format!("{host}:{port} did not answer within {timeout:?}: {error}"),
            None => format!("{host}:{port} did not answer"),
        },
    }
}

/// Host and port out of an endpoint URL, with the scheme's default port when
/// none is written. Bracket-less IPv6 literals are not supported -- the config
/// validator does not accept them either.
pub fn host_port(endpoint: &str) -> Option<(String, u16)> {
    let (rest, default_port) = endpoint
        .strip_prefix("https://")
        .map(|rest| (rest, 443))
        .or_else(|| endpoint.strip_prefix("http://").map(|rest| (rest, 80)))?;
    let authority = rest.split(['/', '?', '#']).next()?;
    if authority.is_empty() {
        return None;
    }
    match authority.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() => Some((host.to_owned(), port.parse().ok()?)),
        Some(_) => None,
        None => Some((authority.to_owned(), default_port)),
    }
}

#[cfg(test)]
mod tests;
