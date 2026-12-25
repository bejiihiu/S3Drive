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
//! The pool checks answer the same question for a storage pool, and they never
//! touch a bucket: the document and the catalog file are the whole input. They
//! are the invariants a mount relies on -- the schema this build reads, a
//! registry row per declared member, a ledger that agrees with its locations, a
//! journal nobody left behind, claims that did not outlive their TTL, a write
//! path that is guarded on every member that can take one, a watermark that is
//! not behind the catalog, and a control member that can still record.

use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::{Duration, Instant};

use s3drive_config::{Config, MountConfig, PoolConfig};

use crate::cache::human_bytes;
use crate::engine_state::{self, MountState, STALE_STAGING};
use crate::status::pool::{self, facts::Facts};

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
    /// Milliseconds since the unix epoch, for the ages of journal rows, claims
    /// and provider figures.
    pub now_ms: u64,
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
        let facts = pool::facts::read(pool, probes.data_dir, probes.now_ms);
        checks.extend(pool_checks(pool, &facts));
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

/// The pool's invariants, as PASS/WARN/FAIL lines.
///
/// Nothing here touches a bucket: the document and the local catalog are the
/// whole input, which is what makes these checks usable on the machine whose
/// provider is down -- the one where somebody actually runs `doctor`. A failure
/// is a broken invariant (an unreadable catalog, a member the catalog never
/// registered, a ledger that disagrees with its own rows); a warning is work
/// that was left behind or a promise that cannot be kept, which a running mount
/// still settles.
fn pool_checks(pool: &PoolConfig, facts: &Facts) -> Vec<Check> {
    vec![
        pool_catalog_check(pool, facts),
        pool_registry_check(pool, facts),
        pool_ledger_check(pool, facts),
        pool_journal_check(pool, facts),
        pool_reservation_check(pool, facts),
        pool_capabilities_check(pool, facts),
        pool_watermark_check(pool, facts),
        pool_control_check(pool, facts),
        pool_copies_check(pool, facts),
    ]
}

fn pool_catalog_check(pool: &PoolConfig, facts: &Facts) -> Check {
    let label = format!("pool catalog ({})", pool.name);
    if let Some(problem) = &facts.problem {
        return Check::fail(label, problem.clone());
    }
    if !facts.present {
        return Check::pass(
            label,
            format!(
                "{} (not created yet: this machine has never mounted the pool)",
                facts.path.display()
            ),
        );
    }
    Check::pass(
        label,
        format!(
            "{} (schema {}, seq {}, {} live {})",
            facts.path.display(),
            facts.schema.unwrap_or(0),
            facts.seq,
            facts.live_objects(),
            if facts.live_objects() == 1 {
                "object"
            } else {
                "objects"
            }
        ),
    )
}

/// The registry is the `members` table, and the document is the set it has to
/// hold. A declared member without a row is not a cosmetic problem: `locations`
/// points at that table, so the first copy that member takes is refused.
fn pool_registry_check(pool: &PoolConfig, facts: &Facts) -> Check {
    let label = format!("pool registry ({})", pool.name);
    if !facts.measured {
        return Check::pass(
            label,
            "no catalog yet, so there is nothing for the document to be out of sync with",
        );
    }
    let missing: Vec<&str> = pool
        .members
        .iter()
        .filter(|member| facts.member(&member.id).is_none())
        .map(|member| member.id.as_str())
        .collect();
    if !missing.is_empty() {
        return Check::fail(
            label,
            format!(
                "the catalog has no row for {}; a mount registers the document's members, so the \
                 next copy on such a member is refused (mount the pool once)",
                missing.join(", ")
            ),
        );
    }
    let extra: Vec<&str> = facts
        .members
        .iter()
        .filter(|row| !pool.members.iter().any(|member| member.id == row.id))
        .map(|row| row.id.as_str())
        .collect();
    if !extra.is_empty() {
        return Check::warn(
            label,
            format!(
                "every member of the document has a row, and the catalog still holds {}: {} (they \
                 keep counting in Used and take nothing new until they are drained and detached)",
                if extra.len() == 1 {
                    "a member the document dropped"
                } else {
                    "members the document dropped"
                },
                extra.join(", ")
            ),
        );
    }
    Check::pass(
        label,
        format!(
            "every {} of the document has a row",
            if pool.members.len() == 1 {
                "member".to_owned()
            } else {
                format!("{} members", pool.members.len())
            }
        ),
    )
}

/// The ledger against its own rows: what `PoolCatalog::reconcile` answers, over
/// the same two tables and with the same rule.
fn pool_ledger_check(pool: &PoolConfig, facts: &Facts) -> Check {
    let label = format!("pool ledger ({})", pool.name);
    if !facts.measured {
        return Check::pass(label, "no ledger to reconcile yet");
    }
    let drifted: Vec<&pool::facts::Drift> = facts
        .drift
        .iter()
        .filter(|row| row.stored != row.derived)
        .collect();
    if drifted.is_empty() {
        return Check::pass(
            label,
            "every member's indexed_used is the number its location rows add up to",
        );
    }
    let details: Vec<String> = drifted
        .iter()
        .map(|row| {
            let drift = row.drift();
            format!(
                "{} stores {} where its rows add up to {} (drift {}{})",
                row.member,
                human_bytes(row.stored),
                human_bytes(row.derived),
                if drift < 0 { "-" } else { "" },
                human_bytes(drift.unsigned_abs())
            )
        })
        .collect();
    Check::fail(
        label,
        format!(
            "{}; the ledger is what admission and Free are computed from, so this is a write path \
             that forgot its hook, not a rounding difference",
            details.join("; ")
        ),
    )
}

/// Intents nobody touched for longer than the grace a recovery pass assumes. A
/// live writer is never accused: the age is the only evidence doctor has.
fn pool_journal_check(pool: &PoolConfig, facts: &Facts) -> Check {
    let label = format!("pool journal ({})", pool.name);
    if !facts.measured {
        return Check::pass(label, "no journal yet, this pool has never run");
    }
    if facts.stale_intents.is_empty() {
        return Check::pass(
            label,
            format!(
                "{} open, none older than {}",
                facts.journal_open,
                engine_state::human_age(pool::facts::INTENT_GRACE_MS / 1_000)
            ),
        );
    }
    let oldest = facts
        .stale_intents
        .iter()
        .min_by_key(|row| row.touched_at_ms)
        .map(|row| (row.seq, row.op.as_str().to_owned()));
    let mut detail = format!(
        "{} of {} open {} older than {}",
        facts.stale_intents.len(),
        facts.journal_open,
        if facts.stale_intents.len() == 1 {
            "intent is"
        } else {
            "intents are"
        },
        engine_state::human_age(pool::facts::INTENT_GRACE_MS / 1_000)
    );
    if let Some((seq, op)) = oldest {
        detail.push_str(&format!(" (oldest seq {seq}, {op})"));
    }
    detail
        .push_str("; a mount's recovery pass settles them, and until it does the claim stays held");
    Check::warn(label, detail)
}

/// Claims past the ledger's own TTL. They hold `Free` down until the sweep takes
/// them, which is a number that shrinks for a reason nobody can see.
fn pool_reservation_check(pool: &PoolConfig, facts: &Facts) -> Check {
    let label = format!("pool reservations ({})", pool.name);
    if !facts.measured {
        return Check::pass(label, "no claims to look at yet");
    }
    if facts.expired_reservations.is_empty() {
        return Check::pass(label, "no claim is past its TTL");
    }
    let bytes: u64 = facts.expired_reservations.iter().map(|row| row.bytes).sum();
    Check::warn(
        label,
        format!(
            "{} claim(s) older than the TTL still hold {} on {} member(s); the mount's sweep \
             releases them, and until then Free is smaller than it should be",
            facts.expired_reservations.len(),
            human_bytes(bytes),
            facts
                .expired_reservations
                .iter()
                .map(|row| row.member_id.as_str())
                .collect::<std::collections::BTreeSet<_>>()
                .len()
        ),
    )
}

/// Every member that may take a new object must be able to guard the write.
/// A member without a confirmed profile is not an error -- it can hold imported
/// objects and serve reads -- but the pool will place nothing on it, and the line
/// names it and the command that settles it.
fn pool_capabilities_check(pool: &PoolConfig, facts: &Facts) -> Check {
    let label = format!("pool capabilities ({})", pool.name);
    let mut unguarded = Vec::new();
    for member in &pool.members {
        let write_eligible = match facts.member(&member.id) {
            // no registry row yet: the document is all there is to judge by
            None => true,
            Some(row) => {
                matches!(
                    member_health(&row.health),
                    Some(health) if health.accepts_placement()
                ) && matches!(
                    member_lifecycle(&row.lifecycle),
                    Some(lifecycle) if lifecycle.accepts_placements()
                )
            }
        };
        if write_eligible && member.capabilities.conditional_writes.as_str() != "confirmed" {
            unguarded.push(format!(
                "{} ({})",
                member.id,
                member.capabilities.conditional_writes.as_str()
            ));
        }
    }
    if unguarded.is_empty() {
        return Check::pass(
            label,
            "every write-eligible member is conditional_writes = confirmed",
        );
    }
    Check::warn(
        label,
        format!(
            "{} cannot guard a write, so the pool places nothing there (it can still hold imported \
             objects and serve reads); measure the endpoint with `s3drive pool member probe {} <id>` \
             or set conditional_writes = \"confirmed\" once it is proven",
            unguarded.join(", "),
            pool.name
        ),
    )
}

/// The watermark in `pool_state` against the commits the journal holds. A
/// watermark behind its own journal means a snapshot (or a restore) believes the
/// catalog is older than it is.
fn pool_watermark_check(pool: &PoolConfig, facts: &Facts) -> Check {
    let label = format!("pool watermark ({})", pool.name);
    if !facts.measured {
        return Check::pass(label, "no catalog, so no watermark to compare");
    }
    if facts.committed_high > facts.seq {
        return Check::warn(
            label,
            format!(
                "the watermark is seq {} and the journal holds committed rows up to {}: the catalog \
                 is behind itself, so a snapshot taken now would carry a stale tail",
                facts.seq, facts.committed_high
            ),
        );
    }
    Check::pass(
        label,
        format!(
            "seq {} is at or ahead of every committed journal row ({})",
            facts.seq, facts.committed_high
        ),
    )
}

/// The member that holds the control area -- the lock and the off-machine
/// recovery records. A catalog row it does not have is a broken invariant; a
/// member that is merely offline is a state the pool reports, not a failure.
fn pool_control_check(pool: &PoolConfig, facts: &Facts) -> Check {
    let label = format!("pool control member ({})", pool.name);
    let control = pool.metadata.member.as_str();
    if !pool.members.iter().any(|member| member.id == control) {
        return Check::fail(
            label,
            format!("{control} is not one of the pool's members in the document"),
        );
    }
    if !facts.measured {
        return Check::pass(
            label,
            format!("no catalog yet; the document names {control}"),
        );
    }
    let Some(row) = facts.member(control) else {
        return Check::fail(
            label,
            format!("the catalog has no row for {control}, so it cannot hold the control area"),
        );
    };
    let health = member_health(&row.health);
    let lifecycle = member_lifecycle(&row.lifecycle);
    let writes = matches!(health, Some(health) if health.accepts_placement())
        && matches!(lifecycle, Some(lifecycle) if lifecycle.accepts_placements());
    if !writes {
        return Check::warn(
            label,
            format!(
                "{control} is {}/{}: the control area (the exclusive lock and the recovery records) \
                 cannot be written while it stays that way",
                row.health, row.lifecycle
            ),
        );
    }
    Check::pass(label, format!("{control} is registered and write-capable"))
}

/// Objects holding fewer copies than their write promised. `degraded` is a state
/// the pool reports, so this is a warning with the command that repairs it.
fn pool_copies_check(pool: &PoolConfig, facts: &Facts) -> Check {
    let label = format!("pool copies ({})", pool.name);
    if !facts.measured {
        return Check::pass(label, "no catalog, nothing to count");
    }
    let mut report = s3drive_replication::UnderReplicationReport::new();
    for (object, locations) in &facts.objects {
        let _ = report.record(object, locations);
    }
    if report.objects == 0 {
        return Check::pass(label, "every object holds the copies its write promised");
    }
    let mut missing = Vec::new();
    for (member, bytes) in &report.members_missing {
        missing.push(format!("{} lost {}", member.as_str(), human_bytes(*bytes)));
    }
    let mut detail = format!(
        "{} {} fewer copies than promised ({})",
        report.objects,
        if report.objects == 1 {
            "object holds"
        } else {
            "objects hold"
        },
        human_bytes(report.bytes)
    );
    if !missing.is_empty() {
        detail.push_str(&format!(": {}", missing.join(", ")));
    }
    detail.push_str(&format!(
        "; `s3drive pool repair {}` is the command that grows them back",
        pool.name
    ));
    Check::warn(label, detail)
}

/// The catalog's spelling of a health state, in the pool crate's words. An
/// unknown spelling is not a guess: the caller treats it as "not observed".
fn member_health(raw: &str) -> Option<s3drive_pool::MemberHealth> {
    match raw {
        "healthy" => Some(s3drive_pool::MemberHealth::Healthy),
        "degraded" => Some(s3drive_pool::MemberHealth::Degraded),
        "offline" => Some(s3drive_pool::MemberHealth::Offline),
        "read_only" | "readonly" => Some(s3drive_pool::MemberHealth::ReadOnly),
        "full" => Some(s3drive_pool::MemberHealth::Full),
        _ => None,
    }
}

fn member_lifecycle(raw: &str) -> Option<s3drive_pool::MemberLifecycle> {
    match raw {
        "attached" => Some(s3drive_pool::MemberLifecycle::Attached),
        "draining" => Some(s3drive_pool::MemberLifecycle::Draining),
        "migrating" => Some(s3drive_pool::MemberLifecycle::Migrating),
        "verifying" => Some(s3drive_pool::MemberLifecycle::Verifying),
        "detached" => Some(s3drive_pool::MemberLifecycle::Detached),
        _ => None,
    }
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
