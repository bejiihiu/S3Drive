//! The `pool` block of `s3drive status`: a pool has its own truth, and this is
//! where an operator sees it without mounting anything.
//!
//! `s3drive pool status` is the same screen without the mounts; this block is
//! what `s3drive status` prints for the volume the document calls a pool, and it
//! follows the same three rules the rest of the product does:
//!
//! - every figure carries where it came from: `Total` is the claim the mode
//!   states, `Used` is the larger of our ledger and the provider's figure, `Free`
//!   is our admission budget, and a provider number is a *report with an age*;
//! - a number that does not exist prints as words, never as a zero -- "not
//!   stated", "not measured", "no provider figure" are answers, and `0 B` is a
//!   measurement nobody took;
//! - `degraded` is a state with its reasons beside it, not a log line.
//!
//! The four numbers come from [`s3drive_capacity`]'s own arithmetic, the copy
//! counts from [`s3drive_replication::UnderReplicationReport`], so the screen and
//! the mount cannot disagree about `Free` or about what "a copy is present"
//! means. The document is the source for what the pool *claims*; the catalog is
//! the source for what it *measured*.

pub mod facts;

mod members;
mod text;
pub use self::text::render;

#[cfg(test)]
pub(crate) mod fixtures;
#[cfg(test)]
mod tests;

use s3drive_capacity::{CapacityPolicy, Confidence, PoolLimits};
use s3drive_config::PoolConfig;
use s3drive_pool::CapacityMode;
use s3drive_replication::UnderReplicationReport;
use serde::Serialize;

use self::facts::{Facts, INTENT_GRACE_MS};
use self::members::{member_lines, provider_figure, totals};
use crate::cache::human_bytes;
use crate::engine_state::human_age;

/// The `degraded` state's own words, so a reader never has to parse a detail.
const HEALTHY: &str = "healthy";
const DEGRADED: &str = "degraded";
const UNMEASURED: &str = "not measured";

/// One figure, and the sentence that says where it came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Figure {
    /// bytes.
    pub bytes: u64,
    /// `indexed`, `provider`, `reservations + unfinished multipart parts`, the
    /// mode's claim, or the formula -- whichever produced this number.
    pub source: String,
}

impl Figure {
    fn new(bytes: u64, source: impl Into<String>) -> Self {
        Self {
            bytes,
            source: source.into(),
        }
    }
}

/// A provider's own figure, with the age that keeps it honest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ProviderFigure {
    /// bytes, as the provider counts them.
    pub value: u64,
    /// the catalog's spelling of where it came from, or who reported.
    pub source: String,
    /// when the oldest of the figures behind this one was read.
    pub at_ms: Option<u64>,
    /// how old it is now; `None` when nobody recorded when.
    pub age_ms: Option<u64>,
}

/// The catalog file, as it was read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CatalogLine {
    pub path: String,
    pub present: bool,
    /// every number in this block is a measurement.
    pub measured: bool,
    /// `PRAGMA user_version` as the file carries it.
    pub schema: Option<u32>,
    /// the schema this build reads.
    pub schema_expected: u32,
    /// the pool the file says it belongs to.
    pub pool: Option<String>,
    /// the last committed journal seq, which is also the snapshot watermark.
    pub seq: Option<u64>,
    /// live objects.
    pub live_objects: Option<u64>,
    /// why the file could not be read, when it is there and unusable.
    pub problem: Option<String>,
}

/// The four numbers and the labellers that keep them honest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CapacityBlock {
    /// `quota`, `provider` or `virtual`.
    pub mode: String,
    /// `configured`, `provider_reported` or `virtual`: where `Total` came from.
    pub source: String,
    /// the same, in a sentence.
    pub source_detail: String,
    /// when the reading `source` rests on was taken; `None` for a claim.
    pub source_at_ms: Option<u64>,
    /// how old that reading is; `None` for a claim.
    pub source_age_ms: Option<u64>,
    /// what the mode says the pool may hold.
    pub total: Option<Figure>,
    /// the larger of our ledger and the provider's figure, per member.
    pub used: Option<Figure>,
    /// reservations plus unfinished multipart parts.
    pub reserved: Option<Figure>,
    /// what the pool will still admit.
    pub free: Option<Figure>,
    /// the providers' figures, only when every member reported one.
    pub provider: Option<ProviderFigure>,
    /// the least trustworthy member's confidence.
    pub confidence: String,
    /// why the pool states no total at all, when it refuses one.
    pub refusal: Option<String>,
    /// members that state no `capacity_limit` in quota mode.
    pub members_without_limit: Vec<String>,
}

/// One member row, in the document's order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MemberLine {
    pub id: String,
    /// whether the document still describes it.
    pub documented: bool,
    /// health the catalog recorded.
    pub health: Option<String>,
    /// lifecycle the catalog recorded.
    pub lifecycle: Option<String>,
    /// the limit the document declares; `None` is "no limit", not zero.
    pub limit: Option<u64>,
    /// what our ledger says this pool put there.
    pub indexed_used: Option<u64>,
    /// the used side the pool enforces.
    pub used: Option<Figure>,
    /// reservations plus unfinished multipart parts.
    pub reserved: Option<Figure>,
    /// the provider's figure, with its age.
    pub provider: Option<ProviderFigure>,
    /// what may still be written here.
    pub free: Option<u64>,
    /// may a new object land here.
    pub write_eligible: bool,
    /// the document's claim about conditional writes.
    pub conditional_writes: String,
}

/// The journal, as far as a report can see it without settling anything.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JournalLine {
    /// rows that are not committed or abandoned.
    pub open: u64,
    /// rows in the file.
    pub rows: u64,
    /// the highest committed seq (the snapshot watermark).
    pub seq: u64,
    /// intents nobody touched for longer than the grace window.
    pub stale: u64,
    /// the oldest open intent's age, when there is one.
    pub oldest_open_age_ms: Option<u64>,
}

/// How much of the pool is below the copy count it promised.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReplicationLine {
    /// objects holding fewer copies than their write recorded.
    pub objects: u64,
    /// those objects' logical bytes.
    pub bytes: u64,
    /// per member, the bytes of the copies it lost.
    pub members_missing: Vec<MissingOut>,
}

/// One member that has to grow back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MissingOut {
    pub member: String,
    pub bytes: u64,
}

/// The whole block `status --json` prints under `pool`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PoolBlock {
    pub name: String,
    pub drive_letter: String,
    /// `quota`, `provider` or `virtual`.
    pub mode: String,
    /// `exclusive`, `readonly` or `optimistic`.
    pub consistency: String,
    /// whether `mount --all` starts it.
    pub enabled: bool,
    /// the member that holds the control area.
    pub control_member: String,
    /// the copy count the document asks for by default.
    pub copies: u8,
    /// `healthy`, `degraded` or `not measured`.
    pub state: String,
    /// why the state is not `healthy`, one reason per line.
    pub reasons: Vec<String>,
    pub catalog: CatalogLine,
    pub capacity: CapacityBlock,
    pub members: Vec<MemberLine>,
    pub journal: JournalLine,
    pub replication: ReplicationLine,
}

/// Build the block from the document and the catalog.
pub fn block(pool: &PoolConfig, facts: &Facts, now_ms: u64) -> PoolBlock {
    let limits = limits(pool);
    let members = member_lines(pool, facts, &limits, now_ms);
    // nothing measured, nothing claimed: a ledger nobody read would print `0 B`
    // for used and free, which is a measurement nobody took
    let totals = facts.measured.then(|| totals(pool, &members, now_ms));

    let (used, reserved, free, provider, confidence, refusal) = match &totals {
        None => (
            None,
            None,
            None,
            None,
            Confidence::Unknown.as_str().to_owned(),
            None,
        ),
        Some(Err(error)) => (
            None,
            None,
            None,
            None,
            Confidence::Unknown.as_str().to_owned(),
            Some(error.to_string()),
        ),
        Some(Ok(totals)) => (
            Some(Figure::new(
                totals.used,
                if totals.reported_usage.is_some() {
                    "the larger of our ledger and the provider's figure, per member"
                } else {
                    "our ledger: no complete set of provider figures, so nothing was reported"
                },
            )),
            Some(Figure::new(
                totals.reserved,
                "reservations + unfinished multipart parts",
            )),
            Some(Figure::new(totals.free, free_formula())),
            provider_figure(pool, &members, totals, now_ms),
            totals.confidence.as_str().to_owned(),
            None,
        ),
    };

    let measured = facts.measured;
    let total = if measured {
        totals
            .as_ref()
            .and_then(|totals| totals.as_ref().ok())
            .and_then(|totals| totals.total)
            .map(|bytes| Figure::new(bytes, claim_of(pool.capacity.mode)))
    } else {
        // the document's claim is still printed; it says so on the line
        static_claim(pool).map(|bytes| Figure::new(bytes, claim_of(pool.capacity.mode)))
    };

    let (state, reasons) = state_of(facts, &members);
    let journal = journal_line(facts, now_ms);

    PoolBlock {
        name: pool.name.clone(),
        drive_letter: pool.normalized_drive_letter(),
        mode: pool.capacity.mode.as_str().to_owned(),
        consistency: consistency_label(pool).to_owned(),
        enabled: pool.enabled,
        control_member: pool.metadata.member.clone(),
        copies: pool.replication.default_copies,
        state,
        reasons,
        catalog: CatalogLine {
            path: facts.path.display().to_string(),
            present: facts.present,
            measured,
            schema: facts.schema,
            schema_expected: facts.expected_schema,
            pool: facts.pool_name.clone(),
            seq: measured.then_some(facts.seq),
            live_objects: measured.then(|| facts.live_objects()),
            problem: facts.problem.clone(),
        },
        capacity: CapacityBlock {
            mode: pool.capacity.mode.as_str().to_owned(),
            source: source_state(pool, facts).to_owned(),
            source_detail: claim_of(pool.capacity.mode).to_owned(),
            source_at_ms: source_at(pool, &members),
            source_age_ms: source_at(pool, &members).map(|at| now_ms.saturating_sub(at)),
            total,
            used,
            reserved,
            free,
            provider,
            confidence,
            refusal,
            members_without_limit: totals
                .as_ref()
                .and_then(|totals| totals.as_ref().ok())
                .map(|totals| {
                    totals
                        .members_without_limit
                        .iter()
                        .map(|id| id.as_str().to_owned())
                        .collect()
                })
                .unwrap_or_default(),
        },
        members,
        journal,
        replication: replication(facts),
    }
}

/// The formula behind `Free`, in words, once.
pub(super) fn free_formula() -> &'static str {
    "total - max(indexed, provider) - reserved - reserve, per member, saturating at zero"
}

/// What the mode says `Total` is.
fn claim_of(mode: CapacityMode) -> &'static str {
    match mode {
        CapacityMode::Quota => "quota mode: the sum of the members' capacity_limit",
        CapacityMode::Provider => {
            "provider mode: the total the provider states (only MinIO has one)"
        }
        CapacityMode::Virtual => "virtual mode: the limit the operator picked",
    }
}

/// The `capacity.source` word: a claim, or a reading that has an age.
fn source_state(pool: &PoolConfig, facts: &Facts) -> &'static str {
    match pool.capacity.mode {
        CapacityMode::Quota => "configured",
        CapacityMode::Virtual => "virtual",
        CapacityMode::Provider if facts.measured => "provider_reported",
        // provider mode with no catalog has measured nothing, so claiming the
        // provider stated a total would be the one lie this block exists to
        // avoid
        CapacityMode::Provider => "not_measured",
    }
}

/// When the reading behind `Total` was taken. A claim has no age: it is a
/// statement in the document, and nobody measured it.
fn source_at(pool: &PoolConfig, members: &[MemberLine]) -> Option<u64> {
    if pool.capacity.mode != CapacityMode::Provider {
        return None;
    }
    members
        .iter()
        .filter_map(|member| member.provider.as_ref().and_then(|figure| figure.at_ms))
        .min()
}

fn consistency_label(pool: &PoolConfig) -> &'static str {
    match pool.consistency {
        s3drive_config::ConsistencyMode::Exclusive => "exclusive",
        s3drive_config::ConsistencyMode::Readonly => "readonly",
        s3drive_config::ConsistencyMode::Optimistic => "optimistic",
    }
}

/// The claim the document makes when no ledger has been read: a quota pool whose
/// members declare no limit claims nothing, and `0` there would read as "full".
fn static_claim(pool: &PoolConfig) -> Option<u64> {
    match pool.capacity.mode {
        CapacityMode::Provider => None,
        _ => Some(pool.static_capacity_claim()).filter(|claim| *claim > 0),
    }
}

pub(super) fn limits(pool: &PoolConfig) -> PoolLimits {
    PoolLimits::new(CapacityPolicy {
        mode: pool.capacity.mode,
        limit: pool.capacity.limit.map(s3drive_config::ByteSize::as_bytes),
        allow_overcommit: pool.capacity.allow_overcommit,
    })
}

fn journal_line(facts: &Facts, now_ms: u64) -> JournalLine {
    let oldest = facts
        .stale_intents
        .iter()
        .map(|row| now_ms.saturating_sub(row.touched_at_ms))
        .max();
    JournalLine {
        open: facts.journal_open,
        rows: facts.journal_rows,
        seq: facts.seq,
        stale: u64::try_from(facts.stale_intents.len()).unwrap_or(u64::MAX),
        oldest_open_age_ms: oldest,
    }
}

/// How many objects hold fewer copies than their write promised.
///
/// The reading is the replication crate's own, so this screen and `pool repair`
/// cannot disagree: a copy on an offline member is unreachable, not missing, and
/// an unreachable copy is not a shortfall.
fn replication(facts: &Facts) -> ReplicationLine {
    let mut report = UnderReplicationReport::new();
    for (object, locations) in &facts.objects {
        // a row the pool crate refuses counts in the totals and names nobody
        let _ = report.record(object, locations);
    }
    ReplicationLine {
        objects: report.objects,
        bytes: report.bytes,
        members_missing: report
            .members_missing
            .iter()
            .map(|(member, bytes)| MissingOut {
                member: member.as_str().to_owned(),
                bytes: *bytes,
            })
            .collect(),
    }
}

/// `healthy`, `degraded` or `not measured`, with the reasons beside it.
fn state_of(facts: &Facts, members: &[MemberLine]) -> (String, Vec<String>) {
    if !facts.measured {
        return (
            UNMEASURED.to_owned(),
            vec![if facts.present {
                facts
                    .problem
                    .clone()
                    .unwrap_or_else(|| "the catalog could not be read".to_owned())
            } else {
                "this machine has never mounted the pool, so nothing was measured".to_owned()
            }],
        );
    }
    let mut reasons = Vec::new();
    for member in members {
        let health = member.health.as_deref().unwrap_or("unknown");
        if health != "healthy" {
            reasons.push(format!(
                "member {}: {health}/{}",
                member.id,
                member.lifecycle.as_deref().unwrap_or("unknown")
            ));
        }
    }
    let mut report = UnderReplicationReport::new();
    for (object, locations) in &facts.objects {
        let _ = report.record(object, locations);
    }
    if report.objects > 0 {
        reasons.push(format!(
            "{} {} below the copy count its write promised ({})",
            report.objects,
            if report.objects == 1 {
                "object is"
            } else {
                "objects are"
            },
            human_bytes(report.bytes)
        ));
    }
    if !facts.stale_intents.is_empty() {
        reasons.push(format!(
            "{} journal {} older than {}",
            facts.stale_intents.len(),
            if facts.stale_intents.len() == 1 {
                "intent is"
            } else {
                "intents are"
            },
            human_age(INTENT_GRACE_MS / 1_000)
        ));
    }
    if !facts.expired_reservations.is_empty() {
        reasons.push(format!(
            "{} reservation(s) past their TTL still hold {}",
            facts.expired_reservations.len(),
            human_bytes(facts.expired_reservations.iter().map(|row| row.bytes).sum())
        ));
    }
    if reasons.is_empty() {
        (HEALTHY.to_owned(), Vec::new())
    } else {
        (DEGRADED.to_owned(), reasons)
    }
}
