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

#[cfg(test)]
pub(crate) mod fixtures;
#[cfg(test)]
mod tests;

use s3drive_capacity::{
    CapacityPolicy, Confidence, MemberCapacity, PoolLimits, PoolMember as CapacityMember,
    PoolTotals, capacity_info, pool_totals,
};
use s3drive_config::PoolConfig;
use s3drive_pool::{CapacityMode, MemberHealth, MemberId, MemberLifecycle};
use s3drive_replication::UnderReplicationReport;
use serde::Serialize;

use self::facts::{Facts, INTENT_GRACE_MS};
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
fn free_formula() -> &'static str {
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

fn limits(pool: &PoolConfig) -> PoolLimits {
    PoolLimits::new(CapacityPolicy {
        mode: pool.capacity.mode,
        limit: pool.capacity.limit.map(s3drive_config::ByteSize::as_bytes),
        allow_overcommit: pool.capacity.allow_overcommit,
    })
}

/// One line per member: the document's members first, then any the catalog still
/// holds. A member the document dropped keeps counting in `Used` (its bytes are
/// there) and takes nothing new.
///
/// A row whose id the pool crate refuses is left out: it cannot be a placement
/// candidate, and inventing a name for it would put a wrong one on the screen.
/// `doctor`'s registry check still names such a row against the document.
fn member_lines(
    pool: &PoolConfig,
    facts: &Facts,
    limits: &PoolLimits,
    now_ms: u64,
) -> Vec<MemberLine> {
    let mut lines = Vec::new();
    for member in &pool.members {
        let Ok(id) = MemberId::new(member.id.clone()) else {
            continue;
        };
        let row = facts.capacity.get(&member.id);
        let catalog_row = facts.member(&member.id);
        let capacity = MemberCapacity {
            id,
            limit: member
                .capacity_limit
                .map(s3drive_config::ByteSize::as_bytes),
            // a provider total is a runtime fact only a MinIO quota states; a
            // report that cannot ask the provider leaves it out
            provider_total: None,
            indexed_used: row.map_or(0, |row| row.indexed_used),
            reported_usage: row.and_then(reported_of),
            reserved: facts.reserved_of(&member.id),
            pending_uploads: facts.uploads_of(&member.id),
            reserve_floor: row.map_or(0, |row| row.reserve_floor),
        };
        lines.push(line_of(
            capacity,
            catalog_row,
            &RowContext {
                limits,
                now_ms,
                measured: facts.measured,
                documented: true,
                reported_source: row.map_or("", |row| row.reported_source.as_str()),
                conditional_writes: member.capabilities.conditional_writes.as_str(),
            },
        ));
    }

    for row in &facts.members {
        if pool.members.iter().any(|member| member.id == row.id) {
            continue;
        }
        let Ok(id) = MemberId::new(row.id.clone()) else {
            continue;
        };
        let stored = facts.capacity.get(&row.id);
        let capacity = MemberCapacity {
            id,
            limit: row.capacity_limit,
            provider_total: None,
            indexed_used: stored.map_or(0, |row| row.indexed_used),
            reported_usage: stored.and_then(reported_of),
            reserved: facts.reserved_of(&row.id),
            pending_uploads: facts.uploads_of(&row.id),
            reserve_floor: stored.map_or(0, |row| row.reserve_floor),
        };
        lines.push(line_of(
            capacity,
            Some(row),
            &RowContext {
                limits,
                now_ms,
                measured: facts.measured,
                documented: false,
                reported_source: stored.map_or("", |row| row.reported_source.as_str()),
                // a member the document dropped makes no claim at all
                conditional_writes: "",
            },
        ));
    }
    lines
}

/// What one member row needs beyond its own capacity numbers.
struct RowContext<'a> {
    limits: &'a PoolLimits,
    now_ms: u64,
    measured: bool,
    documented: bool,
    reported_source: &'a str,
    conditional_writes: &'a str,
}

fn line_of(
    capacity: MemberCapacity,
    row: Option<&s3drive_catalog::federation::model::MemberRow>,
    context: &RowContext<'_>,
) -> MemberLine {
    let health = row.and_then(|row| health_of(&row.health));
    let lifecycle = row.and_then(|row| lifecycle_of(&row.lifecycle));
    let info = capacity_info(&capacity, context.limits, context.now_ms);
    MemberLine {
        id: capacity.id.as_str().to_owned(),
        documented: context.documented,
        health: health.map(|health| health.as_str().to_owned()),
        lifecycle: lifecycle.map(|lifecycle| lifecycle.as_str().to_owned()),
        limit: info.configured_limit,
        // a member of a pool whose catalog was never read has no numbers, and a
        // zero here would be a measurement nobody took
        indexed_used: context.measured.then_some(info.indexed_usage),
        used: context.measured.then(|| used_of(&capacity)),
        reserved: context.measured.then(|| {
            Figure::new(
                info.reserved_bytes,
                "reservations + unfinished multipart parts",
            )
        }),
        provider: context
            .measured
            .then_some(capacity.reported_usage)
            .flatten()
            .map(|report| ProviderFigure {
                value: report.value,
                source: context.reported_source.to_owned(),
                at_ms: Some(report.at_ms),
                age_ms: Some(context.now_ms.saturating_sub(report.at_ms)),
            }),
        free: context.measured.then_some(info.available),
        write_eligible: write_eligible(health, lifecycle),
        conditional_writes: context.conditional_writes.to_owned(),
    }
}

/// The used side of one member: the larger of our ledger and the provider's
/// figure, and the figure says which of the two it was.
fn used_of(capacity: &MemberCapacity) -> Figure {
    match capacity.reported_usage {
        Some(report) if report.value > capacity.indexed_used => {
            Figure::new(report.value, "provider")
        }
        _ => Figure::new(capacity.indexed_used, "indexed"),
    }
}

fn provider_figure(
    pool: &PoolConfig,
    members: &[MemberLine],
    totals: &PoolTotals,
    now_ms: u64,
) -> Option<ProviderFigure> {
    let value = totals.reported_usage?;
    let oldest = members
        .iter()
        .filter_map(|member| member.provider.as_ref().and_then(|figure| figure.at_ms))
        .min();
    Some(ProviderFigure {
        value,
        source: format!(
            "every member reported one ({})",
            pool.capacity.mode.as_str()
        ),
        at_ms: oldest,
        age_ms: oldest.map(|at| now_ms.saturating_sub(at)),
    })
}

fn totals(pool: &PoolConfig, lines: &[MemberLine], now_ms: u64) -> Result<PoolTotals, String> {
    let limits = limits(pool);
    let members: Vec<CapacityMember> =
        lines
            .iter()
            .filter_map(|line| {
                let id = MemberId::new(line.id.clone()).ok()?;
                let health = line
                    .health
                    .as_deref()
                    .and_then(health_of)
                    // a member nobody has observed is not a member to place on
                    .unwrap_or(MemberHealth::Offline);
                let lifecycle = line.lifecycle.as_deref().and_then(lifecycle_of).unwrap_or(
                    if line.documented {
                        MemberLifecycle::Attached
                    } else {
                        MemberLifecycle::Detached
                    },
                );
                Some(CapacityMember::new(
                    MemberCapacity {
                        id,
                        limit: line.limit,
                        provider_total: None,
                        indexed_used: line.indexed_used.unwrap_or(0),
                        reported_usage: line.provider.as_ref().map(|figure| {
                            s3drive_capacity::ReportedUsage {
                                value: figure.value,
                                source: s3drive_capacity::UsageSource::ProviderMetrics,
                                at_ms: figure.at_ms.unwrap_or(0),
                            }
                        }),
                        reserved: line.reserved.as_ref().map_or(0, |figure| figure.bytes),
                        // the unfinished-upload part is already inside `reserved`
                        // here; counting it again would shrink Free by the same
                        // bytes twice
                        pending_uploads: 0,
                        reserve_floor: 0,
                    },
                    health,
                    lifecycle,
                ))
            })
            .collect();
    pool_totals(&limits, &members, now_ms).map_err(|error| error.to_string())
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

/// The text screen, indented like the other blocks `status` prints.
pub fn render(block: &PoolBlock) -> String {
    let mut out = format!(
        "pool:     {} ({} {}, {}, {} mode, {}, control on {})\n",
        block.name,
        block.members.len(),
        if block.members.len() == 1 {
            "member"
        } else {
            "members"
        },
        block.drive_letter,
        block.mode,
        block.consistency,
        block.control_member
    );
    if block.state == HEALTHY {
        out.push_str("          state:     healthy\n");
    } else {
        out.push_str(&format!("          state:     {}\n", block.state));
        for reason in &block.reasons {
            out.push_str(&format!("                     {reason}\n"));
        }
    }
    out.push_str(&format!("          catalog:   {}\n", catalog_text(block)));
    out.push_str(&capacity_text(block));
    out.push_str(&members_text(block));
    out.push_str(&format!("          journal:   {}\n", journal_text(block)));
    out.push_str(&format!("          copies:    {}\n", copies_text(block)));
    out
}

fn catalog_text(block: &PoolBlock) -> String {
    let catalog = &block.catalog;
    if let Some(problem) = &catalog.problem {
        return format!("{} (unreadable: {problem})", catalog.path);
    }
    if !catalog.present {
        return format!(
            "{} (not created yet: this machine has never mounted the pool)",
            catalog.path
        );
    }
    format!(
        "{} (schema {}, seq {}, {} live {})",
        catalog.path,
        catalog.schema.unwrap_or(0),
        catalog.seq.unwrap_or(0),
        catalog.live_objects.unwrap_or(0),
        if catalog.live_objects == Some(1) {
            "object"
        } else {
            "objects"
        }
    )
}

fn capacity_text(block: &PoolBlock) -> String {
    let capacity = &block.capacity;
    let mut out = String::new();
    if let Some(refusal) = &capacity.refusal {
        out.push_str(&format!(
            "          capacity:  total {} ({}), and the pool refuses a total: {refusal}\n",
            capacity.total.as_ref().map_or_else(
                || "not stated".to_owned(),
                |figure| human_bytes(figure.bytes)
            ),
            capacity.source_detail
        ));
        return out;
    }
    let mut source = capacity.source.clone();
    if let Some(age) = capacity.source_age_ms {
        source.push_str(&format!(", read {}", human_age(age / 1_000)));
    } else if capacity.source_at_ms.is_none() {
        source.push_str("; a claim in the document, so it has no age");
    }
    out.push_str(&format!(
        "          capacity:  total {} ({source})\n",
        figure_text(capacity.total.as_ref())
    ));
    out.push_str(&format!(
        "                     used {}, reserved {}, free {}\n",
        figure_text(capacity.used.as_ref()),
        figure_text(capacity.reserved.as_ref()),
        figure_text(capacity.free.as_ref())
    ));
    out.push_str(&format!(
        "                     free is {}\n",
        free_formula()
    ));
    out.push_str(&format!(
        "                     provider figures: {}\n",
        match &capacity.provider {
            Some(figure) => format!(
                "{} ({}; {})",
                human_bytes(figure.value),
                figure.source,
                age_text(figure.age_ms)
            ),
            None => "none, no member reported one".to_owned(),
        }
    ));
    out.push_str(&format!(
        "                     confidence {}{}\n",
        capacity.confidence,
        if capacity.members_without_limit.is_empty() {
            String::new()
        } else {
            format!(
                "; {} state no capacity_limit and admit nothing until one is set: {}",
                capacity.members_without_limit.len(),
                capacity.members_without_limit.join(", ")
            )
        }
    ));
    out
}

fn members_text(block: &PoolBlock) -> String {
    if block.members.is_empty() {
        return "          members:   (none)\n".to_owned();
    }
    let mut out = String::from("          members:\n");
    for member in &block.members {
        out.push_str(&format!(
            "            {:<14} {:<22} used {:>10} ({})  reserved {:>10}  free {:>10}{notes}\n",
            member.id,
            format!(
                "{}/{}",
                member.health.as_deref().unwrap_or("unknown"),
                member.lifecycle.as_deref().unwrap_or("unknown")
            ),
            figure_text(member.used.as_ref()),
            member
                .used
                .as_ref()
                .map_or_else(|| "not measured".to_owned(), |figure| figure.source.clone()),
            figure_text(member.reserved.as_ref()),
            member
                .free
                .map_or_else(|| "not measured".to_owned(), human_bytes),
            notes = member_notes(member)
        ));
    }
    out
}

fn member_notes(member: &MemberLine) -> String {
    let mut notes = Vec::new();
    match member.limit {
        Some(limit) => notes.push(format!("limit {}", human_bytes(limit))),
        None => notes.push("no limit".to_owned()),
    }
    if let Some(indexed) = member.indexed_used
        && Some(indexed) != member.used.as_ref().map(|figure| figure.bytes)
    {
        notes.push(format!("our ledger says {}", human_bytes(indexed)));
    }
    if let Some(figure) = &member.provider {
        notes.push(format!(
            "provider {} ({})",
            human_bytes(figure.value),
            age_text(figure.age_ms)
        ));
    }
    if !member.write_eligible {
        notes.push("takes no new objects".to_owned());
    }
    if !member.documented {
        notes.push("no longer in the document".to_owned());
    }
    format!("  ({})", notes.join("; "))
}

fn journal_text(block: &PoolBlock) -> String {
    let journal = &block.journal;
    if !block.catalog.measured {
        return "not measured (no catalog)".to_owned();
    }
    if journal.open == 0 {
        return format!(
            "no open {} of {} (seq {})",
            if journal.rows == 1 { "row" } else { "rows" },
            journal.rows,
            journal.seq
        );
    }
    let mut text = format!(
        "{} open {} of {} (seq {}, watermark)",
        journal.open,
        if journal.open == 1 { "row" } else { "rows" },
        journal.rows,
        journal.seq
    );
    if let Some(age) = journal.oldest_open_age_ms {
        text.push_str(&format!(", oldest {}", human_age(age.div_ceil(1_000))));
    }
    if journal.stale > 0 {
        text.push_str(&format!(
            "; {} older than the {} grace a recovery pass settles",
            journal.stale,
            human_age(INTENT_GRACE_MS / 1_000)
        ));
    }
    text
}

fn copies_text(block: &PoolBlock) -> String {
    if !block.catalog.measured {
        return "not measured (no catalog)".to_owned();
    }
    let replication = &block.replication;
    if replication.objects == 0 {
        return "every object holds the copies its write promised".to_owned();
    }
    let mut text = format!(
        "{} {} fewer copies than promised ({})",
        replication.objects,
        if replication.objects == 1 {
            "object holds"
        } else {
            "objects hold"
        },
        human_bytes(replication.bytes)
    );
    for missing in &replication.members_missing {
        text.push_str(&format!(
            "; {} lost {}",
            missing.member,
            human_bytes(missing.bytes)
        ));
    }
    text
}

fn figure_text(figure: Option<&Figure>) -> String {
    figure.map_or_else(
        || "not measured".to_owned(),
        |figure| human_bytes(figure.bytes),
    )
}

fn age_text(age: Option<u64>) -> String {
    age.map_or_else(
        || "age not recorded".to_owned(),
        |ms| format!("{} old", human_age(ms / 1_000)),
    )
}

fn health_of(raw: &str) -> Option<MemberHealth> {
    match raw {
        "healthy" => Some(MemberHealth::Healthy),
        "degraded" => Some(MemberHealth::Degraded),
        "offline" => Some(MemberHealth::Offline),
        "read_only" | "readonly" => Some(MemberHealth::ReadOnly),
        "full" => Some(MemberHealth::Full),
        _ => None,
    }
}

fn lifecycle_of(raw: &str) -> Option<MemberLifecycle> {
    match raw {
        "attached" => Some(MemberLifecycle::Attached),
        "draining" => Some(MemberLifecycle::Draining),
        "migrating" => Some(MemberLifecycle::Migrating),
        "verifying" => Some(MemberLifecycle::Verifying),
        "detached" => Some(MemberLifecycle::Detached),
        _ => None,
    }
}

fn write_eligible(health: Option<MemberHealth>, lifecycle: Option<MemberLifecycle>) -> bool {
    matches!(health, Some(health) if health.accepts_placement())
        && matches!(lifecycle, Some(lifecycle) if lifecycle.accepts_placements())
}

fn reported_of(
    row: &s3drive_catalog::federation::model::CapacityRow,
) -> Option<s3drive_capacity::ReportedUsage> {
    row.reported_used
        .map(|value| s3drive_capacity::ReportedUsage {
            value,
            source: usage_source(&row.reported_source),
            at_ms: row.reported_at_ms.unwrap_or(0),
        })
}

/// The catalog keeps the provider's name; the arithmetic only has to know
/// whether the figure counts bytes a listing cannot see.
fn usage_source(raw: &str) -> s3drive_capacity::UsageSource {
    match raw {
        "minio-admin" => s3drive_capacity::UsageSource::ProviderQuota,
        "listing" => s3drive_capacity::UsageSource::Listing,
        "operator" => s3drive_capacity::UsageSource::Operator,
        _ => s3drive_capacity::UsageSource::ProviderMetrics,
    }
}
