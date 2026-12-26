//! `s3drive pool capacity`: the four numbers, with where each one comes from,
//! plus the allocation numbers Windows sees.
//!
//! `Total` is a claim the mode states, `Used` is the larger of our chunk ledger
//! and the provider's figure, `Reserved` is what piece writes have promised and
//! not landed, and `Free` is the admission budget the pool enforces -- never a
//! claim about what a provider has left. No provider in the survey states free
//! space at all, so the only honest thing to print when a number does not exist
//! is words.
//!
//! The allocation numbers are the same two (`total`, `free`) passed through the
//! default protection and the declared-domain guard:
//! `single = free; mirror-2 = free / 2; ec-4-2 = free * 4 / 6`. A pool short of
//! the domains its protection needs promises zero, not a durability it cannot
//! place.
//!
//! `--refresh` is accepted and documented against what this build can do: the
//! provider figures in the catalog are *reports with an age*, and nothing here
//! can ask a provider for a new one (no usage-source client is wired in). The
//! flag therefore re-reads the stored figures and prints each with its age; it
//! never turns "nobody said" into a number.

use s3drive_capacity::chunk::{Protection, allocation_of_with_domains};
use s3drive_capacity::{
    CapacityInfo, Confidence, MemberCapacity, PoolLimits, PoolMember as CapacityMember, PoolTotals,
    ReportedUsage, UsageSource, capacity_info, pool_totals,
};
use s3drive_chunk::{ChunkPolicy, protection_to_capacity};
use s3drive_config::PoolConfig;
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle};
use serde::Serialize;

use super::catalog::{self, Facts};
use super::error::PoolError;
use super::{Context, Report, bytes_of, pool_of_document, shown};
use crate::error::CliError;

/// The allocation formula, in words, printed beside the numbers.
pub(crate) const ALLOCATION_FORMULA: &str =
    "single = free; mirror-2 = free / 2; ec-4-2 = free * 4 / 6";
/// The allocation rule that guards against a domain shortfall.
pub(crate) const ALLOCATION_NOTE: &str = "allocation is zero when the pool declares fewer distinct failure domains than the protection needs";

/// One member's numbers, as the capacity arithmetic sees them.
#[derive(Debug, Clone)]
pub(crate) struct Line {
    /// The member's id.
    pub id: MemberId,
    /// Whether the document still describes it.
    pub documented: bool,
    /// Health the catalog recorded, when it has a row.
    pub health: Option<MemberHealth>,
    /// Lifecycle the catalog recorded, when it has a row.
    pub lifecycle: Option<MemberLifecycle>,
    /// The limit the document declares.
    pub limit: Option<u64>,
    /// What our ledger says this pool put there.
    pub indexed_used: u64,
    /// Reservations that are not upload parts.
    pub reserved: u64,
    /// Bytes held by unfinished uploads (zero for the chunk ledger).
    pub pending_uploads: u64,
    /// Bytes kept back on purpose.
    pub reserve_floor: u64,
    /// The provider's own figure, when the catalog holds one.
    pub reported: Option<ReportedUsage>,
    /// The catalog's own spelling of where that figure came from.
    pub reported_source: String,
    /// The four numbers, or nothing when the catalog has no row for the member.
    pub info: Option<CapacityInfo>,
}

impl Line {
    /// May a new piece land here? Both axes have to agree, and a member the
    /// catalog does not know is not a candidate.
    pub(crate) fn write_eligible(&self) -> bool {
        matches!(self.health, Some(health) if health.accepts_placement())
            && matches!(self.lifecycle, Some(lifecycle) if lifecycle.accepts_placements())
    }

    /// The used side: the larger of our ledger and the provider's figure.
    pub(crate) fn claimed_used(&self) -> Option<u64> {
        self.info.as_ref().map(|info| {
            info.reported_usage.map_or(info.indexed_usage, |report| {
                info.indexed_usage.max(report.value)
            })
        })
    }
}

/// What the mode says the pool's total is, in words.
pub(crate) fn source_of(mode: s3drive_pool::CapacityMode) -> &'static str {
    match mode {
        s3drive_pool::CapacityMode::Quota => "the sum of the members' capacity_limit",
        s3drive_pool::CapacityMode::Provider => {
            "the total the provider states (only a MinIO quota does)"
        }
        s3drive_pool::CapacityMode::Virtual => "the limit the operator picked",
    }
}

/// The limits the document states, in the shape the arithmetic takes.
///
/// The conversion lives in one place (`crate::engine::pool::limits_of`) because
/// the piece writer's admission budget comes from the same keys: a report that
/// computed its own would be a second arithmetic to keep in sync.
pub(crate) fn limits(pool: &PoolConfig) -> PoolLimits {
    crate::engine::pool::limits_of(pool)
}

/// The default protection the allocation numbers are computed for.
pub(crate) fn default_protection(pool: &PoolConfig) -> Protection {
    protection_to_capacity(ChunkPolicy::from_section(&pool.chunks).protection)
}

/// A protection as the document spells it.
pub(crate) fn protection_label(protection: Protection) -> &'static str {
    match protection {
        Protection::Single => "single",
        Protection::Mirror2 => "mirror-2",
        Protection::Ec42 => "ec-4-2",
    }
}

/// Distinct declared failure domains among the pool's members.
pub(crate) fn declared_domains(pool: &PoolConfig) -> usize {
    pool.to_pool()
        .map(|pool| crate::engine::pool::declared_domains(&pool))
        .unwrap_or(0)
}

/// One line per member: the document's members, then any the catalog still holds.
pub(crate) fn lines(
    pool: &PoolConfig,
    facts: Option<&Facts>,
    now_ms: u64,
) -> Result<Vec<Line>, CliError> {
    let limits = limits(pool);
    let mut lines: Vec<Line> = Vec::new();

    for member in &pool.members {
        let id = member_id(&member.id)?;
        let row = facts.and_then(|facts| facts.capacities.get(&member.id));
        let member_row = facts.and_then(|facts| facts.member(&member.id));
        let capacity = chunk_capacity(
            id.clone(),
            member
                .capacity_limit
                .map(s3drive_config::ByteSize::as_bytes),
            row,
        );
        lines.push(Line {
            id,
            documented: true,
            health: member_row.map(catalog::health_of).transpose()?,
            lifecycle: member_row.map(catalog::lifecycle_of).transpose()?,
            limit: capacity.limit,
            indexed_used: capacity.indexed_used,
            reserved: capacity.reserved,
            pending_uploads: capacity.pending_uploads,
            reserve_floor: capacity.reserve_floor,
            reported: capacity.reported_usage,
            reported_source: row.map_or_else(String::new, |row| row.reported_source.clone()),
            info: row.map(|_| capacity_info(&capacity, &limits, now_ms)),
        });
    }

    let empty = Facts::default();
    for row in facts.unwrap_or(&empty).members.iter() {
        if pool.members.iter().any(|member| member.id == row.id) {
            continue;
        }
        // a member the catalog holds and the document dropped: its pieces still
        // count in Used, and it takes nothing new
        let stored = facts.and_then(|facts| facts.capacities.get(&row.id));
        let capacity = chunk_capacity(member_id(&row.id)?, row.capacity_limit, stored);
        lines.push(Line {
            id: capacity.id.clone(),
            documented: false,
            health: Some(catalog::health_of(row)?),
            lifecycle: Some(catalog::lifecycle_of(row)?),
            limit: capacity.limit,
            indexed_used: capacity.indexed_used,
            reserved: capacity.reserved,
            pending_uploads: capacity.pending_uploads,
            reserve_floor: capacity.reserve_floor,
            reported: capacity.reported_usage,
            reported_source: stored.map_or_else(String::new, |row| row.reported_source.clone()),
            info: Some(capacity_info(&capacity, &limits, now_ms)),
        });
    }
    Ok(lines)
}

/// One member's chunk ledger row in the arithmetic's shape.
fn chunk_capacity(
    id: MemberId,
    limit: Option<u64>,
    row: Option<&s3drive_catalog::pool::ledger::MemberCapacityRow>,
) -> MemberCapacity {
    MemberCapacity {
        id,
        limit,
        provider_total: None,
        indexed_used: row.map_or(0, |row| row.indexed_used),
        reported_usage: row
            .map(|row| ReportedUsage {
                value: row.reported_used.unwrap_or(0),
                source: label_of(&row.reported_source),
                at_ms: row.reported_at_ms.unwrap_or(0),
            })
            .filter(|_| row.and_then(|row| row.reported_used).is_some()),
        reserved: row.map_or(0, |row| {
            row.reserved_bytes.saturating_sub(row.pending_uploads)
        }),
        pending_uploads: row.map_or(0, |row| row.pending_uploads),
        reserve_floor: row.map_or(0, |row| row.reserve_floor),
    }
}

fn member_id(raw: &str) -> Result<MemberId, CliError> {
    MemberId::new(raw.to_owned())
        .map_err(|error| CliError::message(format!("member id {raw:?}: {error}")))
}

/// The pool's four numbers, from the same lines the member table prints.
///
/// A member the document dropped and the catalog still holds is `detached` for
/// this arithmetic: its pieces count in `Used`, it takes nothing new, and its
/// limit is not part of the pool's claim.
pub(crate) fn totals(
    pool: &PoolConfig,
    lines: &[Line],
    now_ms: u64,
) -> Result<PoolTotals, CliError> {
    let limits = limits(pool);
    let members: Vec<CapacityMember> = lines
        .iter()
        .map(|line| {
            CapacityMember::new(
                MemberCapacity {
                    id: line.id.clone(),
                    limit: line.limit,
                    provider_total: None,
                    indexed_used: line.indexed_used,
                    reported_usage: line.reported,
                    reserved: line.reserved,
                    pending_uploads: line.pending_uploads,
                    reserve_floor: line.reserve_floor,
                },
                // a member nobody has observed is not a member to place on
                line.health.unwrap_or(MemberHealth::Offline),
                match line.lifecycle {
                    Some(lifecycle) => lifecycle,
                    None if line.documented => MemberLifecycle::Attached,
                    None => MemberLifecycle::Detached,
                },
            )
        })
        .collect();
    pool_totals(&limits, &members, now_ms)
        .map_err(|error| CliError::Pool(PoolError::RefusedForCapacity(error.to_string())))
}

#[allow(dead_code)]
pub(crate) fn reported_of(
    row: &s3drive_catalog::federation::model::CapacityRow,
) -> Option<ReportedUsage> {
    row.reported_used.map(|value| ReportedUsage {
        value,
        source: label_of(&row.reported_source),
        at_ms: row.reported_at_ms.unwrap_or(0),
    })
}

/// The catalog's spelling of a usage source, in the arithmetic crate's words.
///
/// The catalog keeps provider names so a new source needs no schema migration;
/// the arithmetic only needs to know whether the figure counts bytes a listing
/// cannot see. The report prints the catalog's own spelling next to the number.
fn label_of(source: &str) -> UsageSource {
    match source {
        "minio-admin" => UsageSource::ProviderQuota,
        "listing" => UsageSource::Listing,
        "operator" => UsageSource::Operator,
        _ => UsageSource::ProviderMetrics,
    }
}

// ---------------------------------------------------------------------------
// the verb
// ---------------------------------------------------------------------------

/// `pool capacity`: the four numbers per member and for the pool, plus the
/// allocation numbers and their formulas.
pub(crate) fn run(
    context: &Context,
    name: Option<&str>,
    refresh: bool,
    json: bool,
) -> Result<Report, CliError> {
    let pool = pool_of_document(context, name)?;
    let path = context.catalog_path(&pool.name);
    let facts = match catalog::Catalog::open(&path)? {
        Some(catalog) => Some(catalog.facts()?),
        None => None,
    };
    let lines = lines(&pool, facts.as_ref(), context.now_ms)?;

    let totals = match facts {
        None => None,
        Some(_) => Some(totals(&pool, &lines, context.now_ms)?),
    };

    // an unmeasured pool still states a total when its mode does: `virtual` picked one,
    // `quota` sums the members' limits, and `provider` states nothing until a provider
    // answers. Printing "not stated by anything" over a limit the operator wrote is the
    // document being contradicted by its own report.
    let claim = match (&totals, pool.capacity.mode) {
        (Some(_), _) => None,
        (None, s3drive_pool::CapacityMode::Provider) => None,
        (None, _) => Some(pool.static_capacity_claim()).filter(|claim| *claim > 0),
    };
    let pool_total = totals.as_ref().and_then(|totals| totals.total).or(claim);
    let allocation = allocation_of(&pool, totals.as_ref(), pool_total);

    let report = CapacityReport {
        schema: super::STATUS_SCHEMA,
        pool: pool.name.clone(),
        mode: pool.capacity.mode.as_str().to_owned(),
        total_source: source_of(pool.capacity.mode).to_owned(),
        catalog: shown(&path),
        measured: facts.is_some(),
        refresh,
        members: lines
            .iter()
            .map(|line| MemberNumbers::of(line, context.now_ms))
            .collect(),
        pool_total,
        pool_used: totals.as_ref().map(|totals| totals.used),
        pool_reserved: totals.as_ref().map(|totals| totals.reserved),
        pool_pending_uploads: totals.as_ref().map(|totals| totals.pending_uploads),
        pool_free: totals.as_ref().map(|totals| totals.free),
        pool_reachable: totals.as_ref().map(|totals| totals.reachable_bytes),
        pool_reported: totals.as_ref().and_then(|totals| totals.reported_usage),
        confidence: totals
            .as_ref()
            .map_or(Confidence::Unknown, |totals| totals.confidence)
            .as_str()
            .to_owned(),
        members_without_limit: totals
            .as_ref()
            .map(|totals| {
                totals
                    .members_without_limit
                    .iter()
                    .map(|id| id.as_str().to_owned())
                    .collect()
            })
            .unwrap_or_default(),
        allocation,
    };

    if json {
        return Ok(Report::done(super::json(&report)?));
    }
    Ok(Report::done(text(&report, context.now_ms)))
}

/// The allocation numbers and the sentences that keep them honest.
pub(crate) fn allocation_of(
    pool: &PoolConfig,
    totals: Option<&PoolTotals>,
    pool_total: Option<u64>,
) -> AllocationBlock {
    let protection = default_protection(pool);
    let domains = declared_domains(pool);
    let label = protection_label(protection);
    let total_alloc = pool_total.map_or(0, |total| {
        allocation_of_with_domains(total, protection, domains)
    });
    let free_alloc =
        totals.map(|totals| allocation_of_with_domains(totals.free, protection, domains));
    AllocationBlock {
        protection: label.to_owned(),
        declared_domains: domains,
        total: total_alloc,
        free: free_alloc,
        formula_total: format!(
            "total = allocation_of(pool_total={}, {label}) with {domains} declared domain(s)",
            pool_total.map_or_else(|| "not stated".to_owned(), |v| v.to_string())
        ),
        formula_free: totals.map_or_else(
            || "free = allocation_of(pool_free, protection): not measured (no catalog)".to_owned(),
            |totals| {
                format!(
                    "free = allocation_of(pool_free={}, {label}) with {domains} declared domain(s)",
                    totals.free
                )
            },
        ),
    }
}

/// The four numbers for one member, in the document's own spelling.
#[derive(Debug, Clone, Serialize)]
pub struct MemberNumbers {
    /// member id.
    pub id: String,
    /// whether the document still describes it.
    pub documented: bool,
    /// health the catalog recorded.
    pub health: Option<String>,
    /// lifecycle the catalog recorded.
    pub lifecycle: Option<String>,
    /// the limit the document declares.
    pub limit: Option<u64>,
    /// what our ledger says this pool put there.
    pub indexed_used: Option<u64>,
    /// the used side the pool enforces: the larger of ledger and provider.
    pub used: Option<u64>,
    /// reservations plus unfinished upload parts.
    pub reserved: Option<u64>,
    /// the unfinished-upload part of `reserved`.
    pub pending_uploads: Option<u64>,
    /// bytes kept back on purpose.
    pub reserve_floor: u64,
    /// the provider's own figure, with its age.
    pub reported: Option<FigureLine>,
    /// what may still be written here.
    pub free: Option<u64>,
    /// how far the numbers can be trusted.
    pub confidence: Option<String>,
    /// may a new piece land here.
    pub write_eligible: bool,
}

/// A provider's figure, with where it came from and how old it is.
#[derive(Debug, Clone, Serialize)]
pub struct FigureLine {
    /// bytes as the provider counts them.
    pub value: u64,
    /// the catalog's own spelling of the source.
    pub source: String,
    /// milliseconds since the epoch, when it was measured.
    pub at_ms: Option<u64>,
    /// how old the figure is now.
    pub age_ms: Option<u64>,
}

impl MemberNumbers {
    pub(crate) fn of(line: &Line, now_ms: u64) -> Self {
        Self {
            id: line.id.as_str().to_owned(),
            documented: line.documented,
            health: line.health.map(|health| health.as_str().to_owned()),
            lifecycle: line
                .lifecycle
                .map(|lifecycle| lifecycle.as_str().to_owned()),
            limit: line.limit,
            indexed_used: line.info.as_ref().map(|info| info.indexed_usage),
            used: line.claimed_used(),
            reserved: line.info.as_ref().map(|info| info.reserved_bytes),
            pending_uploads: line.info.as_ref().map(|info| info.pending_uploads),
            reserve_floor: line.reserve_floor,
            reported: line.reported.map(|report| FigureLine {
                value: report.value,
                source: line.reported_source.clone(),
                at_ms: Some(report.at_ms),
                age_ms: Some(now_ms.saturating_sub(report.at_ms)),
            }),
            free: line.info.as_ref().map(|info| info.available),
            confidence: line
                .info
                .as_ref()
                .map(|info| info.confidence.as_str().to_owned()),
            write_eligible: line.write_eligible(),
        }
    }
}

/// The allocation numbers `pool capacity` prints beside the four numbers.
#[derive(Debug, Clone, Serialize)]
pub struct AllocationBlock {
    /// the default protection the numbers were computed for.
    pub protection: String,
    /// distinct declared failure domains among the pool's members.
    pub declared_domains: usize,
    /// usable total: `allocation_of(pool_total, protection, domains)`.
    pub total: u64,
    /// usable free: `allocation_of(pool_free, protection, domains)`; `None`
    /// when there is no catalog to measure it.
    pub free: Option<u64>,
    /// the formula with the raw total substituted.
    pub formula_total: String,
    /// the formula with the raw free substituted.
    pub formula_free: String,
}

/// The JSON document `pool capacity --json` prints.
#[derive(Debug, Clone, Serialize)]
pub struct CapacityReport {
    /// version of this schema.
    pub schema: u32,
    /// the pool.
    pub pool: String,
    /// `quota`, `provider` or `virtual`.
    pub mode: String,
    /// what the mode says the total is.
    pub total_source: String,
    /// the catalog file that was read.
    pub catalog: String,
    /// whether any ledger was read at all.
    pub measured: bool,
    /// whether `--refresh` was asked for.
    pub refresh: bool,
    /// one line per member.
    pub members: Vec<MemberNumbers>,
    /// the pool's raw total, `None` when nothing states one.
    pub pool_total: Option<u64>,
    /// the pool's used side.
    pub pool_used: Option<u64>,
    /// reservations plus unfinished upload parts.
    pub pool_reserved: Option<u64>,
    /// the unfinished-upload part of it.
    pub pool_pending_uploads: Option<u64>,
    /// what the pool will still admit (raw bytes).
    pub pool_free: Option<u64>,
    /// how much of the total sits on members that can serve a read.
    pub pool_reachable: Option<u64>,
    /// the providers' figures for the whole pool, when every member reported.
    pub pool_reported: Option<u64>,
    /// the least trustworthy member's confidence.
    pub confidence: String,
    /// members that state no limit in quota mode.
    pub members_without_limit: Vec<String>,
    /// the allocation numbers Windows sees under the default protection.
    pub allocation: AllocationBlock,
}

fn text(report: &CapacityReport, now_ms: u64) -> String {
    let mut out = format!(
        "pool:     {} ({} mode: total is {})\n",
        report.pool, report.mode, report.total_source
    );
    out.push_str(&format!(
        "total:    {}\n",
        report.pool_total.map_or_else(
            || "not stated by anything".to_owned(),
            crate::cache::human_bytes
        )
    ));
    if !report.measured {
        out.push_str(&format!(
            "catalog:  {} (not created yet: nothing measured)\n",
            report.catalog
        ));
        out.push_str("used:     not measured (no catalog on this machine)\n");
        out.push_str("free:     not measured\n");
        if report.pool_total.is_some() {
            out.push_str(
                "note:     the total above is the document's claim, not a measurement; mount the \
                 pool once and it becomes a ledger number\n",
            );
        } else {
            out.push_str(
                "note:     the document states no total this mode can read; the mode line above \
                 says where one would come from\n",
            );
        }
        out.push_str(&allocation_text(report));
        out.push_str(&members_text(report, now_ms, true));
        return out;
    }

    out.push_str(&format!("catalog:  {}\n", report.catalog));
    out.push_str(&format!(
        "used:     {} (the larger of our ledger and the provider's figure, per member)\n",
        bytes_of(report.pool_used)
    ));
    let plain_reserved = report
        .pool_reserved
        .zip(report.pool_pending_uploads)
        .map(|(all, uploads)| all.saturating_sub(uploads));
    out.push_str(&format!(
        "reserved: {} (reservations {}, unfinished uploads {})\n",
        bytes_of(report.pool_reserved),
        bytes_of(plain_reserved),
        bytes_of(report.pool_pending_uploads)
    ));
    out.push_str(&format!(
        "free:     {} (our admission budget, not a claim about the provider's disk)\n",
        bytes_of(report.pool_free)
    ));
    out.push_str(
        "computed: total - max(indexed, reported) - reserved - reserve, per member, saturating at zero\n",
    );
    out.push_str(&format!(
        "source:   {}; {}\n",
        report.confidence,
        match report.pool_reported {
            Some(bytes) => format!(
                "every member reported a figure, {} in total (a provider figure is a report with an \
                 age, never free space)",
                crate::cache::human_bytes(bytes)
            ),
            None => "no complete set of provider figures, so the used side is our own ledger"
                .to_owned(),
        }
    ));
    if !report.members_without_limit.is_empty() {
        out.push_str(&format!(
            "warning:  {} state no capacity_limit in quota mode, so they admit nothing until one is \
             set: {}\n",
            report.members_without_limit.len(),
            report.members_without_limit.join(", ")
        ));
    }
    if report.refresh {
        out.push_str(
            "refresh:  the provider figures below are the ones the catalog stores, printed with \
             their age. This build cannot fetch a new one (no provider usage API is wired in), so \
             nothing was refreshed and nothing was invented\n",
        );
    }
    out.push_str(&allocation_text(report));
    out.push_str(&members_text(report, now_ms, false));
    out
}

fn allocation_text(report: &CapacityReport) -> String {
    let allocation = &report.allocation;
    let mut out = format!(
        "allocation: usable total {} ({} protection, {} declared domain(s))\n",
        crate::cache::human_bytes(allocation.total),
        allocation.protection,
        allocation.declared_domains
    );
    match allocation.free {
        Some(free) => out.push_str(&format!(
            "            usable free {} (what Windows shows as free)\n",
            crate::cache::human_bytes(free)
        )),
        None => out.push_str("            usable free not measured (no catalog)\n"),
    }
    out.push_str(&format!("            {}\n", allocation.formula_total));
    out.push_str(&format!("            {}\n", allocation.formula_free));
    out.push_str(&format!(
        "            formula: {ALLOCATION_FORMULA}; {ALLOCATION_NOTE}\n"
    ));
    out
}

fn members_text(report: &CapacityReport, now_ms: u64, unmeasured: bool) -> String {
    let mut out = String::from("members:\n");
    if report.members.is_empty() {
        out.push_str("  (none)\n");
        return out;
    }
    for member in &report.members {
        let state = format!(
            "{}/{}",
            member.health.as_deref().unwrap_or("unknown"),
            member.lifecycle.as_deref().unwrap_or("unknown")
        );
        let numbers = if unmeasured {
            "not measured".to_owned()
        } else {
            format!(
                "total {}  used {}  reserved {}  free {}",
                bytes_of(member.limit),
                bytes_of(member.used),
                bytes_of(member.reserved),
                bytes_of(member.free)
            )
        };
        out.push_str(&format!("  {:<14} {:<22} {}\n", member.id, state, numbers));
        let mut notes = Vec::new();
        if let Some(indexed) = member.indexed_used
            && Some(indexed) != member.used
        {
            notes.push(format!(
                "our ledger says {}",
                crate::cache::human_bytes(indexed)
            ));
        }
        if let Some(figure) = &member.reported {
            notes.push(format!(
                "provider {} from {} ({})",
                crate::cache::human_bytes(figure.value),
                figure.source,
                super::age_of(figure.at_ms, now_ms)
            ));
        }
        if let Some(confidence) = &member.confidence {
            notes.push(format!("confidence {confidence}"));
        }
        if !member.write_eligible {
            notes.push("takes no new pieces".to_owned());
        }
        if !member.documented {
            notes.push("no longer in the document".to_owned());
        }
        if !notes.is_empty() {
            out.push_str(&format!("  {:<14}   {}\n", "", notes.join("; ")));
        }
    }
    out
}
