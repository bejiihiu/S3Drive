//! `s3drive pool status`: what the chunk pool holds, and what each number
//! means.
//!
//! The screen is the chunk model and nothing else: Logical / Unique / data /
//! parity / Physical bytes, the allocation numbers Windows sees under the
//! default protection, chunk/piece/file/generation counts, open transactions
//! and piece intents, GC candidates, the declared failure domains, the
//! `[pool.chunks]` protection rules and the members' health and capacity.
//!
//! Three rules the rendering keeps:
//!
//! - a number that does not exist prints as words, never as a zero -- "not
//!   stated", "not measured", "no catalog yet" are answers, and `0 B` is a
//!   measurement nobody took;
//! - the used side is the *larger* of our chunk ledger and the provider's
//!   figure, and the line says which of the two it was;
//! - `status` reports, it does not decide: a pool whose capacity arithmetic
//!   refuses (provider mode with a member that states no total) is printed with
//!   the refusal on the capacity line and leaves with 0. `pool capacity` is the
//!   command that exits 22.

use std::collections::BTreeMap;

use s3drive_capacity::{Confidence, PoolTotals};
use s3drive_chunk::ChunkPolicy;
use s3drive_config::PoolConfig;
use s3drive_pool::MemberId;
use serde::Serialize;

use super::capacity::{self, AllocationBlock, MemberNumbers};
use super::catalog::{Catalog, Facts};
use super::{Context, Report, bytes_of, pool_of_document, shown};
use crate::error::CliError;

/// The schema version `--json` prints. Three: the chunk model replaced the
/// whole-object numbers, and this report carries the degraded state and the
/// stale-journal counts beside them.
pub const STATUS_SCHEMA: u32 = 3;

/// The healthy state word, shared by both status screens.
pub(crate) const HEALTHY: &str = "healthy";
/// Something in the pool wants a look; [`StatusReport::reasons`] says what.
pub(crate) const DEGRADED: &str = "degraded";
/// There is no catalog, or it could not be read: no figure was measured.
pub(crate) const UNMEASURED: &str = "not measured";

/// The pool as the document states it, plus its chunk policy.
#[derive(Debug, Clone, Serialize)]
pub struct PoolLine {
    /// the pool's name.
    pub name: String,
    /// the drive letter `mount` uses.
    pub drive_letter: String,
    /// `exclusive` or `readonly`.
    pub consistency: String,
    /// whether `mount --all` starts it.
    pub enabled: bool,
    /// the member that holds the control area.
    pub control_member: String,
    /// how many members the document describes.
    pub members: usize,
    /// chunk size profile in bytes (`[pool.chunks].chunk_size`).
    pub chunk_size: u64,
    /// default protection (`[pool.chunks].protection`).
    pub default_protection: String,
    /// dedup mode (`[pool.chunks].dedup`).
    pub dedup: String,
}

/// The catalog file that was read, or the fact that there is none.
#[derive(Debug, Clone, Serialize)]
pub struct CatalogLine {
    /// the file a mount would open.
    pub path: String,
    /// whether it exists.
    pub present: bool,
    /// `PRAGMA user_version` when a catalog was read.
    pub schema_version: Option<u32>,
    /// `pool_state.format_version` when a catalog was read.
    pub format_version: Option<u32>,
    /// the catalog identity (`pool_state.epoch`).
    pub epoch: Option<String>,
    /// the highest committed journal seq.
    pub seq: Option<u64>,
    /// why the catalog could not be read, when it is there and unusable.
    pub problem: Option<String>,
}

/// The chunk catalog's own numbers.
#[derive(Debug, Clone, Serialize)]
pub struct ChunkBlock {
    /// Σ `chunk_files.size` over live files.
    pub logical: u64,
    /// Σ `chunks.size` over distinct reachable chunks.
    pub unique: u64,
    /// stored data bytes (raw copies + EC data shards).
    pub data_stored: u64,
    /// stored parity bytes (EC parity shards).
    pub parity_stored: u64,
    /// `data_stored + parity_stored`.
    pub physical: u64,
    /// live files.
    pub files: u64,
    /// distinct reachable chunks.
    pub chunks: u64,
    /// `chunk_pieces` rows of the reachable chunks.
    pub pieces: u64,
    /// committed generations.
    pub generations: u64,
    /// non-terminal chunk transactions.
    pub open_transactions: u64,
    /// non-terminal piece journal intents (all four ops).
    pub open_piece_intents: u64,
    /// open piece intents untouched for longer than a minute.
    pub stale_piece_intents: u64,
    /// open chunk transactions untouched for longer than a minute.
    pub stale_transactions: u64,
    /// open chunk multipart uploads.
    pub pending_uploads: u64,
    /// open `move_piece` intents.
    pub pending_migrations: u64,
    /// marked GC candidates.
    pub gc_candidates: u64,
    /// summed logical-byte estimate of those candidates.
    pub gc_candidate_bytes: u64,
    /// members whose health is not `healthy`.
    pub degraded_members: u16,
    /// age of the oldest open piece intent or chunk transaction, ms.
    pub oldest_open_age_ms: Option<u64>,
    /// age of the oldest marked GC candidate, ms.
    pub gc_oldest_marked_age_ms: Option<u64>,
    /// how far the control journal is behind; an in-process counter of the
    /// store (`ChunkStore::close`), not observable by a one-shot report, so
    /// always `null` here rather than a fabricated zero.
    pub journal_behind: Option<u32>,
}

/// The pool's four numbers, and the sentences that keep them honest.
#[derive(Debug, Clone, Serialize)]
pub struct CapacityBlock {
    /// `quota`, `provider` or `virtual`.
    pub mode: String,
    /// what the mode says the total is.
    pub total_source: String,
    /// the total, `None` when nothing states one.
    pub total: Option<u64>,
    /// the used side.
    pub used: Option<u64>,
    /// reservations plus unfinished upload parts.
    pub reserved: Option<u64>,
    /// the unfinished-upload part of it.
    pub pending_uploads: Option<u64>,
    /// what the pool will still admit.
    pub free: Option<u64>,
    /// how much of the total sits on members that can serve a read.
    pub reachable: Option<u64>,
    /// the providers' figures, when every member reported one.
    pub reported: Option<u64>,
    /// how far the numbers can be trusted.
    pub confidence: String,
    /// the formula, in words.
    pub computed: String,
    /// the sentence that says where the used side came from.
    pub source: String,
    /// the refusal, when the pool cannot state a total at all.
    pub refusal: Option<String>,
}

/// One declared failure domain and the members that claim it.
#[derive(Debug, Clone, Serialize)]
pub struct DomainLine {
    /// the declared domain key.
    pub domain: String,
    /// member ids that declare it.
    pub members: Vec<String>,
}

/// One `[[pool.chunks.rules]]` entry.
#[derive(Debug, Clone, Serialize)]
pub struct RuleLine {
    /// normalized pool-relative prefix.
    pub path: String,
    /// `single`, `mirror-2` or `ec-4-2`.
    pub protection: String,
}

/// The whole document `pool status --json` prints.
#[derive(Debug, Clone, Serialize)]
pub struct StatusReport {
    /// version of this schema.
    pub schema: u32,
    /// `healthy`, `degraded` or `not measured`.
    pub state: String,
    /// why the state is not `healthy`, one reason per line.
    pub reasons: Vec<String>,
    /// the pool.
    pub pool: PoolLine,
    /// the catalog file.
    pub catalog: CatalogLine,
    /// the chunk usage numbers, when there is a catalog.
    pub usage: Option<ChunkBlock>,
    /// the four numbers.
    pub capacity: CapacityBlock,
    /// the allocation numbers Windows sees under the default protection.
    pub allocation: AllocationBlock,
    /// one line per member, in the document's order.
    pub members: Vec<MemberNumbers>,
    /// declared failure domains.
    pub domains: Vec<DomainLine>,
    /// the `[pool.chunks].rules` table.
    pub rules: Vec<RuleLine>,
}

/// `pool status`.
pub(crate) fn run(
    context: &Context,
    name: Option<&str>,
    json: bool,
    verbose: bool,
) -> Result<Report, CliError> {
    let pool = pool_of_document(context, name)?;
    let path = context.catalog_path(&pool.name);
    let facts = match Catalog::open(&path)? {
        Some(catalog) => Some(catalog.facts(context.now_ms)?),
        None => None,
    };
    let report = build(context, &pool, facts.as_ref(), None, &path)?;

    if json {
        return Ok(Report::done(super::json(&report)?));
    }
    Ok(Report::done(text(&report, verbose)))
}

/// The report from already-read facts (or the reason there are none).
///
/// Shared by `pool status` and the pool block of `s3drive status`, so the two
/// screens cannot disagree about a number, a state or a reason.
pub(crate) fn report(
    pool: &PoolConfig,
    facts: Option<&Facts>,
    catalog_problem: Option<String>,
    path: &std::path::Path,
    now_ms: u64,
) -> Result<StatusReport, CliError> {
    let context = Context {
        config_path: std::path::PathBuf::new(),
        data_dir: std::path::PathBuf::new(),
        now_ms,
    };
    build(&context, pool, facts, catalog_problem, path)
}

fn build(
    context: &Context,
    pool: &PoolConfig,
    facts: Option<&Facts>,
    catalog_problem: Option<String>,
    path: &std::path::Path,
) -> Result<StatusReport, CliError> {
    let lines = capacity::lines(pool, facts, context.now_ms)?;
    let totals = if facts.is_some() {
        capacity::totals(pool, &lines, context.now_ms)
    } else {
        Ok(PoolTotals {
            total: static_claim(pool),
            used: 0,
            reserved: 0,
            pending_uploads: 0,
            free: 0,
            reachable_bytes: 0,
            reported_usage: None,
            members_without_limit: Vec::new(),
            confidence: Confidence::Unknown,
        })
    };
    let measured = facts.is_some();
    let refusal = totals.as_ref().err().map(ToString::to_string);
    let totals = totals.ok().filter(|_| measured);
    let pool_total = if facts.is_some() {
        totals.as_ref().and_then(|totals| totals.total)
    } else {
        static_claim(pool)
    };
    let allocation = capacity::allocation_of(pool, totals.as_ref(), pool_total);
    let policy = ChunkPolicy::from_section(&pool.chunks);
    let protection = capacity::protection_label(policy.protection);
    let (state, reasons) = state_of(facts, catalog_problem.as_deref());
    let present = facts.is_some() || catalog_problem.is_some();

    Ok(StatusReport {
        schema: STATUS_SCHEMA,
        state,
        reasons,
        pool: PoolLine {
            name: pool.name.clone(),
            drive_letter: pool.normalized_drive_letter(),
            consistency: consistency_label(pool),
            enabled: pool.enabled,
            control_member: pool.metadata.member.clone(),
            members: pool.members.len(),
            chunk_size: policy.chunk_size,
            default_protection: protection.to_owned(),
            dedup: pool.chunks.dedup.as_str().to_owned(),
        },
        catalog: CatalogLine {
            path: shown(path),
            present,
            schema_version: facts.map(|facts| facts.schema_version),
            format_version: facts.map(|facts| facts.format_version),
            epoch: facts.map(|facts| facts.epoch.clone()),
            seq: facts.map(|facts| facts.seq),
            problem: catalog_problem,
        },
        usage: facts.map(usage_block),
        capacity: CapacityBlock {
            mode: pool.capacity.mode.as_str().to_owned(),
            total_source: capacity::source_of(pool.capacity.mode).to_owned(),
            total: pool_total,
            used: totals.as_ref().map(|totals| totals.used),
            reserved: totals.as_ref().map(|totals| totals.reserved),
            pending_uploads: totals.as_ref().map(|totals| totals.pending_uploads),
            free: totals.as_ref().map(|totals| totals.free),
            reachable: totals.as_ref().map(|totals| totals.reachable_bytes),
            reported: totals.as_ref().and_then(|totals| totals.reported_usage),
            confidence: totals
                .as_ref()
                .map_or(Confidence::Unknown, |totals| totals.confidence)
                .as_str()
                .to_owned(),
            computed: "total - max(indexed, reported) - reserved - reserve, per member, saturating at zero"
                .to_owned(),
            source: "the larger of our own ledger and the provider's figure, per member".to_owned(),
            refusal,
        },
        allocation,
        members: lines
            .iter()
            .map(|line| MemberNumbers::of(line, context.now_ms))
            .collect(),
        domains: domains_of(pool),
        rules: pool
            .chunks
            .rules
            .iter()
            .map(|rule| RuleLine {
                path: rule.path.clone(),
                protection: rule.protection.as_str().to_owned(),
            })
            .collect(),
    })
}

fn usage_block(facts: &Facts) -> ChunkBlock {
    let analytics = &facts.analytics;
    ChunkBlock {
        logical: analytics.logical,
        unique: analytics.unique,
        data_stored: analytics.data_stored,
        parity_stored: analytics.parity_stored,
        physical: analytics.physical,
        files: analytics.files,
        chunks: analytics.chunks,
        pieces: analytics.pieces,
        generations: facts.generations,
        open_transactions: facts.open_transactions,
        open_piece_intents: facts.open_piece_intents,
        stale_piece_intents: facts.stale_intents,
        stale_transactions: facts.stale_transactions,
        pending_uploads: analytics.pending_uploads,
        pending_migrations: analytics.pending_migrations,
        gc_candidates: facts.gc_candidates,
        gc_candidate_bytes: facts.gc_candidate_bytes,
        degraded_members: analytics.degraded_members,
        oldest_open_age_ms: facts.oldest_open_age_ms,
        gc_oldest_marked_age_ms: facts.gc_oldest_marked_age_ms,
        // the store's in-process counter; a one-shot report cannot read it
        journal_behind: None,
    }
}

/// `healthy`, `degraded` or `not measured`, with the reasons beside it.
///
/// Nothing here invents a state: a pool with no catalog is `not measured`
/// (the reason says why), a member whose recorded health is not `healthy` or
/// an open piece intent/transaction older than the recovery grace is
/// `degraded`, and everything else that measured clean is `healthy`.
fn state_of(facts: Option<&Facts>, catalog_problem: Option<&str>) -> (String, Vec<String>) {
    let Some(facts) = facts else {
        let reason = catalog_problem.map_or_else(
            || "this machine has never mounted the pool, so nothing was measured".to_owned(),
            |problem| problem.to_owned(),
        );
        return (UNMEASURED.to_owned(), vec![reason]);
    };
    let mut reasons = Vec::new();
    for row in &facts.members {
        if row.health != HEALTHY {
            reasons.push(format!(
                "member {}: {}/{}",
                row.id, row.health, row.lifecycle
            ));
        }
    }
    let grace = crate::engine_state::human_age(crate::pool::catalog::INTENT_GRACE_MS / 1_000);
    if facts.stale_intents > 0 {
        reasons.push(if facts.stale_intents == 1 {
            format!("1 open piece intent is untouched for over {grace}")
        } else {
            format!(
                "{} open piece intents are untouched for over {grace}",
                facts.stale_intents
            )
        });
    }
    if facts.stale_transactions > 0 {
        reasons.push(if facts.stale_transactions == 1 {
            format!("1 open chunk transaction is untouched for over {grace}")
        } else {
            format!(
                "{} open chunk transactions are untouched for over {grace}",
                facts.stale_transactions
            )
        });
    }
    if reasons.is_empty() {
        (HEALTHY.to_owned(), Vec::new())
    } else {
        (DEGRADED.to_owned(), reasons)
    }
}

/// The claim the document makes when no ledger has been read.
///
/// A quota pool whose members declare no limit claims nothing: `0` there would
/// read as "full", and nobody said that.
fn static_claim(pool: &PoolConfig) -> Option<u64> {
    match pool.capacity.mode {
        s3drive_pool::CapacityMode::Provider => None,
        _ => Some(pool.static_capacity_claim()).filter(|claim| *claim > 0),
    }
}

fn consistency_label(pool: &PoolConfig) -> String {
    match pool.consistency {
        s3drive_config::ConsistencyMode::Exclusive => "exclusive",
        s3drive_config::ConsistencyMode::Readonly => "readonly",
        s3drive_config::ConsistencyMode::Optimistic => "optimistic",
    }
    .to_owned()
}

/// Declared failure domains grouped from the document's members.
pub(crate) fn domains_of(pool: &PoolConfig) -> Vec<DomainLine> {
    let model = pool.to_pool().ok();
    let mut domains: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for member in &pool.members {
        let domain = MemberId::new(member.id.clone())
            .ok()
            .and_then(|id| model.as_ref().and_then(|pool| pool.member(&id)))
            .map(|spec| spec.failure_domain().key())
            .or_else(|| member.failure_domain.as_ref().map(|domain| domain.key()))
            .unwrap_or_else(|| format!("provider:{}", member.provider.label()));
        domains.entry(domain).or_default().push(member.id.clone());
    }
    domains
        .into_iter()
        .map(|(domain, members)| DomainLine { domain, members })
        .collect()
}

pub(crate) fn text(report: &StatusReport, verbose: bool) -> String {
    let member_word = if report.pool.members == 1 {
        "member"
    } else {
        "members"
    };
    let enabled_word = if report.pool.enabled {
        "enabled"
    } else {
        "disabled"
    };
    let mut out = format!(
        "pool:     {} ({} {}, {}, {} {})\n",
        report.pool.name,
        report.pool.members,
        member_word,
        report.pool.drive_letter,
        report.pool.consistency,
        enabled_word
    );
    if report.state == HEALTHY {
        out.push_str("state:    healthy\n");
    } else {
        out.push_str(&format!("state:    {}\n", report.state));
        for reason in &report.reasons {
            out.push_str(&format!("          {reason}\n"));
        }
    }
    out.push_str(&format!(
        "chunks:   {} chunks, {} protection, dedup {}; {} rule(s)\n",
        crate::cache::human_bytes(report.pool.chunk_size),
        report.pool.default_protection,
        report.pool.dedup,
        report.rules.len()
    ));

    if let Some(problem) = &report.catalog.problem {
        out.push_str(&format!(
            "catalog:  {} (unreadable: {problem})\n",
            report.catalog.path
        ));
    } else {
        match (report.catalog.present, report.catalog.seq) {
            (false, _) => out.push_str(&format!(
                "catalog:  {} (not created yet: this machine has never mounted the pool)\n",
                report.catalog.path
            )),
            (true, seq) => out.push_str(&format!(
                "catalog:  {} (schema v{}, format {}, seq {})\n",
                report.catalog.path,
                report.catalog.schema_version.unwrap_or(0),
                report.catalog.format_version.unwrap_or(0),
                seq.unwrap_or(0)
            )),
        }
    }

    match &report.usage {
        None => out.push_str("usage:    not measured (no catalog)\n"),
        Some(usage) => {
            out.push_str(&format!(
                "usage:    logical {}, unique {}, data {}, parity {}, physical {}\n",
                crate::cache::human_bytes(usage.logical),
                crate::cache::human_bytes(usage.unique),
                crate::cache::human_bytes(usage.data_stored),
                crate::cache::human_bytes(usage.parity_stored),
                crate::cache::human_bytes(usage.physical),
            ));
            out.push_str(&format!(
                "          {} {}, {} chunks, {} pieces, {} generations\n",
                usage.files,
                if usage.files == 1 { "file" } else { "files" },
                usage.chunks,
                usage.pieces,
                usage.generations,
            ));
            let stale = usage.stale_piece_intents + usage.stale_transactions;
            let mut tail = String::new();
            if stale > 0 {
                tail.push_str(&format!(
                    ", {stale} stale (> {})",
                    crate::engine_state::human_age(crate::pool::catalog::INTENT_GRACE_MS / 1_000)
                ));
            }
            if let Some(age) = usage.oldest_open_age_ms {
                tail.push_str(&format!(
                    ", oldest open {}",
                    crate::engine_state::human_age(age / 1_000)
                ));
            }
            out.push_str(&format!(
                "journal:  {} open transaction(s), {} open piece intent(s), {} pending migration(s){tail}; \
                 journal_behind not measured (in-process counter of a running mount)\n",
                usage.open_transactions,
                usage.open_piece_intents,
                usage.pending_migrations,
            ));
            let mut gc_tail = String::new();
            if let Some(age) = usage.gc_oldest_marked_age_ms {
                gc_tail.push_str(&format!(
                    ", oldest marked {}",
                    crate::engine_state::human_age(age / 1_000)
                ));
            }
            out.push_str(&format!(
                "gc:       {} candidate(s) ({} estimated{gc_tail}), {} pending upload(s), {} degraded member(s)\n",
                usage.gc_candidates,
                crate::cache::human_bytes(usage.gc_candidate_bytes),
                usage.pending_uploads,
                usage.degraded_members,
            ));
        }
    }

    out.push_str(&capacity_text(report));
    out.push_str(&allocation_text(report));
    out.push_str(&domains_text(report));
    out.push_str(&rules_text(report));
    out.push_str(&members_text(report, verbose));
    out
}

fn capacity_text(report: &StatusReport) -> String {
    let capacity = &report.capacity;
    let mut out = format!(
        "capacity: total {} ({} mode: {})\n",
        bytes_of(capacity.total),
        capacity.mode,
        capacity.total_source
    );
    if let Some(refusal) = &capacity.refusal {
        out.push_str(&format!("          the pool refuses a total: {refusal}\n"));
        return out;
    }
    if capacity.used.is_none() {
        out.push_str(
            "          used not measured, reserved not measured, free not measured \
             (no catalog on this machine, so nothing was read)\n",
        );
        return out;
    }
    out.push_str(&format!(
        "          used {}, reserved {}, free {}\n",
        words(&capacity.used, bytes_of),
        words(&capacity.reserved, bytes_of),
        words(&capacity.free, bytes_of)
    ));
    out.push_str(&format!("          computed as {}\n", capacity.computed));
    out.push_str(&format!(
        "          source: {}; confidence {}\n",
        capacity.source, capacity.confidence
    ));
    if let Some(reported) = capacity.reported {
        out.push_str(&format!(
            "          every member reported a figure: {} in total (a report, not free space)\n",
            crate::cache::human_bytes(reported)
        ));
    }
    out
}

fn allocation_text(report: &StatusReport) -> String {
    let allocation = &report.allocation;
    let mut out = format!(
        "alloc:    usable total {}, usable free {} ({} protection, {} declared domain(s))\n",
        crate::cache::human_bytes(allocation.total),
        allocation
            .free
            .map_or_else(|| "not measured".to_owned(), crate::cache::human_bytes),
        allocation.protection,
        allocation.declared_domains,
    );
    out.push_str(&format!(
        "          formula: {}; {}\n",
        capacity::ALLOCATION_FORMULA,
        capacity::ALLOCATION_NOTE
    ));
    out
}

fn domains_text(report: &StatusReport) -> String {
    let mut out = String::from("domains:  ");
    if report.domains.is_empty() {
        out.push_str("(none)\n");
        return out;
    }
    let parts: Vec<String> = report
        .domains
        .iter()
        .map(|line| format!("{} ({})", line.domain, line.members.join(", ")))
        .collect();
    out.push_str(&parts.join("; "));
    out.push('\n');
    out
}

fn rules_text(report: &StatusReport) -> String {
    if report.rules.is_empty() {
        return String::from("rules:    none beyond the default protection\n");
    }
    let mut out = String::from("rules:\n");
    for rule in &report.rules {
        out.push_str(&format!("  {} -> {}\n", rule.path, rule.protection));
    }
    out
}

fn members_text(report: &StatusReport, verbose: bool) -> String {
    let mut out = String::from("members:\n");
    if report.members.is_empty() {
        out.push_str("  (none)\n");
        return out;
    }
    for member in &report.members {
        out.push_str(&format!(
            "  {:<14} {:<22} used {:>10}  reserved {:>10}\n",
            member.id,
            format!(
                "{}/{}",
                member.health.as_deref().unwrap_or("unknown"),
                member.lifecycle.as_deref().unwrap_or("unknown")
            ),
            words(&member.used, bytes_of),
            words(&member.reserved, bytes_of)
        ));
        if verbose {
            let mut parts = vec![format!("free {}", words(&member.free, bytes_of))];
            if let Some(confidence) = &member.confidence {
                parts.push(format!("confidence {confidence}"));
            }
            if let Some(figure) = &member.reported {
                parts.push(format!(
                    "provider {} from {} (age {})",
                    crate::cache::human_bytes(figure.value),
                    figure.source,
                    super::age_ms(figure.age_ms)
                ));
            }
            if let Some(indexed) = member.indexed_used {
                parts.push(format!("our ledger {}", crate::cache::human_bytes(indexed)));
            }
            if !member.write_eligible {
                parts.push("takes no new pieces".to_owned());
            }
            if !member.documented {
                parts.push("no longer in the document".to_owned());
            }
            out.push_str(&format!("  {:<14} {}\n", "", parts.join("; ")));
        }
    }
    out
}

/// A number, or the word for its absence.
fn words(value: &Option<u64>, render: fn(Option<u64>) -> String) -> String {
    render(*value)
}
