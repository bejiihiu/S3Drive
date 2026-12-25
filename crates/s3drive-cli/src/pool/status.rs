//! `s3drive pool status`: what the pool holds, and what each number means.
//!
//! Everything the design promises on this screen is here: per member health,
//! lifecycle, used and reserved; the pool's total and free *with the formula that
//! produced them*; journal rows still open; objects holding fewer copies than
//! their write promised; reserved bytes; and the capacity source with its age.
//!
//! Three rules the rendering keeps:
//!
//! - a number that does not exist prints as words, never as a zero -- "not
//!   stated", "not measured", "no provider figure" are answers, and `0 B` is a
//!   measurement nobody took;
//! - the used side is the *larger* of our ledger and the provider's figure, and
//!   the line says which of the two it was;
//! - `status` reports, it does not decide: a pool whose capacity arithmetic
//!   refuses (provider mode with a member that states no total) is printed with
//!   the refusal on the capacity line and leaves with 0. `pool capacity` is the
//!   command that exits 22.

use serde::Serialize;

use s3drive_capacity::Confidence;
use s3drive_replication::UnderReplicationReport;

use super::capacity::{self, MemberNumbers};
use super::catalog::{Catalog, Facts};
use super::{Context, Report, bytes_of, pool_of_document, shown};
use crate::error::CliError;

/// The schema version `--json` prints. One, like `status --json`.
pub const STATUS_SCHEMA: u32 = 1;

/// The pool as the document states it.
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
}

/// The catalog file that was read, or the fact that there is none.
#[derive(Debug, Clone, Serialize)]
pub struct CatalogLine {
    /// the file a mount would open.
    pub path: String,
    /// whether it exists.
    pub present: bool,
    /// live objects in it.
    pub live_objects: Option<u64>,
    /// the highest committed journal seq.
    pub seq: Option<u64>,
}

/// The pool's four numbers, and the two sentences that keep them honest.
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
    /// reservations plus unfinished multipart parts.
    pub reserved: Option<u64>,
    /// the unfinished-multipart part of it.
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

/// The journal's state.
#[derive(Debug, Clone, Serialize)]
pub struct JournalBlock {
    /// rows that are not committed or abandoned.
    pub open: u64,
    /// rows in the file.
    pub rows: u64,
    /// the highest committed seq.
    pub seq: u64,
}

/// How much of the pool is below the copy count it promised.
#[derive(Debug, Clone, Serialize)]
pub struct ReplicationBlock {
    /// objects holding fewer copies than their write recorded.
    pub objects: u64,
    /// those objects' logical bytes.
    pub bytes: u64,
    /// per member, the bytes of the copies it lost.
    pub members_missing: Vec<MissingOut>,
}

/// One member that has to grow back.
#[derive(Debug, Clone, Serialize)]
pub struct MissingOut {
    /// member id.
    pub member: String,
    /// bytes of the copies it lost.
    pub bytes: u64,
}

/// The whole document `pool status --json` prints.
#[derive(Debug, Clone, Serialize)]
pub struct StatusReport {
    /// version of this schema.
    pub schema: u32,
    /// the pool.
    pub pool: PoolLine,
    /// the catalog file.
    pub catalog: CatalogLine,
    /// the four numbers.
    pub capacity: CapacityBlock,
    /// one line per member, in the document's order.
    pub members: Vec<MemberNumbers>,
    /// the journal, when there is a catalog.
    pub journal: Option<JournalBlock>,
    /// under-replication, when there is a catalog.
    pub replication: Option<ReplicationBlock>,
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
    let catalog = Catalog::open(&path)?;
    let facts = match &catalog {
        Some(catalog) => Some(catalog.facts()?),
        None => None,
    };
    let report = build(context, &pool, facts.as_ref(), &path)?;

    if json {
        return Ok(Report::done(super::json(&report)?));
    }
    Ok(Report::done(text(&report, verbose)))
}

fn build(
    context: &Context,
    pool: &s3drive_config::PoolConfig,
    facts: Option<&Facts>,
    path: &std::path::Path,
) -> Result<StatusReport, CliError> {
    let lines = capacity::lines(pool, facts, context.now_ms)?;
    let totals = if facts.is_some() {
        capacity::totals(pool, &lines, context.now_ms)
    } else {
        Ok(s3drive_capacity::PoolTotals {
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

    Ok(StatusReport {
        schema: STATUS_SCHEMA,
        pool: PoolLine {
            name: pool.name.clone(),
            drive_letter: pool.normalized_drive_letter(),
            consistency: consistency_label(pool),
            enabled: pool.enabled,
            control_member: pool.metadata.member.clone(),
            members: pool.members.len(),
        },
        catalog: CatalogLine {
            path: shown(path),
            present: facts.is_some(),
            live_objects: facts.map(Facts::live_objects),
            seq: facts.map(|facts| facts.seq),
        },
        capacity: CapacityBlock {
            mode: pool.capacity.mode.as_str().to_owned(),
            total_source: capacity::source_of(pool.capacity.mode).to_owned(),
            total: if facts.is_some() {
                totals.as_ref().and_then(|totals| totals.total)
            } else {
                static_claim(pool)
            },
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
        members: lines
            .iter()
            .map(|line| MemberNumbers::of(line, context.now_ms))
            .collect(),
        journal: facts.map(|facts| JournalBlock {
            open: facts.journal_open,
            rows: facts.journal_rows,
            seq: facts.seq,
        }),
        replication: facts.map(replication),
    })
}

/// The claim the document makes when no ledger has been read.
///
/// A quota pool whose members declare no limit claims nothing: `0` there would
/// read as "full", and nobody said that.
fn static_claim(pool: &s3drive_config::PoolConfig) -> Option<u64> {
    match pool.capacity.mode {
        s3drive_pool::CapacityMode::Provider => None,
        _ => Some(pool.static_capacity_claim()).filter(|claim| *claim > 0),
    }
}

fn consistency_label(pool: &s3drive_config::PoolConfig) -> String {
    match pool.consistency {
        s3drive_config::ConsistencyMode::Exclusive => "exclusive",
        s3drive_config::ConsistencyMode::Readonly => "readonly",
        s3drive_config::ConsistencyMode::Optimistic => "optimistic",
    }
    .to_owned()
}

/// How many objects hold fewer copies than their write promised.
///
/// The reading is `s3drive-replication`'s own (`UnderReplicationReport`), so this
/// screen and `pool repair` cannot disagree about what "present" means: a copy on
/// an offline member is unreachable, not missing, and an unreachable copy is not a
/// shortfall.
fn replication(facts: &Facts) -> ReplicationBlock {
    let mut report = UnderReplicationReport::new();
    for (object, locations) in &facts.objects {
        // a member id in a row that the pool crate refuses is a row written by
        // hand; it counts in the totals and names nobody
        let _ = report.record(object, locations);
    }
    ReplicationBlock {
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

fn text(report: &StatusReport, verbose: bool) -> String {
    let mut out = format!(
        "pool:     {} ({} {}, {}, {} {})\n",
        report.pool.name,
        report.pool.members,
        if report.pool.members == 1 {
            "member"
        } else {
            "members"
        },
        report.pool.drive_letter,
        report.pool.consistency,
        if report.pool.enabled {
            "enabled"
        } else {
            "disabled"
        }
    );

    match (report.catalog.present, report.catalog.live_objects) {
        (false, _) => out.push_str(&format!(
            "catalog:  {} (not created yet: this machine has never mounted the pool)\n",
            report.catalog.path
        )),
        (true, live) => out.push_str(&format!(
            "catalog:  {} ({} live {}, seq {})\n",
            report.catalog.path,
            live.unwrap_or(0),
            if live == Some(1) { "object" } else { "objects" },
            report.catalog.seq.unwrap_or(0)
        )),
    }

    out.push_str(&capacity_text(report));

    match &report.journal {
        None => out.push_str("journal:  not created yet\n"),
        Some(journal) => {
            if journal.open == 0 {
                out.push_str(&format!(
                    "journal:  no open rows of {} (seq {})\n",
                    journal.rows, journal.seq
                ));
            } else {
                out.push_str(&format!(
                    "journal:  {} open {} of {} (seq {})\n",
                    journal.open,
                    if journal.open == 1 { "row" } else { "rows" },
                    journal.rows,
                    journal.seq
                ));
            }
        }
    }

    match &report.replication {
        None => out.push_str("copies:   not measured (no catalog)\n"),
        Some(replication) if replication.objects == 0 => {
            out.push_str("copies:   every object holds the copies its write promised\n");
        }
        Some(replication) => {
            out.push_str(&format!(
                "copies:   {} {} fewer copies than promised ({})\n",
                replication.objects,
                if replication.objects == 1 {
                    "object holds"
                } else {
                    "objects hold"
                },
                crate::cache::human_bytes(replication.bytes)
            ));
            for missing in &replication.members_missing {
                out.push_str(&format!(
                    "          {} lost {} (a copy that answered 404, so this is not an offline member)\n",
                    missing.member,
                    crate::cache::human_bytes(missing.bytes)
                ));
            }
        }
    }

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
                parts.push("takes no new objects".to_owned());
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
