//! `s3drive pool analytics [name] [--days N] [--json]`: the chunk-model
//! usage report and day history.
//!
//! Reads the chunk catalog only: `chunk_view` (logical/unique/data/parity/
//! physical, files/chunks/pieces, pending work, degraded members),
//! `chunk_rollup` samples today into `counters_daily` with the operator's own
//! prices (`[pool.members.cost]`), and `chunk_history` prints the stored days.
//! A member without a price contributes no cost (`null`, never zero); mixed
//! currencies are refused, exactly as the analytics crate decides.
//!
//! Exit codes: 0 done; 1 a refusal (no chunk catalog, mixed currencies, an
//! unreadable counter row); 26 a v1/v2 catalog with the migrate hint.

use s3drive_analytics::{
    ChunkAnalytics, ChunkDailyRow, ChunkDaySummary, ChunkGcSummary, Day, chunk_gc_candidates,
    chunk_generations, chunk_history, chunk_open_transactions, chunk_rollup, chunk_view,
};
use serde::Serialize;

use super::catalog::Catalog;
use super::{Context, Report, bytes_of, load_document, pool_of, shown};
use crate::error::CliError;

const SCHEMA: u32 = 1;

#[derive(Debug, Serialize)]
struct AnalyticsReport {
    schema: u32,
    pool: String,
    days: u32,
    view: ChunkAnalytics,
    gc: ChunkGcSummary,
    generations: u64,
    open_transactions: u64,
    today: ChunkDailyRow,
    history: Vec<ChunkDaySummary>,
}

/// `pool analytics [name] [--days N] [--json]`.
pub(crate) fn run(
    context: &Context,
    name: Option<&str>,
    days: u32,
    json: bool,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let document = pool_of(&config, context, name)?;
    let path = context.catalog_path(&document.name);
    let Some(catalog) = Catalog::open(&path)? else {
        return Err(CliError::message(format!(
            "there is no pool catalog at {}; nothing has mounted {:?} on this machine, so there is \
             nothing to report",
            shown(&path),
            document.name
        )));
    };
    let conn = catalog.connection();
    catalog.require_chunk_schema()?;
    let model = document
        .to_pool()
        .map_err(|error| CliError::Pool(super::PoolError::Document(error.to_string())))?;
    let mut costs = s3drive_analytics::CostModel::new();
    for spec in model.members.iter() {
        if spec.cost.has_figures() {
            costs = costs.with_price(spec.id.clone(), spec.cost.clone());
        }
    }
    let view = chunk_view(conn, None).map_err(analytics_error)?;
    let gc = chunk_gc_candidates(conn).map_err(analytics_error)?;
    let generations = chunk_generations(conn).map_err(analytics_error)?;
    let open_transactions = chunk_open_transactions(conn).map_err(analytics_error)?;
    let Some(today) = Day::from_unix_ms(context.now_ms) else {
        return Err(CliError::message(
            "the clock is outside the range the day buckets can name",
        ));
    };
    let today_row = chunk_rollup(conn, today, &costs, context.now_ms).map_err(analytics_error)?;
    let history = chunk_history(conn, days, context.now_ms, &costs).map_err(analytics_error)?;
    let report = AnalyticsReport {
        schema: SCHEMA,
        pool: document.name.clone(),
        days,
        view,
        gc,
        generations,
        open_transactions,
        today: today_row,
        history,
    };
    if json {
        return Ok(Report::done(super::json(&report)?));
    }
    Ok(Report::done(render(&report)))
}

fn analytics_error(error: s3drive_analytics::AnalyticsError) -> CliError {
    CliError::message(format!(
        "the chunk analytics could not be computed: {error}"
    ))
}

fn render(report: &AnalyticsReport) -> String {
    let view = &report.view;
    let mut out = format!(
        "pool:      {}\nusage:     logical {}, unique {}, data {}, parity {}, physical {}\n\
         catalog:   {} files, {} chunks, {} pieces, {} generations, {} open transaction(s)\n\
         pending:   {} upload(s), {} piece move(s), {} degraded member(s)\n\
         gc:        {} candidate(s), {} estimated\n",
        report.pool,
        bytes_of(Some(view.logical)),
        bytes_of(Some(view.unique)),
        bytes_of(Some(view.data_stored)),
        bytes_of(Some(view.parity_stored)),
        bytes_of(Some(view.physical)),
        view.files,
        view.chunks,
        view.pieces,
        report.generations,
        report.open_transactions,
        view.pending_uploads,
        view.pending_migrations,
        view.degraded_members,
        report.gc.candidates,
        bytes_of(Some(report.gc.bytes_estimate))
    );
    let today = &report.today;
    out.push_str(&format!(
        "today {}: {} file(s), logical {}, physical {}, traffic: {} put(s) ({} written), {} \
         get(s) ({} read), {} delete(s)\n",
        today.day,
        today.files,
        bytes_of(Some(today.logical_bytes.value)),
        bytes_of(Some(today.physical_bytes.value)),
        today.traffic.puts,
        bytes_of(Some(today.traffic.bytes_written)),
        today.traffic.gets,
        bytes_of(Some(today.traffic.bytes_read)),
        today.traffic.deletes,
    ));
    let today_cost = money(today.cost.as_ref());
    out.push_str(&format!(
        "  cost: {today_cost} (modelled from the members' stated prices)\n"
    ));
    for member in &today.members {
        out.push_str(&format!(
            "  {}: {} file(s), physical {}, traffic {} put(s)/{} get(s), cost {}\n",
            member.member,
            member.files,
            bytes_of(Some(member.physical_bytes.value)),
            member.traffic.puts,
            member.traffic.gets,
            money(member.cost.as_ref())
        ));
    }
    out.push_str(&format!(
        "history:   last {} day(s), {} recorded day(s)\n",
        report.days,
        report.history.len()
    ));
    for day in &report.history {
        out.push_str(&format!(
            "  {}: {} file(s), logical {}, physical {}, {} put(s)/{} get(s), read {}, cost {}\n",
            day.day,
            day.files,
            bytes_of(Some(day.logical_bytes.value)),
            bytes_of(Some(day.physical_sampled.value)),
            day.traffic.puts,
            day.traffic.gets,
            bytes_of(Some(day.traffic.bytes_read)),
            money(day.cost.as_ref())
        ));
    }
    out
}

fn money(cost: Option<&s3drive_analytics::Money>) -> String {
    match cost {
        Some(money) => format!(
            "{:.4} {}",
            money.micros as f64 / 1_000_000.0,
            money.currency.as_str()
        ),
        None => "not priced".to_owned(),
    }
}
