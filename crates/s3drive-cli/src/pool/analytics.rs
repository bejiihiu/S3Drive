//! `s3drive pool analytics`: usage history and the modelled cost.
//!
//! The whole body of the report is `s3drive_analytics::view`, and this file only
//! decides how it reads on a screen. The crate already refuses the mistakes that
//! matter -- there is no `Add` for two figures of different sources, a member
//! with no stated price contributes no cost, a pool of two currencies sums
//! nothing -- so the one rule here is the label: **a cost is an estimate from the
//! prices the operator stated, not a bill**, and every figure prints the source
//! it came from.
//!
//! It is also the command's one write: today's sample is rolled up and the history
//! is pruned to the retention window before the report is read, so `pool analytics`
//! is why history exists at all and why it does not grow forever. Both are explicit
//! calls made by this run — nothing samples or prunes on a timer.
//!
//! A number that does not exist prints as words: `configured` when no member
//! states a limit, `physical_reported` unless *every* member's provider stated a
//! figure, and a day with no recorded traffic is absent rather than a row of
//! zeroes.

use super::catalog::Catalog;
use super::{Context, Report, pool_of_document, shown};
use crate::error::CliError;
use s3drive_analytics::{
    CostModel, Day, Figure, Money, PoolAnalytics, ViewRequest, prune, rollup, view,
};
use s3drive_config::PoolConfig;
use s3drive_pool::{Cost, MemberId};
use serde::Serialize;

/// The label that keeps the cost column honest. It is in the text and in the
/// JSON, because a number copied out of a report loses its paragraph.
pub const COST_LABEL: &str = "estimate from stated prices, not a bill";

/// `pool analytics`.
pub(crate) fn run(
    context: &Context,
    name: Option<&str>,
    days: u32,
    json: bool,
) -> Result<Report, CliError> {
    let pool = pool_of_document(context, name)?;
    let path = context.catalog_path(&pool.name);
    let Some(catalog) = Catalog::open(&path)? else {
        return Ok(Report::done(format!(
            "pool:     {} ()\ncatalog:  {} (not created yet: no history, and nothing is invented)\n",
            pool.name,
            shown(&path)
        )));
    };
    let costs = cost_model(&pool)?;
    // the on-demand half of the analytics promise: `pool analytics` is where a day is
    // sampled (rollup only writes its own three sample columns) and where the window
    // the document promises is enforced (prune removes rows older than it). Nothing runs
    // by itself: a mount opens no timer for this.
    let day = Day::from_unix_ms(context.now_ms);
    if let Some(day) = day {
        rollup(catalog.connection(), day, &costs, context.now_ms).map_err(|error| {
            CliError::message(format!(
                "today's sample could not be rolled up in {}: {error}",
                shown(&path)
            ))
        })?;
        prune(
            catalog.connection(),
            s3drive_analytics::DEFAULT_ANALYTICS_DAYS,
            day,
        )
        .map_err(|error| {
            CliError::message(format!(
                "the history in {} could not be pruned to the last {} days: {error}",
                shown(&path),
                s3drive_analytics::DEFAULT_ANALYTICS_DAYS
            ))
        })?;
    }
    let analytics = view(
        catalog.connection(),
        ViewRequest::new(days, context.now_ms, &costs),
    )
    .map_err(|error| {
        CliError::message(format!(
            "the pool analytics could not be read from {}: {error}",
            shown(&path)
        ))
    })?;

    let report = AnalyticsReport {
        schema: super::STATUS_SCHEMA,
        pool: pool.name.clone(),
        catalog: shown(&path),
        cost_label: COST_LABEL.to_owned(),
        analytics,
    };
    if json {
        return Ok(Report::done(super::json(&report)?));
    }
    Ok(Report::done(text(&report, context.now_ms)))
}

/// The JSON document `pool analytics --json` prints.
#[derive(Debug, Clone, Serialize)]
pub struct AnalyticsReport {
    /// version of this schema.
    pub schema: u32,
    /// the pool.
    pub pool: String,
    /// the catalog file that was read.
    pub catalog: String,
    /// what the cost column is, in words.
    pub cost_label: String,
    /// everything the analytics crate answered, figures with their sources.
    pub analytics: PoolAnalytics,
}

/// The operators' prices, from `[pool.members.cost]`.
///
/// The config layer owns the document and the analytics crate the arithmetic, so
/// this is the one bridge: a member with no figures stays unset, and a member
/// whose table is all zeroes is "nobody filled it in", which the model itself
/// refuses to read as free.
fn cost_model(pool: &PoolConfig) -> Result<CostModel, CliError> {
    let mut model = CostModel::new();
    for member in &pool.members {
        let id = MemberId::new(member.id.clone()).map_err(|error| {
            CliError::message(format!("pool.members.{}.id: {error}", member.id))
        })?;
        model = model.with_price(
            id,
            Cost {
                storage_per_gib_month_micros: member.cost.storage_per_gib_month.0,
                class_a_per_1k_micros: member.cost.class_a_per_1k.0,
                class_b_per_1k_micros: member.cost.class_b_per_1k.0,
                egress_per_gib_micros: member.cost.egress_per_gib.0,
                currency: member.cost.currency.clone(),
            },
        );
    }
    Ok(model)
}

fn text(report: &AnalyticsReport, now_ms: u64) -> String {
    let analytics = &report.analytics;
    let mut out = format!("pool:       {}\n", report.pool);
    out.push_str(&format!("catalog:    {}\n", report.catalog));
    out.push_str(&format!(
        "configured: {}\n",
        figure_or_words(
            analytics.configured,
            "not stated (no member declares a capacity_limit)",
            now_ms
        )
    ));
    out.push_str(&format!(
        "logical:    {}\n",
        figure(&analytics.logical, now_ms)
    ));
    out.push_str(&format!(
        "physical:   {} (replication multiplies this one)\n",
        figure(&analytics.physical_indexed, now_ms)
    ));
    out.push_str(&format!(
        "reported:   {}\n",
        figure_or_words(
            analytics.physical_reported,
            "not stated (a provider figure the whole pool can add up needs every member to report one)",
            now_ms
        )
    ));
    out.push_str(&format!(
        "available:  {}\n",
        analytics.available.map_or_else(
            || "not stated (nothing declares a limit to subtract from)".to_owned(),
            |bytes| format!(
                "{} (the quota-mode arithmetic over the configured limits; `pool capacity` knows \
                 the mode)",
                crate::cache::human_bytes(bytes)
            )
        )
    ));
    out.push_str(&format!(
        "objects:    {} live, {} members ({} with a health other than healthy)\n",
        analytics.objects, analytics.members, analytics.degraded_members
    ));
    out.push_str(&format!(
        "pending:    {} multipart uploads, {} open move intents\n",
        analytics.pending_uploads, analytics.pending_migrations
    ));
    out.push_str(&format!(
        "cached:     {}\n",
        figure_or_words(
            analytics.cached_locally,
            "not asked (the cache is per mount, and this command does not open one)",
            now_ms
        )
    ));

    if analytics.days.is_empty() {
        out.push_str(&format!(
            "history:    no day has a recorded sample\ncost:       {} -- the figures above are \
             multiplied by the prices in [pool.members.cost], and a member with no price \
             contributes none\n",
            report.cost_label
        ));
        return out;
    }
    out.push_str(&format!(
        "history:    {} {} (oldest first)\n",
        analytics.days.len(),
        if analytics.days.len() == 1 {
            "day"
        } else {
            "days"
        }
    ));
    out.push_str(&format!(
        "            {:<12} {:>7} {:>12} {:>12} {:>9} {:>9}  {}\n",
        "day", "objects", "logical", "physical", "puts", "gets", "cost"
    ));
    for day in &analytics.days {
        out.push_str(&format!(
            "            {:<12} {:>7} {:>12} {:>12} {:>9} {:>9}  {}\n",
            day.day.to_string(),
            day.objects,
            crate::cache::human_bytes(day.logical_bytes.value),
            crate::cache::human_bytes(day.physical_sampled.value),
            day.traffic.puts,
            day.traffic.gets,
            day.cost
                .as_ref()
                .map_or_else(|| "not stated".to_owned(), money)
        ));
    }
    out.push_str(&format!(
        "cost:        {} -- the figures above are multiplied by the prices in [pool.members.cost], \
         and a member with no price contributes none\n",
        report.cost_label
    ));
    out
}

/// A stored figure with its source and how old the sample is.
fn figure(figure: &Figure, now_ms: u64) -> String {
    let age = now_ms.saturating_sub(figure.at_ms);
    format!(
        "{} ({}, sampled {})",
        crate::cache::human_bytes(figure.value),
        figure.source.as_str(),
        super::age_ms(Some(age))
    )
}

fn figure_or_words(figure: Option<Figure>, words: &str, now_ms: u64) -> String {
    figure.map_or_else(|| words.to_owned(), |figure| self::figure(&figure, now_ms))
}

/// Money as a person reads it: the currency's own code and six decimals, which
/// is the precision the model works in.
fn money(money: &Money) -> String {
    let sign = if money.micros < 0 { "-" } else { "" };
    let magnitude = money.micros.unsigned_abs();
    format!(
        "{sign}{}.{:06} {}",
        magnitude / 1_000_000,
        magnitude % 1_000_000,
        money.currency.as_str()
    )
}
