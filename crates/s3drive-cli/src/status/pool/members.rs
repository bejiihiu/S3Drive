//! Document plus catalog, one row per member: the four numbers, health and
//! lifecycle, and the two axes that decide whether anybody may write there.
//!
//! The arithmetic is [`s3drive_capacity`]'s (`capacity_info`), so this table and
//! the admission decision cannot disagree about what a member may take. The
//! catalog's own spellings of health and lifecycle are parsed here and nowhere
//! else: an unknown word is "not observed", never a guess, and such a member is
//! simply not a placement candidate.

use s3drive_capacity::{
    MemberCapacity, PoolLimits, PoolMember as CapacityMember, PoolTotals, capacity_info,
    pool_totals,
};
use s3drive_config::PoolConfig;
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle};

use super::facts::Facts;
use super::{Figure, MemberLine, ProviderFigure, limits};
/// One line per member: the document's members first, then any the catalog still
/// holds. A member the document dropped keeps counting in `Used` (its bytes are
/// there) and takes nothing new.
///
/// A row whose id the pool crate refuses is left out: it cannot be a placement
/// candidate, and inventing a name for it would put a wrong one on the screen.
/// `doctor`'s registry check still names such a row against the document.
pub(super) fn member_lines(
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

pub(super) fn provider_figure(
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

pub(super) fn totals(
    pool: &PoolConfig,
    lines: &[MemberLine],
    now_ms: u64,
) -> Result<PoolTotals, String> {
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
