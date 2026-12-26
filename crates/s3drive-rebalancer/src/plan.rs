//! Shared balance-policy vocabulary and the pure planning helpers the piece
//! planner and the piece drain planner both use.
//!
//! Every member has a target share of the pool's used bytes, `weight / sum weight`,
//! and a deviation `used - target`. The helpers below compute those targets,
//! tolerances and orderings; nothing here reads a clock, a database or a bucket.

use std::fmt;

use s3drive_pool::MemberId;

use crate::error::RebalanceError;
use crate::view::{CapacityView, MemberView};

/// The default op budget for one run.
pub const DEFAULT_MAX_MOVES: usize = 1000;
/// The default byte budget for one run: 50 GiB of egress.
pub const DEFAULT_MAX_BYTES: u64 = 50 * 1024 * 1024 * 1024;

/// The knobs a balance run reads.
///
/// A default policy is `dry_run == false`: it produces the plan a real run would
/// execute, and the caller decides whether to execute it. Nothing here performs
/// I/O, so `dry_run` only changes the flag the plan carries.
#[derive(Debug, Clone, PartialEq)]
pub struct BalancePolicy {
    /// The fraction of a member's target share inside which it already counts as
    /// balanced, so the plan does not chase a gap it cannot close cleanly. `0.0`
    /// balances to the byte; values outside `0.0..=1.0` are clamped.
    pub target_fill_ratio: f64,
    /// The largest number of operations (moves + drops) one run may plan.
    pub max_moves: usize,
    /// The largest number of bytes one run may move. Drops cost no bytes, so they
    /// do not count against this.
    pub max_bytes: u64,
    /// How many moves the caller may run at once. The plan does not read it; it is
    /// carried here so the CLI builds the throttle from the same policy.
    pub max_concurrent: u32,
    /// The most bytes one run may pull *off a single member*, bounding egress from
    /// any one source. `None` means no per-member cap.
    pub per_member_bytes: Option<u64>,
    /// May a move land on a member in another failure domain? Balance never
    /// *needs* to cross domains, but crossing is usually metered egress, so this is
    /// the cost switch.
    pub allow_cross_domain: bool,
    /// When crossing is allowed, a move must still take at least this many bytes
    /// off the source, so a run does not pay inter-provider egress for a few bytes.
    pub cross_domain_min_gain_bytes: u64,
    /// Plan, but change nothing. The plan is identical; only this flag differs.
    pub dry_run: bool,
}

impl Default for BalancePolicy {
    fn default() -> Self {
        Self {
            target_fill_ratio: 0.0,
            max_moves: DEFAULT_MAX_MOVES,
            max_bytes: DEFAULT_MAX_BYTES,
            max_concurrent: crate::throttle::DEFAULT_MAX_CONCURRENT,
            per_member_bytes: None,
            allow_cross_domain: true,
            cross_domain_min_gain_bytes: 0,
            dry_run: false,
        }
    }
}

/// Which budget a run ran out of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunLimit {
    /// the operation budget (`max_moves`).
    Moves,
    /// the byte budget (`max_bytes`).
    Bytes,
}

impl fmt::Display for RunLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RunLimit::Moves => f.write_str("operation budget"),
            RunLimit::Bytes => f.write_str("byte budget"),
        }
    }
}

/// What one member holds after the plan, and what it was aiming for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberFill {
    /// the member.
    pub member: MemberId,
    /// bytes it holds once the plan is applied.
    pub used: u64,
    /// its weighted share of the pool's used bytes (as it was when planning began).
    pub target: u64,
}

/// The members, sorted by id, refusing a duplicate.
pub(crate) fn sorted_members(view: &CapacityView) -> Result<Vec<&MemberView>, RebalanceError> {
    let mut members: Vec<&MemberView> = view.members.iter().collect();
    members.sort_by(|a, b| a.id.cmp(&b.id));
    for pair in members.windows(2) {
        if pair[0].id == pair[1].id {
            return Err(RebalanceError::DuplicateMember {
                id: pair[0].id.clone(),
            });
        }
    }
    Ok(members)
}

/// Each member's target share: `weight × pool_used / Σ weight`, floored. When no
/// member states a weight the shares are uniform, which is the only honest reading
/// of "equal".
pub(crate) fn targets(members: &[&MemberView]) -> Vec<u128> {
    let weight_sum: u128 = members.iter().map(|m| m.weight as u128).sum();
    let uniform = weight_sum == 0;
    let divisor = if uniform {
        members.len() as u128
    } else {
        weight_sum
    };
    let pool_used: u128 = members.iter().map(|m| m.used as u128).sum();
    members
        .iter()
        .map(|m| {
            if divisor == 0 {
                return 0;
            }
            let weight = if uniform { 1 } else { m.weight as u128 };
            weight.saturating_mul(pool_used) / divisor
        })
        .collect()
}

/// How far around its target a member counts as balanced, in bytes.
pub(crate) fn tolerances(targets: &[u128], ratio: f64) -> Vec<i128> {
    let ratio = if ratio.is_finite() {
        ratio.clamp(0.0, 1.0)
    } else {
        0.0
    };
    targets
        .iter()
        .map(|target| (*target as f64 * ratio) as i128)
        .collect()
}

pub(crate) fn domains_differ(from: &MemberView, to: &MemberView) -> bool {
    match (&from.failure_domain, &to.failure_domain) {
        (Some(a), Some(b)) => a != b,
        _ => false,
    }
}

/// Is `candidate` a better pick than the current `best`? Better is a larger gap
/// under target; ties keep the earlier (lower-id) member.
pub(crate) fn better(candidate: i128, best: Option<usize>, dev: &[i128]) -> bool {
    match best {
        None => true,
        Some(member) => candidate > -dev[member],
    }
}
