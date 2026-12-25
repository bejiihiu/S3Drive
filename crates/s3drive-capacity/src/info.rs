//! What one member states about itself, and the four numbers a pool may show.
//!
//! Two of the numbers answer different questions and are never added, never
//! swapped and never silently preferred:
//!
//! - `indexed_usage` is what *this pool* put there, from our own ledger. Exact
//!   about our writes, blind to versions, delete markers, other clients and the
//!   parts of unfinished multipart uploads;
//! - `reported_usage` is what the *provider* says the bucket holds. Physical, and
//!   every provider in the survey delivers it late — daily for AWS, R2 and
//!   Wasabi, minutes for B2, a scanner period for MinIO — and best-effort, so it
//!   may not arrive at all.
//!
//! `Free` uses the larger of the two used figures. Believing the smaller one is
//! how a pool writes over a member that is already full: the provider counts
//! bytes we cannot see.

use s3drive_pool::MemberId;
use serde::{Deserialize, Serialize};

use crate::arithmetic::{free_of, member_total};
use crate::limits::PoolLimits;

/// How old a provider figure may be before it stops being treated as current.
///
/// A day plus slack: the daily storage metrics are documented as delivered once
/// per day on a best-effort basis, and AWS says outright that a data point might
/// not be delivered at all. Nothing here depends on the figure being fresh —
/// `Free` takes the larger used number either way and a stale high figure only
/// makes the pool more conservative.
pub const REPORT_STALE_AFTER_MS: u64 = 26 * 60 * 60 * 1000;

/// Where a reported usage figure came from.
///
/// There is deliberately no "free space" source: no provider in the survey
/// exposes one on the data plane, which is why `Total` can only ever come from
/// configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageSource {
    /// The provider's own storage metric: AWS `BucketSizeBytes`, R2
    /// `payloadSize`, B2 `byteCount`, Wasabi `RawStorageSizeBytes`.
    ProviderMetrics,
    /// A server-enforced quota reading (MinIO's admin API). MinIO's own docs
    /// call the enforcement best-effort and periodic.
    ProviderQuota,
    /// Our own walk of the member's prefix, i.e. the same figure `indexed_usage`
    /// would hold, recomputed from the bucket instead of the ledger.
    Listing,
    /// A number the operator typed in.
    Operator,
}

impl UsageSource {
    /// The label used in status output.
    pub fn as_str(self) -> &'static str {
        match self {
            UsageSource::ProviderMetrics => "provider_metrics",
            UsageSource::ProviderQuota => "provider_quota",
            UsageSource::Listing => "listing",
            UsageSource::Operator => "operator",
        }
    }

    /// Whether the figure counts bytes a listing cannot see — non-current
    /// versions, delete markers, unfinished multipart parts.
    pub fn is_physical(self) -> bool {
        matches!(
            self,
            UsageSource::ProviderMetrics | UsageSource::ProviderQuota
        )
    }
}

/// A provider's own figure for what a member holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportedUsage {
    /// bytes, as the provider counts them.
    pub value: u64,
    /// where the number came from.
    pub source: UsageSource,
    /// when it was read, in milliseconds since the Unix epoch.
    pub at_ms: u64,
}

/// How much a capacity number can be trusted, in one word.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Confidence {
    /// No total is stated, so there is no free figure at all — not zero, absent.
    Unknown,
    /// Only our own ledger: exact for what this pool wrote, blind to versions
    /// and to other clients.
    Indexed,
    /// A provider figure that is inside the staleness window.
    Reported,
    /// A provider figure older than [`REPORT_STALE_AFTER_MS`].
    Stale,
}

impl Confidence {
    /// The label used in status output.
    pub fn as_str(self) -> &'static str {
        match self {
            Confidence::Unknown => "unknown",
            Confidence::Indexed => "indexed",
            Confidence::Reported => "reported",
            Confidence::Stale => "stale",
        }
    }

    /// The less trustworthy of two: a pool is only as good as its worst member.
    ///
    /// The order is not the declaration order — `Unknown` is the worst, because
    /// a missing total is worse than an old one — so this is written out rather
    /// than derived from `Ord`.
    pub fn worst(self, other: Confidence) -> Confidence {
        match (self, other) {
            (Confidence::Unknown, _) | (_, Confidence::Unknown) => Confidence::Unknown,
            (Confidence::Stale, _) | (_, Confidence::Stale) => Confidence::Stale,
            (Confidence::Reported, _) | (_, Confidence::Reported) => Confidence::Reported,
            (Confidence::Indexed, Confidence::Indexed) => Confidence::Indexed,
        }
    }
}

/// The facts one member contributes to the arithmetic.
///
/// It holds no "free" field on purpose: free space is computed from these facts
/// every time (`free_of`), so it cannot drift from them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberCapacity {
    /// which member.
    pub id: MemberId,
    /// the limit the operator configured for it, if any.
    pub limit: Option<u64>,
    /// the total the provider states for the bucket. Only MinIO states one.
    pub provider_total: Option<u64>,
    /// what our ledger says this pool put there.
    pub indexed_used: u64,
    /// what the provider says the bucket holds, if it said anything.
    pub reported_usage: Option<ReportedUsage>,
    /// bytes held by reservations that are not multipart parts.
    pub reserved: u64,
    /// bytes held by parts of unfinished multipart uploads.
    pub pending_uploads: u64,
    /// bytes this member keeps back even when the pool reserves nothing.
    pub reserve_floor: u64,
}

impl MemberCapacity {
    /// A member with nothing used, nothing reserved and no totals.
    pub fn new(id: MemberId) -> Self {
        Self {
            id,
            limit: None,
            provider_total: None,
            indexed_used: 0,
            reported_usage: None,
            reserved: 0,
            pending_uploads: 0,
            reserve_floor: 0,
        }
    }

    /// The used side of the ledger: the larger of our count and the provider's.
    ///
    /// Never the smaller, and never the sum: one number is a subset of the other
    /// in the best case and a different question in the worst.
    pub fn claimed_used(&self) -> u64 {
        match self.reported_usage {
            Some(report) => self.indexed_used.max(report.value),
            None => self.indexed_used,
        }
    }

    /// Everything the pool has already promised on this member: reservations
    /// plus the parts of unfinished multipart uploads.
    pub fn reserved_total(&self) -> u64 {
        self.reserved.saturating_add(self.pending_uploads)
    }

    /// The provider's figure, when there is one.
    pub fn reported_value(&self) -> Option<u64> {
        self.reported_usage.map(|report| report.value)
    }
}

/// The four numbers for one member, plus the labellers that keep them honest.
///
/// This is what `pool status` prints and what a Windows volume info answer is
/// built from: a capacity number without its source and its age is an invented
/// number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapacityInfo {
    /// the total, `None` when nothing states one. Never a guess.
    pub configured_limit: Option<u64>,
    /// what this pool put there.
    pub indexed_usage: u64,
    /// bytes held by unfinished multipart parts; already counted inside
    /// `reserved_bytes`, shown separately because it is the number a stuck
    /// upload leaks.
    pub pending_uploads: u64,
    /// reservations plus pending uploads.
    pub reserved_bytes: u64,
    /// the provider's figure, with where it came from and how old it is.
    pub reported_usage: Option<ReportedUsage>,
    /// how much the numbers here can be trusted.
    pub confidence: Confidence,
    /// `max(0, total - max(indexed, reported) - reserved - reserve)`, saturating.
    pub available: u64,
}

/// Build the four numbers for one member.
///
/// `now_ms` is an argument, not a clock read: the age of a provider figure is
/// judged against the caller's idea of now, and a future stamp is treated as
/// fresh rather than as negative age.
pub fn capacity_info(member: &MemberCapacity, limits: &PoolLimits, now_ms: u64) -> CapacityInfo {
    CapacityInfo {
        configured_limit: member_total(member, limits),
        indexed_usage: member.indexed_used,
        pending_uploads: member.pending_uploads,
        reserved_bytes: member.reserved_total(),
        reported_usage: member.reported_usage,
        confidence: confidence_of(member, limits, now_ms),
        available: free_of(member, limits),
    }
}

fn confidence_of(member: &MemberCapacity, limits: &PoolLimits, now_ms: u64) -> Confidence {
    if member_total(member, limits).is_none() {
        return Confidence::Unknown;
    }
    match member.reported_usage {
        None => Confidence::Indexed,
        Some(report) if now_ms.saturating_sub(report.at_ms) <= REPORT_STALE_AFTER_MS => {
            Confidence::Reported
        }
        Some(_) => Confidence::Stale,
    }
}
