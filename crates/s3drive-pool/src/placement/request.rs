//! The question a caller asks for a piece and the answer it gets back.
//!
//! Everything a chooser needs is in [`PiecePlacementRequest`] and the candidate
//! list; nothing is read from a clock, a database or a network by this crate.
//! The candidate shape is deliberately flat numbers, because the algorithm in
//! the next crate has to be deterministic over it and a float or a live handle
//! would make "same input, same decision" untrue.

use s3drive_core::ObjectKey;
use serde::{Deserialize, Serialize};

use crate::failure_domain::FailureDomain;
use crate::health::MemberHealth;
use crate::ids::MemberId;
use crate::lifecycle::MemberLifecycle;
use crate::member::ConditionalWriteSupport;
use crate::path::{ChunkId, ChunkKeyError, MAX_EC_SHARD, derive_chunk_key};
use crate::placement::{RuleRef, Strategy};

/// Which piece of a chunk is being placed.
///
/// Raw chunks (single and mirror-2) are stored whole as one or two pieces; EC
/// chunks are six shards. The role and index decide the physical key, so they
/// are part of the request rather than a separate flag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PieceRole {
    /// the one raw piece of a `single` chunk, or the primary of a `mirror-2` chunk.
    Primary,
    /// the second raw piece of a `mirror-2` chunk, in another failure domain.
    Replica,
    /// one EC shard (`piece_index` 0..=5).
    Shard,
}

impl PieceRole {
    /// The label used in config and in catalog rows.
    pub fn as_str(self) -> &'static str {
        match self {
            PieceRole::Primary => "primary",
            PieceRole::Replica => "replica",
            PieceRole::Shard => "shard",
        }
    }

    /// Whether this piece is a whole raw chunk rather than an EC shard.
    pub fn is_raw(self) -> bool {
        !matches!(self, PieceRole::Shard)
    }
}

/// One piece placement question.
///
/// Everything the chooser reads is here plus the candidate list: no clock, no
/// catalog, no network. `chunk_id` is a 64-hex id string; the physical key and
/// the spread key are derived from `(chunk_id, shard)` so EC shards spread
/// differently and no caller-supplied path reaches the bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PiecePlacementRequest<'a> {
    /// the chunk the piece belongs to, as 64 lowercase hex characters.
    pub chunk_id: &'a str,
    /// piece index: 0 for raw pieces, 0..=5 for EC shards.
    pub piece_index: u8,
    /// which piece this is.
    pub role: PieceRole,
    /// bytes of this piece (whole chunk for raw, shard size for EC).
    pub size: u64,
    /// the owning file's logical path, when known: directory rules apply to it.
    pub path: Option<&'a str>,
    /// failure domains that already hold a sibling piece (mirror replica or
    /// previously placed EC shards); a candidate in one of these is refused.
    pub exclude_domains: Vec<FailureDomain>,
    /// the strategy to apply when no rule matches, or when there is no path.
    pub strategy: Strategy,
    /// whether the member must honour `CreateNew`; pieces always do.
    pub require_condition: bool,
}

impl<'a> PiecePlacementRequest<'a> {
    /// A request for a fresh piece: no path, no exclusions, `balanced`, and a
    /// condition required because every piece is written with `CreateNew`.
    pub fn new(chunk_id: &'a str, role: PieceRole, piece_index: u8, size: u64) -> Self {
        Self {
            chunk_id,
            piece_index,
            role,
            size,
            path: None,
            exclude_domains: Vec::new(),
            strategy: Strategy::Balanced,
            require_condition: true,
        }
    }

    /// The owning file's logical path, when resolved.
    pub fn with_path(mut self, path: &'a str) -> Self {
        self.path = Some(path);
        self
    }

    /// The strategy resolved from the pool policy.
    pub fn with_strategy(mut self, strategy: Strategy) -> Self {
        self.strategy = strategy;
        self
    }

    /// Replace the excluded failure domains (sibling pieces of this chunk).
    pub fn with_exclude_domains(mut self, domains: Vec<FailureDomain>) -> Self {
        self.exclude_domains = domains;
        self
    }

    /// Exclude one more failure domain.
    pub fn excluding_domain(mut self, domain: FailureDomain) -> Self {
        self.exclude_domains.push(domain);
        self
    }

    /// The shard index that feeds the physical key: `None` for a raw piece,
    /// `Some(index)` for an EC shard. Refuses a raw piece at a non-zero index
    /// and a shard past the last one.
    pub fn shard(&self) -> Result<Option<u8>, ChunkKeyError> {
        match self.role {
            PieceRole::Shard => {
                if self.piece_index > MAX_EC_SHARD {
                    return Err(ChunkKeyError::ShardOutOfRange {
                        shard: self.piece_index,
                        max: MAX_EC_SHARD,
                    });
                }
                Ok(Some(self.piece_index))
            }
            PieceRole::Primary | PieceRole::Replica => {
                if self.piece_index != 0 {
                    return Err(ChunkKeyError::RawPieceIndex {
                        index: self.piece_index,
                    });
                }
                Ok(None)
            }
        }
    }

    /// The physical key this piece is stored under, and the key the spread hash
    /// is taken over (`spread_hash(key, epoch)`). Derived from the id and shard
    /// only; an invalid id or index is a typed error, never a panic.
    pub fn piece_key(&self) -> Result<ObjectKey, ChunkKeyError> {
        let id = ChunkId::parse(self.chunk_id)?;
        derive_chunk_key(&id, self.shard()?)
    }
}

/// One member, as the piece chooser sees it: facts, not handles.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceCandidate {
    /// which member.
    pub id: MemberId,
    /// observed health.
    pub health: MemberHealth,
    /// administrative lifecycle.
    pub lifecycle: MemberLifecycle,
    /// the declared failure domain of this member.
    pub failure_domain: FailureDomain,
    /// bytes the ledger says can still be admitted.
    pub free: u64,
    /// the member's configured total, when the mode states one.
    pub total: Option<u64>,
    /// relative weight.
    pub weight: u32,
    /// measured latency, when there is a sample.
    pub latency_ema_micros: Option<u32>,
    /// stated storage cost per GiB-month, when the operator gave one.
    pub cost_micros_per_gib_month: Option<u64>,
    /// the largest piece this member could take.
    pub max_object_bytes: u64,
    /// whether multipart was confirmed.
    pub multipart: bool,
    /// whether conditional writes were confirmed.
    pub conditional_writes: ConditionalWriteSupport,
}

/// What was chosen for one piece, and enough context to explain it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PieceDecision {
    /// the member the piece goes to.
    pub member: MemberId,
    /// the strategy that produced it.
    pub strategy: Strategy,
    /// the rule it came from.
    pub rule: RuleRef,
    /// how many candidates were scored (for `cost-aware`, only the priced ones).
    pub candidates: u16,
    /// how many the chooser was given.
    pub considered: u16,
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn a_piece_request_is_conditional_and_balanced_by_default() {
        let hex = "ab".repeat(32);
        let request = PiecePlacementRequest::new(&hex, PieceRole::Primary, 0, 16 << 20);
        assert_eq!(request.role, PieceRole::Primary);
        assert_eq!(request.piece_index, 0);
        assert_eq!(request.size, 16 << 20);
        assert!(request.path.is_none());
        assert!(request.exclude_domains.is_empty());
        assert_eq!(request.strategy, Strategy::Balanced);
        assert!(
            request.require_condition,
            "pieces are written CreateNew, so the condition is not optional"
        );
        assert!(PieceRole::Primary.is_raw());
        assert!(PieceRole::Replica.is_raw());
        assert!(!PieceRole::Shard.is_raw());
        assert_eq!(PieceRole::Shard.as_str(), "shard");
    }

    #[test]
    fn piece_keys_come_from_the_chunk_id_and_shard() {
        let hex = "ab".repeat(32);
        let raw = PiecePlacementRequest::new(&hex, PieceRole::Primary, 0, 10)
            .with_path("media/a.bin")
            .with_strategy(Strategy::LeastUsed);
        assert_eq!(raw.path, Some("media/a.bin"));
        assert_eq!(raw.strategy, Strategy::LeastUsed);
        assert_eq!(
            raw.piece_key().unwrap().as_str(),
            format!("s3drive/chunks/r/ab/{hex}")
        );
        assert_eq!(
            PiecePlacementRequest::new(&hex, PieceRole::Replica, 0, 10)
                .piece_key()
                .unwrap()
                .as_str(),
            format!("s3drive/chunks/r/ab/{hex}"),
            "both raw copies share the key, they differ by member"
        );

        for shard in 0..=crate::path::MAX_EC_SHARD {
            let request = PiecePlacementRequest::new(&hex, PieceRole::Shard, shard, 4 << 20);
            assert_eq!(
                request.piece_key().unwrap().as_str(),
                format!("s3drive/chunks/e/ab/{hex}/{shard}")
            );
        }
        assert_eq!(
            PiecePlacementRequest::new(&hex, PieceRole::Shard, 6, 4)
                .piece_key()
                .unwrap_err(),
            ChunkKeyError::ShardOutOfRange {
                shard: 6,
                max: crate::path::MAX_EC_SHARD
            }
        );
        assert_eq!(
            PiecePlacementRequest::new(&hex, PieceRole::Primary, 1, 4)
                .piece_key()
                .unwrap_err(),
            ChunkKeyError::RawPieceIndex { index: 1 }
        );
        assert!(matches!(
            PiecePlacementRequest::new("not-hex", PieceRole::Primary, 0, 4).piece_key(),
            Err(ChunkKeyError::IdLength { .. })
        ));
    }

    #[test]
    fn excluded_domains_are_remembered_from_the_builder() {
        let hex = "ab".repeat(32);
        let aws = FailureDomain::parse("provider:aws").unwrap();
        let r2 = FailureDomain::parse("provider:r2").unwrap();
        let request = PiecePlacementRequest::new(&hex, PieceRole::Shard, 1, 4)
            .excluding_domain(aws.clone())
            .with_exclude_domains(vec![r2.clone()]);
        assert_eq!(request.exclude_domains, vec![r2.clone()]);
        let appended = request.excluding_domain(aws.clone());
        assert_eq!(appended.exclude_domains, vec![r2, aws]);
    }

    #[test]
    fn a_piece_decision_round_trips_through_serde() {
        let decision = PieceDecision {
            member: MemberId::new("aws").unwrap(),
            strategy: Strategy::Weighted,
            rule: RuleRef::Rule(1),
            candidates: 2,
            considered: 3,
        };
        let json = serde_json::to_string(&decision).unwrap();
        assert!(json.contains("\"weighted\""), "{json}");
        assert_eq!(
            serde_json::from_str::<PieceDecision>(&json).unwrap(),
            decision
        );
    }
}
