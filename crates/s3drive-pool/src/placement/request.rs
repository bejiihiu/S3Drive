//! The question a caller asks and the answer it gets back.
//!
//! Everything a chooser needs is in [`PlacementRequest`] and the candidate list;
//! nothing is read from a clock, a database or a network by this crate. The
//! candidate shape is deliberately flat numbers, because the algorithm in the
//! next crate has to be deterministic over it and a float or a live handle
//! would make "same input, same decision" untrue.

use s3drive_core::ObjectKey;
use serde::{Deserialize, Serialize};

use crate::failure_domain::DomainScope;
use crate::health::MemberHealth;
use crate::ids::MemberId;
use crate::lifecycle::MemberLifecycle;
use crate::member::ConditionalWriteSupport;
use crate::placement::{RuleRef, Strategy};

/// Why a placement is being made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PlacementReason {
    /// a key that does not exist yet.
    NewObject,
    /// a live object being rewritten: it goes back to its current primary, this
    /// is not a placement decision and the chooser has one candidate.
    Overwrite,
    /// another copy for replication.
    Replica,
    /// replacing a lost copy.
    Repair,
}

/// One placement question.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementRequest<'a> {
    /// the key the object will be stored under.
    pub key: &'a ObjectKey,
    /// how many bytes are known now. Zero means "not known yet", which is the
    /// honest answer for a file still being written.
    pub size: u64,
    /// the logical path, when the caller can resolve one. Without it no path
    /// rule applies and the default strategy is used — recorded, never silent.
    pub path: Option<&'a str>,
    /// the strategy to apply, already resolved from the policy.
    pub strategy: Strategy,
    /// how many copies the object is expected to have.
    pub copies: u8,
    /// which failure-domain rule those copies keep distinct.
    pub domain: DomainScope,
    /// whether the write carries a condition the member must honour.
    pub require_condition: bool,
    /// members already used by another copy of this object.
    pub exclude: Vec<MemberId>,
    /// why this request exists.
    pub reason: PlacementReason,
}

impl<'a> PlacementRequest<'a> {
    /// A request for a new object.
    pub fn new_object(key: &'a ObjectKey, size: u64) -> Self {
        Self {
            key,
            size,
            path: None,
            strategy: Strategy::Balanced,
            copies: 1,
            domain: DomainScope::Provider,
            require_condition: true,
            exclude: Vec::new(),
            reason: PlacementReason::NewObject,
        }
    }

    /// The logical path, when it is known.
    pub fn with_path(mut self, path: &'a str) -> Self {
        self.path = Some(path);
        self
    }

    /// The strategy, resolved from the policy.
    pub fn with_strategy(mut self, strategy: Strategy) -> Self {
        self.strategy = strategy;
        self
    }
}

/// One member, as the chooser sees it: facts, not handles.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementCandidate {
    /// which member.
    pub id: MemberId,
    /// observed health.
    pub health: MemberHealth,
    /// administrative lifecycle.
    pub lifecycle: MemberLifecycle,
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
    /// the largest object this member could take, already computed from the
    /// multipart ceiling and the declared maximum.
    pub max_object_bytes: u64,
    /// whether multipart was confirmed.
    pub multipart: bool,
    /// whether conditional writes were confirmed.
    pub conditional_writes: ConditionalWriteSupport,
    /// how many copies of this object already sit on this member.
    pub current_copies: u8,
}

/// What was chosen, and enough context to explain it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementDecision {
    /// the member the object goes to.
    pub member: MemberId,
    /// the strategy that produced it.
    pub strategy: Strategy,
    /// the rule it came from.
    pub rule: RuleRef,
    /// how many candidates survived the hard filters.
    pub candidates: u16,
    /// how many the chooser was given.
    pub considered: u16,
}

impl PlacementDecision {
    /// A decision for an overwrite: the object stays where it is.
    pub fn in_place(member: MemberId) -> Self {
        Self {
            member,
            strategy: Strategy::Affinity,
            rule: RuleRef::Default,
            candidates: 1,
            considered: 1,
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn a_new_object_request_is_conservative() {
        let key = ObjectKey::new("objects/abc").unwrap();
        let request = PlacementRequest::new_object(&key, 1024);
        assert_eq!(request.strategy, Strategy::Balanced);
        assert_eq!(request.copies, 1);
        assert!(
            request.require_condition,
            "a pool write always carries a condition"
        );
        assert_eq!(request.reason, PlacementReason::NewObject);
        assert!(request.exclude.is_empty());

        let request = request
            .with_path("projects/game/main.rs")
            .with_strategy(Strategy::CostAware);
        assert_eq!(request.path, Some("projects/game/main.rs"));
        assert_eq!(request.strategy, Strategy::CostAware);
    }

    #[test]
    fn an_overwrite_is_not_a_placement() {
        let decision = PlacementDecision::in_place(MemberId::new("aws").unwrap());
        assert_eq!(decision.member.as_str(), "aws");
        assert_eq!(decision.candidates, 1);
        assert_eq!(decision.considered, 1);
        assert_eq!(decision.rule, RuleRef::Default);
    }

    #[test]
    fn a_decision_round_trips_through_serde() {
        let decision = PlacementDecision {
            member: MemberId::new("r2").unwrap(),
            strategy: Strategy::LeastUsed,
            rule: RuleRef::Rule(2),
            candidates: 3,
            considered: 4,
        };
        let json = serde_json::to_string(&decision).unwrap();
        assert!(json.contains("\"least-used\""), "{json}");
        assert_eq!(
            serde_json::from_str::<PlacementDecision>(&json).unwrap(),
            decision
        );
    }
}
