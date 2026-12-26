//! The engine: resolve the rule, refuse hard, score the rest, break every tie.
//!
//! Everything here is a function of `(request, candidates, engine configuration)`.
//! The configuration is the policy document, the pool's reserved prefix, the
//! control member and the decision epoch — all constant for one decision, none
//! of them read from a clock, a counter or a bucket.

use s3drive_pool::{
    FilterMask, MemberId, Placement, PlacementCandidate, PlacementDecision, PlacementError,
    PlacementPolicy, PlacementReason, PlacementRequest, RuleRef, Strategy, path_is_under,
};

use crate::filter::apply_filters;
use crate::score::{CandidateFacts, Norms, Ranked, ranked_order, score};
use crate::spread::{pick, spread_hash};

/// The one implementation of [`Placement`].
///
/// ```no_run
/// # use s3drive_placement::PlacementEngine;
/// # use s3drive_pool::{PlacementPolicy, Strategy};
/// let engine = PlacementEngine::new(PlacementPolicy::new(Strategy::Balanced))
///     .expect("a default policy is valid")
///     .with_reserved_prefix(".s3drive/")
///     .expect("no rule claims the control prefix")
///     .with_control_member(s3drive_pool::MemberId::new("aws").expect("id"))
///     .with_epoch(12);
/// assert_eq!(engine.epoch(), 12);
/// ```
#[derive(Debug, Clone)]
pub struct PlacementEngine {
    policy: PlacementPolicy,
    reserved_prefix: String,
    control_member: Option<MemberId>,
    epoch: u64,
}

impl PlacementEngine {
    /// A chooser for a policy. The policy is validated here, not at the first
    /// write: a duplicate rule path or an affinity rule with no member is a
    /// document error and is refused at load.
    pub fn new(policy: PlacementPolicy) -> Result<Self, PlacementError> {
        policy.validate()?;
        Ok(Self {
            policy,
            reserved_prefix: String::new(),
            control_member: None,
            epoch: 0,
        })
    }

    /// Accept the pool's reserved prefix, refusing any rule that claims a key
    /// under it.
    ///
    /// Control keys (`<service>/catalog/`, `<service>/locks/`, `<service>/pool/`)
    /// never follow placement policy, so a rule that names them is a lie: it
    /// would read as "this directory lives there" while the store silently sends
    /// the catalog somewhere else.
    pub fn with_reserved_prefix(mut self, prefix: &str) -> Result<Self, PlacementError> {
        self.policy.validate_reserved(prefix)?;
        self.reserved_prefix = prefix.to_owned();
        Ok(self)
    }

    /// Pin control keys to this member (`[pool.metadata] member`).
    ///
    /// Without it the engine refuses a request whose path is inside the reserved
    /// prefix rather than placing a catalog key somewhere the pool did not
    /// choose.
    pub fn with_control_member(mut self, member: MemberId) -> Self {
        self.control_member = Some(member);
        self
    }

    /// The epoch the spread hash mixes in. A decision records it on the caller's
    /// side; `Pool::accepts_decision` refuses one taken under an older epoch.
    pub fn with_epoch(mut self, epoch: u64) -> Self {
        self.epoch = epoch;
        self
    }

    /// The policy this engine was built from.
    pub fn policy(&self) -> &PlacementPolicy {
        &self.policy
    }

    /// The epoch spread is derived from.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Which rule a request's path resolves to, and what that rule asks for.
    ///
    /// Total: every path answers something. The reserved prefix wins over every
    /// rule, a matching rule wins over the default, and a request with no path is
    /// the default with the strategy the caller already resolved. Shared by the
    /// object and the piece chooser: both read the same policy over the owning
    /// file's logical path.
    pub(crate) fn resolve_path(
        &self,
        path: Option<&str>,
        fallback: Strategy,
    ) -> Result<Resolution, PlacementError> {
        let Some(path) = path else {
            return Ok(Resolution {
                rule: RuleRef::Default,
                strategy: fallback,
                affinity: None,
            });
        };
        if !self.reserved_prefix.is_empty() && path_is_under(path, &self.reserved_prefix) {
            let Some(control) = self.control_member.clone() else {
                return Err(PlacementError::ReservedPath(path.to_owned()));
            };
            return Ok(Resolution {
                rule: RuleRef::Reserved,
                strategy: Strategy::Affinity,
                affinity: Some(control),
            });
        }
        let RuleRef::Rule(index) = self.policy.resolve(path) else {
            return Ok(Resolution {
                rule: RuleRef::Default,
                strategy: self.policy.default_strategy,
                affinity: None,
            });
        };
        match self.policy.rules.get(index) {
            Some(rule) => Ok(Resolution {
                rule: RuleRef::Rule(index),
                strategy: rule.strategy,
                affinity: rule.member.clone(),
            }),
            // unreachable: `resolve` only answers with an index it just visited
            None => Ok(Resolution {
                rule: RuleRef::Default,
                strategy: self.policy.default_strategy,
                affinity: None,
            }),
        }
    }

    /// The scored winner of a strategy that ranks members.
    fn best<'a, C: CandidateFacts>(
        &self,
        strategy: Strategy,
        key: &str,
        survivors: &[&'a C],
    ) -> Option<&'a C> {
        let norms = Norms::of(survivors);
        let scored: Vec<(u64, &'a C)> = survivors
            .iter()
            .copied()
            .map(|candidate| {
                let jitter = if strategy == Strategy::Balanced {
                    crate::spread::jitter(key, self.epoch, candidate.member_id())
                } else {
                    0
                };
                (score(strategy, &norms, candidate, jitter), candidate)
            })
            .collect();
        scored
            .iter()
            .copied()
            .min_by(|left, right| {
                ranked_order(&Ranked::of(left.1, left.0), &Ranked::of(right.1, right.0))
            })
            .map(|(_, candidate)| candidate)
    }

    /// The member the hash's slot belongs to, walking the survivors in id order.
    fn rotation<'a, C: CandidateFacts>(&self, key: &str, survivors: &[&'a C]) -> Option<&'a C> {
        let mut order: Vec<&'a C> = survivors.to_vec();
        order.sort_by(|left, right| left.member_id().cmp(right.member_id()));
        let hash = spread_hash(key, self.epoch, None);
        pick(&order, self.policy.spread, hash)
    }

    /// The one decision path both choosers share: price skip, affinity,
    /// rotation, score and tie-break. `key` is the object key for an object
    /// request and the derived chunk key for a piece request; it is also what
    /// the spread hash is taken over.
    pub(crate) fn select<'a, C: CandidateFacts>(
        &self,
        resolution: &Resolution,
        key: &str,
        considered: u16,
        mask: FilterMask,
        survivors: &[&'a C],
    ) -> Result<(&'a C, u16), PlacementError> {
        // `cost-aware` scores only the members whose price it was given; every
        // other strategy scores exactly the survivors.
        let scored: Vec<&'a C> = if resolution.strategy == Strategy::CostAware {
            let priced: Vec<&'a C> = survivors
                .iter()
                .copied()
                .filter(|candidate| candidate.cost_micros_per_gib_month().is_some())
                .collect();
            if priced.is_empty() {
                let unpriced = survivors
                    .iter()
                    .map(|candidate| candidate.member_id().clone())
                    .min();
                let Some(named) = unpriced else {
                    return Err(PlacementError::NoCandidate {
                        reason: mask,
                        considered,
                    });
                };
                // the pool refuses to pretend a price it was never given
                return Err(PlacementError::CostDataMissing(named));
            }
            priced
        } else {
            survivors.to_vec()
        };
        let candidates_scored = u16::try_from(scored.len()).unwrap_or(u16::MAX);

        let winner = match resolution.strategy {
            Strategy::Affinity => {
                if resolution.affinity.is_none() {
                    return Err(PlacementError::AffinityWithoutBackend);
                }
                // the affinity filter left exactly the member the rule named
                scored.first().copied()
            }
            Strategy::RoundRobin => self.rotation(key, survivors),
            strategy => self.best(strategy, key, &scored),
        };
        let Some(winner) = winner else {
            return Err(PlacementError::NoCandidate {
                reason: mask,
                considered,
            });
        };
        Ok((winner, candidates_scored))
    }

    /// An overwrite is not a placement decision: it goes back to the
    /// member that holds the object, and two members holding one object is
    /// refused instead of guessed between, because the wrong guess forks the file.
    fn overwrite<'a>(
        &self,
        survivors: &[&'a PlacementCandidate],
        rule: RuleRef,
        considered: u16,
    ) -> Result<PlacementDecision, PlacementError> {
        let holders: Vec<&'a PlacementCandidate> = survivors
            .iter()
            .copied()
            .filter(|candidate| candidate.current_copies > 0)
            .collect();
        match holders.as_slice() {
            [only] => Ok(PlacementDecision {
                member: only.id.clone(),
                strategy: Strategy::Affinity,
                rule,
                candidates: 1,
                considered,
            }),
            // an empty mask is the pool crate's name for "a caller bug, not a
            // full pool": nobody holds this object (or two members do) and only
            // the catalog can say which copy is the primary
            _ => Err(PlacementError::NoCandidate {
                reason: FilterMask::EMPTY,
                considered,
            }),
        }
    }
}

impl Placement for PlacementEngine {
    /// Choose one member for one object.
    ///
    /// `PlacementDecision::candidates` is how many members survived the hard filters and were
    /// scored: `cost-aware` counts only the members whose price it knows, because
    /// the others were skipped rather than scored.
    fn choose(
        &self,
        request: &PlacementRequest<'_>,
        candidates: &[PlacementCandidate],
    ) -> Result<PlacementDecision, PlacementError> {
        let considered = u16::try_from(candidates.len()).unwrap_or(u16::MAX);
        let resolution = self.resolve_path(request.path, request.strategy)?;
        let (report, survivors) = apply_filters(request, resolution.affinity.as_ref(), candidates);
        if survivors.is_empty() {
            return Err(PlacementError::NoCandidate {
                reason: report.mask(),
                considered,
            });
        }

        if request.reason == PlacementReason::Overwrite {
            return self.overwrite(&survivors, resolution.rule, considered);
        }

        let (winner, candidates_scored) = self.select(
            &resolution,
            request.key.as_str(),
            considered,
            report.mask(),
            &survivors,
        )?;
        Ok(PlacementDecision {
            member: winner.id.clone(),
            strategy: resolution.strategy,
            rule: resolution.rule,
            candidates: candidates_scored,
            considered,
        })
    }
}

/// What a request's path resolved to.
pub(crate) struct Resolution {
    pub(crate) rule: RuleRef,
    pub(crate) strategy: Strategy,
    pub(crate) affinity: Option<MemberId>,
}
