//! The placement policy: seven strategies, a default, and the path rules.
//!
//! Precedence is the longest matching prefix, and two rules may not share a
//! path. No globs: "which rule applies" has to be answerable the same way by
//! the CLI, the rebalancer and the store, without a matcher library.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::ids::MemberId;
use crate::path::{PathError, RuleListError, path_is_under, validate_rule_paths};
use crate::placement::PlacementError;

/// How a member is chosen when several are eligible.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "kebab-case")]
pub enum Strategy {
    /// spread by free space, avoiding slow members.
    #[default]
    Balanced,
    /// a member with double the weight gets roughly double the bytes.
    Weighted,
    /// prefer the member with the most headroom proportionally.
    LeastUsed,
    /// strict rotation.
    RoundRobin,
    /// cheapest storage wins; a member with no stated cost is excluded.
    CostAware,
    /// fastest measured member wins.
    LatencyAware,
    /// this directory lives on that member.
    Affinity,
}

impl Strategy {
    /// The label used in config.
    pub fn as_str(self) -> &'static str {
        match self {
            Strategy::Balanced => "balanced",
            Strategy::Weighted => "weighted",
            Strategy::LeastUsed => "least-used",
            Strategy::RoundRobin => "round-robin",
            Strategy::CostAware => "cost-aware",
            Strategy::LatencyAware => "latency-aware",
            Strategy::Affinity => "affinity",
        }
    }

    /// Whether this strategy needs a named member. Only affinity does.
    pub fn requires_member(self) -> bool {
        self == Strategy::Affinity
    }
}

impl fmt::Display for Strategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What `round-robin` and `least-used` count: bytes or objects.
///
/// Bytes by default: a pool of a hundred thousand 1 KB files plus one 40 GB file
/// is not balanced by object count.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SpreadAxis {
    /// balance bytes written.
    #[default]
    Capacity,
    /// balance the number of objects.
    Count,
}

/// One directory rule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathRule {
    /// normalized pool-relative prefix, e.g. `archive/`.
    pub path: String,
    /// what to do under it.
    pub strategy: Strategy,
    /// the member for an affinity rule. `backend` is accepted as the document
    /// key because that is what the config writes.
    #[serde(default, alias = "backend")]
    pub member: Option<MemberId>,
}

impl PathRule {
    /// A rule that only sets a strategy.
    pub fn strategy(path: impl Into<String>, strategy: Strategy) -> Self {
        Self {
            path: path.into(),
            strategy,
            member: None,
        }
    }

    /// An affinity rule.
    pub fn affinity(path: impl Into<String>, member: MemberId) -> Self {
        Self {
            path: path.into(),
            strategy: Strategy::Affinity,
            member: Some(member),
        }
    }
}

/// Which rule a path resolved to.
///
/// One type for placement and replication: the index refers to the rule list of
/// whichever policy returned it, and `Reserved` is the answer for control keys,
/// which follow no policy at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RuleRef {
    /// no rule matched; the policy default applies.
    Default,
    /// index into the policy's `rules`.
    Rule(usize),
    /// a control key: the pinned control member, whatever the policy says.
    Reserved,
}

impl fmt::Display for RuleRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RuleRef::Default => f.write_str("default"),
            RuleRef::Rule(index) => write!(f, "rule {index}"),
            RuleRef::Reserved => f.write_str("reserved"),
        }
    }
}

/// The placement policy: a default strategy, a spread axis and the rule table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementPolicy {
    /// used when no rule matches. `default` is the document key.
    #[serde(alias = "default")]
    pub default_strategy: Strategy,
    /// what round-robin and least-used count.
    #[serde(default)]
    pub spread: SpreadAxis,
    /// directory rules, in document order.
    #[serde(default)]
    pub rules: Vec<PathRule>,
}

impl PlacementPolicy {
    /// A policy with a default strategy and no rules.
    pub fn new(default_strategy: Strategy) -> Self {
        Self {
            default_strategy,
            spread: SpreadAxis::default(),
            rules: Vec::new(),
        }
    }

    /// Resolve a pool-relative path to a rule, by longest matching prefix.
    ///
    /// The reserved control prefix is not handled here: that decision needs the
    /// pool's reserved prefix, and lives on [`crate::Pool::resolve_rule`].
    pub fn resolve(&self, path: &str) -> RuleRef {
        let mut best: Option<(usize, usize)> = None;
        for (index, rule) in self.rules.iter().enumerate() {
            if path_is_under(path, &rule.path)
                && best.is_none_or(|(_, length)| rule.path.len() > length)
            {
                best = Some((index, rule.path.len()));
            }
        }
        best.map_or(RuleRef::Default, |(index, _)| RuleRef::Rule(index))
    }

    /// The rule a [`RuleRef`] points at.
    pub fn rule(&self, rule_ref: RuleRef) -> Option<&PathRule> {
        match rule_ref {
            RuleRef::Rule(index) => self.rules.get(index),
            RuleRef::Default | RuleRef::Reserved => None,
        }
    }

    /// Check the policy against itself: default, paths, and affinity targets.
    ///
    /// The member list is checked separately by
    /// [`PlacementPolicy::validate_members`], because a policy on its own cannot
    /// know who exists.
    pub fn validate(&self) -> Result<(), PlacementError> {
        if self.default_strategy == Strategy::Affinity {
            // the default has no path and therefore no member to name.
            return Err(PlacementError::AffinityWithoutBackend);
        }
        let paths = self.rules.iter().map(|rule| rule.path.as_str());
        validate_rule_paths(paths).map_err(rule_list_error)?;
        for rule in &self.rules {
            match (rule.strategy, rule.member.is_some()) {
                (Strategy::Affinity, false) => {
                    return Err(PlacementError::AffinityWithoutBackend);
                }
                (strategy, true) if !strategy.requires_member() => {
                    return Err(PlacementError::BackendWithoutAffinity(rule.path.clone()));
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Check that a strategy the policy asks for has data to run on, and that every
    /// member a rule names is in the pool and may take writes.
    ///
    /// The data check is here rather than in [`PlacementPolicy::validate`] because it
    /// needs the members: `cost-aware` needs at least one stated price, and a strategy
    /// with no input would silently become another strategy at the first decision. That
    /// is a lie about what the pool does, so it is a load error.
    pub fn validate_members(
        &self,
        members: &crate::member_set::MemberSet,
    ) -> Result<(), PlacementError> {
        if self.uses(Strategy::LatencyAware) {
            // nothing in this build times a member, so the strategy has no input at all
            return Err(PlacementError::LatencyNeverMeasured);
        }
        if self.uses(Strategy::CostAware) && !members.iter().any(|spec| spec.cost.has_figures()) {
            return Err(PlacementError::CostWithoutPrices);
        }
        for rule in &self.rules {
            let Some(named) = &rule.member else {
                continue;
            };
            match members.by_id(named) {
                Some(spec) if spec.is_write_capable() => {}
                Some(_) => return Err(PlacementError::AffinityTargetUnknown(named.clone())),
                None => return Err(PlacementError::AffinityTargetUnknown(named.clone())),
            }
        }
        Ok(())
    }

    /// Whether `strategy` is the policy's default or one of its rules'.
    pub fn uses(&self, strategy: Strategy) -> bool {
        self.default_strategy == strategy || self.rules.iter().any(|rule| rule.strategy == strategy)
    }

    /// Check that no rule path sits inside the pool's reserved prefix: control
    /// keys never follow placement, so a rule that claims them is a lie.
    pub fn validate_reserved(&self, reserved_prefix: &str) -> Result<(), PlacementError> {
        for rule in &self.rules {
            if !reserved_prefix.is_empty() && path_is_under(&rule.path, reserved_prefix) {
                return Err(PlacementError::ReservedPath(rule.path.clone()));
            }
        }
        Ok(())
    }
}

fn rule_list_error(error: RuleListError) -> PlacementError {
    match error {
        RuleListError::Path(PathError::NotNormalized { path, .. }) => {
            PlacementError::InvalidPathPrefix(path)
        }
        RuleListError::Path(other) => PlacementError::InvalidPathPrefix(other.to_string()),
        RuleListError::Duplicate { path } => PlacementError::AmbiguousRule(path),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::path::normalize_prefix;

    fn member_id(raw: &str) -> MemberId {
        MemberId::new(raw).unwrap()
    }

    #[test]
    fn strategies_have_the_document_labels() {
        assert_eq!(
            serde_json::to_string(&Strategy::LeastUsed).unwrap(),
            "\"least-used\""
        );
        assert_eq!(
            serde_json::from_str::<Strategy>("\"cost-aware\"").unwrap(),
            Strategy::CostAware
        );
        assert!(Strategy::Affinity.requires_member());
        assert!(!Strategy::Balanced.requires_member());
        assert_eq!(Strategy::default(), Strategy::Balanced);
    }

    #[test]
    fn affinity_cannot_be_the_default() {
        assert_eq!(
            PlacementPolicy::new(Strategy::Affinity).validate(),
            Err(PlacementError::AffinityWithoutBackend)
        );
        assert!(PlacementPolicy::new(Strategy::Balanced).validate().is_ok());
    }

    #[test]
    fn an_affinity_rule_needs_a_member_and_only_affinity_may_name_one() {
        let mut policy = PlacementPolicy::new(Strategy::Balanced);
        policy.rules = vec![PathRule::strategy("archive/", Strategy::Affinity)];
        assert_eq!(
            policy.validate(),
            Err(PlacementError::AffinityWithoutBackend)
        );

        policy.rules = vec![PathRule {
            path: "archive/".into(),
            strategy: Strategy::Balanced,
            member: Some(member_id("r2")),
        }];
        assert_eq!(
            policy.validate(),
            Err(PlacementError::BackendWithoutAffinity("archive/".into()))
        );

        policy.rules = vec![PathRule::affinity("archive/", member_id("r2"))];
        assert!(policy.validate().is_ok());
    }

    #[test]
    fn rule_paths_must_be_normalized_and_unique() {
        let mut policy = PlacementPolicy::new(Strategy::Balanced);
        policy.rules = vec![PathRule::strategy("archive", Strategy::CostAware)];
        assert_eq!(
            policy.validate(),
            Err(PlacementError::InvalidPathPrefix("archive".into()))
        );

        policy.rules = vec![
            PathRule::strategy("archive/", Strategy::CostAware),
            PathRule::strategy("archive/", Strategy::Balanced),
        ];
        assert_eq!(
            policy.validate(),
            Err(PlacementError::AmbiguousRule("archive/".into()))
        );

        policy.rules = vec![PathRule::strategy("/archive/", Strategy::CostAware)];
        assert!(matches!(
            policy.validate(),
            Err(PlacementError::InvalidPathPrefix(_))
        ));
    }

    #[test]
    fn the_longest_prefix_wins() {
        let policy = PlacementPolicy {
            default_strategy: Strategy::Balanced,
            spread: SpreadAxis::Capacity,
            rules: vec![
                PathRule::strategy("archive/", Strategy::CostAware),
                PathRule::affinity("archive/2024/", member_id("b2")),
                PathRule::strategy("projects/", Strategy::Weighted),
            ],
        };
        assert_eq!(policy.resolve("archive/2019/a.zip"), RuleRef::Rule(0));
        assert_eq!(policy.resolve("archive/2024/a.zip"), RuleRef::Rule(1));
        assert_eq!(policy.resolve("projects/x/main.rs"), RuleRef::Rule(2));
        assert_eq!(policy.resolve("loose.txt"), RuleRef::Default);
        assert_eq!(
            policy.resolve("archived/x"),
            RuleRef::Default,
            "a prefix match respects the segment boundary"
        );
        assert_eq!(policy.rule(RuleRef::Rule(1)).unwrap().path, "archive/2024/");
        assert!(policy.rule(RuleRef::Default).is_none());
    }

    #[test]
    fn the_root_rule_matches_everything() {
        let policy = PlacementPolicy {
            default_strategy: Strategy::Balanced,
            spread: SpreadAxis::Capacity,
            rules: vec![PathRule::strategy("", Strategy::CostAware)],
        };
        assert_eq!(policy.resolve("anything/at/all"), RuleRef::Rule(0));
    }

    #[test]
    fn a_rule_named_member_has_to_exist_and_be_write_eligible() {
        use crate::endpoint::{Endpoint, HostPolicy};
        use crate::member::MemberSpec;
        use crate::member_set::MemberSet;
        use crate::provider::ProviderKind;

        let mut r2 = MemberSpec::new(
            member_id("r2"),
            ProviderKind::R2,
            Endpoint::parse("https://r2.example.com", &HostPolicy::strict()).unwrap(),
            "auto",
            "assets",
        )
        .unwrap();
        let members = MemberSet::new([r2.clone()]).unwrap();

        let policy = PlacementPolicy {
            default_strategy: Strategy::Balanced,
            spread: SpreadAxis::Capacity,
            rules: vec![PathRule::affinity("archive/", member_id("r2"))],
        };
        assert_eq!(
            policy.validate_members(&members),
            Err(PlacementError::AffinityTargetUnknown(member_id("r2"))),
            "r2 never confirmed conditional writes"
        );

        r2.conditional_writes = crate::member::ConditionalWriteSupport::Confirmed;
        let members = MemberSet::new([r2]).unwrap();
        assert!(policy.validate_members(&members).is_ok());

        let unknown = PlacementPolicy {
            default_strategy: Strategy::Balanced,
            spread: SpreadAxis::Capacity,
            rules: vec![PathRule::affinity("archive/", member_id("gone"))],
        };
        assert_eq!(
            unknown.validate_members(&members),
            Err(PlacementError::AffinityTargetUnknown(member_id("gone")))
        );
    }

    #[test]
    fn a_rule_may_not_claim_the_control_prefix() {
        let policy = PlacementPolicy {
            default_strategy: Strategy::Balanced,
            spread: SpreadAxis::Capacity,
            rules: vec![PathRule::strategy(".s3drive/", Strategy::CostAware)],
        };
        assert_eq!(
            policy.validate_reserved(".s3drive/"),
            Err(PlacementError::ReservedPath(".s3drive/".into()))
        );
        assert!(
            policy.validate_reserved("pool/").is_ok(),
            "only rules under the pool's own reserved prefix are refused"
        );
        assert!(normalize_prefix(".s3drive/").is_ok());
    }
}
