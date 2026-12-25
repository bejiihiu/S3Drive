//! How many copies a path keeps, and what keeps them apart.
//!
//! Resolution happens before placement, because the copy count and the domain
//! rule are placement inputs. Precedence is the same longest-prefix machinery
//! as placement rules — one answer per path, no globs, no duplicates.
//!
//! The load-time rule that matters: `copies` may never exceed the number of
//! distinct failure domains the pool can actually offer. A policy that cannot
//! be honoured must not load, because the alternative is discovering it at the
//! first write, after the user already believes there are two copies.

use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::failure_domain::DomainScope;
use crate::member_set::MemberSet;
use crate::path::{RuleListError, path_is_under, validate_rule_paths};
use crate::placement::RuleRef;

/// What to do when a replica write fails after the primary landed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnReplicaFailure {
    /// the write succeeds and the object is reported under-replicated.
    #[default]
    Degrade,
    /// the write fails and the primary copy is removed.
    Fail,
}

impl OnReplicaFailure {
    /// The label used in config.
    pub fn as_str(self) -> &'static str {
        match self {
            OnReplicaFailure::Degrade => "degrade",
            OnReplicaFailure::Fail => "fail",
        }
    }
}

impl fmt::Display for OnReplicaFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One replication rule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicationRule {
    /// normalized pool-relative prefix.
    pub path: String,
    /// how many copies under it.
    pub copies: u8,
    /// what those copies keep distinct. Required once `copies > 1`.
    #[serde(default)]
    pub failure_domain: Option<DomainScope>,
}

/// The replication policy: a default copy count and the rule table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicationPolicy {
    /// copies for any path no rule covers. `1` is the honest default.
    pub default_copies: u8,
    /// what the default copies keep distinct.
    #[serde(default)]
    pub failure_domain: DomainScope,
    /// what a failed replica write does to the whole write.
    #[serde(default)]
    pub on_replica_failure: OnReplicaFailure,
    /// directory rules.
    #[serde(default)]
    pub rules: Vec<ReplicationRule>,
}

impl Default for ReplicationPolicy {
    fn default() -> Self {
        Self {
            default_copies: 1,
            failure_domain: DomainScope::Provider,
            on_replica_failure: OnReplicaFailure::Degrade,
            rules: Vec::new(),
        }
    }
}

/// What a path resolved to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedReplication {
    /// how many copies to keep.
    pub copies: u8,
    /// the rule the copies keep distinct. This is the *scope*, not a member's
    /// label: a member's own label comes from
    /// [`crate::FailureDomain::derive`].
    pub failure_domain: DomainScope,
    /// the rule it came from.
    pub rule: RuleRef,
}

/// Why a replication policy was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ReplicationError {
    #[error("default_copies is 0; one copy is what \"no replication\" means")]
    ZeroDefaultCopies,
    #[error("the rule for {path:?} asks for 0 copies; one copy is what \"no replication\" means")]
    ZeroRuleCopies { path: String },
    #[error("replication rule path is not a normalized pool-relative prefix: {reason}")]
    InvalidPathPrefix { reason: String },
    #[error("two replication rules name the path {0:?}")]
    AmbiguousRule(String),
    #[error(
        "the rule for {path:?} asks for more than one copy and does not say what they keep apart; \
         two copies with an unspecified failure domain is a coin flip"
    )]
    FailureDomainMissing { path: String },
    #[error(
        "default_copies is {copies}, but the pool offers {available} distinct {domain} domain(s); \
         the second copy would land in the first one's domain"
    )]
    DefaultCopiesExceedDomains {
        copies: u8,
        domain: DomainScope,
        available: u32,
    },
    #[error(
        "the rule for {path:?} asks for {copies} copies, but the pool offers {available} distinct \
         {domain} domain(s)"
    )]
    RuleCopiesExceedDomains {
        path: String,
        copies: u8,
        domain: DomainScope,
        available: u32,
    },
    #[error(
        "on_replica_failure = \"fail\" with default_copies = 1: no replica is ever written, so the \
         setting can never fire"
    )]
    FailWithoutCopies,
}

impl ReplicationPolicy {
    /// A single-copy policy with no rules.
    pub fn single_copy() -> Self {
        Self::default()
    }

    /// Resolve a path. Without a path (a maintenance command, a key the index
    /// cannot place) only the default applies — and the decision records that.
    pub fn resolve(&self, path: Option<&str>) -> ResolvedReplication {
        let Some(path) = path else {
            return ResolvedReplication {
                copies: self.default_copies,
                failure_domain: self.failure_domain,
                rule: RuleRef::Default,
            };
        };
        let mut best: Option<(usize, usize)> = None;
        for (index, rule) in self.rules.iter().enumerate() {
            if path_is_under(path, &rule.path)
                && best.is_none_or(|(_, length)| rule.path.len() > length)
            {
                best = Some((index, rule.path.len()));
            }
        }
        match best {
            Some((index, _)) => {
                let rule = &self.rules[index];
                ResolvedReplication {
                    copies: rule.copies,
                    failure_domain: rule.failure_domain.unwrap_or(self.failure_domain),
                    rule: RuleRef::Rule(index),
                }
            }
            None => ResolvedReplication {
                copies: self.default_copies,
                failure_domain: self.failure_domain,
                rule: RuleRef::Default,
            },
        }
    }

    /// Check the policy against a pool: paths, copy counts, and whether the
    /// pool can actually satisfy them.
    pub fn validate(&self, members: &MemberSet) -> Result<(), ReplicationError> {
        if self.default_copies == 0 {
            return Err(ReplicationError::ZeroDefaultCopies);
        }
        if self.on_replica_failure == OnReplicaFailure::Fail && self.default_copies == 1 {
            return Err(ReplicationError::FailWithoutCopies);
        }
        let paths = self.rules.iter().map(|rule| rule.path.as_str());
        validate_rule_paths(paths).map_err(|error| {
            let reason = error.to_string();
            match error {
                RuleListError::Duplicate { path } => ReplicationError::AmbiguousRule(path),
                RuleListError::Path(_) => ReplicationError::InvalidPathPrefix { reason },
            }
        })?;

        let available = members.domain_count(self.failure_domain);
        // One copy is satisfied by any single member, so a pool that can take no
        // new objects at all (every member attach-only) still loads: it refuses
        // at the write, which is where the truth is. Two copies are different —
        // a mirror that cannot be mirrored must not load at all.
        if self.default_copies > 1 && u32::from(self.default_copies) > available {
            return Err(ReplicationError::DefaultCopiesExceedDomains {
                copies: self.default_copies,
                domain: self.failure_domain,
                available,
            });
        }
        for rule in &self.rules {
            if rule.copies == 0 {
                return Err(ReplicationError::ZeroRuleCopies {
                    path: rule.path.clone(),
                });
            }
            let domain = rule.failure_domain.unwrap_or(self.failure_domain);
            if rule.copies > 1 && rule.failure_domain.is_none() {
                return Err(ReplicationError::FailureDomainMissing {
                    path: rule.path.clone(),
                });
            }
            let available = members.domain_count(domain);
            if rule.copies > 1 && u32::from(rule.copies) > available {
                return Err(ReplicationError::RuleCopiesExceedDomains {
                    path: rule.path.clone(),
                    copies: rule.copies,
                    domain,
                    available,
                });
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::endpoint::{Endpoint, HostPolicy};
    use crate::failure_domain::FailureDomain;
    use crate::ids::MemberId;
    use crate::member::{ConditionalWriteSupport, MemberSpec};
    use crate::provider::ProviderKind;

    fn member(id: &str, provider: ProviderKind, host: &str, bucket: &str) -> MemberSpec {
        let mut spec = MemberSpec::new(
            MemberId::new(id).unwrap(),
            provider,
            Endpoint::parse(host, &HostPolicy::strict()).unwrap(),
            "auto",
            bucket,
        )
        .unwrap();
        spec.conditional_writes = ConditionalWriteSupport::Confirmed;
        spec
    }

    fn set() -> MemberSet {
        MemberSet::new([
            member("aws", ProviderKind::S3, "https://s3.example.com", "one"),
            member("r2", ProviderKind::R2, "https://r2.example.com", "two"),
        ])
        .unwrap()
    }

    #[test]
    fn the_default_applies_when_nothing_matches() {
        let resolved = ReplicationPolicy::single_copy().resolve(Some("anything/at/all"));
        assert_eq!(resolved.copies, 1);
        assert_eq!(resolved.rule, RuleRef::Default);
        assert_eq!(
            ReplicationPolicy::single_copy().resolve(None).rule,
            RuleRef::Default
        );
    }

    #[test]
    fn the_longest_prefix_wins() {
        let policy = ReplicationPolicy {
            default_copies: 1,
            failure_domain: DomainScope::Provider,
            on_replica_failure: OnReplicaFailure::Degrade,
            rules: vec![
                ReplicationRule {
                    path: "important/".into(),
                    copies: 2,
                    failure_domain: Some(DomainScope::Provider),
                },
                ReplicationRule {
                    path: "important/legal/".into(),
                    copies: 1,
                    failure_domain: None,
                },
            ],
        };
        let resolved = policy.resolve(Some("important/a.bin"));
        assert_eq!(resolved.copies, 2);
        assert_eq!(resolved.rule, RuleRef::Rule(0));
        assert_eq!(policy.resolve(Some("important/legal/x")).copies, 1);
        assert_eq!(
            policy.resolve(Some("important/legal/x")).rule,
            RuleRef::Rule(1)
        );
    }

    #[test]
    fn zero_copies_is_refused_in_both_places() {
        let members = set();
        let mut policy = ReplicationPolicy::single_copy();
        policy.default_copies = 0;
        assert_eq!(
            policy.validate(&members),
            Err(ReplicationError::ZeroDefaultCopies)
        );

        let policy = ReplicationPolicy {
            rules: vec![ReplicationRule {
                path: "a/".into(),
                copies: 0,
                failure_domain: None,
            }],
            ..ReplicationPolicy::single_copy()
        };
        assert_eq!(
            policy.validate(&members),
            Err(ReplicationError::ZeroRuleCopies { path: "a/".into() })
        );
    }

    #[test]
    fn copies_above_the_domain_count_are_refused_at_load() {
        let members = set();
        let mut policy = ReplicationPolicy {
            default_copies: 3,
            ..ReplicationPolicy::single_copy()
        };
        assert_eq!(
            policy.validate(&members),
            Err(ReplicationError::DefaultCopiesExceedDomains {
                copies: 3,
                domain: DomainScope::Provider,
                available: 2
            })
        );
        policy.default_copies = 2;
        assert!(policy.validate(&members).is_ok());

        // a pool with nothing writable still loads a single-copy policy: it
        // refuses at the write, not at load.
        let mut attach_only = member(
            "attach",
            ProviderKind::B2,
            "https://b2.example.com",
            "three",
        );
        attach_only.conditional_writes = ConditionalWriteSupport::Unavailable;
        let read_only_pool = MemberSet::new([attach_only]).unwrap();
        let single = ReplicationPolicy::single_copy();
        assert_eq!(read_only_pool.domain_count(DomainScope::Provider), 0);
        assert!(single.validate(&read_only_pool).is_ok());
        let mirror = ReplicationPolicy {
            default_copies: 2,
            ..ReplicationPolicy::single_copy()
        };
        assert!(mirror.validate(&read_only_pool).is_err());

        let mut policy = ReplicationPolicy::single_copy();
        policy.rules = vec![ReplicationRule {
            path: "critical/".into(),
            copies: 3,
            failure_domain: Some(DomainScope::Provider),
        }];
        assert_eq!(
            policy.validate(&members),
            Err(ReplicationError::RuleCopiesExceedDomains {
                path: "critical/".into(),
                copies: 3,
                domain: DomainScope::Provider,
                available: 2
            })
        );
    }

    #[test]
    fn a_second_copy_needs_a_stated_domain() {
        let members = set();
        let policy = ReplicationPolicy {
            rules: vec![ReplicationRule {
                path: "important/".into(),
                copies: 2,
                failure_domain: None,
            }],
            ..ReplicationPolicy::single_copy()
        };
        assert_eq!(
            policy.validate(&members),
            Err(ReplicationError::FailureDomainMissing {
                path: "important/".into()
            })
        );
    }

    #[test]
    fn a_fail_setting_that_can_never_fire_is_refused() {
        let members = set();
        let policy = ReplicationPolicy {
            on_replica_failure: OnReplicaFailure::Fail,
            ..ReplicationPolicy::single_copy()
        };
        assert_eq!(
            policy.validate(&members),
            Err(ReplicationError::FailWithoutCopies)
        );
        let policy = ReplicationPolicy {
            default_copies: 2,
            on_replica_failure: OnReplicaFailure::Fail,
            ..ReplicationPolicy::single_copy()
        };
        assert!(policy.validate(&members).is_ok());
    }

    #[test]
    fn bucket_and_named_scopes_count_what_they_can_actually_offer() {
        let members = set();
        let two_bucket = ReplicationPolicy {
            default_copies: 2,
            failure_domain: DomainScope::Bucket,
            ..ReplicationPolicy::single_copy()
        };
        assert!(two_bucket.validate(&members).is_ok());

        let named = ReplicationPolicy {
            default_copies: 2,
            failure_domain: DomainScope::Named,
            ..ReplicationPolicy::single_copy()
        };
        assert_eq!(
            named.validate(&members),
            Err(ReplicationError::DefaultCopiesExceedDomains {
                copies: 2,
                domain: DomainScope::Named,
                available: 0
            }),
            "nobody declared a named label, so a named policy cannot be met"
        );

        let mut labelled: Vec<MemberSpec> = members.iter().cloned().collect();
        labelled[0].failure_domain = Some(FailureDomain::Named("one".into()));
        labelled[1].failure_domain = Some(FailureDomain::Named("two".into()));
        let labelled = MemberSet::new(labelled).unwrap();
        assert!(named.validate(&labelled).is_ok());
    }

    #[test]
    fn rule_paths_are_checked_like_placement_paths() {
        let members = set();
        let policy = ReplicationPolicy {
            rules: vec![ReplicationRule {
                path: "important".into(),
                copies: 1,
                failure_domain: None,
            }],
            ..ReplicationPolicy::single_copy()
        };
        assert!(matches!(
            policy.validate(&members),
            Err(ReplicationError::InvalidPathPrefix { .. })
        ));

        let policy = ReplicationPolicy {
            rules: vec![
                ReplicationRule {
                    path: "a/".into(),
                    copies: 1,
                    failure_domain: None,
                },
                ReplicationRule {
                    path: "a/".into(),
                    copies: 1,
                    failure_domain: None,
                },
            ],
            ..ReplicationPolicy::single_copy()
        };
        assert_eq!(
            policy.validate(&members),
            Err(ReplicationError::AmbiguousRule("a/".into()))
        );
    }
}
