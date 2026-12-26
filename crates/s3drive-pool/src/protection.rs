//! Chunk protection: how many pieces a chunk is stored as, and how far apart.
//!
//! Protection is the pool-level durability choice that replaces the old
//! whole-object replication policy: `single` stores one raw piece, `mirror-2`
//! two raw pieces in distinct failure domains, `ec-4-2` six Reed-Solomon shard
//! pieces in six distinct domains. Per-directory rules pick protection by the
//! longest matching prefix; piece count and placement send the rest.
//!
//! The domain count check only sees *declared* domains (`FailureDomain::derive`).
//! S3 cannot prove two buckets belong to one account, so a pool that asks for
//! `ec-4-2` on six members that all declared the same labels is refused here
//! rather than at the first failed write.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::failure_domain::FailureDomain;
use crate::member_set::MemberSet;
use crate::path::{RuleListError, path_is_under, validate_rule_paths};

/// How many pieces a chunk is stored as, and what keeps them apart.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
pub enum Protection {
    /// one raw chunk piece; no domain separation required.
    #[default]
    #[serde(rename = "single")]
    Single,
    /// two raw pieces (`primary` + `replica`) in distinct failure domains.
    #[serde(rename = "mirror-2")]
    Mirror2,
    /// six systematic 4+2 Reed-Solomon shard pieces in six distinct domains.
    #[serde(rename = "ec-4-2")]
    Ec42,
}

impl Protection {
    /// The label used in config and in refusal messages.
    pub fn as_str(self) -> &'static str {
        match self {
            Protection::Single => "single",
            Protection::Mirror2 => "mirror-2",
            Protection::Ec42 => "ec-4-2",
        }
    }

    /// How many pieces one chunk needs.
    pub fn piece_count(self) -> u8 {
        match self {
            Protection::Single => 1,
            Protection::Mirror2 => 2,
            Protection::Ec42 => 6,
        }
    }

    /// How many distinct declared failure domains the pieces must sit in.
    ///
    /// Every domain `single` uses is trivially distinct, so only the multi-piece
    /// protections can be short of domains.
    pub fn required_domains(self) -> u32 {
        u32::from(self.piece_count())
    }

    /// Whether the pieces are EC shards rather than whole raw chunks.
    pub fn is_ec(self) -> bool {
        self == Protection::Ec42
    }
}

impl fmt::Display for Protection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Protection {
    type Err = ProtectionError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim() {
            "single" => Ok(Protection::Single),
            "mirror-2" => Ok(Protection::Mirror2),
            "ec-4-2" => Ok(Protection::Ec42),
            _ => Err(ProtectionError::Shape {
                raw: raw.to_owned(),
            }),
        }
    }
}

/// One directory protection rule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtectionRule {
    /// normalized pool-relative prefix, e.g. `media/`.
    pub path: String,
    /// what the chunks of files under it get.
    pub protection: Protection,
}

impl ProtectionRule {
    /// A rule for a normalized prefix.
    pub fn new(path: impl Into<String>, protection: Protection) -> Self {
        Self {
            path: path.into(),
            protection,
        }
    }
}

/// The pool's chunk protection: a default and per-directory overrides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtectionPolicy {
    /// used when no rule matches.
    #[serde(default)]
    pub protection: Protection,
    /// directory rules, in document order; longest matching prefix wins.
    #[serde(default)]
    pub rules: Vec<ProtectionRule>,
}

impl Default for ProtectionPolicy {
    fn default() -> Self {
        Self {
            protection: Protection::Single,
            rules: Vec::new(),
        }
    }
}

impl ProtectionPolicy {
    /// A policy with a default and no rules.
    pub fn new(protection: Protection) -> Self {
        Self {
            protection,
            rules: Vec::new(),
        }
    }

    /// Resolve the protection for a logical path. Longest matching prefix wins;
    /// no path or no matching rule answers the default.
    pub fn resolve(&self, path: Option<&str>) -> Protection {
        let Some(path) = path else {
            return self.protection;
        };
        let mut best: Option<(Protection, usize)> = None;
        for rule in &self.rules {
            if path_is_under(path, &rule.path)
                && best.is_none_or(|(_, length)| rule.path.len() > length)
            {
                best = Some((rule.protection, rule.path.len()));
            }
        }
        best.map_or(self.protection, |(protection, _)| protection)
    }

    /// Check the policy against the pool's reserved prefix and its members.
    ///
    /// Rule paths are judged as a table (normalized, no duplicates), and a rule
    /// may not claim the control prefix. The default and every rule must fit in
    /// the distinct declared failure domains of the write-eligible members:
    /// `mirror-2` needs two, `ec-4-2` needs six. `single` needs no separation.
    pub fn validate(
        &self,
        reserved_prefix: &str,
        members: &MemberSet,
    ) -> Result<(), ProtectionError> {
        validate_rule_paths(self.rules.iter().map(|rule| rule.path.as_str()))?;
        for rule in &self.rules {
            if !reserved_prefix.is_empty() && path_is_under(&rule.path, reserved_prefix) {
                return Err(ProtectionError::RuleReserved {
                    path: rule.path.clone(),
                    prefix: reserved_prefix.to_owned(),
                });
            }
        }
        let available = distinct_declared_domains(members);
        check_domains(self.protection, available)?;
        for rule in &self.rules {
            check_domains(rule.protection, available)?;
        }
        Ok(())
    }
}

/// The number of distinct declared failure domains among write-eligible members.
///
/// Explicitly the declared label (`FailureDomain::derive`), not a verified fact:
/// nothing in the S3 API proves two buckets share one account.
fn distinct_declared_domains(members: &MemberSet) -> u32 {
    let mut domains: Vec<FailureDomain> = members
        .write_eligible()
        .map(FailureDomain::derive)
        .collect();
    domains.sort();
    domains.dedup();
    domains.len() as u32
}

fn check_domains(protection: Protection, available: u32) -> Result<(), ProtectionError> {
    let needed = protection.required_domains();
    if needed > 1 && available < needed {
        return Err(ProtectionError::Domains {
            protection,
            needed,
            available,
        });
    }
    Ok(())
}

/// Why a chunk protection policy was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ProtectionError {
    #[error("protection must be one of \"single\", \"mirror-2\" or \"ec-4-2\", got {raw:?}")]
    Shape { raw: String },
    #[error(transparent)]
    Path(#[from] RuleListError),
    #[error(
        "the protection rule for {path:?} is inside the reserved control prefix {prefix:?}; \
         control keys never follow policy"
    )]
    RuleReserved { path: String, prefix: String },
    #[error(
        "{protection} needs {needed} distinct declared failure domains among write-eligible \
         members, but this pool has {available}; failure domains are declared, not verified"
    )]
    Domains {
        protection: Protection,
        needed: u32,
        available: u32,
    },
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::endpoint::{Endpoint, HostPolicy};
    use crate::ids::MemberId;
    use crate::member::{ConditionalWriteSupport, MemberSpec};
    use crate::provider::ProviderKind;

    fn member(id: &str, domain: Option<&str>) -> MemberSpec {
        let mut spec = MemberSpec::new(
            MemberId::new(id).unwrap(),
            ProviderKind::S3,
            Endpoint::parse("https://s3.example.com", &HostPolicy::strict()).unwrap(),
            "auto",
            format!("bucket-{id}"),
        )
        .unwrap();
        spec.conditional_writes = ConditionalWriteSupport::Confirmed;
        spec.failure_domain = domain.map(|label| FailureDomain::Named(label.to_owned()));
        spec
    }

    fn set(count: usize) -> MemberSet {
        let specs: Vec<MemberSpec> = (0..count)
            .map(|index| member(&format!("m{index}"), Some(&format!("d{index}"))))
            .collect();
        MemberSet::new(specs).unwrap()
    }

    #[test]
    fn labels_counts_and_serde_are_one_vocabulary() {
        for (protection, label, pieces, ec) in [
            (Protection::Single, "single", 1, false),
            (Protection::Mirror2, "mirror-2", 2, false),
            (Protection::Ec42, "ec-4-2", 6, true),
        ] {
            assert_eq!(protection.as_str(), label);
            assert_eq!(protection.to_string(), label);
            assert_eq!(protection.piece_count(), pieces);
            assert_eq!(protection.required_domains(), u32::from(pieces));
            assert_eq!(protection.is_ec(), ec);
            assert_eq!(
                serde_json::to_string(&protection).unwrap(),
                format!("\"{label}\"")
            );
            assert_eq!(
                serde_json::from_str::<Protection>(&format!("\"{label}\"")).unwrap(),
                protection
            );
            assert_eq!(label.parse::<Protection>().unwrap(), protection);
        }
        assert_eq!(Protection::default(), Protection::Single);
        assert!(matches!(
            "mirror".parse::<Protection>(),
            Err(ProtectionError::Shape { .. })
        ));
    }

    #[test]
    fn the_longest_matching_rule_wins() {
        let policy = ProtectionPolicy {
            protection: Protection::Single,
            rules: vec![
                ProtectionRule::new("media/", Protection::Mirror2),
                ProtectionRule::new("media/raw/", Protection::Ec42),
            ],
        };
        assert_eq!(policy.resolve(None), Protection::Single);
        assert_eq!(policy.resolve(Some("media/clip.mp4")), Protection::Mirror2);
        assert_eq!(policy.resolve(Some("media/raw/a.bin")), Protection::Ec42);
        assert_eq!(policy.resolve(Some("other/a.bin")), Protection::Single);
        assert_eq!(
            policy.resolve(Some("mediax/a.bin")),
            Protection::Single,
            "prefix matching respects the segment boundary"
        );
    }

    #[test]
    fn rule_paths_are_checked_as_a_table_and_not_under_control() {
        let good = set(1);
        let mut policy = ProtectionPolicy::new(Protection::Single);
        policy.rules = vec![ProtectionRule::new("media", Protection::Single)];
        assert!(matches!(
            policy.validate(".s3drive/", &good),
            Err(ProtectionError::Path(_))
        ));

        policy.rules = vec![
            ProtectionRule::new("media/", Protection::Single),
            ProtectionRule::new("media/", Protection::Single),
        ];
        assert!(matches!(
            policy.validate(".s3drive/", &good),
            Err(ProtectionError::Path(_))
        ));

        policy.rules = vec![ProtectionRule::new(".s3drive/", Protection::Single)];
        assert_eq!(
            policy.validate(".s3drive/", &good),
            Err(ProtectionError::RuleReserved {
                path: ".s3drive/".into(),
                prefix: ".s3drive/".into()
            })
        );
    }

    #[test]
    fn a_protection_that_needs_domains_is_refused_when_the_pool_is_short() {
        let one = set(1);
        let two = set(2);
        let six = set(6);

        assert!(
            ProtectionPolicy::new(Protection::Single)
                .validate(".s3drive/", &one)
                .is_ok()
        );
        assert_eq!(
            ProtectionPolicy::new(Protection::Mirror2).validate(".s3drive/", &one),
            Err(ProtectionError::Domains {
                protection: Protection::Mirror2,
                needed: 2,
                available: 1
            })
        );
        assert!(
            ProtectionPolicy::new(Protection::Mirror2)
                .validate(".s3drive/", &two)
                .is_ok()
        );
        assert_eq!(
            ProtectionPolicy::new(Protection::Ec42).validate(".s3drive/", &two),
            Err(ProtectionError::Domains {
                protection: Protection::Ec42,
                needed: 6,
                available: 2
            })
        );
        assert!(
            ProtectionPolicy::new(Protection::Ec42)
                .validate(".s3drive/", &six)
                .is_ok()
        );

        let mut rule = ProtectionPolicy::new(Protection::Single);
        rule.rules = vec![ProtectionRule::new("media/", Protection::Ec42)];
        assert!(matches!(
            rule.validate(".s3drive/", &two),
            Err(ProtectionError::Domains {
                protection: Protection::Ec42,
                ..
            })
        ));
    }

    #[test]
    fn two_members_of_one_provider_and_named_domain_are_one_domain() {
        let same_provider = MemberSet::new([
            {
                let mut spec = member("a", None);
                spec.bucket = "one".into();
                spec
            },
            {
                let mut spec = member("b", None);
                spec.bucket = "two".into();
                spec
            },
        ])
        .unwrap();
        assert_eq!(
            ProtectionPolicy::new(Protection::Mirror2).validate(".s3drive/", &same_provider),
            Err(ProtectionError::Domains {
                protection: Protection::Mirror2,
                needed: 2,
                available: 1
            })
        );
    }
}
