//! The validated collection of members.
//!
//! A pool's members are a *set*, not a list: the id is the catalog key and
//! `(endpoint, bucket, prefix)` is the physical place, so two entries for
//! either of those would double-count capacity and give one logical path two
//! locations. Both are refused at load, and iteration is in id order so every
//! caller that walks the pool walks it the same way.

use std::fmt;

use thiserror::Error;

use crate::failure_domain::DomainScope;
use crate::ids::MemberId;
use crate::member::{MemberError, MemberSpec};

/// Why a member list was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum MemberSetError {
    #[error("a pool needs at least one member")]
    Empty,
    #[error("member {id} appears twice; ids are the catalog key")]
    DuplicateMember { id: MemberId },
    #[error(
        "members {first} and {second} point at the same place \
         ({endpoint}, bucket {bucket:?}, prefix {prefix:?}); one member is one namespace"
    )]
    DuplicateLocation {
        first: MemberId,
        second: MemberId,
        endpoint: String,
        bucket: String,
        prefix: String,
    },
    #[error("member {id}: {source}")]
    Member {
        id: MemberId,
        #[source]
        source: MemberError,
    },
}

/// Every member of a pool, validated and in id order.
#[derive(Debug, Clone, PartialEq)]
pub struct MemberSet {
    members: Vec<MemberSpec>,
}

impl MemberSet {
    /// Validate the members and put them in id order.
    pub fn new(members: impl IntoIterator<Item = MemberSpec>) -> Result<Self, MemberSetError> {
        let mut members: Vec<MemberSpec> = members.into_iter().collect();
        if members.is_empty() {
            return Err(MemberSetError::Empty);
        }
        members.sort_by(|a, b| a.id.cmp(&b.id));
        for (index, member) in members.iter().enumerate() {
            member.validate().map_err(|source| MemberSetError::Member {
                id: member.id.clone(),
                source,
            })?;
            if let Some(previous) = index.checked_sub(1).map(|earlier| &members[earlier])
                && previous.id == member.id
            {
                return Err(MemberSetError::DuplicateMember {
                    id: member.id.clone(),
                });
            }
            for earlier in &members[..index] {
                if earlier.location_key() == member.location_key() {
                    return Err(MemberSetError::DuplicateLocation {
                        first: earlier.id.clone(),
                        second: member.id.clone(),
                        endpoint: member.endpoint.as_str().to_owned(),
                        bucket: member.bucket.clone(),
                        prefix: member.prefix.clone(),
                    });
                }
            }
        }
        Ok(Self { members })
    }

    /// Members in id order.
    pub fn iter(&self) -> std::slice::Iter<'_, MemberSpec> {
        self.members.iter()
    }

    /// The member ids, in order.
    pub fn ids(&self) -> impl Iterator<Item = &MemberId> {
        self.members.iter().map(|member| &member.id)
    }

    /// How many members there are.
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Whether there are none. Always false for a live set, which is why the
    /// constructor refuses an empty one.
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Look one up.
    pub fn by_id(&self, id: &MemberId) -> Option<&MemberSpec> {
        self.members
            .binary_search_by(|member| member.id.cmp(id))
            .ok()
            .map(|index| &self.members[index])
    }

    /// The members whose spec allows new objects at all: conditional writes
    /// confirmed. Health and lifecycle are runtime facts and are checked on top
    /// of this by the placement crate.
    pub fn write_eligible(&self) -> impl Iterator<Item = &MemberSpec> {
        self.members
            .iter()
            .filter(|member| member.is_write_capable())
    }

    /// How many distinct failure domains these members offer under `scope`.
    ///
    /// This is the number a replication policy has to fit inside: asking for
    /// more copies than this would produce two copies in one domain, which is
    /// the guarantee quietly not existing. Counted over the write-eligible
    /// members, because a member that takes no new object satisfies nothing.
    pub fn domain_count(&self, scope: DomainScope) -> u32 {
        let mut keys: Vec<String> = self
            .write_eligible()
            .filter_map(|member| scope.distinct_key(member))
            .collect();
        keys.sort();
        keys.dedup();
        keys.len() as u32
    }

    /// Re-check every member. Idempotent: `new` already did it once.
    pub fn validate(&self) -> Result<(), MemberSetError> {
        if self.members.is_empty() {
            return Err(MemberSetError::Empty);
        }
        for (index, member) in self.members.iter().enumerate() {
            member.validate().map_err(|source| MemberSetError::Member {
                id: member.id.clone(),
                source,
            })?;
            if index > 0 && self.members[index - 1].id >= member.id {
                return Err(MemberSetError::DuplicateMember {
                    id: member.id.clone(),
                });
            }
        }
        Ok(())
    }
}

impl fmt::Display for MemberSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} member{} [{}]",
            self.members.len(),
            if self.members.len() == 1 { "" } else { "s" },
            self.members
                .iter()
                .map(|member| member.id.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

impl<'a> IntoIterator for &'a MemberSet {
    type Item = &'a MemberSpec;
    type IntoIter = std::slice::Iter<'a, MemberSpec>;

    fn into_iter(self) -> Self::IntoIter {
        self.members.iter()
    }
}

impl serde::Serialize for MemberSet {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.members.serialize(serializer)
    }
}

impl<'de> serde::Deserialize<'de> for MemberSet {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let members = Vec::<MemberSpec>::deserialize(deserializer)?;
        Self::new(members).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::endpoint::{Endpoint, HostPolicy};
    use crate::failure_domain::FailureDomain;
    use crate::member::ConditionalWriteSupport;
    use crate::provider::ProviderKind;

    fn member(id: &str, provider: ProviderKind, host: &str, bucket: &str) -> MemberSpec {
        MemberSpec::new(
            MemberId::new(id).unwrap(),
            provider,
            Endpoint::parse(host, &HostPolicy::strict()).unwrap(),
            "auto",
            bucket,
        )
        .unwrap()
    }

    fn confirmed(mut spec: MemberSpec) -> MemberSpec {
        spec.conditional_writes = ConditionalWriteSupport::Confirmed;
        spec
    }

    fn set() -> MemberSet {
        MemberSet::new([
            confirmed(member(
                "aws",
                ProviderKind::S3,
                "https://s3.example.com",
                "one",
            )),
            confirmed(member(
                "r2",
                ProviderKind::R2,
                "https://r2.example.com",
                "two",
            )),
            member("b2", ProviderKind::B2, "https://b2.example.com", "three"),
        ])
        .unwrap()
    }

    #[test]
    fn members_are_iterated_in_id_order() {
        let set = set();
        let ids: Vec<&str> = set.iter().map(|member| member.id.as_str()).collect();
        assert_eq!(ids, ["aws", "b2", "r2"]);
        assert_eq!(set.len(), 3);
        assert!(!set.is_empty());
    }

    #[test]
    fn lookup_by_id_works_for_known_and_unknown() {
        let set = set();
        assert_eq!(
            set.by_id(&MemberId::new("r2").unwrap()).unwrap().bucket,
            "two"
        );
        assert!(set.by_id(&MemberId::new("nope").unwrap()).is_none());
    }

    #[test]
    fn a_duplicate_id_is_refused_by_name() {
        let error = MemberSet::new([
            member("aws", ProviderKind::S3, "https://s3.example.com", "one"),
            member("aws", ProviderKind::R2, "https://r2.example.com", "two"),
        ])
        .unwrap_err();
        assert_eq!(
            error,
            MemberSetError::DuplicateMember {
                id: MemberId::new("aws").unwrap()
            }
        );
    }

    #[test]
    fn a_duplicate_place_is_refused_even_with_two_ids() {
        let error = MemberSet::new([
            member("aws-a", ProviderKind::S3, "https://s3.example.com", "one"),
            member("aws-b", ProviderKind::S3, "https://s3.example.com/", "one"),
        ])
        .unwrap_err();
        assert!(matches!(
            error,
            MemberSetError::DuplicateLocation { ref first, ref second, .. }
                if first.as_str() == "aws-a" && second.as_str() == "aws-b"
        ));
        assert!(error.to_string().contains("one member is one namespace"));
    }

    #[test]
    fn the_same_bucket_with_a_different_prefix_is_a_different_place() {
        let mut b = member("aws-b", ProviderKind::S3, "https://s3.example.com", "one");
        b.prefix = "second/".into();
        assert!(
            MemberSet::new([
                member("aws-a", ProviderKind::S3, "https://s3.example.com", "one"),
                b
            ])
            .is_ok()
        );
    }

    #[test]
    fn an_empty_set_is_refused() {
        assert_eq!(MemberSet::new([]).unwrap_err(), MemberSetError::Empty);
    }

    #[test]
    fn write_eligibility_is_conditional_writes_not_health() {
        let set = set();
        let eligible: Vec<&str> = set.write_eligible().map(|m| m.id.as_str()).collect();
        assert_eq!(eligible, ["aws", "r2"], "b2 never confirmed conditions");
    }

    #[test]
    fn domain_count_follows_the_scope() {
        let set = MemberSet::new([
            confirmed(member(
                "aws-1",
                ProviderKind::S3,
                "https://s3a.example.com",
                "one",
            )),
            confirmed(member(
                "aws-2",
                ProviderKind::S3,
                "https://s3b.example.com",
                "two",
            )),
            confirmed(member(
                "r2",
                ProviderKind::R2,
                "https://r2.example.com",
                "three",
            )),
        ])
        .unwrap();
        assert_eq!(set.domain_count(DomainScope::Provider), 2);
        assert_eq!(set.domain_count(DomainScope::Bucket), 3);
        assert_eq!(
            set.domain_count(DomainScope::Named),
            0,
            "nobody declared a named label"
        );

        let mut labelled = set.clone();
        let mut members: Vec<MemberSpec> = labelled.iter().cloned().collect();
        members[0].failure_domain = Some(FailureDomain::Named("account-one".into()));
        labelled = MemberSet::new(members).unwrap();
        assert_eq!(labelled.domain_count(DomainScope::Named), 1);
        assert_eq!(
            labelled.domain_count(DomainScope::Provider),
            3,
            "a declared label is its own domain even under the provider scope"
        );
    }
}
