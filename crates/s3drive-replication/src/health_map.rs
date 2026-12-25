//! Which members answer right now, as the caller last observed.
//!
//! The map is keyed by the member id text the catalog stores, because every
//! caller here holds rows in hand and none of them should parse an id just to ask
//! a question.
//!
//! A member the map does not mention is **not** assumed to be answering. Silence
//! is not health: a copy that counts as verified because nobody said anything is
//! exactly the kind of comfort this crate exists to refuse. So the caller feeds
//! every member it knows, and a member nobody has an opinion about is treated the
//! same as one that is offline — its copies are present but out of sight.

use std::collections::BTreeMap;

use s3drive_pool::{MemberHealth, MemberId};

/// The observed health of the members the caller knows about.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MemberHealthMap {
    by_id: BTreeMap<String, MemberHealth>,
}

impl MemberHealthMap {
    /// An empty map: nobody has been observed, so nothing counts as reachable.
    pub fn new() -> Self {
        Self::default()
    }

    /// Record how a member is doing. The last observation wins.
    pub fn set(&mut self, member: &MemberId, health: MemberHealth) -> &mut Self {
        self.by_id.insert(member.as_str().to_owned(), health);
        self
    }

    /// How the member is doing, or `None` when it was never observed.
    pub fn health_of(&self, member: &str) -> Option<MemberHealth> {
        self.by_id.get(member).copied()
    }

    /// Is the member answering? A member nobody observed is not.
    pub(crate) fn is_answering(&self, member: &str) -> bool {
        self.health_of(member)
            .is_some_and(MemberHealth::serves_reads)
    }

    /// How many members the map knows.
    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    /// Is the map empty?
    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }
}

impl FromIterator<(MemberId, MemberHealth)> for MemberHealthMap {
    fn from_iter<I: IntoIterator<Item = (MemberId, MemberHealth)>>(iter: I) -> Self {
        let mut map = Self::new();
        for (member, health) in iter {
            map.set(&member, health);
        }
        map
    }
}
