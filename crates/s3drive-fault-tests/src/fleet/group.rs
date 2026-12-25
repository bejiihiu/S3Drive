//! A fleet: an ordered set of members that stands in for several independent
//! S3-compatible providers at once.
//!
//! The fleet owns the one logical clock every member shares and the rng seed
//! every member derives its per-call jitter from, so "same seed, same trace"
//! holds across the whole set, not just one member. It also groups members into
//! provider domains, which is what a failure-domain test needs: two members in
//! one domain are expected to fail together, two in different domains are not.
//!
//! Nothing here depends on a federation crate. A placement, capacity or
//! catalog test takes members out of the fleet as `Arc<dyn ObjectStore>` and
//! reads the call log back afterwards.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::Arc;

use s3drive_core::ChecksumAlgorithm;
use s3drive_storage::ObjectStore;

use super::clock::LogicalClock;
use super::member::{FakeMember, Limits, MemberProfile};
use super::timeline::{Call, Method};

/// One gibibyte, for readable capacities in a fixture.
pub const GIB: u64 = 1 << 30;
/// One tebibyte, for readable object ceilings in a fixture.
pub const TIB: u64 = 1 << 40;

/// `n` gibibytes.
#[must_use]
pub fn gib(n: u64) -> u64 {
    n * GIB
}

/// `n` tebibytes.
#[must_use]
pub fn tib(n: u64) -> u64 {
    n * TIB
}

/// Builds a fleet member by member, then hands out a [`Fleet`].
#[derive(Debug, Clone)]
pub struct FleetBuilder {
    seed: u64,
    members: Vec<MemberProfile>,
}

impl FleetBuilder {
    /// Add one member. Its id must be unique within the fleet.
    #[must_use]
    pub fn member(mut self, profile: MemberProfile) -> Self {
        self.members.push(profile);
        self
    }

    /// Add several members at once.
    #[must_use]
    pub fn extend(mut self, profiles: impl IntoIterator<Item = MemberProfile>) -> Self {
        self.members.extend(profiles);
        self
    }

    /// Materialise the fleet on one shared clock, each member seeded from the
    /// fleet seed and its own id.
    #[must_use]
    pub fn build(self) -> Fleet {
        let clock = LogicalClock::shared();
        let mut members: BTreeMap<String, Arc<FakeMember>> = BTreeMap::new();
        for profile in self.members {
            let id = profile.id().to_owned();
            assert!(
                !members.contains_key(&id),
                "fleet member id {id:?} is used twice"
            );
            let seed = self.seed ^ fnv1a(&id);
            let member = FakeMember::with_clock(profile, clock.clone(), seed);
            members.insert(id, Arc::new(member));
        }
        Fleet {
            seed: self.seed,
            clock,
            members,
        }
    }
}

/// Several independent providers, ordered by id, on one clock.
pub struct Fleet {
    seed: u64,
    clock: Arc<LogicalClock>,
    members: BTreeMap<String, Arc<FakeMember>>,
}

impl Fleet {
    /// Start building a fleet whose random choices derive from `seed`.
    #[must_use]
    pub fn builder(seed: u64) -> FleetBuilder {
        FleetBuilder {
            seed,
            members: Vec::new(),
        }
    }

    /// The four-member example from the plan: AWS, R2, B2 and MinIO, with
    /// different capacities, size ceilings, listing caps and capability
    /// matrices. B2 is the member that silently ignores conditional writes.
    #[must_use]
    pub fn example_four(seed: u64) -> Self {
        Self::builder(seed).extend(example_members()).build()
    }

    #[must_use]
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// The clock every member shares.
    #[must_use]
    pub fn clock(&self) -> Arc<LogicalClock> {
        self.clock.clone()
    }

    /// One member by id. Panics naming the ids that do exist, because a typo in
    /// a test should not read like an empty fleet.
    #[must_use]
    pub fn member(&self, id: &str) -> &FakeMember {
        self.members
            .get(id)
            .unwrap_or_else(|| {
                panic!(
                    "no member {id:?} in the fleet; it has {:?}",
                    self.member_ids()
                )
            })
            .as_ref()
    }

    /// A shared handle to one member, for handing to code under test as
    /// `Arc<dyn ObjectStore>`.
    #[must_use]
    pub fn handle(&self, id: &str) -> Arc<FakeMember> {
        self.members
            .get(id)
            .unwrap_or_else(|| panic!("no member {id:?}"))
            .clone()
    }

    /// Members as trait objects, paired with their id. This is the shape a
    /// federation store would take: `Vec<(id, Arc<dyn ObjectStore>)>`.
    #[must_use]
    pub fn stores(&self) -> Vec<(String, Arc<dyn ObjectStore>)> {
        self.members
            .iter()
            .map(|(id, member)| {
                let store: Arc<dyn ObjectStore> = member.clone();
                (id.clone(), store)
            })
            .collect()
    }

    /// Member ids, in order.
    #[must_use]
    pub fn member_ids(&self) -> Vec<String> {
        self.members.keys().cloned().collect()
    }

    /// Every member, in id order.
    pub fn members(&self) -> impl Iterator<Item = &FakeMember> {
        self.members.values().map(Arc::as_ref)
    }

    /// Run a closure over every member, with its id.
    pub fn for_each(&self, mut visit: impl FnMut(&str, &FakeMember)) {
        for (id, member) in &self.members {
            visit(id, member.as_ref());
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.members.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// The provider/account domain a member declares.
    #[must_use]
    pub fn domain_of(&self, id: &str) -> &str {
        self.member(id).domain()
    }

    /// Whether two members are declared to share a provider/account. This is
    /// what a failure-domain test means by "these two fail together".
    #[must_use]
    pub fn same_domain(&self, a: &str, b: &str) -> bool {
        self.domain_of(a) == self.domain_of(b)
    }

    /// Members grouped by declared domain.
    #[must_use]
    pub fn domains(&self) -> BTreeMap<String, Vec<String>> {
        let mut grouped: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (id, member) in &self.members {
            grouped
                .entry(member.domain().to_owned())
                .or_default()
                .push(id.clone());
        }
        grouped
    }

    /// Total calls across every member.
    #[must_use]
    pub fn total_requests(&self) -> u64 {
        self.members.values().map(|m| m.requests()).sum()
    }

    /// Bytes callers offered across every member.
    #[must_use]
    pub fn total_bytes_in(&self) -> u64 {
        self.members.values().map(|m| m.bytes_in()).sum()
    }

    /// Bytes handed back across every member.
    #[must_use]
    pub fn total_bytes_out(&self) -> u64 {
        self.members.values().map(|m| m.bytes_out()).sum()
    }

    /// `(bytes offered, bytes returned)` for one member.
    #[must_use]
    pub fn bytes(&self, id: &str) -> (u64, u64) {
        let member = self.member(id);
        (member.bytes_in(), member.bytes_out())
    }

    /// Every call any member answered, tagged with the member id, ordered as
    /// the fleet lived them. Two runs on the same seed produce the same log.
    #[must_use]
    pub fn call_log(&self) -> Vec<(String, Call)> {
        let mut log: Vec<(String, Call)> = Vec::new();
        for (id, member) in &self.members {
            for call in member.calls() {
                log.push((id.clone(), call));
            }
        }
        log.sort_by(|a, b| {
            a.1.clock_ms
                .cmp(&b.1.clock_ms)
                .then_with(|| a.0.cmp(&b.0))
                .then_with(|| a.1.seq.cmp(&b.1.seq))
        });
        log
    }

    /// The write calls (put, part, complete, copy) that named `key`, on any
    /// member, succeeded or not. What a placement test asks before trusting a
    /// decision.
    #[must_use]
    pub fn writes_for(&self, key: &str) -> Vec<(String, Method)> {
        let mut writes = Vec::new();
        for (id, member) in &self.members {
            for call in member.calls() {
                if call.method.writes_object_bytes() && call.key.as_deref() == Some(key) {
                    writes.push((id.clone(), call.method));
                }
            }
        }
        writes
    }

    /// Assert no member was ever asked to write bytes for `key`.
    pub fn assert_no_writes_for(&self, key: &str) {
        let writes = self.writes_for(key);
        assert!(
            writes.is_empty(),
            "no member may hold bytes for {key:?}, but {} write(s) were made: {writes:?}",
            writes.len()
        );
    }

    /// Assert the fleet has not been asked to write anything at all -- the
    /// starting state of a placement test.
    pub fn assert_no_writes(&self) {
        let mut writes = Vec::new();
        for (id, member) in &self.members {
            for call in member.calls() {
                if call.method.writes_object_bytes() {
                    writes.push((id.clone(), call.method, call.key.clone()));
                }
            }
        }
        assert!(
            writes.is_empty(),
            "the fleet was not supposed to be written to yet: {writes:?}"
        );
    }
}

/// The four members from the plan's example, with genuinely different shapes.
#[must_use]
pub fn example_members() -> Vec<MemberProfile> {
    vec![
        MemberProfile::new("aws")
            .domain("aws-production")
            .capacity_bytes(gib(500))
            .conditional_writes(true)
            .multipart(true)
            .copy(true)
            .checksums(vec![ChecksumAlgorithm::Sha256])
            .limits(Limits {
                max_object_bytes: tib(5),
                max_parts: 10_000,
                list_page_cap: 1_000,
            })
            .latency_ms(60)
            .jitter_ms(20),
        MemberProfile::new("r2")
            .domain("cloudflare-account")
            .capacity_bytes(gib(1_000))
            .conditional_writes(true)
            .multipart(true)
            .copy(true)
            .limits(Limits {
                max_object_bytes: tib(5),
                max_parts: 10_000,
                list_page_cap: 1_000,
            })
            .latency_ms(40)
            .jitter_ms(10),
        MemberProfile::new("b2")
            .domain("backblaze-account")
            .capacity_bytes(gib(2_000))
            // the member that accepts `If-None-Match` and ignores it
            .conditional_writes(false)
            .conditional_complete(Some(false))
            .multipart(true)
            .copy(true)
            .limits(Limits {
                max_object_bytes: tib(10),
                max_parts: 10_000,
                list_page_cap: 1_000,
            })
            .latency_ms(90)
            .jitter_ms(30),
        MemberProfile::new("minio")
            .domain("self-hosted")
            .capacity_bytes(gib(300))
            .conditional_writes(true)
            .multipart(true)
            .copy(false)
            .limits(Limits {
                max_object_bytes: tib(48),
                max_parts: 10_000,
                list_page_cap: 500,
            })
            .latency_ms(5)
            .jitter_ms(2),
    ]
}

/// A stable, seedable hash so a member's rng seed depends on its id: renaming
/// a member changes only that member's jitter, never the fleet's.
fn fnv1a(text: &str) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in text.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}
