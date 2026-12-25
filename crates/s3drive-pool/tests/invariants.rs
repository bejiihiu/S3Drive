//! The invariants a pool promises, held for *every* input rather than a sample.
//!
//! Each test here is a sentence about all values of some type: the endpoint
//! policy is a total function, a member set cannot hold two members in one place,
//! admission never says yes past a ceiling, a replication policy never loads a
//! promise the members cannot keep, the longest matching rule wins, control keys
//! never follow policy, the lifecycle only moves one step and never comes back,
//! the epoch only grows, and sustained faults never leave a member healthy.
//! `design.md` §4.2/§5/§15 is where that list comes from.
//!
//! Determinism: nothing here reads a clock for a decision and nothing sleeps. The
//! strategies are fixed corpora plus `any`, the runner is seeded, and the case
//! count is capped -- see [`config`]. A failure prints the shrunk input, and the
//! bigger shapes are structs with named fields for exactly that reason.
//!
//! The one `Instant` in the file is the `at` stamp on a fault. The tracker keeps
//! it and never reads it, so it cannot move a verdict.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, Instant};

use proptest::prelude::*;
use proptest::test_runner::{RngSeed, TestCaseError};

use s3drive_pool::capacity::{
    AdmissionRefusal, CapacityMode, CapacityPolicy, WriteShape, member_admits_bytes,
    member_max_object_bytes,
};
use s3drive_pool::endpoint::{Endpoint, EndpointError, HostPolicy};
use s3drive_pool::error::{EpochError, PoolError};
use s3drive_pool::failure_domain::{DomainScope, FailureDomain};
use s3drive_pool::health::{ErrorKind, HealthOutcome, HealthTracker, MemberHealth};
use s3drive_pool::ids::{MemberId, PoolId};
use s3drive_pool::lifecycle::MemberLifecycle;
use s3drive_pool::member::{ConditionalWriteSupport, MemberSpec, PROVIDER_MAX_PARTS};
use s3drive_pool::member_set::{MemberSet, MemberSetError};
use s3drive_pool::metadata::MetadataPolicy;
use s3drive_pool::path::path_is_under;
// the pool has its own `Strategy`; proptest's trait of the same name comes from
// the prelude and is what `impl Strategy<Value = ..>` means here
use s3drive_pool::placement::{
    PathRule, PlacementError, PlacementPolicy, RuleRef, SpreadAxis, Strategy as PlacementStrategy,
};
use s3drive_pool::pool::Pool;
use s3drive_pool::provider::ProviderKind;
use s3drive_pool::replication::{
    OnReplicaFailure, ReplicationError, ReplicationPolicy, ReplicationRule,
};
use s3drive_pool::runtime::MemberRuntime;

// ---------------------------------------------------------------------------
// the harness
// ---------------------------------------------------------------------------

/// Cases per property unless `PROPTEST_CASES` says otherwise. 64 keeps the whole
/// file to about a second while still walking every branch of the corpora below;
/// what this file looks for is not a one-in-a-million input.
const CASES: u32 = 64;

/// The seed every property runs with unless `PROPTEST_RNG_SEED` overrides it.
/// A fixed seed plus `failure_persistence: None` means the tree never grows a
/// regression file: the seed is the record.
const SEED: u64 = 0x5eed_9001_2026;

fn config() -> ProptestConfig {
    let mut config = ProptestConfig::default();
    if std::env::var_os("PROPTEST_CASES").is_none() {
        config.cases = CASES;
    }
    if std::env::var_os("PROPTEST_RNG_SEED").is_none() {
        config.rng_seed = RngSeed::Fixed(SEED);
    }
    config.failure_persistence = None;
    config
}

const IDS: &[&str] = &["a", "b", "aws", "r2", "m0", "m1"];
const HOSTS: &[&str] = &[
    "https://s3.example.com",
    "https://r2.example.com",
    "https://b2.example.com",
    "https://minio.example.com:9000/s3",
    // the first place again, written differently: the set has to notice
    "https://S3.Example.COM/",
];
const BUCKETS: &[&str] = &["one", "two", "three"];
const PREFIXES: &[&str] = &["", "a/", "b/", "workspace/"];
const SEGMENTS: &[&str] = &["a", "b", "ab", "x-y", "projects", "2024"];
const RESERVED: &[&str] = &[".s3drive/", ".ctl/", ".a_b/"];
const LABELS: &[&str] = &["eu-west", "us-east", "dc1"];

const WRITES: &[ConditionalWriteSupport] = &[
    ConditionalWriteSupport::Confirmed,
    ConditionalWriteSupport::Unavailable,
    ConditionalWriteSupport::Unknown,
];

/// `WRITES` entry that lets a member take new objects at all.
const CONFIRMED: usize = 0;

const HEALTHS: &[MemberHealth] = &[
    MemberHealth::Healthy,
    MemberHealth::Degraded,
    MemberHealth::Offline,
    MemberHealth::ReadOnly,
    MemberHealth::Full,
];

const LIFECYCLES: &[MemberLifecycle] = &[
    MemberLifecycle::Attached,
    MemberLifecycle::Draining,
    MemberLifecycle::Migrating,
    MemberLifecycle::Verifying,
    MemberLifecycle::Detached,
];

const SCOPES: &[DomainScope] = &[
    DomainScope::Provider,
    DomainScope::Bucket,
    DomainScope::Named,
];

const MODES: &[CapacityMode] = &[
    CapacityMode::Quota,
    CapacityMode::Virtual,
    CapacityMode::Provider,
];

/// The four host policies a real document can produce.
fn policies() -> [HostPolicy; 4] {
    let strict = HostPolicy::strict();
    [
        strict,
        strict.with_insecure(),
        strict.with_private_addresses(),
        strict.with_insecure().with_private_addresses(),
    ]
}

fn endpoint_of(raw: &str) -> Endpoint {
    Endpoint::parse(raw, &HostPolicy::strict()).expect("fixture endpoint")
}

fn member_of(id: &str, host: &str, bucket: &str, prefix: &str) -> MemberSpec {
    let mut spec = MemberSpec::new(
        MemberId::new(id).expect("fixture id"),
        ProviderKind::S3,
        endpoint_of(host),
        "auto",
        bucket,
    )
    .expect("fixture member");
    spec.prefix = prefix.to_owned();
    spec.conditional_writes = ConditionalWriteSupport::Confirmed;
    spec
}

fn base_members() -> MemberSet {
    MemberSet::new([
        member_of("aws", HOSTS[0], BUCKETS[0], ""),
        member_of("r2", HOSTS[1], BUCKETS[1], ""),
    ])
    .expect("fixture members")
}

fn base_pool() -> Pool {
    Pool::new(
        PoolId::new("production").expect("fixture pool id"),
        base_members(),
        MetadataPolicy::new(MemberId::new("aws").expect("fixture control member")),
    )
    .expect("fixture pool")
}

/// A normalized rule path: `""` for the root, otherwise `a/b/`-shaped.
fn rule_path() -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(SEGMENTS), 0..=3).prop_map(|segments| {
        if segments.is_empty() {
            String::new()
        } else {
            let mut path = segments.join("/");
            path.push('/');
            path
        }
    })
}

/// A pool-relative object key, `a/b/f.bin`-shaped.
fn key_path() -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(SEGMENTS), 0..=4).prop_map(|segments| {
        if segments.is_empty() {
            "loose.bin".to_owned()
        } else {
            format!("{}/f.bin", segments.join("/"))
        }
    })
}

/// Distinct rule paths, in the order they were generated.
fn rule_table() -> impl Strategy<Value = Vec<String>> {
    prop::collection::vec(rule_path(), 0..=5).prop_map(|paths| {
        let mut table: Vec<String> = Vec::new();
        for path in paths {
            if !table.contains(&path) {
                table.push(path);
            }
        }
        table
    })
}

// ---------------------------------------------------------------------------
// 1. the endpoint policy is total
// ---------------------------------------------------------------------------

const SCHEMES: &[&str] = &["https", "http", "HTTPS", "ftp", "s3", "ws", "h t t p"];

const AUTHORITIES: &[&str] = &[
    "s3.example.com",
    "S3.Example.COM",
    "127.0.0.1",
    "10.0.0.1",
    "172.20.0.1",
    "169.254.169.254",
    "169.254.1.1",
    "[::1]",
    "[::ffff:169.254.169.254]",
    "[fe80::1]",
    "[fd00:ec2::254]",
    "[fc00::1]",
    "[:::]",
    "[::1",
    "2130706433",
    "0x7f.0.0.1",
    "010.0.0.1",
    "127.1",
    "metadata",
    "metadata.google.internal",
    "instance-data",
    "localhost",
    "x.localhost",
    "a_b.example.com",
    "host.",
    "-host",
    "user:pw@host",
    "host:0",
    "host:65536",
    "host:abc",
    "host:",
    "[::1]:9000",
    "",
];

const TAILS: &[&str] = &[
    "", "/", "//", "/bucket", "/a/b/", "/../x", "/./y", "/#f", "/?q", "#frag", "?q=1", "/a b",
    "/a@b",
];

fn endpoint_text() -> impl Strategy<Value = String> {
    let arbitrary = prop::collection::vec(any::<char>(), 0..=40)
        .prop_map(|chars| chars.into_iter().collect::<String>());
    let shaped = (
        prop::sample::select(SCHEMES),
        prop::sample::select(AUTHORITIES),
        prop::sample::select(TAILS),
    )
        .prop_map(|(scheme, authority, tail)| format!("{scheme}://{authority}{tail}"));
    prop_oneof![3 => arbitrary, 5 => shaped]
}

proptest! {
    #![proptest_config(config())]

    /// Whatever the text, the policy either normalises it into a value that
    /// parses back to itself or refuses it with the same named reason twice.
    /// Anything else -- a panic, an accepted endpoint its own policy then
    /// refuses, a normalised form that normalises further -- is a load error
    /// nobody can explain to the operator.
    #[test]
    fn every_endpoint_text_is_either_a_normalisation_fixed_point_or_a_named_refusal(
        raw in endpoint_text()
    ) {
        for policy in policies() {
            match Endpoint::parse(&raw, &policy) {
                Ok(endpoint) => {
                    prop_assert!(
                        !endpoint.host().is_empty(),
                        "accepted {:?} with an empty host",
                        raw
                    );
                    prop_assert_eq!(
                        endpoint.host(),
                        endpoint.host().to_ascii_lowercase(),
                        "accepted {:?} with a host that is not normalised",
                        raw
                    );
                    prop_assert!(
                        endpoint.revalidate(&policy).is_ok(),
                        "accepted {:?} as {} and then refused it under the same policy",
                        raw,
                        endpoint
                    );
                    match Endpoint::parse(endpoint.as_str(), &policy) {
                        Ok(again) => {
                            prop_assert_eq!(
                                &again, &endpoint,
                                "the normalised form of {:?} is not a fixed point",
                                raw
                            );
                            prop_assert_eq!(again.as_str(), endpoint.as_str());
                        }
                        Err(error) => prop_assert!(
                            false,
                            "the normalised form of {:?} was refused: {} -> {}",
                            raw,
                            endpoint,
                            error
                        ),
                    }
                }
                Err(error) => {
                    prop_assert!(
                        !error.to_string().trim().is_empty(),
                        "refused {:?} with an empty message",
                        raw
                    );
                    match Endpoint::parse(&raw, &policy) {
                        Err(again) => prop_assert_eq!(
                            again, error,
                            "the refusal of {:?} is not stable between two calls",
                            raw
                        ),
                        Ok(endpoint) => prop_assert!(
                            false,
                            "refused {:?} once and accepted it twice as {}",
                            raw,
                            endpoint
                        ),
                    }
                }
            }
        }
    }

    /// A more permissive policy cannot refuse what a stricter one accepted, and
    /// it cannot normalise it differently: the flags only widen the gate.
    #[test]
    fn a_more_permissive_policy_never_refuses_what_a_stricter_one_accepted(
        raw in endpoint_text()
    ) {
        let [strict, insecure, private, everything] = policies();
        for loose in [insecure, private, everything] {
            if let Ok(endpoint) = Endpoint::parse(&raw, &strict) {
                match Endpoint::parse(&raw, &loose) {
                    Ok(also) => prop_assert_eq!(
                        also, endpoint,
                        "the permissive policy normalised {:?} differently",
                        raw
                    ),
                    Err(error) => prop_assert!(
                        false,
                        "strict accepted {:?} and a permissive policy refused it: {}",
                        raw,
                        error
                    ),
                }
            }
        }
    }
}

/// The policy's own error text promises that an endpoint host is "a valid host
/// name or address". A bracketed literal is checked for which bytes it contains
/// and not for whether it is an address, so a typo like `https://[:::]` loads and
/// only fails at the first call. This is the moment the operator is looking, so
/// the check belongs at load, next to the scheme and userinfo checks.
///
/// Red on purpose and left red: production code is not this branch's to change.
#[test]
#[ignore = "bug: a bracket host is validated by character set, not by address shape"]
fn a_bracket_host_that_is_not_an_address_is_refused() {
    for raw in [
        "https://[:::]",
        "https://[:::::]",
        "https://[a:b]",
        "https://[0:0]",
        "https://[..]",
    ] {
        match Endpoint::parse(raw, &HostPolicy::strict()) {
            Ok(endpoint) => panic!(
                "{raw} is not an address, yet it loaded as host {:?}",
                endpoint.host()
            ),
            Err(EndpointError::InvalidHost { .. }) => {}
            Err(other) => panic!("{raw} was refused for the wrong reason: {other}"),
        }
    }
    // and the addresses that must keep loading
    assert!(Endpoint::parse("https://[::1]", &HostPolicy::strict()).is_ok());
    assert!(Endpoint::parse("https://[::ffff:169.254.169.254]", &HostPolicy::strict()).is_err());
}

// ---------------------------------------------------------------------------
// 2. a member set is a set
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Break {
    Nothing,
    Parts,
    Bucket,
    Prefix,
}

#[derive(Debug, Clone, Copy)]
struct SpecCase {
    id: usize,
    provider: usize,
    host: usize,
    bucket: usize,
    prefix: usize,
    writes: usize,
    broken: Break,
}

fn break_field() -> impl Strategy<Value = Break> {
    prop_oneof![
        8 => Just(Break::Nothing),
        1 => Just(Break::Parts),
        1 => Just(Break::Bucket),
        1 => Just(Break::Prefix),
    ]
}

fn spec_case() -> impl Strategy<Value = SpecCase> {
    (
        0..IDS.len(),
        0..ProviderKind::ALL.len(),
        0..HOSTS.len(),
        0..BUCKETS.len(),
        0..PREFIXES.len(),
        0..WRITES.len(),
        break_field(),
    )
        .prop_map(
            |(id, provider, host, bucket, prefix, writes, broken)| SpecCase {
                id,
                provider,
                host,
                bucket,
                prefix,
                writes,
                broken,
            },
        )
}

impl SpecCase {
    /// A spec that is valid unless `broken` says otherwise, so a set-level
    /// refusal can be told apart from a member-level one.
    fn build(self) -> MemberSpec {
        let mut spec = MemberSpec::new(
            MemberId::new(IDS[self.id]).expect("fixture id"),
            ProviderKind::ALL[self.provider],
            endpoint_of(HOSTS[self.host]),
            "auto",
            BUCKETS[self.bucket],
        )
        .expect("fixture member");
        spec.prefix = PREFIXES[self.prefix].to_owned();
        spec.conditional_writes = WRITES[self.writes];
        match self.broken {
            Break::Nothing => {}
            Break::Parts => spec.max_parts = 0,
            Break::Bucket => spec.bucket = "ab".to_owned(),
            Break::Prefix => spec.prefix = "not-normalized".to_owned(),
        }
        spec
    }
}

proptest! {
    #![proptest_config(config())]

    /// A set that loads holds no two members with the same id and no two with
    /// the same `(endpoint, bucket, prefix)`, iterates in id order, and every
    /// refusal names a conflict that is really in the input.
    #[test]
    fn a_member_set_holds_no_two_members_in_one_place(
        cases in prop::collection::vec(spec_case(), 0..=5)
    ) {
        let specs: Vec<MemberSpec> = cases.into_iter().map(SpecCase::build).collect();
        match MemberSet::new(specs.clone()) {
            Ok(set) => {
                prop_assert_eq!(set.len(), specs.len(), "a member was dropped instead of refused");
                let ids: Vec<&str> = set.iter().map(|member| member.id.as_str()).collect();
                for pair in ids.windows(2) {
                    prop_assert!(
                        pair[0] < pair[1],
                        "members are not in strict id order: {:?}",
                        ids
                    );
                }
                let mut places: Vec<(&str, &str, &str)> =
                    set.iter().map(MemberSpec::location_key).collect();
                let count = places.len();
                places.sort_unstable();
                places.dedup();
                prop_assert_eq!(count, places.len(), "two members share one place");
                for member in set.iter() {
                    prop_assert!(
                        member.validate().is_ok(),
                        "member {} loaded without validating: {:?}",
                        member.id,
                        member.validate()
                    );
                }
            }
            Err(error) => match error {
                MemberSetError::Empty => prop_assert!(
                    specs.is_empty(),
                    "a non-empty list was refused as empty"
                ),
                MemberSetError::DuplicateMember { id } => prop_assert!(
                    specs.iter().filter(|member| member.id == id).count() >= 2,
                    "the refusal names {}, which appears once in the input",
                    id
                ),
                MemberSetError::DuplicateLocation { first, second, .. } => {
                    let a = specs.iter().find(|member| member.id == first);
                    let b = specs.iter().find(|member| member.id == second);
                    prop_assert!(
                        a.is_some() && b.is_some(),
                        "the refusal names a member that is not in the input: {} / {}",
                        first,
                        second
                    );
                    prop_assert_eq!(
                        a.map(MemberSpec::location_key),
                        b.map(MemberSpec::location_key),
                        "the refusal names two members that are not one place"
                    );
                }
                MemberSetError::Member { id, source } => {
                    let same_id: Vec<&MemberSpec> =
                        specs.iter().filter(|member| member.id == id).collect();
                    prop_assert!(
                        !same_id.is_empty(),
                        "the refusal names a member that is not in the input: {}",
                        id
                    );
                    prop_assert!(
                        same_id
                            .iter()
                            .any(|member| member.validate().err().as_ref() == Some(&source)),
                        "no member called {} fails validation the way the set said it does: {:?}",
                        id,
                        source
                    );
                }
            },
        }
    }

    /// Handing the same member in twice is refused by id, and the list that
    /// built the first set still builds exactly that set: a set cannot be
    /// mutated into holding a duplicate, only rebuilt into a refusal.
    #[test]
    fn handing_the_same_member_in_twice_is_refused_by_id(
        cases in prop::collection::vec(spec_case(), 1..=4),
        pick in any::<usize>(),
    ) {
        let specs: Vec<MemberSpec> = cases.into_iter().map(SpecCase::build).collect();
        let set = match MemberSet::new(specs) {
            Ok(set) => set,
            Err(_) => return Ok(()),
        };
        let original: Vec<MemberSpec> = set.iter().cloned().collect();
        let victim = original[pick % original.len()].clone();
        let mut extended = original.clone();
        extended.push(victim.clone());
        match MemberSet::new(extended) {
            Err(MemberSetError::DuplicateMember { id }) => {
                prop_assert_eq!(id, victim.id, "the refusal blamed the wrong member");
            }
            Err(other) => prop_assert!(false, "a duplicate id was refused as {}", other),
            Ok(_) => prop_assert!(false, "a duplicate id was accepted"),
        }
        let rebuilt = MemberSet::new(original).expect("the original list still loads");
        prop_assert_eq!(&rebuilt, &set, "the set changed under a refused duplicate");
        prop_assert_eq!(rebuilt.len(), set.len());
    }
}

// ---------------------------------------------------------------------------
// 3. admission never lies
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
struct AdmissionCase {
    capacity_limit: Option<u64>,
    object_ceiling: Option<u64>,
    max_parts: u32,
    multipart: bool,
    part_size: u64,
    single_put_max: u64,
    /// the budget the pool hands down, i.e. what `CapacityPolicy::admission_limit` said
    budget: Option<u64>,
    size: u64,
    used: u64,
    writes: usize,
    health: usize,
    lifecycle: usize,
}

fn admission_case() -> impl Strategy<Value = AdmissionCase> {
    (
        prop::option::of(0u64..=4096),
        prop::option::of(1u64..=4096),
        1u32..=PROVIDER_MAX_PARTS,
        any::<bool>(),
        0u64..=1024,
        0u64..=1024,
        prop::option::of(0u64..=4096),
        0u64..=8192,
        0u64..=4096,
        0..WRITES.len(),
        0..HEALTHS.len(),
        0..LIFECYCLES.len(),
    )
        .prop_map(
            |(
                capacity_limit,
                object_ceiling,
                max_parts,
                multipart,
                part_size,
                single_put_max,
                budget,
                size,
                used,
                writes,
                health,
                lifecycle,
            )| AdmissionCase {
                capacity_limit,
                object_ceiling,
                max_parts,
                multipart,
                part_size,
                single_put_max,
                budget,
                size,
                used,
                writes,
                health,
                lifecycle,
            },
        )
}

impl AdmissionCase {
    fn member(self) -> MemberSpec {
        let mut member = member_of("m", HOSTS[0], BUCKETS[0], "");
        member.conditional_writes = WRITES[self.writes];
        member.capacity_limit = self.capacity_limit;
        member.max_object_bytes = self.object_ceiling;
        member.max_parts = self.max_parts;
        member.supports_multipart = self.multipart;
        member
    }

    fn runtime(self) -> MemberRuntime {
        MemberRuntime::new(
            MemberId::new("m").expect("fixture id"),
            HEALTHS[self.health],
            LIFECYCLES[self.lifecycle],
        )
    }

    fn shape(self) -> WriteShape {
        WriteShape {
            part_size: self.part_size,
            single_put_max: self.single_put_max,
        }
    }

    /// The answer §4.2/§5.2 require, written out independently of the
    /// implementation: every ceiling has to be met and the member has to be
    /// willing to take a new object at all.
    fn oracle(self) -> bool {
        if self.writes != CONFIRMED {
            return false;
        }
        if !HEALTHS[self.health].accepts_placement() {
            return false;
        }
        if LIFECYCLES[self.lifecycle] != MemberLifecycle::Attached {
            return false;
        }
        if self.size == 0 {
            // an empty object needs no room, and no ceiling can exclude it
            return true;
        }
        let object_fits = self
            .object_ceiling
            .is_none_or(|max_object_bytes| self.size <= max_object_bytes);
        let shape_fits = if self.multipart {
            self.size <= self.part_size.saturating_mul(u64::from(self.max_parts))
        } else {
            self.size <= self.single_put_max
        };
        let budget_fits = self
            .budget
            .is_some_and(|limit| limit.saturating_sub(self.used) >= self.size);
        object_fits && shape_fits && budget_fits
    }
}

proptest! {
    #![proptest_config(config())]

    /// Admission is true exactly when the member takes new objects, the object
    /// ceiling holds, the part ceiling (or the single-PUT bound) holds and the
    /// budget covers it. A `true` past any of those is a write that fails at the
    /// provider with the user's bytes already in flight.
    #[test]
    fn admission_is_true_exactly_when_every_ceiling_is_met(case in admission_case()) {
        let member = case.member();
        let outcome = member_admits_bytes(
            &member,
            &case.runtime(),
            case.size,
            case.used,
            case.budget,
            case.shape(),
        );
        prop_assert_eq!(
            outcome.is_ok(),
            case.oracle(),
            "admission disagrees with the ceilings: {:?} -> {:?}",
            case,
            outcome
        );
    }

    /// Every refusal is a named reason, names the member it refused, and names
    /// the number that decided it.
    #[test]
    fn every_refusal_names_the_member_and_the_limit_that_refused_it(case in admission_case()) {
        let member = case.member();
        let refusal = match member_admits_bytes(
            &member,
            &case.runtime(),
            case.size,
            case.used,
            case.budget,
            case.shape(),
        ) {
            Ok(()) => return Ok(()),
            Err(refusal) => refusal,
        };
        let named = match &refusal {
            AdmissionRefusal::ConditionalWritesUnconfirmed { id, .. }
            | AdmissionRefusal::Lifecycle { id, .. }
            | AdmissionRefusal::Health { id, .. }
            | AdmissionRefusal::ObjectTooLarge { id, .. }
            | AdmissionRefusal::MultipartUnsupported { id, .. }
            | AdmissionRefusal::PartLimitExceeded { id, .. }
            | AdmissionRefusal::CapacityExceeded { id, .. }
            | AdmissionRefusal::NoLimitDeclared { id } => id,
        };
        prop_assert_eq!(named, &member.id, "the refusal does not name the member");
        prop_assert!(
            !refusal.to_string().trim().is_empty(),
            "the refusal has no message"
        );
        match &refusal {
            AdmissionRefusal::ObjectTooLarge {
                size,
                max_object_bytes,
                ..
            } => {
                prop_assert_eq!(*size, case.size);
                prop_assert!(
                    case.size > *max_object_bytes,
                    "refused {} against a ceiling of {}",
                    size,
                    max_object_bytes
                );
            }
            AdmissionRefusal::PartLimitExceeded {
                size,
                part_size,
                max_parts,
                parts,
                ..
            } => {
                prop_assert!(
                    case.size > part_size.saturating_mul(u64::from(*max_parts)),
                    "the part ceiling did not actually exclude {}",
                    size
                );
                prop_assert_eq!(*parts, case.size.div_ceil(*part_size));
            }
            AdmissionRefusal::MultipartUnsupported {
                size,
                single_put_max,
                ..
            } => {
                prop_assert_eq!(*size, case.size);
                prop_assert!(case.size > *single_put_max);
            }
            AdmissionRefusal::CapacityExceeded {
                limit, used, size, ..
            } => {
                prop_assert_eq!(Some(*limit), case.budget, "the refusal invented a budget");
                prop_assert_eq!(*used, case.used);
                prop_assert_eq!(*size, case.size);
                prop_assert!(limit.saturating_sub(*used) < *size);
            }
            AdmissionRefusal::NoLimitDeclared { .. } => {
                prop_assert!(case.budget.is_none(), "refused for a limit it was given");
            }
            AdmissionRefusal::ConditionalWritesUnconfirmed {
                conditional_writes, ..
            } => {
                prop_assert_eq!(*conditional_writes, WRITES[case.writes]);
                prop_assert!(!conditional_writes.is_confirmed());
            }
            AdmissionRefusal::Health { health, .. } => {
                prop_assert_eq!(*health, HEALTHS[case.health]);
                prop_assert!(!health.accepts_placement());
            }
            AdmissionRefusal::Lifecycle { lifecycle, .. } => {
                prop_assert_eq!(*lifecycle, LIFECYCLES[case.lifecycle]);
                prop_assert!(!lifecycle.accepts_placements());
            }
        }
    }

    /// The ceiling the pool advertises is never smaller than what it admits:
    /// `member_max_object_bytes` and the admission checks are two statements of
    /// one number, and a change to one that skips the other shows up here.
    #[test]
    fn the_object_ceiling_never_admits_more_than_it_promises(case in admission_case()) {
        let member = case.member();
        let shape = case.shape();
        let admitted = member_admits_bytes(
            &member,
            &case.runtime(),
            case.size,
            case.used,
            case.budget,
            shape,
        )
        .is_ok();
        if admitted && case.size > 0 {
            let ceiling = member_max_object_bytes(&member, shape);
            prop_assert!(
                case.size <= ceiling,
                "admitted {} bytes against an advertised ceiling of {}: {:?}",
                case.size,
                ceiling,
                case
            );
        }
    }

    /// The capacity mode decides what a member that declared no limit means:
    /// quota says "nothing until one is set", virtual and provider fall back to
    /// no ceiling. A quota pool that silently reads as unlimited is an
    /// overcommit the operator cannot see.
    #[test]
    fn the_mode_decides_what_a_missing_member_limit_means(
        declared in prop::option::of(0u64..=1 << 20),
        size in 0u64..=1 << 21,
        used in 0u64..=1 << 20,
        mode in prop::sample::select(MODES),
    ) {
        let policy = match mode {
            CapacityMode::Quota => CapacityPolicy::quota(),
            CapacityMode::Virtual => CapacityPolicy::virtual_with_limit(1 << 40),
            CapacityMode::Provider => CapacityPolicy::provider(),
        };
        let mut member = member_of("m", HOSTS[0], BUCKETS[0], "");
        member.capacity_limit = declared;
        let expected_budget = match mode {
            CapacityMode::Quota => declared,
            CapacityMode::Virtual | CapacityMode::Provider => declared.or(Some(u64::MAX)),
        };
        prop_assert_eq!(
            policy.admission_limit(&member),
            expected_budget,
            "the budget for a {} pool is wrong",
            mode
        );
        let runtime = MemberRuntime::attached(member.id.clone());
        let outcome = member_admits_bytes(
            &member,
            &runtime,
            size,
            used,
            policy.admission_limit(&member),
            WriteShape::default(),
        );
        let fits = expected_budget.is_some_and(|limit| limit.saturating_sub(used) >= size);
        prop_assert_eq!(
            outcome.is_ok(),
            size == 0 || fits,
            "mode {}, declared {:?}, size {}, used {} -> {:?}",
            mode,
            declared,
            size,
            used,
            outcome
        );
    }
}

// ---------------------------------------------------------------------------
// 4. replication never promises more copies than the members can keep apart
// ---------------------------------------------------------------------------

/// Distinct places only -- deduplicated on the *normalized* location, because two
/// host spellings are one place -- and ids assigned by position, so the set
/// always loads and the property is about copies.
fn member_set_case() -> impl Strategy<Value = MemberSet> {
    let member = (
        0..ProviderKind::ALL.len(),
        0..HOSTS.len(),
        0..BUCKETS.len(),
        any::<bool>(),
        prop::option::of(0..LABELS.len()),
    );
    prop::collection::vec(member, 1..=4).prop_map(|items| {
        let mut places: Vec<(String, String)> = Vec::new();
        let mut members: Vec<MemberSpec> = Vec::new();
        for (position, (provider, host, bucket, writes, label)) in items.into_iter().enumerate() {
            let mut spec = MemberSpec::new(
                MemberId::new(format!("m{position}")).expect("fixture id"),
                ProviderKind::ALL[provider],
                endpoint_of(HOSTS[host]),
                "auto",
                BUCKETS[bucket],
            )
            .expect("fixture member");
            let place = (spec.endpoint.as_str().to_owned(), spec.bucket.clone());
            if places.contains(&place) {
                continue;
            }
            places.push(place);
            spec.conditional_writes = if writes {
                ConditionalWriteSupport::Confirmed
            } else {
                ConditionalWriteSupport::Unavailable
            };
            spec.failure_domain = label.map(|index| FailureDomain::Named(LABELS[index].to_owned()));
            members.push(spec);
        }
        MemberSet::new(members).expect("one member per place loads")
    })
}

#[derive(Debug, Clone)]
struct ReplCase {
    members: MemberSet,
    default_copies: u8,
    default_domain: DomainScope,
    rules: Vec<(String, u8, Option<DomainScope>)>,
}

/// A structurally sound policy: paths normalized and unique, `copies >= 1`, a
/// stated domain once `copies > 1`, `on_replica_failure = degrade`. The only
/// thing left for `validate` to refuse is a copy count the domains cannot meet.
fn repl_case() -> impl Strategy<Value = ReplCase> {
    let rule = (rule_path(), 1u8..=4, prop::option::of(0..SCOPES.len()));
    (
        member_set_case(),
        1u8..=4,
        0..SCOPES.len(),
        prop::collection::vec(rule, 0..=3),
    )
        .prop_map(|(members, default_copies, default_domain, rules)| {
            let default_domain = SCOPES[default_domain];
            let mut seen: Vec<String> = Vec::new();
            let rules = rules
                .into_iter()
                .filter_map(|(path, copies, scope)| {
                    if seen.contains(&path) {
                        return None;
                    }
                    seen.push(path.clone());
                    let failure_domain = if copies > 1 {
                        Some(scope.map_or(default_domain, |index| SCOPES[index]))
                    } else {
                        scope.map(|index| SCOPES[index])
                    };
                    Some((path, copies, failure_domain))
                })
                .collect();
            ReplCase {
                members,
                default_copies,
                default_domain,
                rules,
            }
        })
}

impl ReplCase {
    fn policy(&self) -> ReplicationPolicy {
        ReplicationPolicy {
            default_copies: self.default_copies,
            failure_domain: self.default_domain,
            on_replica_failure: OnReplicaFailure::Degrade,
            rules: self
                .rules
                .iter()
                .map(|(path, copies, failure_domain)| ReplicationRule {
                    path: path.clone(),
                    copies: *copies,
                    failure_domain: *failure_domain,
                })
                .collect(),
        }
    }

    /// Every copy count above one, with the scope it has to be met in.
    fn multi_copy_claims(&self) -> Vec<(u8, DomainScope)> {
        let mut claims: Vec<(u8, DomainScope)> = Vec::new();
        if self.default_copies > 1 {
            claims.push((self.default_copies, self.default_domain));
        }
        for (_, copies, failure_domain) in &self.rules {
            if *copies > 1 {
                claims.push((
                    *copies,
                    failure_domain.expect("a generated multi-copy rule states its domain"),
                ));
            }
        }
        claims
    }
}

proptest! {
    #![proptest_config(config())]

    /// A policy loads exactly when every copy count above one fits inside the
    /// distinct domains the pool offers under the scope that count names. A
    /// mirror that cannot be mirrored must not load at all -- the alternative is
    /// finding out at the first write, after the user already believes there are
    /// two copies.
    #[test]
    fn a_replication_policy_loads_exactly_when_the_domains_can_meet_it(case in repl_case()) {
        let offers = |scope: DomainScope| case.members.domain_count(scope);
        let satisfiable = case
            .multi_copy_claims()
            .iter()
            .all(|(copies, scope)| u32::from(*copies) <= offers(*scope));
        match case.policy().validate(&case.members) {
            Ok(()) => prop_assert!(
                satisfiable,
                "loaded a policy the members cannot honour: {:?}",
                case
            ),
            Err(error) => {
                prop_assert!(
                    !satisfiable,
                    "refused a policy the members can honour: {:?} -> {}",
                    case,
                    error
                );
                match error {
                    ReplicationError::DefaultCopiesExceedDomains {
                        copies,
                        domain,
                        available,
                    } => {
                        prop_assert_eq!(copies, case.default_copies);
                        prop_assert_eq!(domain, case.default_domain);
                        prop_assert_eq!(available, offers(domain));
                        prop_assert!(u32::from(copies) > available);
                    }
                    ReplicationError::RuleCopiesExceedDomains {
                        path,
                        copies,
                        domain,
                        available,
                    } => {
                        prop_assert!(
                            case.rules.iter().any(|(named, _, _)| *named == path),
                            "the refusal names a rule that is not in the table: {:?}",
                            path
                        );
                        prop_assert_eq!(available, offers(domain));
                        prop_assert!(u32::from(copies) > available);
                    }
                    other => prop_assert!(
                        false,
                        "a structurally sound policy was refused for a different reason: {}",
                        other
                    ),
                }
            }
        }
    }

    /// Whatever a caller asks about, a policy that loaded never answers with
    /// more copies than the distinct domains it named -- including the default
    /// answer for a path nobody can resolve.
    #[test]
    fn replication_never_answers_with_more_copies_than_it_can_place(
        case in repl_case(),
        key in key_path(),
    ) {
        let policy = case.policy();
        if policy.validate(&case.members).is_err() {
            return Ok(());
        }
        let mut probes: Vec<String> = vec![key.clone(), format!("{key}/inner.bin")];
        for (path, _, _) in &case.rules {
            probes.push(format!("{path}probe.bin"));
            probes.push(path.clone());
        }
        let answers = std::iter::once(policy.resolve(None))
            .chain(probes.iter().map(|probe| policy.resolve(Some(probe.as_str()))));
        for answer in answers {
            if answer.copies <= 1 {
                continue;
            }
            let available = case.members.domain_count(answer.failure_domain);
            prop_assert!(
                u32::from(answer.copies) <= available,
                "promised {} copies in {} but only {} domain(s) exist: {:?}",
                answer.copies,
                answer.failure_domain,
                available,
                case
            );
        }
    }
}

// ---------------------------------------------------------------------------
// 5. rule precedence is the longest matching prefix, and it is total
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(config())]

    /// Resolving a path answers with the longest matching rule, or the default
    /// when nothing matches, and it gives the same answer every time -- including
    /// when the table is written in a different order. Two rules of the same
    /// length that both matched would make the answer depend on table order, so
    /// that case is asserted impossible rather than tolerated.
    #[test]
    fn the_longest_matching_rule_wins_and_the_order_does_not_matter(
        rules in rule_table(),
        key in key_path(),
    ) {
        let policy = PlacementPolicy {
            default_strategy: PlacementStrategy::Balanced,
            spread: SpreadAxis::Capacity,
            rules: rules
                .iter()
                .map(|path| PathRule::strategy(path.clone(), PlacementStrategy::Balanced))
                .collect(),
        };
        let matching: Vec<usize> = policy
            .rules
            .iter()
            .enumerate()
            .filter(|(_, rule)| path_is_under(&key, &rule.path))
            .map(|(index, _)| index)
            .collect();
        let resolved = policy.resolve(&key);
        match resolved {
            RuleRef::Default => prop_assert!(
                matching.is_empty(),
                "{} matched {:?} but resolved to the default",
                key,
                matching
            ),
            RuleRef::Rule(index) => {
                prop_assert!(
                    matching.contains(&index),
                    "resolved to rule {} ({:?}), which does not match {}",
                    index,
                    policy.rules[index].path,
                    key
                );
                let longest = matching
                    .iter()
                    .map(|candidate| policy.rules[*candidate].path.len())
                    .max()
                    .expect("the winning rule matches");
                prop_assert_eq!(
                    policy.rules[index].path.len(),
                    longest,
                    "a shorter rule beat a longer one for {}",
                    key
                );
                let tied: Vec<usize> = matching
                    .iter()
                    .copied()
                    .filter(|candidate| policy.rules[*candidate].path.len() == longest)
                    .collect();
                prop_assert_eq!(
                    tied.len(),
                    1,
                    "two rules of one length match {}, so the tie-break decides",
                    key
                );
                prop_assert_eq!(tied[0], index);
            }
            RuleRef::Reserved => prop_assert!(
                false,
                "a placement policy answered Reserved; that decision needs the pool"
            ),
        }
        prop_assert_eq!(
            policy.resolve(&key),
            resolved,
            "the same input resolved differently"
        );

        let mut reordered = policy.clone();
        reordered.rules = policy.rules.iter().rev().cloned().collect();
        let path_of = |policy: &PlacementPolicy, answer: RuleRef| match answer {
            RuleRef::Rule(index) => Some(policy.rules[index].path.clone()),
            RuleRef::Default | RuleRef::Reserved => None,
        };
        prop_assert_eq!(
            path_of(&reordered, reordered.resolve(&key)),
            path_of(&policy, resolved),
            "the answer moved when the table was written in the other order"
        );
    }

    /// A rule path is a whole segment prefix: `a/b/` matches `a/b/c` and never
    /// `a/bc`. A `starts_with` without the segment boundary would send files to
    /// the wrong member and nothing in the log would say so.
    #[test]
    fn a_rule_never_matches_a_key_that_only_shares_a_partial_segment(
        body in prop::sample::select(PARTIAL_BODIES),
        suffix in prop::sample::select(PARTIAL_SUFFIXES),
    ) {
        let rule = format!("{body}/");
        let key = format!("{body}{suffix}/f.bin");
        let policy = PlacementPolicy {
            default_strategy: PlacementStrategy::Balanced,
            spread: SpreadAxis::Capacity,
            rules: vec![PathRule::strategy(rule.clone(), PlacementStrategy::Balanced)],
        };
        prop_assert_eq!(
            policy.resolve(&key),
            RuleRef::Default,
            "{} was matched by the rule for {}",
            key,
            rule
        );
        prop_assert_eq!(
            policy.resolve(&format!("{body}/f.bin")),
            RuleRef::Rule(0),
            "the rule stopped matching its own directory"
        );
    }

    /// Replication rules go through the same precedence: the two resolvers are
    /// separate copies of one loop, and a fix applied to one of them is exactly
    /// the drift this pins.
    #[test]
    fn replication_rules_resolve_by_the_same_longest_prefix(
        rules in rule_table(),
        key in key_path(),
    ) {
        let policy = ReplicationPolicy {
            default_copies: 1,
            failure_domain: DomainScope::Provider,
            on_replica_failure: OnReplicaFailure::Degrade,
            rules: rules
                .iter()
                .enumerate()
                .map(|(index, path)| {
                    let copies = (index % 3 + 1) as u8;
                    ReplicationRule {
                        path: path.clone(),
                        copies,
                        failure_domain: if copies > 1 {
                            Some(DomainScope::Provider)
                        } else {
                            None
                        },
                    }
                })
                .collect(),
        };
        let matching: Vec<usize> = policy
            .rules
            .iter()
            .enumerate()
            .filter(|(_, rule)| path_is_under(&key, &rule.path))
            .map(|(index, _)| index)
            .collect();
        let answer = policy.resolve(Some(&key));
        match answer.rule {
            RuleRef::Default => prop_assert!(
                matching.is_empty(),
                "{} matched {} replication rule(s) but answered the default",
                key,
                matching.len()
            ),
            RuleRef::Rule(index) => {
                prop_assert!(matching.contains(&index));
                let longest = matching
                    .iter()
                    .map(|candidate| policy.rules[*candidate].path.len())
                    .max()
                    .expect("the winning rule matches");
                prop_assert_eq!(policy.rules[index].path.len(), longest);
                prop_assert_eq!(answer.copies, policy.rules[index].copies);
            }
            RuleRef::Reserved => prop_assert!(
                false,
                "a replication policy answered Reserved; that decision needs the pool"
            ),
        }
        prop_assert_eq!(policy.resolve(Some(&key)), answer);
    }
}

const PARTIAL_BODIES: &[&str] = &["a/b", "archive", "projects/2024"];
const PARTIAL_SUFFIXES: &[&str] = &["c", "x", "-z", "1"];

// ---------------------------------------------------------------------------
// 6. control keys never follow policy
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(config())]

    /// Any key under the pool's reserved prefix resolves to `Reserved`, however
    /// many rules would otherwise match it, and the same tail outside the prefix
    /// is decided by the rules. A hardcoded `.s3drive/` instead of the pool's own
    /// prefix shows up the moment a document renames it.
    #[test]
    fn anything_under_the_reserved_prefix_resolves_to_reserved(
        prefix in prop::sample::select(RESERVED),
        rules in rule_table(),
        tail in rule_path(),
    ) {
        let mut pool = base_pool();
        pool.reserved_prefix = prefix.to_owned();
        pool.placement.rules = rules
            .iter()
            .map(|path| PathRule::strategy(path.clone(), PlacementStrategy::Balanced))
            .collect();
        prop_assert!(
            pool.validate().is_ok(),
            "the fixture pool did not load with {}: {:?}",
            prefix,
            pool.validate().err()
        );
        let control_key = format!("{prefix}{tail}");
        prop_assert_eq!(
            pool.resolve_rule(&control_key),
            RuleRef::Reserved,
            "{} is a control key under {}, with {} rule(s) in the table",
            control_key,
            prefix,
            rules.len()
        );
        prop_assert!(
            pool.is_reserved(&control_key),
            "{} is not reserved",
            control_key
        );
        prop_assert_ne!(
            pool.resolve_rule(&tail),
            RuleRef::Reserved,
            "{} is not under {} yet resolved as reserved",
            tail,
            prefix
        );
    }

    /// A rule may not claim the control area: the prefix is a decision, not a
    /// default a rule table can override. `Pool::validate` is the door, and it
    /// refuses with the offending path in hand.
    #[test]
    fn a_rule_cannot_claim_the_reserved_prefix(
        prefix in prop::sample::select(RESERVED),
        tail in rule_path(),
    ) {
        let mut pool = base_pool();
        pool.reserved_prefix = prefix.to_owned();
        let rule = format!("{prefix}{tail}");
        pool.placement.rules = vec![PathRule::strategy(rule.clone(), PlacementStrategy::Balanced)];
        match pool.validate() {
            Err(PoolError::Placement(PlacementError::ReservedPath(named))) => {
                prop_assert_eq!(named, rule, "the refusal named another path");
            }
            Err(other) => prop_assert!(false, "a rule for {} was refused as {}", rule, other),
            Ok(()) => prop_assert!(false, "a placement rule for {} loaded", rule),
        }
    }
}

// ---------------------------------------------------------------------------
// 7. the lifecycle is a partial order
// ---------------------------------------------------------------------------

use MemberLifecycle::{Attached, Detached, Draining, Migrating, Verifying};

/// Every transition that is not a no-op. Each is one step along the chain, and
/// the two backward edges are the documented ones.
const STEPS: [(MemberLifecycle, MemberLifecycle); 6] = [
    (Attached, Draining),
    (Draining, Migrating),
    (Draining, Attached),
    (Migrating, Verifying),
    (Verifying, Detached),
    (Verifying, Migrating),
];

fn rank(lifecycle: MemberLifecycle) -> u8 {
    match lifecycle {
        Attached => 0,
        Draining => 1,
        Migrating => 2,
        Verifying => 3,
        Detached => 4,
    }
}

fn lifecycle_strategy() -> impl Strategy<Value = MemberLifecycle> {
    prop::sample::select(LIFECYCLES)
}

proptest! {
    #![proptest_config(config())]

    /// A lifecycle move is an allowed edge or a refusal that names both ends.
    /// The table is total (every pair gets an answer), every accepted move is one
    /// step (nothing skips `migrating`), `Detached` accepts nothing but itself,
    /// and re-applying the current state is a no-op rather than a failure -- a
    /// catalog write that lands twice must not fail the second time.
    #[test]
    fn a_lifecycle_moves_one_step_or_refuses_with_both_ends_named(
        from in lifecycle_strategy(),
        to in lifecycle_strategy(),
    ) {
        let allowed = from == to || STEPS.contains(&(from, to));
        match from.advance(to) {
            Ok(next) => {
                prop_assert!(
                    allowed,
                    "{} -> {} was accepted and is not an edge",
                    from,
                    to
                );
                prop_assert_eq!(next, to);
                if from == to {
                    prop_assert_eq!(rank(to), rank(from));
                } else {
                    prop_assert_eq!(
                        rank(to).abs_diff(rank(from)),
                        1,
                        "a lifecycle move skipped a step: {} -> {}",
                        from,
                        to
                    );
                }
                if from.is_terminal() {
                    prop_assert_eq!(to, from, "detached is the end: {} -> {}", from, to);
                }
            }
            Err(error) => {
                prop_assert!(
                    !allowed,
                    "{} -> {} is an edge but was refused",
                    from,
                    to
                );
                prop_assert_eq!(error.from, from, "the refusal named the wrong origin");
                prop_assert_eq!(error.to, to, "the refusal named the wrong target");
                let message = error.to_string();
                prop_assert!(
                    message.contains(from.as_str()),
                    "the refusal does not name {}: {}",
                    from,
                    message
                );
                prop_assert!(
                    message.contains(to.as_str()),
                    "the refusal does not name {}: {}",
                    to,
                    message
                );
                prop_assert_ne!(from, to, "re-applying the current state was refused");
            }
        }
    }
}

/// The whole state space, walked: every state reaches `Detached` along the
/// forward chain and nothing leads out of `Detached`. A cycle added to the table
/// (say `Verifying -> Draining`) would let a crashed detach resume in the wrong
/// direction, and this is the test that refuses it.
#[test]
fn detached_is_a_dead_end_and_every_other_state_reaches_it() {
    for start in [Attached, Draining, Migrating, Verifying] {
        let mut state = start;
        let mut visited = vec![start];
        while state != Detached {
            let next = LIFECYCLES
                .iter()
                .copied()
                .find(|candidate| {
                    rank(*candidate) == rank(state) + 1 && state.advance(*candidate).is_ok()
                })
                .unwrap_or_else(|| panic!("{state} has no forward step"));
            state = next;
            visited.push(state);
        }
        assert_eq!(
            visited.len(),
            5 - rank(start) as usize,
            "the chain out of {start} skipped or repeated a state: {visited:?}"
        );
        for pair in visited.windows(2) {
            assert_eq!(
                rank(pair[1]),
                rank(pair[0]) + 1,
                "the chain out of {start} is not monotone: {visited:?}"
            );
        }
    }
    for target in LIFECYCLES
        .iter()
        .copied()
        .filter(|state| *state != Detached)
    {
        assert!(
            Detached.advance(target).is_err(),
            "detached came back to {target}"
        );
    }
    assert_eq!(Detached.advance(Detached), Ok(Detached));
}

// ---------------------------------------------------------------------------
// 8. the epoch only grows
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(config())]

    /// A bump either moves the epoch one step forward or refuses at the top, and
    /// a refused bump changes nothing. A wrapped epoch would make a stale
    /// placement decision look current, which is the one thing it exists for.
    #[test]
    fn an_epoch_bump_moves_one_step_forward_or_refuses_at_the_top(epoch in any::<u64>()) {
        let mut pool = base_pool();
        pool.epoch = epoch;
        match pool.epoch_bump() {
            Ok(next) => {
                prop_assert_eq!(
                    Some(next),
                    epoch.checked_add(1),
                    "the epoch wrapped at {}",
                    epoch
                );
                prop_assert!(next > epoch);
                prop_assert_eq!(pool.epoch, next, "the pool did not keep the new epoch");
                prop_assert!(pool.accepts_decision(next));
                prop_assert!(
                    !pool.accepts_decision(epoch),
                    "a decision taken before the bump still holds"
                );
            }
            Err(error) => {
                prop_assert_eq!(epoch, u64::MAX, "refused a bump below the top");
                prop_assert_eq!(error.epoch, u64::MAX);
                prop_assert_eq!(pool.epoch, epoch, "a refused bump moved the epoch");
            }
        }
    }

    /// Starting from anywhere near the top, every bump still moves strictly
    /// forward until the last one is refused: `u64::MAX - k` is not a special
    /// case that can come out looking older than what came before it.
    #[test]
    fn a_bump_near_the_top_still_moves_forward(remaining in 0u64..=1024) {
        let mut pool = base_pool();
        pool.epoch = u64::MAX - remaining;
        let mut seen = pool.epoch;
        for _ in 0..remaining {
            let next = match pool.epoch_bump() {
                Ok(next) => next,
                Err(error) => {
                    return Err(TestCaseError::fail(format!(
                        "refused a bump {remaining} steps below the top: {error}"
                    )));
                }
            };
            prop_assert!(
                next > seen,
                "the epoch did not move forward: {} -> {}",
                seen,
                next
            );
            prop_assert_eq!(Some(next), seen.checked_add(1));
            prop_assert!(pool.accepts_decision(next));
            prop_assert!(!pool.accepts_decision(seen));
            seen = next;
        }
        prop_assert_eq!(seen, u64::MAX);
        prop_assert_eq!(pool.epoch_bump(), Err(EpochError { epoch: u64::MAX }));
        prop_assert_eq!(pool.epoch, u64::MAX, "a refused bump moved the epoch");
    }
}

// ---------------------------------------------------------------------------
// 9. health moves on evidence and only on evidence
// ---------------------------------------------------------------------------

const FAULTS: &[ErrorKind] = &[
    ErrorKind::Transport,
    ErrorKind::Timeout,
    ErrorKind::Throttled,
    ErrorKind::Server,
    ErrorKind::AccessDenied,
    ErrorKind::Client,
];

/// The smallest run of consecutive faults that has to show up under the default
/// thresholds: the weighted error rate after `n` faults is `1 - 2^(-n/20)` and
/// `degraded_error_rate` is 0.10. `n = 3` gives 0.0988 (still healthy), `n = 4`
/// gives 0.1294, so four in a row is the honest minimum.
const SUSTAINED: u32 = 4;

fn fault_kind() -> impl Strategy<Value = ErrorKind> {
    prop::sample::select(FAULTS)
}

/// A stamp that is not a clock read per sample: one instant per test plus a
/// fixed offset. The tracker keeps it and never reads it, so it cannot move a
/// verdict.
fn stamp(start: Instant, step: u64) -> Instant {
    start + Duration::from_millis(step)
}

proptest! {
    #![proptest_config(config())]

    /// A run of four or more consecutive faults never leaves the member
    /// classified `Healthy`, whatever successes came before it. A tracker that
    /// forgot to degrade keeps sending new objects to a member that has stopped
    /// answering.
    #[test]
    fn a_sustained_run_of_faults_never_leaves_a_member_healthy(
        warmup in prop::collection::vec(any::<bool>(), 0..=12),
        faults in SUSTAINED..=64,
        kind in fault_kind(),
        latency_ms in 0u64..1500,
    ) {
        let start = Instant::now();
        let mut tracker = HealthTracker::default();
        for (step, faulted) in warmup.iter().enumerate() {
            let outcome = if *faulted {
                HealthOutcome::Err { kind, at: stamp(start, step as u64) }
            } else {
                HealthOutcome::Ok { latency: Duration::from_millis(latency_ms) }
            };
            tracker.record(outcome);
        }
        for step in 0..faults {
            tracker.record(HealthOutcome::Err {
                kind,
                at: stamp(start, u64::from(step)),
            });
        }
        prop_assert_ne!(
            tracker.state(),
            MemberHealth::Healthy,
            "{} consecutive {:?} faults after {:?} left the member healthy (error rate {})",
            faults,
            kind,
            warmup,
            tracker.error_rate()
        );
        prop_assert!(tracker.consecutive_failures() >= faults);
    }

    /// A missing object is not a member fault: recording `NotFound` changes
    /// nothing at all, from any state. Counting it would take a healthy member
    /// down because somebody opened a file that is not there.
    #[test]
    fn a_missing_object_never_counts_against_the_member(
        warmup in prop::collection::vec(any::<bool>(), 0..=12),
        kind in fault_kind(),
        misses in 1u32..=8,
        latency_ms in 0u64..1500,
    ) {
        let start = Instant::now();
        let mut tracker = HealthTracker::default();
        for (step, faulted) in warmup.iter().enumerate() {
            let outcome = if *faulted {
                HealthOutcome::Err { kind, at: stamp(start, step as u64) }
            } else {
                HealthOutcome::Ok { latency: Duration::from_millis(latency_ms) }
            };
            tracker.record(outcome);
        }
        let before = Snapshot::of(&tracker);
        for step in 0..misses {
            tracker.record(HealthOutcome::Err {
                kind: ErrorKind::NotFound,
                at: stamp(start, u64::from(step)),
            });
        }
        prop_assert_eq!(
            Snapshot::of(&tracker),
            before,
            "{} missing objects changed the member's health",
            misses
        );
        prop_assert!(!ErrorKind::NotFound.counts_as_fault());
        prop_assert!(FAULTS.iter().all(|kind| kind.counts_as_fault()));
    }
}

/// Everything a health verdict is made of, so "nothing changed" is one
/// comparison rather than seven.
#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    state: MemberHealth,
    samples: u64,
    error_rate: u64,
    latency: Option<Duration>,
    successes: u32,
    failures: u32,
    last_failure_at: Option<Instant>,
}

impl Snapshot {
    fn of(tracker: &HealthTracker) -> Self {
        Self {
            state: tracker.state(),
            samples: tracker.samples(),
            // the rate as bits: two runs that made the same decisions agree exactly
            error_rate: tracker.error_rate().to_bits(),
            latency: tracker.latency(),
            successes: tracker.consecutive_successes(),
            failures: tracker.consecutive_failures(),
            last_failure_at: tracker.last_failure_at(),
        }
    }
}
