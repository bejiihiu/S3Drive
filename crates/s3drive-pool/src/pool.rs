//! The pool: everything above, assembled and checked.
//!
//! A `Pool` is the whole description of a federated volume — its members, how
//! capacity is claimed, where new objects go, how many copies a path keeps, and
//! which member holds the control objects — plus the epoch that makes a
//! placement decision checkable afterwards.
//!
//! Two things are deliberately *not* here: runtime health (that is
//! [`MemberRuntime`], and the caller passes it in) and the decision itself
//! (`s3drive-placement`). This crate answers "is this description honest" and
//! "what does it admit"; it never talks to a bucket.

use serde::{Deserialize, Serialize};

use crate::capacity::{
    AdmissionRefusal, CapacityMode, CapacityPolicy, WriteShape, member_admits_bytes,
    member_max_object_bytes,
};
use crate::error::{EpochError, PoolError};
use crate::ids::{MemberId, PoolId};
use crate::member::MemberSpec;
use crate::member_set::MemberSet;
use crate::metadata::MetadataPolicy;
use crate::path::{CHUNK_KEY_PREFIX, DEFAULT_RESERVED_PREFIX, is_normalized, path_is_under};
use crate::placement::{PlacementPolicy, RuleRef, Strategy};
use crate::protection::{Protection, ProtectionPolicy};
use crate::replication::{ReplicationPolicy, ResolvedReplication};
use crate::runtime::MemberRuntime;

/// The prefix the pool owns when nobody says otherwise.
pub fn default_reserved_prefix() -> String {
    DEFAULT_RESERVED_PREFIX.to_owned()
}

/// A storage pool, as described.
///
/// Deserializing one runs [`Pool::validate`], so a pool that exists always holds
/// an honest description: the alternative is discovering a bad rule at the
/// first write, with the user's bytes already in flight.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "PoolRepr")]
pub struct Pool {
    /// the pool's name; also the name of its catalog file.
    pub id: PoolId,
    /// the members, validated and in id order.
    pub members: MemberSet,
    /// how capacity is claimed.
    pub capacity: CapacityPolicy,
    /// where new objects go.
    pub placement: PlacementPolicy,
    /// how many copies a path keeps.
    pub replication: ReplicationPolicy,
    /// chunk protection: piece count and domain separation, per directory.
    ///
    /// Additive during the build waves: the old whole-object replication policy
    /// stays until the cutover, and a pool document without this section gets
    /// the `single` default.
    #[serde(default)]
    pub protection: ProtectionPolicy,
    /// which member holds the control objects.
    pub metadata: MetadataPolicy,
    /// bumped whenever membership or any policy changes. A placement decision
    /// records the epoch it was taken under, so an object can never land on a
    /// member that was detached after the decision.
    pub epoch: u64,
    /// the prefix the pool owns inside every member. Keys under it never follow
    /// placement or replication policy.
    pub reserved_prefix: String,
}

impl Pool {
    /// Assemble and validate a pool. Everything but the members and the control
    /// member keeps its documented default.
    pub fn new(
        id: PoolId,
        members: MemberSet,
        metadata: MetadataPolicy,
    ) -> Result<Self, PoolError> {
        Self::assemble(PoolRepr {
            id,
            members,
            capacity: CapacityPolicy::default(),
            placement: PlacementPolicy::new(Strategy::default()),
            replication: ReplicationPolicy::default(),
            protection: ProtectionPolicy::default(),
            metadata,
            epoch: 0,
            reserved_prefix: default_reserved_prefix(),
        })
    }

    fn assemble(repr: PoolRepr) -> Result<Self, PoolError> {
        let pool = Self {
            id: repr.id,
            members: repr.members,
            capacity: repr.capacity,
            placement: repr.placement,
            replication: repr.replication,
            protection: repr.protection,
            metadata: repr.metadata,
            epoch: repr.epoch,
            reserved_prefix: repr.reserved_prefix,
        };
        pool.validate()?;
        Ok(pool)
    }

    /// Check the whole description. Every refusal names what is wrong.
    pub fn validate(&self) -> Result<(), PoolError> {
        if self.reserved_prefix.is_empty()
            || !self.reserved_prefix.starts_with('.')
            || !is_normalized(&self.reserved_prefix)
        {
            return Err(PoolError::ReservedPrefix {
                prefix: self.reserved_prefix.clone(),
            });
        }
        self.members.validate()?;
        self.capacity.validate(&self.members)?;
        self.placement.validate()?;
        self.placement.validate_members(&self.members)?;
        self.placement.validate_reserved(&self.reserved_prefix)?;
        for rule in &self.replication.rules {
            if path_is_under(&rule.path, &self.reserved_prefix) {
                return Err(PoolError::ReplicationRuleReserved {
                    path: rule.path.clone(),
                    prefix: self.reserved_prefix.clone(),
                });
            }
        }
        self.replication.validate(&self.members)?;
        self.metadata.validate(&self.members)?;
        self.protection
            .validate(&self.reserved_prefix, &self.members)?;
        Ok(())
    }

    /// Look a member up.
    pub fn member(&self, id: &MemberId) -> Option<&MemberSpec> {
        self.members.by_id(id)
    }

    /// The members whose spec allows new objects, in id order. Health and
    /// lifecycle are checked on top of this by the write path.
    pub fn placeable_members(&self) -> impl Iterator<Item = &MemberSpec> {
        self.members.write_eligible()
    }

    /// Whether a path is a control key.
    pub fn is_reserved(&self, path: &str) -> bool {
        path_is_under(path, &self.reserved_prefix)
    }

    /// Which placement rule a pool-relative path resolves to.
    ///
    /// Control keys answer [`RuleRef::Reserved`]: they go to the pinned control
    /// member, never through the policy. Anything else is the longest matching
    /// rule, or the default when none matches.
    pub fn resolve_rule(&self, pool_relative_path: &str) -> RuleRef {
        if self.is_reserved(pool_relative_path) {
            return RuleRef::Reserved;
        }
        self.placement.resolve(pool_relative_path)
    }

    /// How many copies a path keeps, and what keeps them apart.
    pub fn resolve_replication(&self, path: Option<&str>) -> ResolvedReplication {
        self.replication.resolve(path)
    }

    /// Which chunk protection a logical path gets. Longest matching
    /// `[[pool.chunks.rules]]` prefix wins; the default applies otherwise.
    pub fn resolve_protection(&self, path: Option<&str>) -> Protection {
        self.protection.resolve(path)
    }

    /// Whether a key is a chunk data object (`s3drive/chunks/...`).
    ///
    /// Chunk data never lives under the reserved control prefix: a control key
    /// such as `.s3drive/chunks/r/...` is not a chunk key, and import / namespace
    /// adoption skip everything this returns `true` for.
    pub fn is_chunk_key(&self, key: &str) -> bool {
        key.starts_with(CHUNK_KEY_PREFIX) && !self.is_reserved(key)
    }

    /// The next epoch, or a refusal at `u64::MAX`.
    ///
    /// Monotonic and checked: wrapping would make a stale decision look current,
    /// which is the one thing the epoch exists to prevent.
    pub fn epoch_bump(&mut self) -> Result<u64, EpochError> {
        let next = self
            .epoch
            .checked_add(1)
            .ok_or(EpochError { epoch: self.epoch })?;
        self.epoch = next;
        Ok(next)
    }

    /// Whether a decision taken under `decided_epoch` still holds.
    pub fn accepts_decision(&self, decided_epoch: u64) -> bool {
        decided_epoch == self.epoch
    }

    /// May this member take one more object of `size` bytes right now?
    ///
    /// `used` is what the catalog counts on the member, and `runtime` is its
    /// current health and lifecycle. The budget comes from the capacity policy,
    /// so quota mode with a member that declared no limit refuses here rather
    /// than pretending the provider has room.
    pub fn member_admits_bytes(
        &self,
        member: &MemberSpec,
        runtime: &MemberRuntime,
        size: u64,
        used: u64,
        shape: WriteShape,
    ) -> Result<(), AdmissionRefusal> {
        member_admits_bytes(
            member,
            runtime,
            size,
            used,
            self.capacity.admission_limit(member),
            shape,
        )
    }

    /// The largest single object the pool can take: the smallest ceiling among
    /// the members that may take new objects.
    ///
    /// `0` means no member can take a byte. This is a structural ceiling, not
    /// free space — it does not grow when a member is empty.
    pub fn pool_max_object_bytes(&self, shape: WriteShape) -> u64 {
        self.placeable_members()
            .map(|member| member_max_object_bytes(member, shape))
            .min()
            .unwrap_or(0)
    }

    /// What the pool can still admit, per the capacity mode.
    ///
    /// `used` is what the catalog counts on a member; `runtime` says whether
    /// that member may take writes now. `None` means the mode has no budget to
    /// offer (provider mode): a number there would be a fact about the provider
    /// that R2, B2 and MinIO will not state.
    pub fn free_bytes(
        &self,
        used: impl Fn(&MemberId) -> u64,
        runtime: impl Fn(&MemberId) -> MemberRuntime,
    ) -> Option<u64> {
        let placeable = |member: &&MemberSpec| {
            member.is_write_capable() && runtime(&member.id).may_take_new_objects()
        };
        match self.capacity.mode {
            CapacityMode::Provider => None,
            CapacityMode::Quota => {
                let mut total = 0u64;
                for member in self.members.iter().filter(placeable) {
                    if let Some(limit) = member.capacity_limit {
                        total = total.saturating_add(limit.saturating_sub(used(&member.id)));
                    }
                }
                Some(total)
            }
            CapacityMode::Virtual => {
                let limit = self.capacity.limit.unwrap_or(0);
                let mut taken = 0u64;
                for member in self.members.iter().filter(placeable) {
                    taken = taken.saturating_add(used(&member.id));
                }
                Some(limit.saturating_sub(taken))
            }
        }
    }
}

/// The wire shape of a pool. Members are already validated on their own; the
/// pool-level rules run in [`Pool::validate`].
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PoolRepr {
    id: PoolId,
    members: MemberSet,
    #[serde(default)]
    capacity: CapacityPolicy,
    #[serde(default = "default_placement")]
    placement: PlacementPolicy,
    #[serde(default)]
    replication: ReplicationPolicy,
    #[serde(default)]
    protection: ProtectionPolicy,
    metadata: MetadataPolicy,
    #[serde(default)]
    epoch: u64,
    #[serde(default = "default_reserved_prefix")]
    reserved_prefix: String,
}

fn default_placement() -> PlacementPolicy {
    PlacementPolicy::new(Strategy::default())
}

impl TryFrom<PoolRepr> for Pool {
    type Error = PoolError;

    fn try_from(repr: PoolRepr) -> Result<Self, PoolError> {
        Pool::assemble(repr)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::endpoint::{Endpoint, HostPolicy};
    use crate::health::MemberHealth;
    use crate::lifecycle::MemberLifecycle;
    use crate::member::{ConditionalWriteSupport, MemberMode};
    use crate::placement::{PathRule, SpreadAxis};
    use crate::provider::ProviderKind;

    fn endpoint(raw: &str) -> Endpoint {
        Endpoint::parse(raw, &HostPolicy::strict()).unwrap()
    }

    fn member(
        id: &str,
        provider: ProviderKind,
        host: &str,
        bucket: &str,
        limit: u64,
    ) -> MemberSpec {
        let mut spec = MemberSpec::new(
            MemberId::new(id).unwrap(),
            provider,
            endpoint(host),
            "auto",
            bucket,
        )
        .unwrap();
        spec.conditional_writes = ConditionalWriteSupport::Confirmed;
        spec.capacity_limit = Some(limit);
        spec
    }

    fn members() -> MemberSet {
        MemberSet::new([
            member(
                "aws",
                ProviderKind::S3,
                "https://s3.example.com",
                "one",
                100,
            ),
            member("r2", ProviderKind::R2, "https://r2.example.com", "two", 300),
        ])
        .unwrap()
    }

    fn pool() -> Pool {
        Pool::new(
            PoolId::new("production").unwrap(),
            members(),
            MetadataPolicy::new(MemberId::new("aws").unwrap()),
        )
        .unwrap()
    }

    fn attached(id: &str) -> MemberRuntime {
        MemberRuntime::attached(MemberId::new(id).unwrap())
    }

    fn runtime_of(id: &MemberId) -> MemberRuntime {
        MemberRuntime::attached(id.clone())
    }

    #[test]
    fn a_valid_pool_is_built_from_defaults() {
        let pool = pool();
        assert_eq!(pool.reserved_prefix, ".s3drive/");
        assert_eq!(pool.epoch, 0);
        assert_eq!(pool.capacity.mode, CapacityMode::Quota);
        assert_eq!(pool.placement.default_strategy, Strategy::Balanced);
        assert_eq!(pool.replication.default_copies, 1);
        assert!(pool.validate().is_ok());
        assert_eq!(pool.members.len(), 2);
        assert_eq!(
            pool.member(&MemberId::new("r2").unwrap()).unwrap().bucket,
            "two"
        );
    }

    #[test]
    fn an_empty_member_set_does_not_load() {
        assert_eq!(
            MemberSet::new([]).unwrap_err(),
            crate::member_set::MemberSetError::Empty
        );
    }

    #[test]
    fn the_reserved_prefix_has_to_be_safe_to_use() {
        let mut pool = pool();
        pool.reserved_prefix = "s3drive/".into();
        assert_eq!(
            pool.validate(),
            Err(PoolError::ReservedPrefix {
                prefix: "s3drive/".into()
            })
        );
        pool.reserved_prefix = ".s3drive".into();
        assert!(matches!(
            pool.validate(),
            Err(PoolError::ReservedPrefix { .. })
        ));
        pool.reserved_prefix = String::new();
        assert!(pool.validate().is_err());
        pool.reserved_prefix = ".s3drive/".into();
        assert!(pool.validate().is_ok());
    }

    #[test]
    fn control_keys_never_follow_placement() {
        let mut pool = pool();
        pool.placement.rules = vec![PathRule::strategy("projects/", Strategy::LeastUsed)];
        assert_eq!(pool.validate(), Ok(()));
        assert_eq!(
            pool.resolve_rule(".s3drive/locks/exclusive.json"),
            RuleRef::Reserved
        );
        assert_eq!(pool.resolve_rule("projects/game/main.rs"), RuleRef::Rule(0));
        assert_eq!(pool.resolve_rule("loose.txt"), RuleRef::Default);
        assert!(pool.is_reserved(".s3drive/"));
    }

    #[test]
    fn a_rule_may_not_claim_the_control_prefix() {
        let mut pool = pool();
        pool.placement.rules = vec![PathRule::strategy(".s3drive/", Strategy::LeastUsed)];
        assert_eq!(
            pool.validate(),
            Err(PoolError::Placement(
                crate::placement::PlacementError::ReservedPath(".s3drive/".into())
            ))
        );

        pool.placement.rules = vec![PathRule::strategy("archive/", Strategy::LeastUsed)];
        pool.replication.rules = vec![crate::replication::ReplicationRule {
            path: ".s3drive/".into(),
            copies: 1,
            failure_domain: None,
        }];
        assert_eq!(
            pool.validate(),
            Err(PoolError::ReplicationRuleReserved {
                path: ".s3drive/".into(),
                prefix: ".s3drive/".into()
            })
        );
    }

    #[test]
    fn a_strategy_nothing_can_feed_is_refused_at_load() {
        let mut pool = pool();
        // no member states a price, so `cost-aware` would have nothing to score and
        // would fail at the first decision instead of at the document
        pool.placement.rules = vec![PathRule::strategy("archive/", Strategy::CostAware)];
        assert_eq!(
            pool.validate(),
            Err(PoolError::Placement(
                crate::placement::PlacementError::CostWithoutPrices
            ))
        );

        // one stated price is enough for the rule to run
        let mut priced: Vec<MemberSpec> = pool.members.iter().cloned().collect();
        priced[0].cost.storage_per_gib_month_micros = 23_000;
        pool.members = MemberSet::new(priced).unwrap();
        assert!(pool.validate().is_ok());

        // nothing in this build measures latency, so the strategy is refused wherever
        // it appears rather than silently scored as `balanced`
        pool.placement.default_strategy = Strategy::LatencyAware;
        assert_eq!(
            pool.validate(),
            Err(PoolError::Placement(
                crate::placement::PlacementError::LatencyNeverMeasured
            ))
        );
    }

    #[test]
    fn a_rule_that_names_a_member_must_name_a_real_one() {
        let mut pool = pool();
        pool.placement.rules = vec![PathRule::affinity(
            "archive/",
            MemberId::new("nope").unwrap(),
        )];
        assert_eq!(
            pool.validate(),
            Err(PoolError::Placement(
                crate::placement::PlacementError::AffinityTargetUnknown(
                    MemberId::new("nope").unwrap()
                )
            ))
        );
    }

    #[test]
    fn the_control_member_is_checked_through_the_pool() {
        let error = Pool::new(
            PoolId::new("p").unwrap(),
            members(),
            MetadataPolicy::new(MemberId::new("nobody").unwrap()),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            PoolError::Metadata(crate::metadata::MetadataError::ControlMemberMissing { .. })
        ));

        let mut plain = member(
            "plain",
            ProviderKind::S3,
            "https://plain.example.com",
            "one",
            100,
        );
        plain.conditional_writes = ConditionalWriteSupport::Unknown;
        let set = MemberSet::new([plain]).unwrap();
        let error = Pool::new(
            PoolId::new("p").unwrap(),
            set,
            MetadataPolicy::new(MemberId::new("plain").unwrap()),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            PoolError::Metadata(
                crate::metadata::MetadataError::ControlMemberCannotCoordinate { .. }
            )
        ));
    }

    #[test]
    fn the_epoch_only_moves_forward_and_never_wraps() {
        let mut pool = pool();
        assert!(pool.accepts_decision(0));
        let next = pool.epoch_bump().unwrap();
        assert_eq!(next, 1);
        assert_eq!(pool.epoch, 1);
        assert!(pool.accepts_decision(1));
        assert!(
            !pool.accepts_decision(0),
            "a decision taken before the bump is stale"
        );

        pool.epoch = u64::MAX;
        assert_eq!(pool.epoch_bump(), Err(EpochError { epoch: u64::MAX }));
        assert_eq!(pool.epoch, u64::MAX, "a refused bump changes nothing");
    }

    #[test]
    fn admissions_go_through_the_capacity_policy() {
        let pool = pool();
        let spec = pool.member(&MemberId::new("aws").unwrap()).unwrap();
        let shape = WriteShape::default();
        assert!(
            pool.member_admits_bytes(spec, &attached("aws"), 50, 0, shape)
                .is_ok()
        );
        assert!(matches!(
            pool.member_admits_bytes(spec, &attached("aws"), 150, 0, shape),
            Err(AdmissionRefusal::CapacityExceeded { .. })
        ));

        let mut no_limit = member(
            "bare",
            ProviderKind::S3,
            "https://bare.example.com",
            "three",
            0,
        );
        no_limit.capacity_limit = None;
        let set = MemberSet::new([no_limit]).unwrap();
        let pool = Pool::new(
            PoolId::new("p").unwrap(),
            set,
            MetadataPolicy::new(MemberId::new("bare").unwrap()),
        )
        .unwrap();
        let spec = pool.member(&MemberId::new("bare").unwrap()).unwrap();
        assert_eq!(
            pool.member_admits_bytes(spec, &attached("bare"), 1, 0, shape),
            Err(AdmissionRefusal::NoLimitDeclared {
                id: MemberId::new("bare").unwrap()
            })
        );
    }

    #[test]
    fn the_pool_ceiling_is_the_smallest_member_ceiling() {
        let mut pool = pool();
        let shape = WriteShape::default();
        assert_eq!(
            pool.pool_max_object_bytes(shape),
            128 * 1024 * 1024 * 10_000
        );

        let mut small = member(
            "small",
            ProviderKind::B2,
            "https://small.example.com",
            "four",
            10,
        );
        small.max_object_bytes = Some(4096);
        let mut all: Vec<MemberSpec> = pool.members.iter().cloned().collect();
        all.push(small);
        pool.members = MemberSet::new(all).unwrap();
        assert_eq!(pool.pool_max_object_bytes(shape), 4096);

        let mut attach_only = member(
            "attach",
            ProviderKind::Minio,
            "https://lan.example.com",
            "five",
            10,
        );
        attach_only.conditional_writes = ConditionalWriteSupport::Unavailable;
        attach_only.mode = MemberMode::Attach;
        let mut all: Vec<MemberSpec> = pool.members.iter().cloned().collect();
        all.push(attach_only);
        pool.members = MemberSet::new(all).unwrap();
        assert_eq!(
            pool.pool_max_object_bytes(shape),
            4096,
            "an attach-only member takes no new object, so it cannot lower the ceiling"
        );
    }

    #[test]
    fn free_bytes_is_an_admission_budget() {
        let pool = pool();
        let used = |_id: &MemberId| 0u64;
        assert_eq!(pool.free_bytes(used, runtime_of), Some(400));

        let used = |id: &MemberId| if id.as_str() == "aws" { 40 } else { 100 };
        assert_eq!(pool.free_bytes(used, runtime_of), Some(60 + 200));

        let offline = |id: &MemberId| {
            MemberRuntime::new(
                id.clone(),
                if id.as_str() == "aws" {
                    MemberHealth::Offline
                } else {
                    MemberHealth::Healthy
                },
                MemberLifecycle::Attached,
            )
        };
        assert_eq!(
            pool.free_bytes(|_| 0, offline),
            Some(300),
            "an offline member contributes nothing to free"
        );

        let mut virtual_pool = pool.clone();
        virtual_pool.capacity = CapacityPolicy::virtual_with_limit(1000);
        assert_eq!(
            virtual_pool.free_bytes(|_| 100, runtime_of),
            Some(800),
            "virtual mode subtracts what the placeable members hold from the pool number"
        );

        virtual_pool.capacity = CapacityPolicy::provider();
        assert_eq!(
            virtual_pool.free_bytes(|_| 0, runtime_of),
            None,
            "provider mode has no budget to offer"
        );
    }

    #[test]
    fn replication_resolution_is_reachable_from_the_pool() {
        let mut pool = pool();
        pool.replication.rules = vec![crate::replication::ReplicationRule {
            path: "important/".into(),
            copies: 2,
            failure_domain: Some(crate::failure_domain::DomainScope::Provider),
        }];
        assert!(pool.validate().is_ok());
        let resolved = pool.resolve_replication(Some("important/a.bin"));
        assert_eq!(resolved.copies, 2);
        assert_eq!(pool.resolve_replication(Some("other/a.bin")).copies, 1);
        assert_eq!(pool.resolve_replication(None).rule, RuleRef::Default);
    }

    #[test]
    fn a_pool_round_trips_and_is_validated_on_the_way_in() {
        let mut pool = pool();
        pool.placement = PlacementPolicy {
            default_strategy: Strategy::LeastUsed,
            spread: SpreadAxis::Count,
            rules: vec![PathRule::affinity(
                "archive/",
                MemberId::new("aws").unwrap(),
            )],
        };
        assert!(pool.validate().is_ok());
        let json = serde_json::to_string(&pool).unwrap();
        let again: Pool = serde_json::from_str(&json).unwrap();
        assert_eq!(again, pool);

        let broken = json.replace(
            "\"reserved_prefix\":\".s3drive/\"",
            "\"reserved_prefix\":\"x/\"",
        );
        assert!(serde_json::from_str::<Pool>(&broken).is_err());
    }
}
