//! What a storage pool is, as data.
//!
//! A pool is a set of S3-compatible members described once and then spoken
//! about by every federation crate: which members exist, what each one can
//! honestly do, where a new object may go, how many copies a path keeps and
//! which member holds the control objects. This crate owns that vocabulary and
//! every rule that decides whether a description is honest.
//!
//! It does no I/O: no database, no network, no clock. Anything that needs to
//! know the time takes an `Instant` argument, and anything that needs to know
//! what is on a member takes it as an argument too. That is what makes the
//! rules here testable without a bucket.
//!
//! The one thing this crate cannot judge is what a hostname resolves to. The
//! endpoint policy reads the URL text — scheme, authority, literals — and never
//! asks DNS, so a name that resolves to a metadata service is only caught when
//! it *is* a metadata name or a metadata address. The federation layer's own
//! redirect and egress rules have to carry the rest.

#![warn(missing_docs)]

pub mod capacity;
pub mod cost;
pub mod endpoint;
pub mod error;
pub mod failure_domain;
pub mod health;
pub mod ids;
pub mod lifecycle;
pub mod member;
pub mod member_set;
pub mod metadata;
pub mod path;
pub mod placement;
pub mod pool;
pub mod protection;
pub mod provenance;
pub mod provider;
pub mod replication;
pub mod runtime;

pub use capacity::{
    AdmissionRefusal, CapacityError, CapacityMode, CapacityPolicy, WriteShape, member_admits_bytes,
    member_max_object_bytes,
};
pub use cost::{Cost, Currency};
pub use endpoint::{Endpoint, EndpointError, HostPolicy};
pub use error::{EpochError, PoolError};
pub use failure_domain::{DomainError, DomainScope, FailureDomain};
pub use health::{
    ErrorKind, HealthConfig, HealthConfigError, HealthOutcome, HealthTracker, MemberHealth,
};
pub use ids::{IdError, MAX_MEMBER_ID_LEN, MAX_POOL_ID_LEN, MemberId, PoolId};
pub use lifecycle::{LifecycleError, MemberLifecycle};
pub use member::{
    BucketError, ConditionalWriteSupport, HostFingerprint, MemberBuilder, MemberError, MemberMode,
    MemberSpec, PROVIDER_MAX_PARTS, validate_bucket,
};
pub use member_set::{MemberSet, MemberSetError};
pub use metadata::{DEFAULT_SNAPSHOT_EVERY_OPS, MetadataError, MetadataPolicy};
pub use path::{
    CHUNK_ID_HEX_LEN, CHUNK_KEY_PREFIX, ChunkId, ChunkKeyError, DEFAULT_RESERVED_PREFIX,
    MAX_EC_SHARD, MAX_PATH_LEN, ParsedChunkKey, PathError, RuleListError, chunk_object_key,
    is_normalized, normalize_prefix, parse_chunk_object_key, path_is_under, validate_rule_paths,
};
pub use placement::{
    Filter, FilterMask, PathRule, PieceCandidate, PieceDecision, PiecePlacement,
    PiecePlacementRequest, PieceRole, Placement, PlacementCandidate, PlacementDecision,
    PlacementError, PlacementPolicy, PlacementReason, PlacementRequest, RuleRef, SpreadAxis,
    Strategy,
};
pub use pool::{Pool, default_reserved_prefix};
pub use protection::{Protection, ProtectionError, ProtectionPolicy, ProtectionRule};
pub use provenance::{
    PIECE_ENDPOINT_DOMAIN, PIECE_KEY_DIGEST_DOMAIN, member_endpoint_fingerprint, piece_key_digest,
};
pub use provider::ProviderKind;
pub use replication::{
    OnReplicaFailure, ReplicationError, ReplicationPolicy, ReplicationRule, ResolvedReplication,
};
pub use runtime::MemberRuntime;
