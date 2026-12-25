//! A `FederatedStore` over the fake provider fleet, for the federation benches.
//!
//! The point of a federation benchmark is the path a user feels: a read that
//! falls back to a second copy, a write that places, claims, writes a member and
//! commits a catalog row, a page of a ten-thousand-key listing. None of that can
//! be measured against a mock that answers "ok" — the interesting cost is the
//! thing that really happens — so the members here are the ones
//! `s3drive-fault-tests` already built: real `ObjectStore` implementations,
//! in memory, on one logical clock, with per-call counters a bench can read back
//! to prove it measured something.
//!
//! Three properties this harness keeps on purpose:
//!
//! - **no real I/O.** The catalog is `open_in_memory`, the members hold `Bytes`,
//!   and no clock is read: `NOW` is the instant every call is stamped with. The
//!   numbers are local CPU and SQL work, never "what a disk or a network costs".
//! - **the same four lines a mount uses.** Pool document -> `FederatedStoreBuilder`
//!   -> per-member adapters -> `build(now_ms)`, with the real `PlacementEngine`
//!   as the chooser. A bench that hand-wired a fake chooser would measure the
//!   fake.
//! - **every call is counted.** [`FakeMember::requests`] is an atomic the fleet
//!   bumps for each call including the refused ones, so a target can assert "this
//!   read asked exactly two members" and a fast number cannot come from doing
//!   nothing.
//!
//! Included by `#[path]` from each target, so this file is not a bench target of
//! its own and each target only pays for the helpers it names.

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use bytes::Bytes;
use s3drive_capacity::{CapacityError, CapacityPolicy, MemberCapacity, PoolLimits, PoolMember};
use s3drive_catalog::federation::{LocationRow, PoolCatalog, PoolMeta};
use s3drive_core::{
    ByteRange, ChecksumAlgorithm, Etag, ObjectKey, PartNumber, UploadId, WriteCondition,
};
use s3drive_fault_tests::fleet::{FakeMember, Fleet, MemberProfile};
use s3drive_federation::{CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder};
use s3drive_placement::PlacementEngine;
use s3drive_pool::{
    ConditionalWriteSupport, DomainScope, Endpoint, HostPolicy, MemberHealth, MemberId,
    MemberLifecycle, MemberSet, MemberSpec, MetadataPolicy, Pool, PoolId, ProviderKind,
    ReplicationPolicy,
};
use s3drive_storage::{
    CompleteMultipartOutcome, CreateMultipartRequest, GetRangeOutcome, GetRangeRequest,
    ObjectStore as _, PutOutcome, PutRequest, UploadPartOutcome, UploadPartRequest,
};
use tokio_util::sync::CancellationToken;

/// The instant the store is opened and every catalog row is stamped with. A
/// bench must not read the clock, and the catalog refuses a row older than the
/// member it names, so the setup rows go 1_000 ms before it.
pub const NOW: u64 = 2_000;

/// The member the pool pins its control keys to (`[pool.metadata] member`).
pub const CONTROL: &str = "aws";

/// Room per member. Generous on purpose: a put target adds one object's bytes per
/// iteration, and a pool that went full halfway through would start measuring the
/// refusal path (and still look "fast").
pub const ROOM: u64 = 1 << 40;

/// An object key no path rule claims, so placement is free to choose.
pub fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

/// A cancelled-token-free token, the way the engine calls the seam.
pub fn cancel() -> CancellationToken {
    CancellationToken::new()
}

fn profile(id: &str) -> MemberProfile {
    MemberProfile::new(id)
        .domain(format!("{id}-account"))
        .conditional_writes(true)
        .multipart(true)
        .copy(false)
        .checksums(vec![ChecksumAlgorithm::Sha256])
        .latency_ms(40)
        .jitter_ms(0)
}

/// The pool's description of one member: its own bucket, its own declared room,
/// and conditions the pool may claim as `confirmed`.
fn spec(id: &str, room: u64) -> MemberSpec {
    let endpoint = Endpoint::parse_strict(&format!("https://{id}.example.com")).unwrap();
    let mut spec = MemberSpec::builder(
        MemberId::new(id).unwrap(),
        ProviderKind::S3,
        endpoint,
        HostPolicy::strict(),
        "us-east-1",
        format!("s3drive-{id}"),
    )
    .build()
    .unwrap();
    spec.capacity_limit = Some(room);
    spec.conditional_writes = ConditionalWriteSupport::Confirmed;
    spec
}

/// The pool's numbers, as the ledger would report them to a mounted volume.
///
/// One limit per member, nothing used and nothing reserved: the numbers admission
/// reads. What the write path's own commits move is the catalog's ledger, and
/// that is measured, not faked.
struct BenchCapacity {
    limits: PoolLimits,
    rows: Vec<PoolMember>,
}

impl BenchCapacity {
    fn new(specs: &[MemberSpec], room: u64) -> Self {
        let rows = specs
            .iter()
            .map(|spec| {
                let mut capacity = MemberCapacity::new(spec.id.clone());
                capacity.limit = Some(room);
                PoolMember::new(capacity, MemberHealth::Healthy, MemberLifecycle::Attached)
            })
            .collect();
        Self {
            limits: PoolLimits::new(CapacityPolicy::quota()),
            rows,
        }
    }
}

impl CapacitySource for BenchCapacity {
    fn limits(&self) -> PoolLimits {
        self.limits.clone()
    }

    fn members(&self, _now_ms: u64) -> Result<Vec<PoolMember>, CapacityError> {
        Ok(self.rows.clone())
    }
}

/// A pool of `ids` with `copies` copies per object, mounted the way a volume
/// mounts one.
pub struct Harness {
    pub fleet: Fleet,
    pub store: FederatedStore,
}

impl Harness {
    /// Build the fleet, the pool document, the catalog and the store.
    ///
    /// Members are given distinct buckets and the replication domain is
    /// `Bucket`, which is what makes `copies = 2` land on two different members
    /// rather than being refused as one failure domain.
    pub fn new(seed: u64, ids: &[&str], copies: u8) -> Self {
        let fleet = Fleet::builder(seed)
            .extend(ids.iter().map(|id| profile(id)))
            .build();
        let specs: Vec<MemberSpec> = ids.iter().map(|id| spec(id, ROOM)).collect();

        let mut pool = Pool::new(
            PoolId::new("bench-pool").unwrap(),
            MemberSet::new(specs.clone()).unwrap(),
            MetadataPolicy::new(MemberId::new(CONTROL).unwrap()),
        )
        .unwrap();
        if copies > 1 {
            pool.replication = ReplicationPolicy {
                default_copies: copies,
                failure_domain: DomainScope::Bucket,
                ..ReplicationPolicy::single_copy()
            };
        }

        let catalog = CatalogHandle::new(
            PoolCatalog::open_in_memory(PoolMeta::new("bench-pool"), NOW - 1_000).unwrap(),
        );
        let placement = PlacementEngine::new(pool.placement.clone())
            .unwrap()
            .with_reserved_prefix(&pool.reserved_prefix)
            .unwrap()
            .with_control_member(MemberId::new(CONTROL).unwrap());

        let mut builder = FederatedStoreBuilder::new(
            pool,
            catalog,
            Arc::new(BenchCapacity::new(&specs, ROOM)),
            Arc::new(placement),
        );
        for (id, handle) in fleet.stores() {
            let spec = specs
                .iter()
                .find(|spec| spec.id.as_str() == id)
                .cloned()
                .unwrap();
            builder = builder.member(spec, handle);
        }
        Self {
            fleet,
            store: builder.build(NOW).unwrap(),
        }
    }

    /// One member of the fleet, for its fault knobs and its counters.
    pub fn member(&self, id: &str) -> &FakeMember {
        self.fleet.member(id)
    }

    /// Calls one member has answered, refusals included. The counter a bench
    /// asserts on: a "fast" read that asked nobody is a broken read.
    pub fn requests(&self, id: &str) -> u64 {
        self.member(id).requests()
    }

    /// Calls the whole fleet has answered.
    pub fn total_requests(&self) -> u64 {
        self.fleet.total_requests()
    }

    /// Put one new object through the seam, the way a commit does: `CreateNew`,
    /// a digest attached, placement free to choose.
    pub async fn put_new(&self, raw: &str, data: Bytes) -> PutOutcome {
        let size = data.len() as u64;
        let mut request = PutRequest::new(key(raw), data);
        request.condition = WriteCondition::CreateNew;
        let outcome = self.store.put(request, cancel()).await.unwrap();
        assert_eq!(
            outcome.size, size,
            "the put reports bytes it did not take for {raw}"
        );
        outcome
    }

    /// Read a whole object back through the seam, which is the call the engine
    /// makes for an uncached file.
    pub async fn read_whole(&self, raw: &str) -> GetRangeOutcome {
        let request = GetRangeRequest::new(key(raw), ByteRange::open_ended(0));
        self.store.get_range(request, cancel()).await.unwrap()
    }

    /// Delete one object through the seam. Used by a write target's untimed
    /// setup, so a long run does not keep every byte it ever wrote.
    pub async fn delete_object(&self, raw: &str) {
        let request = s3drive_storage::DeleteRequest::new(key(raw));
        self.store.delete(request, cancel()).await.unwrap();
    }

    /// Every copy the catalog recorded for `raw`, primary first.
    pub async fn locations(&self, raw: &str) -> Vec<LocationRow> {
        let lookup = raw.to_owned();
        self.store
            .catalog()
            .read(move |catalog| {
                catalog
                    .read(|conn| s3drive_catalog::federation::objects::locations_of(conn, &lookup))
            })
            .await
            .unwrap()
    }

    /// Open one upload for `raw` and answer its pool upload id.
    pub async fn create_upload(&self, raw: &str) -> UploadId {
        self.store
            .create_multipart(CreateMultipartRequest::new(key(raw)), cancel())
            .await
            .unwrap()
            .upload_id
    }

    /// One part of an open upload, `part` being 1-based as the seam says.
    pub async fn upload_part_of(
        &self,
        raw: &str,
        upload: &UploadId,
        part: u32,
        data: Bytes,
    ) -> UploadPartOutcome {
        let request = UploadPartRequest::new(
            key(raw),
            upload.clone(),
            PartNumber::new(part).unwrap(),
            data,
        );
        self.store.upload_part(request, cancel()).await.unwrap()
    }

    /// Complete an upload with the etags its parts answered.
    pub async fn complete_upload(
        &self,
        raw: &str,
        upload: &UploadId,
        parts: &[(u32, Etag)],
    ) -> CompleteMultipartOutcome {
        let completed = parts
            .iter()
            .map(|(number, etag)| {
                s3drive_core::CompletedPart::new(PartNumber::new(*number).unwrap(), etag.clone())
            })
            .collect();
        let mut request =
            s3drive_storage::CompleteMultipartRequest::new(key(raw), upload.clone(), completed);
        request.condition = WriteCondition::CreateNew;
        self.store
            .complete_multipart(request, cancel())
            .await
            .unwrap()
    }
}
