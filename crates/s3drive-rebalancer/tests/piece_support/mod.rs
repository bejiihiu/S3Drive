//! Shared fixtures for the piece plan/move/drain tests: a real catalog file, a
//! fake provider fleet, and helpers to seed chunk and piece rows over both.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use sha2::{Digest, Sha256};

use s3drive_catalog::pool::journal::{self};
use s3drive_catalog::pool::{
    Checksum as CatalogChecksum, ChunkEncoding, ChunkId, ChunkRow, NewChunk, NewPiece,
    PieceIntentRow, PieceRole, PieceRow, PieceState, PoolCatalog, PoolMeta, chunk_insert,
    piece_upsert, pieces_of_chunk,
};
use s3drive_core::Checksum;
use s3drive_fault_tests::fleet::{FakeMember, Fleet, MemberProfile};
use s3drive_pool::{FailureDomain, MemberHealth, MemberId, MemberLifecycle};
use s3drive_rebalancer::{CapacityView, MemberView, MoveCtx, MoveOptions, PieceMemberFacts};
use s3drive_storage::ObjectStore;
use s3drive_testkit::TestDir;

pub const OPENED: u64 = 1_000;
pub const BLOCK: u64 = 1_048_576;
pub const POOL_NAME: &str = "test-pool";

pub fn member_prefix(member: &str) -> String {
    format!("data/{member}/")
}

pub fn member_endpoint(member: &str) -> String {
    format!("https://{member}.example")
}

pub fn member_fingerprint(member: &str) -> String {
    s3drive_pool::member_endpoint_fingerprint(
        member,
        &member_endpoint(member),
        "pool",
        &member_prefix(member),
    )
}

pub fn piece_digest(chunk: &ChunkRow, shard: Option<u8>, member: &str) -> String {
    s3drive_pool::piece_key_digest(&member_prefix(member), POOL_NAME, chunk.id.as_str(), shard)
}

pub fn id(raw: &str) -> MemberId {
    MemberId::new(raw).unwrap()
}

pub fn chunk_id(tag: u8, n: u64) -> ChunkId {
    ChunkId::parse(&format!("{tag:02x}{n:062x}")).unwrap()
}

pub fn domain(raw: &str) -> FailureDomain {
    if raw.contains(':') {
        FailureDomain::parse(raw).unwrap()
    } else {
        FailureDomain::parse(&format!("named:{raw}")).unwrap()
    }
}

pub fn stored_checksum(bytes: &[u8]) -> CatalogChecksum {
    let digest = Sha256::digest(bytes);
    CatalogChecksum::from_core(
        &Checksum::from_digest(s3drive_core::ChecksumAlgorithm::Sha256, &digest).unwrap(),
    )
}

pub fn any_checksum() -> CatalogChecksum {
    stored_checksum(b"chunk-content")
}

pub fn raw_key(id: &ChunkId) -> String {
    let hex = id.as_str();
    format!("s3drive/chunks/r/{}/{hex}", &hex[..2])
}

pub fn ec_key(id: &ChunkId, shard: u8) -> String {
    let hex = id.as_str();
    format!("s3drive/chunks/e/{}/{hex}/{shard}", &hex[..2])
}

pub fn piece_key(id: &ChunkId, shard: Option<u8>) -> String {
    match shard {
        Some(shard) => ec_key(id, shard),
        None => raw_key(id),
    }
}

pub fn chunk_row(id: ChunkId, size: u64, encoding: ChunkEncoding, copies: u8) -> ChunkRow {
    let digests = vec![0xAB_u8; (size.div_ceil(BLOCK) * 32) as usize];
    ChunkRow {
        id,
        size,
        checksum: any_checksum(),
        encoding,
        copies,
        block_size: BLOCK as u32,
        block_digests: digests,
        ready: true,
        created_at_ms: OPENED,
    }
}

pub fn piece_row(
    chunk: &ChunkRow,
    piece_index: u8,
    role: PieceRole,
    member: &str,
    etag: Option<&str>,
) -> PieceRow {
    let shard = if chunk.encoding == ChunkEncoding::Ec42 {
        Some(piece_index)
    } else {
        None
    };
    PieceRow {
        chunk_id: chunk.id.clone(),
        piece_index,
        role,
        member_id: member.to_owned(),
        physical_key: piece_key(&chunk.id, shard),
        key_digest: piece_digest(chunk, shard, member),
        endpoint_fingerprint: member_fingerprint(member),
        checksum: chunk.checksum.clone(),
        member_etag: etag.map(str::to_owned),
        member_size: Some(chunk.size),
        state: PieceState::Present,
        verified_at_ms: Some(2_000),
        written_at_ms: 2_000,
    }
}

pub fn member_view(raw: &str, weight: u32, used: u64, failure_domain: Option<&str>) -> MemberView {
    let mut view = MemberView::untracked(
        id(raw),
        weight,
        MemberHealth::Healthy,
        MemberLifecycle::Attached,
    );
    view.used = used;
    view.free = 1 << 40;
    view.max_object_bytes = 1 << 30;
    if let Some(raw) = failure_domain {
        view.failure_domain = Some(domain(raw));
    }
    view
}

pub fn view(members: Vec<MemberView>) -> CapacityView {
    CapacityView::new(members)
}

/// A real catalog file plus one fake provider per member.
pub struct Fixture {
    pub dir: TestDir,
    pub path: PathBuf,
    pub shared: Arc<Mutex<PoolCatalog>>,
    pub fleet: Fleet,
    pub members: Vec<String>,
    pub domains: BTreeMap<String, FailureDomain>,
}

impl Fixture {
    /// One catalog and a fake fleet with the given `(member, domain)` pairs.
    pub fn new(tag: &str, members: &[(&str, &str)]) -> Self {
        Self::assemble(tag, members, |_| true)
    }

    /// The same fixture where the named member does not honour conditional
    /// writes in its adapter.
    pub fn with_unconditional(tag: &str, members: &[(&str, &str)], unconditional: &str) -> Self {
        Self::assemble(tag, members, |member| member != unconditional)
    }

    fn assemble(tag: &str, members: &[(&str, &str)], conditional: impl Fn(&str) -> bool) -> Self {
        Self::assemble_with(tag, members, conditional, |_| true)
    }

    /// The same fixture where the named member confirms conditional writes but
    /// not conditional deletes (`If-Match` on `DeleteObject`).
    pub fn with_no_conditional_delete(
        tag: &str,
        members: &[(&str, &str)],
        no_delete: &str,
    ) -> Self {
        Self::assemble_with(tag, members, |_| true, |member| member != no_delete)
    }

    fn assemble_with(
        tag: &str,
        members: &[(&str, &str)],
        conditional: impl Fn(&str) -> bool,
        conditional_delete: impl Fn(&str) -> bool,
    ) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let shared = Arc::new(Mutex::new(
            PoolCatalog::open(&path, PoolMeta::new("test-pool"), OPENED).unwrap(),
        ));
        let profiles: Vec<MemberProfile> = members
            .iter()
            .map(|(member, dom)| {
                MemberProfile::new(*member)
                    .domain(*dom)
                    .conditional_writes(conditional(member))
                    .conditional_delete(conditional_delete(member))
                    .multipart(true)
            })
            .collect();
        let fleet = Fleet::builder(7).extend(profiles).build();

        let mut domains = BTreeMap::new();
        shared
            .lock()
            .unwrap()
            .write_immediate(|tx| {
                for (index, (member, dom)) in members.iter().enumerate() {
                    let endpoint = member_endpoint(member);
                    let prefix = member_prefix(member);
                    let domain_text = format!("named:{dom}");
                    tx.execute(
                        "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode,
                             weight, capacity_limit, failure_domain, health, lifecycle,
                             health_at_ms, added_at_ms, detached_at_ms)
                         VALUES (?1, 's3', ?2, 'eu-west-1', 'pool', ?3, 'managed', 1, NULL, ?4,
                             'healthy', 'attached', NULL, ?5, NULL)",
                        rusqlite::params![member, endpoint, prefix, domain_text, 10 + index as i64],
                    )?;
                    domains.insert((*member).to_owned(), domain(dom));
                }
                Ok::<_, s3drive_catalog::pool::FederationError>(())
            })
            .unwrap();

        Self {
            dir,
            path,
            shared,
            fleet,
            members: members
                .iter()
                .map(|(member, _)| (*member).to_owned())
                .collect(),
            domains,
        }
    }

    pub fn member(&self, raw: &str) -> &FakeMember {
        self.fleet.member(raw)
    }

    /// One context over the open catalog, with every member's store and facts.
    pub fn ctx(&self, options: MoveOptions) -> MoveCtx {
        let mut ctx = MoveCtx::new(Arc::clone(&self.shared), options);
        for member in &self.members {
            let store: Arc<dyn ObjectStore> = self.fleet.handle(member);
            let facts = PieceMemberFacts::new()
                .with_domain(self.domains[member].clone())
                .with_health(MemberHealth::Healthy)
                .with_fingerprint(member_fingerprint(member));
            ctx = ctx
                .with_member(member.clone(), store)
                .with_member_facts(member.clone(), facts);
        }
        ctx
    }

    /// A context over a freshly opened connection: what a restart sees.
    pub fn ctx_reopened(&self, options: MoveOptions) -> MoveCtx {
        let catalog = PoolCatalog::open(&self.path, PoolMeta::new("test-pool"), OPENED).unwrap();
        let shared = Arc::new(Mutex::new(catalog));
        let mut ctx = MoveCtx::new(shared, options);
        for member in &self.members {
            let store: Arc<dyn ObjectStore> = self.fleet.handle(member);
            let facts = PieceMemberFacts::new()
                .with_domain(self.domains[member].clone())
                .with_health(MemberHealth::Healthy)
                .with_fingerprint(member_fingerprint(member));
            ctx = ctx
                .with_member(member.clone(), store)
                .with_member_facts(member.clone(), facts);
        }
        ctx
    }

    pub fn view(&self, members: &[(&str, u32, u64)]) -> CapacityView {
        view(
            members
                .iter()
                .map(|(raw, weight, used)| {
                    let dom = self.domains.get(*raw).map(FailureDomain::key);
                    member_view(raw, *weight, *used, dom.as_deref())
                })
                .collect(),
        )
    }

    /// Insert a chunk row; the checksum is supplied by the caller because EC
    /// piece rows hash shards, not the chunk's content.
    pub fn insert_chunk(
        &self,
        id: &ChunkId,
        size: u64,
        checksum: CatalogChecksum,
        encoding: ChunkEncoding,
        copies: u8,
    ) -> ChunkRow {
        let digests = vec![0xAB_u8; (size.div_ceil(BLOCK) * 32) as usize];
        let new = NewChunk::new(
            id.clone(),
            size,
            checksum.clone(),
            encoding,
            copies,
            digests,
            OPENED,
        );
        self.shared
            .lock()
            .unwrap()
            .write_immediate(|tx| chunk_insert(tx, new.clone()))
            .unwrap();
        ChunkRow {
            id: id.clone(),
            size,
            checksum,
            encoding,
            copies,
            block_size: BLOCK as u32,
            block_digests: vec![0xAB_u8; (size.div_ceil(BLOCK) * 32) as usize],
            ready: false,
            created_at_ms: OPENED,
        }
    }

    /// Put `bytes` on `member` and insert the catalog piece row pointing at them.
    pub fn seed_piece(
        &self,
        chunk: &ChunkRow,
        piece_index: u8,
        role: PieceRole,
        member: &str,
        bytes: &[u8],
        state: PieceState,
    ) -> String {
        let shard = if chunk.encoding == ChunkEncoding::Ec42 {
            Some(piece_index)
        } else {
            None
        };
        let key = piece_key(&chunk.id, shard);
        let etag = self.fleet.member(member).put_external(&key, bytes);
        self.upsert_piece(chunk, piece_index, role, member, bytes, Some(&etag), state);
        etag
    }

    /// Insert a piece row whose catalog record carries no etag (bytes still on
    /// the member).
    pub fn seed_piece_without_etag(
        &self,
        chunk: &ChunkRow,
        piece_index: u8,
        role: PieceRole,
        member: &str,
        bytes: &[u8],
        state: PieceState,
    ) {
        let shard = if chunk.encoding == ChunkEncoding::Ec42 {
            Some(piece_index)
        } else {
            None
        };
        let key = piece_key(&chunk.id, shard);
        self.fleet.member(member).put_external(&key, bytes);
        self.upsert_piece(chunk, piece_index, role, member, bytes, None, state);
    }

    #[allow(clippy::too_many_arguments)]
    fn upsert_piece(
        &self,
        chunk: &ChunkRow,
        piece_index: u8,
        role: PieceRole,
        member: &str,
        bytes: &[u8],
        etag: Option<&str>,
        state: PieceState,
    ) {
        let shard = if chunk.encoding == ChunkEncoding::Ec42 {
            Some(piece_index)
        } else {
            None
        };
        let new = NewPiece {
            chunk_id: chunk.id.clone(),
            piece_index,
            role,
            member_id: member.to_owned(),
            physical_key: piece_key(&chunk.id, shard),
            key_digest: piece_digest(chunk, shard, member),
            endpoint_fingerprint: member_fingerprint(member),
            checksum: stored_checksum(bytes),
            member_etag: etag.map(str::to_owned),
            member_size: Some(bytes.len() as u64),
            state,
            verified_at_ms: if state == PieceState::Present {
                Some(2_000)
            } else {
                None
            },
            written_at_ms: 2_000,
        };
        self.shared
            .lock()
            .unwrap()
            .write_immediate(|tx| piece_upsert(tx, new.clone()))
            .unwrap();
    }

    pub fn pieces(&self, chunk: &ChunkId) -> Vec<PieceRow> {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| pieces_of_chunk(conn, chunk))
            .unwrap()
    }

    pub fn open_intents(&self) -> Vec<PieceIntentRow> {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| journal::open_piece_intents(conn, i64::MAX as u64, 0))
            .unwrap()
    }

    pub fn member_bytes(&self, member: &str) -> u64 {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| s3drive_catalog::pool::member_piece_bytes(conn, member))
            .unwrap()
    }
}
