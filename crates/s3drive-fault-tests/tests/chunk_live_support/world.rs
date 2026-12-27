//! The live chunk world: real `PoolCatalog` on a `TestDir`, real `Fleet` over
//! real `S3Store` adapters (each member's prefix applied by the fleet), real
//! `ChunkControlPlane`, placement engine and `ChunkStore` over one live
//! S3-compatible endpoint.
//!
//! Nothing about the network is faked and no test-side key rewriting happens:
//! `Fleet` wraps each member adapter with its `MemberSpec.prefix`, exactly as
//! the production assembly does. A live run is one process; the world's
//! cleanup lists and deletes everything under its unique run prefix through a
//! raw adapter.

#![allow(dead_code, unused_imports, clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use s3drive_capacity::PoolLimits;
use s3drive_catalog::pool::control::MacKey;
use s3drive_catalog::pool::model::{
    ChunkEncoding as CatalogEncoding, ChunkId as CatalogChunkId, FileState, PieceState,
};
use s3drive_catalog::pool::{
    CatalogError, ChunkRefRow, ChunkRow, FileRow, PieceRow, PoolCatalog, PoolMeta, chunk_get,
    file_get, pieces_of_chunk, refs_of_generation,
};
use s3drive_chunk::{ChunkPolicy, ChunkStore, ChunkStoreBuilder};
use s3drive_core::{
    ByteRange, Checksum, ChecksumAlgorithm, CompletedPart, Etag, ObjectKey, PartNumber,
    ReadCondition, UploadId, WriteCondition,
};
use s3drive_fleet::Fleet;
use s3drive_pool::{
    ConditionalWriteSupport as PoolConditional, Endpoint, FailureDomain, HostPolicy, MemberId,
    MemberSet, MetadataPolicy, PiecePlacement, Pool, PoolId, ProviderKind,
};
use s3drive_storage::{
    AbortMultipartRequest, CompleteMultipartOutcome, CompleteMultipartRequest,
    ConditionalWriteSupport, CopyOutcome, CopyRequest, CreateMultipartOutcome,
    CreateMultipartRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
    ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest, ListUploadsOutcome,
    ListUploadsRequest, ObjectMetadata, ObjectStore, PutOutcome, PutRequest, StorageError,
    UploadPartOutcome, UploadPartRequest,
};
use s3drive_testkit::TestDir;
use s3drive_transaction::ChunkControlPlane;

use super::{
    CHAIN_KEY, LIMIT, LiveEnv, OPENED, key, probe_conditional_put, sha256_checksum, token,
    upload_dir_name,
};

const POOL_NAME: &str = "chunk-live";

struct Live {
    catalog: Arc<Mutex<PoolCatalog>>,
    fleet: Arc<Fleet>,
    plane: Arc<ChunkControlPlane>,
    store: Arc<ChunkStore>,
}

/// A mounted live chunk pool scoped to one test's unique endpoint prefix.
pub struct LiveWorld {
    env: LiveEnv,
    run_prefix: String,
    pub policy: ChunkPolicy,
    pub control: MemberId,
    pool_name: String,
    pool: Pool,
    specs: Vec<s3drive_pool::MemberSpec>,
    adapters: BTreeMap<String, Arc<dyn ObjectStore>>,
    /// Dropped last, after the live catalog connection is gone.
    dir: TestDir,
    live: Option<Live>,
}

impl LiveWorld {
    /// Probe conditional writes, build the prefix members over the real
    /// endpoint and mount the world. Fails loudly (with the remedy) when the
    /// endpoint does not confirm `If-None-Match`/`If-Match`: the chunk control
    /// plane cannot run honestly without it.
    pub async fn open(
        env: LiveEnv,
        test_name: &str,
        members: &[(&str, &str)],
        policy: ChunkPolicy,
        conditional_delete: Option<ConditionalWriteSupport>,
    ) -> Self {
        let run_prefix = env.test_prefix(test_name);
        let probe = probe_conditional_put(&env, &run_prefix).await;
        assert!(
            probe.is_confirmed(),
            "the chunk control plane needs a control member that honours If-None-Match/If-Match, \
             and this endpoint does not: {}. Remediation: run the live contract against an \
             endpoint that confirms conditional writes (Amazon S3, Cloudflare R2, SeaweedFS \
             4.59); the engine refuses heads/manifests without it by design. The conditional-put \
             probe cleaned its own scratch key.",
            probe.describe()
        );
        println!(
            "LIVE world [{} test={test_name} run_prefix={run_prefix}] conditional_writes={}",
            env.describe(),
            probe.describe()
        );

        // The operator named this endpoint explicitly in the environment; allow
        // plain http to loopback (local MinIO/SeaweedFS) and private LAN hosts.
        let host_policy = HostPolicy::strict()
            .with_insecure()
            .with_private_addresses();
        let endpoint = Endpoint::parse(&env.endpoint, &host_policy)
            .expect("S3DRIVE_CHUNK_LIVE_ENDPOINT must be a valid endpoint URL");
        let provider_kind = ProviderKind::from_label(&env.provider).unwrap_or(ProviderKind::Custom);

        let mut specs = Vec::with_capacity(members.len());
        let mut adapters: BTreeMap<String, Arc<dyn ObjectStore>> = BTreeMap::new();
        for (name, domain) in members {
            let id = MemberId::new(*name).unwrap();
            let member_prefix = format!("{run_prefix}{name}/");
            let mut spec = s3drive_pool::MemberSpec::builder(
                id.clone(),
                provider_kind,
                endpoint.clone(),
                host_policy,
                env.region.clone(),
                env.bucket.clone(),
            )
            .build()
            .unwrap();
            spec.prefix = member_prefix.clone();
            spec.failure_domain = Some(FailureDomain::parse(&format!("named:{domain}")).unwrap());
            spec.conditional_writes = PoolConditional::Confirmed;
            spec.capacity_limit = Some(LIMIT);
            spec.validate().unwrap();

            let store: Arc<dyn ObjectStore> = Arc::new(env.build_store(conditional_delete));
            adapters.insert(id.as_str().to_owned(), store);
            specs.push(spec);
        }
        let control = specs
            .first()
            .expect("a live world needs at least one member")
            .id
            .clone();
        let set = MemberSet::new(specs.clone()).unwrap();
        let pool = Pool::new(
            PoolId::new(POOL_NAME).unwrap(),
            set,
            MetadataPolicy::new(control.clone()),
        )
        .unwrap();

        let dir_tag = format!("live-{test_name}");
        let dir = TestDir::new(&dir_tag);
        let mut world = Self {
            env,
            run_prefix,
            policy,
            control,
            pool_name: POOL_NAME.to_owned(),
            pool,
            specs,
            adapters,
            dir,
            live: None,
        };
        world.mount();
        world
    }

    fn mount(&mut self) {
        assert!(self.live.is_none(), "the live world is already mounted");
        let path = self.dir.join("catalog.db");
        let mut catalog = PoolCatalog::open(&path, PoolMeta::new(&self.pool_name), OPENED).unwrap();
        catalog.sync_members(&self.pool.members, OPENED).unwrap();
        let epoch = catalog.epoch().to_owned();
        let shared = Arc::new(Mutex::new(catalog));

        let mut builder = Fleet::builder(self.pool.clone(), self.control.clone());
        for spec in &self.specs {
            let store = self.adapters[spec.id.as_str()].clone();
            builder = builder.member(spec.clone(), store);
        }
        let fleet = Arc::new(builder.build().unwrap());
        let placement: Arc<dyn PiecePlacement> =
            Arc::new(s3drive_placement::PlacementEngine::new(self.pool.placement.clone()).unwrap());
        let plane = Arc::new(
            ChunkControlPlane::new(
                fleet.control_store().unwrap(),
                self.pool.reserved_prefix.trim_end_matches('/'),
                epoch,
                MacKey::new(CHAIN_KEY),
            )
            .unwrap(),
        );
        let store = ChunkStoreBuilder::new(
            Arc::clone(&fleet),
            Arc::clone(&shared),
            Arc::clone(&plane),
            placement,
            PoolLimits::default(),
            self.policy.clone(),
            self.dir.join("spool"),
            OPENED,
        )
        .with_chain_key(CHAIN_KEY)
        .build()
        .unwrap();
        self.live = Some(Live {
            catalog: shared,
            fleet,
            plane,
            store,
        });
    }

    /// Drop the store, plane, fleet and catalog connection and open them again
    /// over the same files/prefixes: a fresh block cache, a fresh multipart
    /// lock, the same endpoint objects, catalog and spool.
    pub fn remount(&mut self) {
        self.live = None;
        self.mount();
    }

    pub fn run_prefix(&self) -> &str {
        &self.run_prefix
    }

    pub fn dir_path(&self) -> PathBuf {
        self.dir.path().to_path_buf()
    }

    pub fn spool_upload_dir(&self, upload_id: &str) -> PathBuf {
        self.dir.join("spool").join(upload_dir_name(upload_id))
    }

    pub fn catalog(&self) -> &Arc<Mutex<PoolCatalog>> {
        &self.live.as_ref().expect("mount the world first").catalog
    }

    pub fn store(&self) -> &Arc<ChunkStore> {
        &self.live.as_ref().expect("mount the world first").store
    }

    pub fn plane(&self) -> &Arc<ChunkControlPlane> {
        &self.live.as_ref().expect("mount the world first").plane
    }

    pub fn fleet(&self) -> &Arc<Fleet> {
        &self.live.as_ref().expect("mount the world first").fleet
    }

    /// The member's store as the fleet holds it: pool keys in, member-prefixed
    /// physical keys on the wire, listings stripped back to pool keys. The
    /// prefix is applied once, by `Fleet`/`MemberStore`, never here.
    pub fn member_store(&self, name: &str) -> Arc<dyn ObjectStore> {
        let id = MemberId::new(name).unwrap_or_else(|error| {
            panic!("no live member named {name}: {error}");
        });
        match self.fleet().member(&id) {
            Some(member) => Arc::clone(member.store()),
            None => panic!("no live member named {name} in the fleet"),
        }
    }

    // -----------------------------------------------------------------------
    // object operations through the chunk store
    // -----------------------------------------------------------------------

    pub async fn put_cond(
        &self,
        object_key: &str,
        data: impl Into<Bytes>,
        condition: WriteCondition,
    ) -> Result<PutOutcome, StorageError> {
        self.store()
            .put(
                PutRequest {
                    key: key(object_key),
                    data: data.into(),
                    condition,
                    checksum: None,
                    content_type: None,
                },
                token(),
            )
            .await
    }

    pub async fn put_new(&self, object_key: &str, data: impl Into<Bytes>) -> PutOutcome {
        self.put_cond(object_key, data, WriteCondition::CreateNew)
            .await
            .unwrap()
    }

    pub async fn get_range(
        &self,
        object_key: &str,
        range: ByteRange,
    ) -> Result<GetRangeOutcome, StorageError> {
        self.store()
            .get_range(GetRangeRequest::new(key(object_key), range), token())
            .await
    }

    pub async fn get_range_cond(
        &self,
        object_key: &str,
        range: ByteRange,
        condition: ReadCondition,
        expected_checksum: Option<Checksum>,
    ) -> Result<GetRangeOutcome, StorageError> {
        let mut request = GetRangeRequest::new(key(object_key), range);
        request.condition = condition;
        request.expected_checksum = expected_checksum;
        self.store().get_range(request, token()).await
    }

    pub async fn get_full(&self, object_key: &str) -> Result<Vec<u8>, StorageError> {
        let outcome = self.get_range(object_key, ByteRange::open_ended(0)).await?;
        Ok(outcome.data.to_vec())
    }

    pub async fn head_meta(&self, object_key: &str) -> Result<ObjectMetadata, StorageError> {
        self.store()
            .head(
                HeadRequest {
                    key: key(object_key),
                    condition: ReadCondition::unconditional(),
                },
                token(),
            )
            .await
    }

    pub async fn delete_cond(
        &self,
        object_key: &str,
        condition: ReadCondition,
    ) -> Result<(), StorageError> {
        self.store()
            .delete(
                DeleteRequest {
                    key: key(object_key),
                    condition,
                },
                token(),
            )
            .await
    }

    pub async fn copy_cond(
        &self,
        source: &str,
        destination: &str,
        source_condition: ReadCondition,
        condition: WriteCondition,
    ) -> Result<CopyOutcome, StorageError> {
        self.store()
            .copy(
                CopyRequest {
                    source: key(source),
                    destination: key(destination),
                    source_condition,
                    condition,
                },
                token(),
            )
            .await
    }

    pub async fn list(&self, request: ListRequest) -> Result<ListPageOutcome, StorageError> {
        self.store().list_page(request, token()).await
    }

    // -----------------------------------------------------------------------
    // multipart helpers through the chunk store
    // -----------------------------------------------------------------------

    pub async fn create_upload(
        &self,
        object_key: &str,
    ) -> Result<CreateMultipartOutcome, StorageError> {
        let mut request = CreateMultipartRequest::new(key(object_key));
        request.checksum_algorithm = Some(ChecksumAlgorithm::Sha256);
        self.store().create_multipart(request, token()).await
    }

    pub async fn upload_part(
        &self,
        object_key: &str,
        upload_id: &UploadId,
        number: u32,
        data: impl Into<Bytes>,
    ) -> Result<UploadPartOutcome, StorageError> {
        let bytes: Bytes = data.into();
        let mut request = UploadPartRequest::new(
            key(object_key),
            upload_id.clone(),
            PartNumber::new(number).unwrap(),
            bytes.clone(),
        );
        request.checksum = Some(sha256_checksum(&bytes));
        self.store().upload_part(request, token()).await
    }

    pub async fn complete_upload(
        &self,
        object_key: &str,
        upload_id: &UploadId,
        parts: &[(u32, Etag)],
        condition: WriteCondition,
    ) -> Result<CompleteMultipartOutcome, StorageError> {
        let completed: Vec<CompletedPart> = parts
            .iter()
            .map(|(number, etag)| {
                CompletedPart::new(PartNumber::new(*number).unwrap(), etag.clone())
            })
            .collect();
        let mut request =
            CompleteMultipartRequest::new(key(object_key), upload_id.clone(), completed);
        request.condition = condition;
        self.store().complete_multipart(request, token()).await
    }

    pub async fn abort_upload(
        &self,
        object_key: &str,
        upload_id: &UploadId,
    ) -> Result<(), StorageError> {
        self.store()
            .abort_multipart(
                AbortMultipartRequest {
                    key: key(object_key),
                    upload_id: upload_id.clone(),
                },
                token(),
            )
            .await
    }

    pub async fn list_parts(
        &self,
        object_key: &str,
        upload_id: &UploadId,
        max_parts: u32,
        marker: Option<PartNumber>,
    ) -> Result<ListPartsOutcome, StorageError> {
        let mut request = ListPartsRequest::new(key(object_key), upload_id.clone());
        request.max_parts = max_parts;
        request.part_number_marker = marker;
        self.store().list_parts(request, token()).await
    }

    pub async fn list_uploads(&self, prefix: &str) -> Result<ListUploadsOutcome, StorageError> {
        self.store()
            .list_uploads(
                ListUploadsRequest {
                    prefix: Some(prefix.to_owned()),
                    ..ListUploadsRequest::default()
                },
                token(),
            )
            .await
    }

    // -----------------------------------------------------------------------
    // direct member bucket access (outside the catalog)
    // -----------------------------------------------------------------------

    /// Pool-relative data keys (`s3drive/chunks/...`) one member currently
    /// holds, walked through its real adapter.
    pub async fn data_keys(&self, member: &str) -> Vec<String> {
        let store = self.member_store(member);
        let mut keys = Vec::new();
        let mut continuation: Option<String> = None;
        loop {
            let page = ObjectStore::list_page(
                store.as_ref(),
                ListRequest {
                    prefix: "s3drive/chunks/".to_owned(),
                    delimiter: None,
                    max_keys: 1000,
                    continuation_token: continuation.clone(),
                },
                token(),
            )
            .await
            .unwrap_or_else(|error| {
                panic!("list data keys on member {member} for the live check: {error}")
            });
            keys.extend(
                page.entries
                    .into_iter()
                    .map(|meta| meta.key.as_str().to_owned()),
            );
            match (page.is_truncated, page.next_continuation_token) {
                (true, Some(next)) => continuation = Some(next),
                _ => break,
            }
        }
        keys.sort();
        keys
    }

    pub async fn data_count(&self, member: &str) -> usize {
        self.data_keys(member).await.len()
    }

    /// Delete one member object straight through the real adapter, bypassing
    /// the catalog (an out-of-band loss / a corrupted copy).
    pub async fn remove_member_object(&self, member: &str, physical_key: &str) {
        ObjectStore::delete(
            self.member_store(member).as_ref(),
            DeleteRequest::new(key(physical_key)),
            token(),
        )
        .await
        .unwrap_or_else(|error| {
            panic!("delete member {member} object {physical_key} for the live check: {error}")
        });
    }

    // -----------------------------------------------------------------------
    // catalog reads
    // -----------------------------------------------------------------------

    pub fn read<T, E: std::fmt::Debug>(
        &self,
        f: impl FnOnce(&rusqlite::Connection) -> Result<T, E>,
    ) -> T {
        self.catalog().lock().unwrap().read_with(f).unwrap()
    }

    pub fn sql_count(&self, sql: &str) -> i64 {
        self.read(|conn| {
            conn.query_row(sql, [], |row| row.get::<_, i64>(0))
                .map_err(CatalogError::from)
        })
    }

    pub fn count_chunk_rows(&self) -> i64 {
        self.sql_count("SELECT COUNT(*) FROM chunks")
    }

    pub fn count_piece_rows(&self) -> i64 {
        self.sql_count("SELECT COUNT(*) FROM chunk_pieces")
    }

    pub fn file_row(&self, object_key: &str) -> Option<FileRow> {
        self.read(|conn| file_get(conn, object_key))
    }

    pub fn refs(&self, object_key: &str, generation: u64) -> Vec<ChunkRefRow> {
        self.read(|conn| refs_of_generation(conn, object_key, generation))
    }

    pub fn chunk(&self, id_hex: &str) -> Option<ChunkRow> {
        let id = CatalogChunkId::parse(id_hex).unwrap();
        self.read(|conn| chunk_get(conn, &id))
    }

    pub fn pieces_of(&self, id_hex: &str) -> Vec<PieceRow> {
        let id = CatalogChunkId::parse(id_hex).unwrap();
        self.read(|conn| pieces_of_chunk(conn, &id))
    }

    pub fn capacity_rows(&self) -> Vec<s3drive_catalog::pool::ledger::MemberCapacityRow> {
        self.read(s3drive_catalog::pool::ledger::member_capacities)
    }

    pub fn indexed_used(&self, member: &str) -> u64 {
        self.capacity_rows()
            .into_iter()
            .find(|row| row.member_id == member)
            .map_or(0, |row| row.indexed_used)
    }

    /// Catalog state of one multipart upload row (`open`/`completed`/`aborted`).
    pub fn upload_state(&self, upload_id: &str) -> Option<String> {
        self.read(|conn| {
            use rusqlite::OptionalExtension as _;
            let state: Option<String> = conn
                .query_row(
                    "SELECT state FROM chunk_uploads WHERE upload_id = ?1",
                    rusqlite::params![upload_id],
                    |row| row.get(0),
                )
                .optional()?;
            Ok::<_, CatalogError>(state)
        })
    }

    // -----------------------------------------------------------------------
    // cleanup
    // -----------------------------------------------------------------------

    /// Delete every object under this test's unique run prefix through a raw
    /// adapter (no prefix wrapper), best effort. A failure is printed as a
    /// warning naming the prefix; the leftover sits under a unique test prefix
    /// and cannot disturb another run. Never masks the test's own assertions.
    pub async fn cleanup(&self) {
        let store = self.env.build_store(None);
        let prefix = self.run_prefix.clone();
        let mut continuation: Option<String> = None;
        let mut listed = 0usize;
        let mut deleted = 0usize;
        let mut errors = Vec::new();
        loop {
            let request = ListRequest {
                prefix: prefix.clone(),
                delimiter: None,
                max_keys: 1000,
                continuation_token: continuation.clone(),
            };
            let page = match store.list_page(request, token()).await {
                Ok(page) => page,
                Err(error) => {
                    errors.push(format!("listing {prefix} failed: {error}"));
                    break;
                }
            };
            listed += page.entries.len();
            for entry in &page.entries {
                match store
                    .delete(DeleteRequest::new(entry.key.clone()), token())
                    .await
                {
                    Ok(()) => deleted += 1,
                    Err(error) => errors.push(format!("delete {}: {error}", entry.key.as_str())),
                }
            }
            match (page.is_truncated, page.next_continuation_token) {
                (true, Some(next)) => continuation = Some(next),
                _ => break,
            }
        }
        if errors.is_empty() {
            println!("LIVE cleanup {prefix}: listed={listed} deleted={deleted}");
        } else {
            for error in &errors {
                eprintln!("warning: cleanup {prefix}: {error}");
            }
            eprintln!(
                "warning: cleanup {prefix}: listed={listed} deleted={deleted} errors={} -- \
                 leftovers stay under this unique test prefix and are harmless",
                errors.len()
            );
        }
    }
}
