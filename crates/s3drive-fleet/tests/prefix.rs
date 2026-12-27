//! The member prefix is transport configuration, not catalog trivia: every key a
//! member store puts on the wire is prefixed, every key it answers with is
//! stripped back, and two members that share one bucket with different prefixes
//! never touch each other's objects.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use s3drive_core::{
    ByteRange, ChecksumAlgorithm, Etag, ObjectKey, ObjectMetadata, Revision, WriteCondition,
};
use s3drive_fleet::{Fleet, FleetDocument, MemberHealth};
use s3drive_pool::{
    ConditionalWriteSupport as SpecWrites, Endpoint, HostPolicy, MemberSet, MemberSpec,
    MetadataPolicy, Pool, PoolId, ProviderKind,
};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, ConditionalWriteSupport as AdapterWrites, CopyOutcome, CopyRequest,
    CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ObjectStore, PutOutcome, PutRequest, StorageError,
    UploadPartOutcome, UploadPartRequest,
};
use tokio_util::sync::CancellationToken;

mod support;

fn shared_spec(name: &str, prefix: &str) -> MemberSpec {
    let endpoint = Endpoint::parse("https://shared.example.com", &HostPolicy::strict()).unwrap();
    let mut spec = MemberSpec::new(
        support::id(name),
        ProviderKind::S3,
        endpoint,
        "auto",
        "shared-bucket",
    )
    .unwrap();
    spec.prefix = prefix.to_owned();
    spec.conditional_writes = SpecWrites::Confirmed;
    spec.validate().unwrap();
    spec
}

fn pool(control: &str, members: Vec<MemberSpec>) -> Pool {
    let set = MemberSet::new(members).unwrap();
    Pool::new(
        PoolId::new("production").unwrap(),
        set,
        MetadataPolicy::new(support::id(control)),
    )
    .unwrap()
}

fn caps() -> Capabilities {
    Capabilities {
        conditional_writes: AdapterWrites::Confirmed,
        conditional_complete: AdapterWrites::Confirmed,
        multipart: true,
        checksums: vec![ChecksumAlgorithm::Sha256],
        path_style: false,
        versioning: false,
        copy: true,
        range_reads: true,
    }
}

/// A minimal in-memory bucket that records the physical keys it is handed.
struct MemStore {
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
    capabilities: Capabilities,
    conditional_delete: AdapterWrites,
    deletes: AtomicUsize,
}

impl MemStore {
    fn new(conditional_delete: AdapterWrites) -> Arc<Self> {
        Arc::new(Self {
            objects: Mutex::new(BTreeMap::new()),
            capabilities: caps(),
            conditional_delete,
            deletes: AtomicUsize::new(0),
        })
    }

    fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }

    fn has(&self, key: &str) -> bool {
        self.objects.lock().unwrap().contains_key(key)
    }
}

impl ObjectStore for MemStore {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    fn conditional_delete(&self) -> AdapterWrites {
        self.conditional_delete
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        Box::pin(async move {
            let objects = self.objects.lock().unwrap();
            let Some(data) = objects.get(request.key.as_str()).cloned() else {
                return Err(StorageError::NotFound { key: request.key });
            };
            let start = (request.range.start() as usize).min(data.len());
            Ok(GetRangeOutcome {
                data: data[start..].to_vec().into(),
                revision: Revision::from_etag(Etag::new("\"mem\"").unwrap()),
                total_size: None,
                checksum: None,
            })
        })
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        Box::pin(async move {
            let mut objects = self.objects.lock().unwrap();
            if request.condition == WriteCondition::CreateNew
                && objects.contains_key(request.key.as_str())
            {
                return Err(StorageError::PreconditionFailed);
            }
            let size = request.data.len() as u64;
            objects.insert(request.key.as_str().to_owned(), request.data.to_vec());
            Ok(PutOutcome {
                key: request.key,
                revision: Revision::from_etag(Etag::new("\"mem\"").unwrap()),
                size,
                checksum: None,
            })
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        Box::pin(async move {
            let objects = self.objects.lock().unwrap();
            let Some(data) = objects.get(request.key.as_str()) else {
                return Err(StorageError::NotFound { key: request.key });
            };
            Ok(ObjectMetadata::new(
                request.key,
                data.len() as u64,
                Revision::from_etag(Etag::new("\"mem\"").unwrap()),
            ))
        })
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        Box::pin(async move {
            request.validate()?;
            let objects = self.objects.lock().unwrap();
            let entries: Vec<ObjectMetadata> = objects
                .iter()
                .filter(|(key, _)| key.starts_with(&request.prefix))
                .filter(|(key, _)| {
                    request
                        .continuation_token
                        .as_deref()
                        .is_none_or(|token| key.as_str() > token)
                })
                .take(request.max_keys as usize)
                .map(|(key, data)| {
                    ObjectMetadata::new(
                        ObjectKey::new(key.clone()).unwrap(),
                        data.len() as u64,
                        Revision::from_etag(Etag::new("\"mem\"").unwrap()),
                    )
                })
                .collect();
            let is_truncated = entries.len() == request.max_keys as usize
                && objects
                    .keys()
                    .filter(|key| key.starts_with(&request.prefix))
                    .count()
                    > entries.len();
            let next = is_truncated
                .then(|| entries.last().map(|meta| meta.key.as_str().to_owned()))
                .flatten();
            Ok(ListPageOutcome {
                entries,
                common_prefixes: Vec::new(),
                next_continuation_token: next,
                is_truncated,
            })
        })
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            self.deletes.fetch_add(1, Ordering::SeqCst);
            match self.objects.lock().unwrap().remove(request.key.as_str()) {
                Some(_) => Ok(()),
                None => Err(StorageError::NotFound { key: request.key }),
            }
        })
    }

    fn copy<'a>(
        &'a self,
        _request: CopyRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        refuse()
    }

    fn create_multipart<'a>(
        &'a self,
        _request: CreateMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        refuse()
    }

    fn upload_part<'a>(
        &'a self,
        _request: UploadPartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        refuse()
    }

    fn complete_multipart<'a>(
        &'a self,
        _request: CompleteMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        refuse()
    }

    fn abort_multipart<'a>(
        &'a self,
        _request: AbortMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        refuse()
    }

    fn list_parts<'a>(
        &'a self,
        _request: ListPartsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        refuse()
    }

    fn list_uploads<'a>(
        &'a self,
        _request: ListUploadsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        refuse()
    }
}

fn refuse<'a, T>() -> BoxFuture<'a, Result<T, StorageError>> {
    Box::pin(async {
        Err(StorageError::InvalidRequest(
            "the prefix fleet test does not use this operation".to_owned(),
        ))
    })
}

fn request(key: &str, data: &[u8]) -> PutRequest {
    let mut request = PutRequest::new(ObjectKey::new(key).unwrap(), data.to_vec().into());
    request.condition = WriteCondition::CreateNew;
    request
}

#[test]
fn two_members_on_one_bucket_with_different_prefixes_do_not_collide() {
    let a_spec = shared_spec("a", "data/a/");
    let b_spec = shared_spec("b", "data/b/");
    let a = MemStore::new(AdapterWrites::Confirmed);
    let b = MemStore::new(AdapterWrites::Confirmed);
    let fleet = Fleet::builder(
        pool("a", vec![a_spec.clone(), b_spec.clone()]),
        support::id("a"),
    )
    .member(a_spec, Arc::clone(&a) as Arc<dyn ObjectStore>)
    .member(b_spec, Arc::clone(&b) as Arc<dyn ObjectStore>)
    .build()
    .unwrap();

    let a_store = fleet.member(&support::id("a")).unwrap().store().clone();
    let b_store = fleet.member(&support::id("b")).unwrap().store().clone();

    // the same pool key through two members lands on two distinct physical keys
    let put_a = support::block_on(a_store.put(
        request("s3drive/chunks/r/aa/x", b"from a"),
        CancellationToken::new(),
    ))
    .unwrap();
    support::block_on(b_store.put(
        request("s3drive/chunks/r/aa/x", b"from b!"),
        CancellationToken::new(),
    ))
    .unwrap();
    assert_eq!(
        put_a.key.as_str(),
        "s3drive/chunks/r/aa/x",
        "the outcome names the pool key"
    );
    assert!(a.has("data/a/s3drive/chunks/r/aa/x"));
    assert!(b.has("data/b/s3drive/chunks/r/aa/x"));
    assert!(!a.has("data/b/s3drive/chunks/r/aa/x"));
    assert!(!b.has("data/a/s3drive/chunks/r/aa/x"));

    // reads, heads and listings speak pool keys again
    let head = support::block_on(a_store.head(
        HeadRequest::new(ObjectKey::new("s3drive/chunks/r/aa/x").unwrap()),
        CancellationToken::new(),
    ))
    .unwrap();
    assert_eq!(head.key.as_str(), "s3drive/chunks/r/aa/x");
    let read = support::block_on(a_store.get_range(
        GetRangeRequest::new(
            ObjectKey::new("s3drive/chunks/r/aa/x").unwrap(),
            ByteRange::open_ended(0),
        ),
        CancellationToken::new(),
    ))
    .unwrap();
    assert_eq!(&read.data[..], b"from a");
    let page = support::block_on(a_store.list_page(
        ListRequest::new("s3drive/chunks/"),
        CancellationToken::new(),
    ))
    .unwrap();
    let keys: Vec<&str> = page.entries.iter().map(|meta| meta.key.as_str()).collect();
    assert_eq!(keys, ["s3drive/chunks/r/aa/x"]);
    let all_a =
        support::block_on(a_store.list_page(ListRequest::new(""), CancellationToken::new()))
            .unwrap();
    assert_eq!(
        all_a.entries.len(),
        1,
        "a member listing never shows another member's keys"
    );

    // delete goes to the prefixed key; a miss stays NotFound
    support::block_on(a_store.delete(
        DeleteRequest::new(ObjectKey::new("s3drive/chunks/r/aa/x").unwrap()),
        CancellationToken::new(),
    ))
    .unwrap();
    assert!(!a.has("data/a/s3drive/chunks/r/aa/x"));
    assert!(b.has("data/b/s3drive/chunks/r/aa/x"));
    let missing = support::block_on(a_store.head(
        HeadRequest::new(ObjectKey::new("s3drive/chunks/r/aa/x").unwrap()),
        CancellationToken::new(),
    ));
    assert!(matches!(missing, Err(StorageError::NotFound { .. })));

    // the control member's control-plane keys go under its own prefix too
    let control = fleet.control_store().unwrap();
    assert_eq!(control.conditional_delete(), AdapterWrites::Confirmed);
    support::block_on(control.put(
        request(".s3drive/locks/exclusive.json", b"lock"),
        CancellationToken::new(),
    ))
    .unwrap();
    assert!(
        a.has("data/a/.s3drive/locks/exclusive.json"),
        "keys on a: {:?}",
        a.keys()
    );
    let _ = b.keys();
}

#[test]
fn reload_keeps_the_member_prefix_for_new_and_changed_members() {
    let a_spec = shared_spec("a", "data/a/");
    let b_spec = shared_spec("b", "data/b/");
    let a_inner = MemStore::new(AdapterWrites::Confirmed);
    let b_inner = MemStore::new(AdapterWrites::Confirmed);
    let fleet = Fleet::builder(
        pool("a", vec![a_spec.clone(), b_spec.clone()]),
        support::id("a"),
    )
    .member(a_spec.clone(), Arc::clone(&a_inner) as Arc<dyn ObjectStore>)
    .member(b_spec.clone(), Arc::clone(&b_inner) as Arc<dyn ObjectStore>)
    .build()
    .unwrap();
    let a_before = fleet.member(&support::id("a")).unwrap();
    assert_eq!(a_before.health(), MemberHealth::Healthy);

    // reload adds c with its own prefix and gives b a fresh adapter (weight change)
    let c_spec = shared_spec("c", "data/c/");
    let b_new_inner = MemStore::new(AdapterWrites::Confirmed);
    let c_inner = MemStore::new(AdapterWrites::Confirmed);
    let mut b_changed = b_spec.clone();
    b_changed.weight = 3;
    let next_pool = pool("a", vec![a_spec.clone(), b_changed.clone(), c_spec.clone()]);
    let doc = FleetDocument::new(
        next_pool,
        vec![
            (a_spec, Arc::clone(&a_inner) as Arc<dyn ObjectStore>),
            (b_changed, Arc::clone(&b_new_inner) as Arc<dyn ObjectStore>),
            (c_spec, Arc::clone(&c_inner) as Arc<dyn ObjectStore>),
        ],
    );
    let report = fleet.apply_reload(&doc, 10).unwrap();
    assert!(report.applied);

    let a_after = fleet.member(&support::id("a")).unwrap();
    assert!(
        Arc::ptr_eq(&a_before, &a_after),
        "an unchanged member keeps its store"
    );
    for (name, inner) in [("a", &a_inner), ("b", &b_new_inner), ("c", &c_inner)] {
        let store = fleet.member(&support::id(name)).unwrap().store().clone();
        support::block_on(store.put(
            request("probe/key", name.as_bytes()),
            CancellationToken::new(),
        ))
        .unwrap();
        let physical = format!("data/{name}/probe/key");
        assert!(
            inner.has(&physical),
            "{name}: expected {physical}, have {:?}",
            inner.keys()
        );
    }
}
