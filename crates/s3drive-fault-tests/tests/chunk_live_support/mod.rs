//! Harness for the env-gated live chunk contract (`chunk_live`).
//!
//! The chunk engine is proved against fake members by `chunk_crash` /
//! `chunk_hostile`; this harness puts real `S3Store` adapters from
//! `s3drive-provider-s3` under the same real catalog, fleet, control plane and
//! `ChunkStore`, so the contract tests (`chunk_live.rs`) talk to a real
//! S3-compatible endpoint.
//!
//! # Environment
//!
//! | variable | meaning |
//! | --- | --- |
//! | `S3DRIVE_CHUNK_LIVE_ENDPOINT` | base URL, e.g. `http://127.0.0.1:8333`. **unset = the suite skips** |
//! | `S3DRIVE_CHUNK_LIVE_REGION` | signing region, default `us-east-1` (`auto` on R2) |
//! | `S3DRIVE_CHUNK_LIVE_BUCKET` | an existing bucket the credentials may write to |
//! | `S3DRIVE_CHUNK_LIVE_KEY` | access key id |
//! | `S3DRIVE_CHUNK_LIVE_SECRET` | secret access key |
//! | `S3DRIVE_CHUNK_LIVE_PROVIDER` | label `s3`/`r2`/`b2`/`minio`/`custom` for the printed report (default `custom`) |
//! | `S3DRIVE_CHUNK_LIVE_PREFIX` | optional key prefix under which the whole run lives |
//!
//! An unset endpoint is a skip: every test prints one `skip: ...` line and
//! passes without touching the network. An endpoint that *is* set while a
//! required key/bucket/credential is missing panics, exactly like the provider
//! suite: silently skipping a half-configured run would report green for a
//! suite that never talked to the endpoint. Secrets are never printed (the env
//! struct has no secret-revealing `Debug`, only [`LiveEnv::describe`]).
//!
//! # Prefixes and the production gap this harness works around
//!
//! Every test works under `chunk-live/<run-uuid>/<test-name>/` (plus the
//! optional `S3DRIVE_CHUNK_LIVE_PREFIX`), one sub-prefix per member
//! (`.../m0/`, `.../m1/`, ...), so parallel tests and parallel runs cannot
//! collide and cleanup is one listing of the run prefix.
//!
//! Members in a pool are isolated by their `MemberSpec.prefix`. At the time of
//! writing **no production layer applies that prefix to object keys**:
//! `S3Store` has only a bucket, and `MemberSpec.prefix` is used for provenance
//! (`key_digest`, endpoint fingerprint) and uniqueness in `members` only. So
//! this harness wraps each real `S3Store` in [`PrefixedStore`], which prepends
//! the member prefix to every key and strips it from listing answers. All wire
//! behaviour (conditional PUTs, range GETs, checksums, errors) is still the
//! real adapter's; only the key namespace is rewritten. A pool in production
//! with two members that share `(endpoint, bucket)` and differ only by prefix
//! would collide today - reported as a finding, not fixed here.

#![allow(dead_code, unused_imports, clippy::unwrap_used, clippy::expect_used)]

mod world;

pub use world::LiveWorld;

use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use s3drive_core::{
    ByteRange, Checksum, ChecksumAlgorithm, Etag, ObjectKey, ReadCondition, Revision,
    WriteCondition,
};
use s3drive_provider_s3::{S3Store, S3StoreConfig};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, ConditionalWriteSupport, CopyOutcome, CopyRequest,
    CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ObjectMetadata, ObjectStore, PutOutcome, PutRequest,
    StorageError, UploadPartOutcome, UploadPartRequest,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// One mebibyte: the verified block size.
pub const MIB: usize = 1 << 20;
/// The smallest accepted chunk profile (4 MiB); live tests use it so two or
/// three chunks stay inside the 8-16 MiB traffic budget.
pub const CHUNK: usize = 4 << 20;
/// The control chain key this live harness signs with (a test constant; real
/// pools derive it from the control member's sealed secret).
pub const CHAIN_KEY: [u8; 32] = [0x42; 32];
pub const OPENED: u64 = 1_000;
pub const LIMIT: u64 = 1 << 30;

/// One uuid per process, so two runs against the same bucket stay apart.
static RUN_ID: LazyLock<String> = LazyLock::new(|| Uuid::now_v7().to_string());

fn non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn required(name: &str) -> String {
    non_empty(name).unwrap_or_else(|| {
        panic!(
            "S3DRIVE_CHUNK_LIVE_ENDPOINT is set, so this run is meant to hit a real endpoint, \
             but {name} is missing -- refusing to skip a half-configured run (see the env table \
             in tests/chunk_live_support/mod.rs)"
        )
    })
}

/// Endpoint configuration read once from the environment.
#[derive(Clone)]
pub struct LiveEnv {
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub provider: String,
    prefix: String,
    access_key: String,
    secret_key: String,
}

impl LiveEnv {
    /// `None` when no endpoint is configured (the skip line is printed);
    /// panics when the endpoint is set but the rest of the config is not.
    pub fn load() -> Option<Self> {
        let Some(endpoint) = non_empty("S3DRIVE_CHUNK_LIVE_ENDPOINT") else {
            eprintln!(
                "skip: S3DRIVE_CHUNK_LIVE_ENDPOINT is not set -- no S3-compatible endpoint \
                 configured, so nothing in the live chunk contract touched a real provider. Set \
                 S3DRIVE_CHUNK_LIVE_ENDPOINT, _BUCKET, _KEY and _SECRET (plus optional _REGION, \
                 _PROVIDER, _PREFIX) to run it for real."
            );
            return None;
        };
        let raw_prefix = non_empty("S3DRIVE_CHUNK_LIVE_PREFIX").unwrap_or_default();
        let trimmed = raw_prefix.trim_matches('/');
        let prefix = if trimmed.is_empty() {
            String::new()
        } else {
            format!("{trimmed}/")
        };
        Some(Self {
            endpoint,
            region: non_empty("S3DRIVE_CHUNK_LIVE_REGION")
                .unwrap_or_else(|| "us-east-1".to_owned()),
            bucket: required("S3DRIVE_CHUNK_LIVE_BUCKET"),
            provider: non_empty("S3DRIVE_CHUNK_LIVE_PROVIDER")
                .unwrap_or_else(|| "custom".to_owned()),
            prefix,
            access_key: required("S3DRIVE_CHUNK_LIVE_KEY"),
            secret_key: required("S3DRIVE_CHUNK_LIVE_SECRET"),
        })
    }

    /// What may be printed: never the keys.
    pub fn describe(&self) -> String {
        format!(
            "provider={} endpoint={} region={} bucket={} prefix={:?}",
            self.provider, self.endpoint, self.region, self.bucket, self.prefix
        )
    }

    /// Prefix one test owns for its whole lifetime: `<env prefix>/chunk-live/
    /// <run-uuid>/<test-name>/`.
    pub fn test_prefix(&self, test_name: &str) -> String {
        format!("{}chunk-live/{}/{test_name}/", self.prefix, RUN_ID.as_str())
    }

    /// A store for this endpoint with the chunk engine's capability profile
    /// (`If-None-Match`/`If-Match` on puts confirmed because the harness
    /// probes that before building a world; path-style like the provider
    /// suite; SHA-256 checksums; ranged reads).
    pub fn build_store(&self, conditional_delete: Option<ConditionalWriteSupport>) -> S3Store {
        let capabilities = Capabilities {
            conditional_writes: ConditionalWriteSupport::Confirmed,
            conditional_complete: ConditionalWriteSupport::Confirmed,
            multipart: true,
            checksums: vec![ChecksumAlgorithm::Sha256],
            path_style: true,
            versioning: false,
            copy: false,
            range_reads: true,
        };
        let mut builder = S3StoreConfig::new(self.bucket.clone())
            .with_region(self.region.clone())
            .with_endpoint_url(self.endpoint.clone())
            .with_force_path_style(true)
            .with_static_credentials(self.access_key.clone(), self.secret_key.clone(), None)
            .with_capabilities(capabilities)
            .with_max_concurrent_requests(4);
        if let Some(support) = conditional_delete {
            builder = builder.with_conditional_delete(support);
        }
        builder
            .build()
            .expect("build an S3Store from the S3DRIVE_CHUNK_LIVE_* environment")
    }
}

// ---------------------------------------------------------------------------
// small helpers
// ---------------------------------------------------------------------------

pub fn token() -> CancellationToken {
    CancellationToken::new()
}

pub fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(0))
}

/// Deterministic non-repeating payload (xorshift): a shifted, truncated or
/// partially zeroed body cannot pass a byte comparison by accident.
pub fn content(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed | 1;
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.push((state >> 24) as u8);
    }
    out
}

/// SHA-256 of `data` in the provider wire spelling (base64), as a `Checksum`.
pub fn sha256_checksum(data: &[u8]) -> Checksum {
    use sha2::Digest as _;
    let digest: [u8; 32] = sha2::Sha256::digest(data).into();
    Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest)
        .expect("a sha256 digest is a valid checksum")
}

/// The pool-relative physical key of a raw chunk piece.
pub fn raw_piece_key(chunk_hex: &str) -> String {
    format!("s3drive/chunks/r/{}/{chunk_hex}", &chunk_hex[..2])
}

/// The pool-relative physical key of one EC shard piece.
pub fn ec_piece_key(chunk_hex: &str, shard: u8) -> String {
    format!("s3drive/chunks/e/{}/{chunk_hex}/{shard}", &chunk_hex[..2])
}

/// Spool directory name of an upload id (`chk1:<uuid>` -> `chk1_<32 hex>`).
pub fn upload_dir_name(upload_id: &str) -> String {
    let raw = upload_id.strip_prefix("chk1:").unwrap_or(upload_id);
    let hex: String = raw.chars().filter(char::is_ascii_hexdigit).collect();
    format!("chk1_{hex}")
}

// ---------------------------------------------------------------------------
// key prefix wrapper over the real S3Store
// ---------------------------------------------------------------------------

/// A real `S3Store` seen under one member prefix: every key it is handed is
/// prefixed, every key it answers with is stripped back. See the module docs
/// for why this exists (production does not apply `MemberSpec.prefix` to keys
/// yet).
pub struct PrefixedStore {
    inner: Arc<dyn ObjectStore>,
    prefix: String,
    capabilities: Capabilities,
    conditional_delete: ConditionalWriteSupport,
}

impl PrefixedStore {
    pub fn new(inner: S3Store, prefix: String) -> Arc<Self> {
        assert!(
            prefix.is_empty() || prefix.ends_with('/'),
            "a member prefix must be normalized with a trailing slash: {prefix:?}"
        );
        let capabilities = inner.capabilities().clone();
        let conditional_delete = inner.conditional_delete();
        Arc::new(Self {
            inner: Arc::new(inner) as Arc<dyn ObjectStore>,
            prefix,
            capabilities,
            conditional_delete,
        })
    }

    fn prefixed(&self, raw: &str) -> ObjectKey {
        ObjectKey::new(format!("{}{raw}", self.prefix)).unwrap()
    }

    fn strip(&self, raw: &str) -> Option<String> {
        raw.strip_prefix(self.prefix.as_str())
            .filter(|rest| !rest.is_empty())
            .map(str::to_owned)
    }
}

impl ObjectStore for PrefixedStore {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    fn conditional_delete(&self) -> ConditionalWriteSupport {
        self.conditional_delete
    }

    fn get_range<'a>(
        &'a self,
        mut request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        request.key = self.prefixed(request.key.as_str());
        Box::pin(self.inner.get_range(request, cancel))
    }

    fn put<'a>(
        &'a self,
        mut request: PutRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        let mapped = self.prefixed(request.key.as_str());
        request.key = mapped.clone();
        Box::pin(async move {
            let mut outcome = self.inner.put(request, cancel).await?;
            let stripped = mapped
                .as_str()
                .strip_prefix(self.prefix.as_str())
                .unwrap_or(mapped.as_str())
                .to_owned();
            outcome.key = ObjectKey::new(stripped).unwrap();
            Ok(outcome)
        })
    }

    fn head<'a>(
        &'a self,
        mut request: HeadRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        request.key = self.prefixed(request.key.as_str());
        Box::pin(async move {
            let mut meta = self.inner.head(request, cancel).await?;
            if let Some(stripped) = self.strip(meta.key.as_str()) {
                meta.key = ObjectKey::new(stripped).unwrap();
            }
            Ok(meta)
        })
    }

    fn list_page<'a>(
        &'a self,
        mut request: ListRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        request.prefix = format!("{}{}", self.prefix, request.prefix);
        Box::pin(async move {
            let mut page = self.inner.list_page(request, cancel).await?;
            page.entries = page
                .entries
                .into_iter()
                .filter_map(|mut meta| {
                    meta.key = ObjectKey::new(self.strip(meta.key.as_str())?).unwrap();
                    Some(meta)
                })
                .collect();
            page.common_prefixes = page
                .common_prefixes
                .into_iter()
                .filter_map(|prefix| self.strip(&prefix))
                .collect();
            Ok(page)
        })
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        let mut request = request;
        request.key = self.prefixed(request.key.as_str());
        Box::pin(self.inner.delete(request, cancel))
    }

    fn copy<'a>(
        &'a self,
        mut request: CopyRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        request.source = self.prefixed(request.source.as_str());
        request.destination = self.prefixed(request.destination.as_str());
        let destination = request.destination.clone();
        Box::pin(async move {
            let mut outcome = self.inner.copy(request, cancel).await?;
            if let Some(stripped) = destination.as_str().strip_prefix(self.prefix.as_str()) {
                outcome.key = ObjectKey::new(stripped.to_owned()).unwrap();
            }
            Ok(outcome)
        })
    }

    fn create_multipart<'a>(
        &'a self,
        mut request: CreateMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        request.key = self.prefixed(request.key.as_str());
        Box::pin(self.inner.create_multipart(request, cancel))
    }

    fn upload_part<'a>(
        &'a self,
        mut request: UploadPartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        request.key = self.prefixed(request.key.as_str());
        Box::pin(self.inner.upload_part(request, cancel))
    }

    fn complete_multipart<'a>(
        &'a self,
        mut request: CompleteMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        request.key = self.prefixed(request.key.as_str());
        Box::pin(self.inner.complete_multipart(request, cancel))
    }

    fn abort_multipart<'a>(
        &'a self,
        mut request: AbortMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        request.key = self.prefixed(request.key.as_str());
        Box::pin(self.inner.abort_multipart(request, cancel))
    }

    fn list_parts<'a>(
        &'a self,
        mut request: ListPartsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        request.key = self.prefixed(request.key.as_str());
        Box::pin(self.inner.list_parts(request, cancel))
    }

    fn list_uploads<'a>(
        &'a self,
        mut request: ListUploadsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        request.prefix = request
            .prefix
            .map(|prefix| format!("{}{}", self.prefix, prefix));
        request.key_marker = request
            .key_marker
            .map(|marker| format!("{}{}", self.prefix, marker));
        Box::pin(async move {
            let mut outcome = self.inner.list_uploads(request, cancel).await?;
            outcome.uploads = outcome
                .uploads
                .into_iter()
                .filter_map(|mut upload| {
                    upload.key = ObjectKey::new(self.strip(upload.key.as_str())?).unwrap();
                    Some(upload)
                })
                .collect();
            outcome.common_prefixes = outcome
                .common_prefixes
                .into_iter()
                .filter_map(|prefix| self.strip(&prefix))
                .collect();
            outcome.next_key_marker = outcome
                .next_key_marker
                .and_then(|marker| self.strip(&marker).or(Some(marker)));
            Ok(outcome)
        })
    }
}

// ---------------------------------------------------------------------------
// capability probes
// ---------------------------------------------------------------------------

/// What a live capability probe concluded.
pub enum ProbeVerdict {
    /// The endpoint answered 412 PreconditionFailed when it had to.
    Confirmed,
    /// The endpoint answered, and it does not honour this header (or lacks
    /// the operation). A probe result, not a test failure.
    Unsupported { code: String, reason: String },
}

impl ProbeVerdict {
    pub fn is_confirmed(&self) -> bool {
        matches!(self, Self::Confirmed)
    }

    pub fn describe(&self) -> String {
        match self {
            Self::Confirmed => "confirmed (412 PreconditionFailed on the losing write)".to_owned(),
            Self::Unsupported { code, reason } => {
                format!("unsupported (code {code}: {reason})")
            }
        }
    }
}

/// A provider refusal that is an answer about the capability. Permission,
/// missing bucket/upload and transport/SDK errors mean the probe never got an
/// answer and must not be read as "unsupported": that would hide a broken
/// configuration.
fn provider_refusal(error: &StorageError) -> Option<String> {
    const NOT_AN_ANSWER: [&str; 10] = [
        "AccessDenied",
        "InvalidAccessKeyId",
        "SignatureDoesNotMatch",
        "403",
        "404",
        "NotFound",
        "NoSuchBucket",
        "NoSuchKey",
        "NoSuchUpload",
        "SlowDown",
    ];
    let StorageError::Provider {
        code: Some(code), ..
    } = error
    else {
        return None;
    };
    if NOT_AN_ANSWER.contains(&code.as_str()) || code.starts_with("Sdk") {
        None
    } else {
        Some(code.clone())
    }
}

/// Does `PutObject` honour `If-None-Match: *`? The chunk control plane needs
/// this for every head and manifest; the live world refuses to run without it.
pub async fn probe_conditional_put(env: &LiveEnv, run_prefix: &str) -> ProbeVerdict {
    let store = env.build_store(None);
    let token = token();
    let probe_key = key(&format!("{run_prefix}probe/cond-put.txt"));
    let mut seed = PutRequest::new(probe_key.clone(), Bytes::from_static(b"live probe seed"));
    seed.condition = WriteCondition::CreateNew;
    store
        .put(seed, token.clone())
        .await
        .expect("seed the conditional-put probe key with CreateNew");

    let mut second = PutRequest::new(probe_key.clone(), Bytes::from_static(b"second writer"));
    second.condition = WriteCondition::CreateNew;
    let verdict = match store.put(second, token.clone()).await {
        Ok(_) => ProbeVerdict::Unsupported {
            code: "ignored".to_owned(),
            reason: "endpoint answered 200 to If-None-Match:* on an existing key".to_owned(),
        },
        Err(StorageError::PreconditionFailed) => ProbeVerdict::Confirmed,
        Err(error) => match provider_refusal(&error) {
            Some(code) => ProbeVerdict::Unsupported {
                code,
                reason: error.to_string(),
            },
            None => panic!("conditional-put probe reached no verdict: {error:?}"),
        },
    };

    if let Err(error) = store.delete(DeleteRequest::new(probe_key), token).await {
        eprintln!("warning: conditional-put probe scratch key was not deleted: {error}");
    }
    verdict
}

/// Does `DeleteObject` honour `If-Match`? Safe to probe with a wrong etag: if
/// the endpoint ignores the header, only the probe's own scratch object is
/// deleted (which the probe removes anyway).
pub async fn probe_conditional_delete(env: &LiveEnv, run_prefix: &str) -> ProbeVerdict {
    let store = env.build_store(Some(ConditionalWriteSupport::Confirmed));
    let token = token();
    let key_a = key(&format!("{run_prefix}probe/del-a.txt"));
    let key_b = key(&format!("{run_prefix}probe/del-b.txt"));
    let payload_a = Bytes::from_static(b"sixteen bytes!!!");
    let payload_b = Bytes::from_static(b"thirty-seven bytes for a different etag");
    for (probe_key, payload) in [(&key_a, payload_a.clone()), (&key_b, payload_b.clone())] {
        store
            .put(PutRequest::new(probe_key.clone(), payload), token.clone())
            .await
            .expect("seed a conditional-delete probe key");
    }
    let head_b = store
        .head(HeadRequest::new(key_b.clone()), token.clone())
        .await
        .expect("head the second probe key");
    let etag_b = head_b
        .revision
        .etag
        .clone()
        .expect("the provider reports an etag for the probe key");

    let delete_a = DeleteRequest {
        key: key_a.clone(),
        condition: ReadCondition {
            if_match: Some(etag_b),
            if_none_match: None,
        },
    };
    let verdict = match store.delete(delete_a, token.clone()).await {
        Ok(()) => ProbeVerdict::Unsupported {
            code: "ignored".to_owned(),
            reason: "endpoint deleted with a foreign If-Match etag, so the guard is ignored"
                .to_owned(),
        },
        Err(StorageError::PreconditionFailed) => {
            let still_there = store
                .head(HeadRequest::new(key_a.clone()), token.clone())
                .await
                .is_ok();
            if still_there {
                ProbeVerdict::Confirmed
            } else {
                ProbeVerdict::Unsupported {
                    code: "vanished".to_owned(),
                    reason: "endpoint refused the condition but the object is gone".to_owned(),
                }
            }
        }
        Err(error) => match provider_refusal(&error) {
            Some(code) => ProbeVerdict::Unsupported {
                code,
                reason: error.to_string(),
            },
            None => panic!("conditional-delete probe reached no verdict: {error:?}"),
        },
    };

    for probe_key in [key_a, key_b] {
        let _ = store
            .delete(DeleteRequest::new(probe_key), token.clone())
            .await;
    }
    verdict
}
