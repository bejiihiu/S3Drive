//! Shared harness for the live provider suite (`provider_it`).
//!
//! The same tests run against any S3-compatible endpoint -- a local MinIO, a
//! Cloudflare R2 bucket, a Backblaze B2 bucket -- without a rebuild. The
//! endpoint and its credentials come from the environment:
//!
//! | variable | meaning |
//! | --- | --- |
//! | `S3DRIVE_IT_ENDPOINT` | base URL, e.g. `http://127.0.0.1:9000`. **unset = the suite skips** |
//! | `S3DRIVE_IT_REGION` | signing region, default `us-east-1` (`auto` on R2) |
//! | `S3DRIVE_IT_BUCKET` | an existing bucket the credentials may write to |
//! | `S3DRIVE_IT_KEY` | access key id |
//! | `S3DRIVE_IT_SECRET` | secret access key |
//! | `S3DRIVE_IT_PROVIDER` | free-form label for the printed report (`minio`, `r2`, `b2`) |
//!
//! An unset endpoint is a skip and every test stays green with a line saying
//! nothing was verified -- that is the normal state of a box without an
//! endpoint. An endpoint that *is* set while a required key/bucket/credential
//! is missing is a configuration error and panics: silently skipping a
//! half-configured run would report green for a suite that never touched the
//! network.
//!
//! Every test works under its own `it/<run-uuid>/<test-name>/` prefix, so
//! runs are isolated from each other and from anything else in the bucket,
//! and parallel tests cannot collide. Cleanup is best effort at the end of
//! each test; a leftover is harmless and still under that prefix.

// dead_code: each scenario binary uses a different slice of this harness.
// unused_imports: the `pub use` prelude below is deliberately wider than any
// one binary needs, so a scenario file can start with `use support::*;`.
#![allow(dead_code, unused_imports)]

pub mod federation;

use std::sync::LazyLock;
use std::sync::{Condvar, Mutex};

use s3drive_provider_s3::{S3Store, S3StoreConfig};
use sha2::Digest as _;
use uuid::Uuid;

// Re-exported so every scenario file can start with a single `use support::*;`
// instead of repeating (and drifting) a twenty-line import list.
pub use bytes::Bytes;
pub use s3drive_core::{
    ByteRange, Checksum, ChecksumAlgorithm, CompletedPart, ObjectKey, PartNumber, ReadCondition,
    WriteCondition,
};
pub use s3drive_storage::{
    AbortMultipartRequest, Capabilities, CompleteMultipartRequest, ConditionalWriteSupport,
    CopyRequest, CreateMultipartRequest, DeleteRequest, GetRangeRequest, HeadRequest,
    ListPartsRequest, ListRequest, ListUploadsOutcome, ListUploadsRequest, ObjectStore, PutRequest,
    StorageError, UploadPartRequest,
};
pub use tokio_util::sync::CancellationToken;

/// Start of every key this run writes. One uuid per process, one directory
/// per test on top of it.
static RUN_ID: LazyLock<String> = LazyLock::new(|| Uuid::now_v7().to_string());

/// How many tests may be in flight at once.
///
/// `cargo test` starts one thread per core, so a fifteen-test suite is fifteen
/// simultaneous writers. A single-node endpoint (every local MinIO and most CI
/// fixtures) answers `SlowDown: Too many simultaneous request count` long
/// before that, and a suite that fails on its own parallel load is measuring
/// the endpoint's thread budget, not the contract. Tests keep their own
/// prefixes, so raising this against a cloud bucket is safe:
/// `S3DRIVE_IT_CONCURRENCY=8`.
fn concurrency_limit() -> usize {
    non_empty("S3DRIVE_IT_CONCURRENCY")
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|limit| *limit > 0)
        .unwrap_or(1)
}

struct Gate {
    free: Mutex<usize>,
    released: Condvar,
}

static GATE: LazyLock<Gate> = LazyLock::new(|| Gate {
    free: Mutex::new(concurrency_limit()),
    released: Condvar::new(),
});

/// One slot of [`GATE`], released when the test ends -- including when it
/// panics, which is what keeps a failing test from wedging the run.
pub struct GateSlot;

impl GateSlot {
    fn acquire() -> Self {
        let mut free = GATE
            .free
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while *free == 0 {
            free = GATE
                .released
                .wait(free)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        *free -= 1;
        Self
    }
}

impl Drop for GateSlot {
    fn drop(&mut self) {
        let mut free = GATE
            .free
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *free += 1;
        GATE.released.notify_one();
    }
}

fn non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

fn required(name: &str) -> String {
    non_empty(name).unwrap_or_else(|| {
        panic!(
            "S3DRIVE_IT_ENDPOINT is set, so this run is meant to hit a real endpoint, \
             but {name} is missing -- refusing to skip a half-configured run \
             (see docs/testing-providers.md)"
        )
    })
}

/// Endpoint configuration read once from the environment.
#[derive(Debug, Clone)]
pub struct ProviderEnv {
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
    pub provider: String,
}

impl ProviderEnv {
    /// `None` when no endpoint is configured (the caller prints and returns);
    /// panics when the endpoint is there but the rest of the config is not.
    pub fn load() -> Option<Self> {
        let Some(endpoint) = non_empty("S3DRIVE_IT_ENDPOINT") else {
            println!(
                "SKIP provider_it: S3DRIVE_IT_ENDPOINT is not set -- no S3-compatible endpoint \
                 configured, so nothing in this suite touched a real provider. Set the six \
                 S3DRIVE_IT_* variables (docs/testing-providers.md) to run it for real."
            );
            return None;
        };
        Some(Self {
            endpoint,
            region: non_empty("S3DRIVE_IT_REGION").unwrap_or_else(|| "us-east-1".to_owned()),
            bucket: required("S3DRIVE_IT_BUCKET"),
            access_key: required("S3DRIVE_IT_KEY"),
            secret_key: required("S3DRIVE_IT_SECRET"),
            provider: non_empty("S3DRIVE_IT_PROVIDER").unwrap_or_else(|| "unknown".to_owned()),
        })
    }

    /// A store for this endpoint with the given conditional-write profile.
    ///
    /// The rest of the profile is what the adapters rely on: multipart, copy,
    /// ranged reads and SHA256 checksums. Path-style addressing is forced
    /// because that is the one style MinIO, B2 and Wasabi document and R2
    /// accepts; a stock MinIO endpoint answers nothing but path-style.
    pub fn store(&self, conditional: ConditionalWriteSupport) -> S3Store {
        let capabilities = Capabilities {
            conditional_writes: conditional,
            // probed together with the put gate: the live suite fails a
            // complete that ignores its condition, which is the whole point
            conditional_complete: conditional,
            multipart: true,
            checksums: vec![ChecksumAlgorithm::Sha256],
            path_style: true,
            versioning: false,
            copy: true,
            range_reads: true,
        };
        S3StoreConfig::new(self.bucket.clone())
            .with_region(self.region.clone())
            .with_endpoint_url(self.endpoint.clone())
            .with_force_path_style(true)
            .with_static_credentials(self.access_key.clone(), self.secret_key.clone(), None)
            .with_capabilities(capabilities)
            .with_max_concurrent_requests(2)
            .build()
            .expect("build a store from the S3DRIVE_IT_* environment")
    }
}

/// One test's view of the endpoint: a store that is told conditional writes
/// are confirmed (the profile a probe would have produced), a cancellation
/// token to hang requests on, and the scratch prefix this test owns.
pub struct It {
    pub env: ProviderEnv,
    pub store: S3Store,
    pub token: CancellationToken,
    prefix: String,
    /// Held for the test's lifetime so the endpoint never sees the whole
    /// suite at once; released on drop, panic included.
    _slot: GateSlot,
}

impl It {
    /// `None` when the suite is skipping; panics on a broken config.
    pub fn new(test_name: &str) -> Option<Self> {
        let env = ProviderEnv::load()?;
        let slot = GateSlot::acquire();
        let prefix = format!("it/{}/{test_name}", *RUN_ID);
        Some(Self {
            store: env.store(ConditionalWriteSupport::Confirmed),
            token: CancellationToken::new(),
            env,
            prefix,
            _slot: slot,
        })
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// A key inside this test's scratch prefix.
    pub fn key(&self, name: &str) -> ObjectKey {
        ObjectKey::new(format!("{}/{name}", self.prefix))
            .expect("scratch key is a valid object key")
    }

    /// Drop every object and abort every in-progress upload under the
    /// scratch prefix. Failures are printed and swallowed: a leftover under
    /// a unique prefix cannot disturb another run.
    pub async fn cleanup(&self) {
        let mut continuation: Option<String> = None;
        loop {
            let request = ListRequest {
                prefix: self.prefix.clone(),
                delimiter: None,
                max_keys: 1000,
                continuation_token: continuation.clone(),
            };
            let page = match self.store.list_page(request, self.token.clone()).await {
                Ok(page) => page,
                Err(err) => {
                    println!(
                        "cleanup: listing {}/ failed ({err}); leftovers stay there and are harmless",
                        self.prefix
                    );
                    return;
                }
            };
            for entry in &page.entries {
                let _ = self
                    .store
                    .delete(DeleteRequest::new(entry.key.clone()), self.token.clone())
                    .await;
            }
            match page.next_continuation_token {
                Some(next) if page.is_truncated => continuation = Some(next),
                _ => break,
            }
        }

        let request = ListUploadsRequest {
            prefix: Some(self.prefix.clone()),
            ..ListUploadsRequest::default()
        };
        if let Ok(uploads) = self.store.list_uploads(request, self.token.clone()).await {
            for upload in uploads.uploads {
                let _ = self
                    .store
                    .abort_multipart(
                        AbortMultipartRequest {
                            key: upload.key,
                            upload_id: upload.upload_id,
                        },
                        self.token.clone(),
                    )
                    .await;
            }
        }
    }
}

/// What a capability probe concluded about one conditional operation.
#[derive(Debug, Clone)]
pub enum Probe {
    /// The endpoint answered `412 PreconditionFailed`, so the header is
    /// honoured and the profile may claim it.
    Confirmed,
    /// The endpoint does not honour the header (ignored, rejected, or not
    /// implemented). Expected on B2 and Wasabi; a probe result, not a
    /// failure. The scenarios that depend on it print SKIP and return.
    Unsupported { code: String, reason: String },
}

impl Probe {
    pub fn is_confirmed(&self) -> bool {
        matches!(self, Self::Confirmed)
    }

    pub fn describe(&self) -> String {
        match self {
            Self::Confirmed => "confirmed (412 on the losing conditional write)".to_owned(),
            Self::Unsupported { code, reason } => {
                format!("unsupported (code {code}: {reason})")
            }
        }
    }
}

/// Turn a probe's failure into a verdict. A provider *code* means the
/// endpoint answered and refused the header (B2's `501 NotImplemented`, a
/// `MethodNotAllowed`, ...), which is a legitimate "unsupported". Anything
/// else -- transport, credentials, not-found -- means the probe never got an
/// answer, and skipping on that would hide a broken configuration.
fn probe_verdict(err: StorageError) -> Probe {
    match err {
        StorageError::Provider { code, message } => Probe::Unsupported {
            code: code.unwrap_or_else(|| "none".to_owned()),
            reason: message,
        },
        other => panic!(
            "conditional-write probe reached no verdict: the endpoint neither honoured nor \
             refused the header, it failed with {other:?}"
        ),
    }
}

/// Does `PutObject` honour `If-None-Match: *`?
pub async fn probe_conditional_put(it: &It) -> Probe {
    let key = it.key("probe/put.txt");
    it.store
        .put(
            PutRequest::new(key.clone(), Bytes::from_static(b"seed")),
            it.token.clone(),
        )
        .await
        .expect("seed the probe key with an unconditional put");

    let mut create = PutRequest::new(key.clone(), Bytes::from_static(b"second"));
    create.condition = WriteCondition::CreateNew;
    let verdict = match it.store.put(create, it.token.clone()).await {
        Ok(_) => Probe::Unsupported {
            code: "none".to_owned(),
            reason: "endpoint answered 200 to `If-None-Match: *` on an existing key, \
                     so the header is ignored"
                .to_owned(),
        },
        Err(StorageError::PreconditionFailed) => Probe::Confirmed,
        Err(err) => probe_verdict(err),
    };

    let _ = it
        .store
        .delete(DeleteRequest::new(key), it.token.clone())
        .await;
    verdict
}

/// Does `CompleteMultipartUpload` honour `If-None-Match: *`?
///
/// AWS and R2 yes; MinIO's compatibility table leaves complete undocumented
/// (only create is listed), B2 and Wasabi say nothing at all -- so this is
/// probed separately from the put case instead of being assumed.
pub async fn probe_conditional_complete(it: &It) -> Probe {
    let key = it.key("probe/complete.bin");
    it.store
        .put(
            PutRequest::new(key.clone(), Bytes::from_static(b"existing")),
            it.token.clone(),
        )
        .await
        .expect("seed the multipart probe key");

    let created = it
        .store
        .create_multipart(CreateMultipartRequest::new(key.clone()), it.token.clone())
        .await
        .expect("create the probe upload");
    let upload_id = created.upload_id.clone();
    let part = it
        .store
        .upload_part(
            UploadPartRequest::new(
                key.clone(),
                upload_id.clone(),
                PartNumber::new(1).expect("part 1 is a valid part number"),
                Bytes::from_static(b"tail"),
            ),
            it.token.clone(),
        )
        .await
        .expect("upload the probe part");

    let mut complete = CompleteMultipartRequest::new(
        key.clone(),
        upload_id.clone(),
        vec![CompletedPart::new(
            PartNumber::new(1).expect("part 1 is a valid part number"),
            part.etag,
        )],
    );
    complete.condition = WriteCondition::CreateNew;
    let verdict = match it
        .store
        .complete_multipart(complete, it.token.clone())
        .await
    {
        Ok(_) => Probe::Unsupported {
            code: "none".to_owned(),
            reason: "endpoint answered 200 to a conditional CompleteMultipartUpload over an \
                     existing key, so the header is ignored"
                .to_owned(),
        },
        Err(StorageError::PreconditionFailed) => Probe::Confirmed,
        Err(err) => probe_verdict(err),
    };

    // the upload may survive a refused complete (AWS leaves it in place, R2
    // aborts it), so clear it either way -- the abort failing is expected.
    let _ = it
        .store
        .abort_multipart(
            AbortMultipartRequest {
                key: key.clone(),
                upload_id,
            },
            it.token.clone(),
        )
        .await;
    let _ = it
        .store
        .delete(DeleteRequest::new(key), it.token.clone())
        .await;
    verdict
}

/// Deterministic, non-repeating payload: an xorshift stream so a shifted or
/// partially-zeroed body cannot pass a byte comparison.
pub fn payload(len: usize, seed: u64) -> Bytes {
    let mut state = seed | 1;
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.push((state >> 24) as u8);
    }
    Bytes::from(out)
}

pub fn sha256_hex(data: &[u8]) -> String {
    sha2::Sha256::digest(data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// The same digest in the spelling a provider checksum travels in: base64. Hex is for
/// the assertions that compare digests as text; anything that goes into a `Checksum`,
/// a request or a header is spelled this way.
pub fn sha256_wire(data: &[u8]) -> String {
    s3drive_core::Checksum::from_digest(
        s3drive_core::ChecksumAlgorithm::Sha256,
        &sha2::Sha256::digest(data),
    )
    .expect("a sha256 digest is a checksum")
    .value()
    .to_owned()
}
