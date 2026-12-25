# S3 provider research: aws-sdk-s3 and provider differences

Scope for this document: one bucket holds file objects directly. A file is
written from local staging as a single `PutObject` or as a multipart upload,
and read back with ranged `GetObject`. Conditional writes (`If-Match` /
`If-None-Match` against the current object ETag) are used only as optimistic
concurrency protection so that one client does not silently overwrite a
newer file version written by another client.

Chunk-based storage and federation layers are deferred and no API is being
designed for them in this wave.

Every signature and version below was taken from the cited documentation or
from the crates.io registry API on 2026-12-17. Statements that could not be
confirmed in official documentation are listed under "Unconfirmed" and must
not be relied on by the adapter until probed against a real endpoint.

## 1. Versions (latest stable, verified against crates.io)

Source for every row: `GET https://crates.io/api/v1/crates/<name>`, fields
`max_stable_version`, `updated_at`, and the newest version's `rust_version`
and `edition`.

| Crate | Latest stable | Published (UTC) | MSRV (`rust_version`) | Crate edition |
| --- | --- | --- | --- | --- |
| `aws-sdk-s3` | 1.166.0 | 2026-12-14T20:47:43Z | 1.94.1 | 2021 |
| `aws-config` | 1.15.0 | 2026-12-14T20:15:18Z | 1.94.1 | 2021 |
| `aws-credential-types` | 1.4.0 | 2026-12-14T20:12:46Z | 1.94.1 | 2021 |
| `aws-smithy-runtime` | 1.17.1 | 2026-12-11T19:42:54Z | 1.94.1 | 2021 |
| `aws-smithy-types` | 1.10.0 | 2026-12-08T03:31:10Z | 1.94.1 | 2021 |
| `aws-s3-transfer` | 1.0.0 | 2026-11-18T16:04:26Z | 1.96.0 | 2021 |
| `aws-sdk-s3-transfer-manager` | 0.4.0 | 2026-11-06T03:08:21Z | 1.94.1 | 2021 |
| `opendal` | 0.60.0 | 2026-12-08T06:54:04Z | 1.95 | 2024 |
| `rust-s3` | 0.39.0 | 2026-12-01T13:58:47Z | (not declared) | 2024 |

Notes:

- Beta/pre-release crates are not used. `aws-s3-transfer` 1.0.0 is stable by
  crates.io classification but raises the effective MSRV of the whole graph
  to 1.96.0, above `aws-sdk-s3`'s 1.94.1. The local toolchain used for this
  research is rustc 1.100.0, so both build locally; a pinned older toolchain
  in CI would break with `aws-s3-transfer`. Treat that as a cost, see section 7.
- `aws-sdk-s3` 1.166.0 is an edition-2021 crate with MSRV 1.94.1. An
  edition-2024 consumer crate can depend on edition-2021 crates; the binding
  constraint is the MSRV, not the dependency's edition.
- Recent minor changes (GitHub release notes for `awslabs/aws-sdk-rust`):
  - 1.166.0 (2026-12-14): "Update the GetPart API reference, that objects in
    Archive Access tier or Deep Archive Access tier of the Intelligent
    Tiering storage class specifically are not supported."
  - 1.163.0 (2026-11-29): "Added S3 API GetPart allowing users to retrieve
    individual parts of in-progress and complete multipart uploads."
  - `BehaviorVersion` documentation notes a January 12th, 2026 behavior
    version that "enables retries by default for AWS SDK clients" and
    "updates retry behavior per the Retry Behavior 2.1 spec". Pin an explicit
    `BehaviorVersion` instead of inheriting whatever `latest` resolves to at
    build time, so a future SDK minor cannot silently change retry semantics.

### Alternatives considered (crates.io, same check date)

| Crate | Downloads (crates.io, approx.) | Relation to the task |
| --- | --- | --- |
| `aws-sdk-s3` 1.166.0 | 128,278,449 | AWS-generated client; typed builders, paginator, conditional-write headers and checksum headers verified in sections 3–4 below. Primary candidate. |
| `opendal` 0.60.0 | 23,283,482 | General storage abstraction ("One Layer, All Storage"). Whether its S3 service exposes `If-Match` on put and conditional complete was **not** verified in this research; using it would add an abstraction layer whose conditional-write support still has to be probed. **Unconfirmed** for this use case. |
| `rust-s3` 0.39.0 | 12,337,794 | Hand-written S3 client. Its conditional-write headers, error taxonomy and paginator were **not** verified in this research. **Unconfirmed** for this use case. |

Decision input for the next wave: build the provider adapter on
`aws-sdk-s3` directly. It is the only candidate whose conditional-write,
multipart and paginator surfaces are confirmed below. Replacing it later
behind the adapter's own trait remains possible.

## 2. Client configuration

All signatures in this section are from the `aws-sdk-s3` 1.166.0
`config::Builder` documentation (docs.rs). Verbatim:

```rust
pub fn force_path_style(mut self, force_path_style: impl Into<bool>) -> Self
pub fn endpoint_url(mut self, endpoint_url: impl Into<String>) -> Self
pub fn region(mut self, region: impl Into<Option<Region>>) -> Self
pub fn credentials_provider(
    mut self,
    credentials_provider: impl ProvideCredentials + 'static,
) -> Self
pub fn http_client(self, http_client: impl HttpClient + 'static) -> Self
pub fn retry_config(self, retry_config: RetryConfig) -> Self
pub fn timeout_config(self, timeout_config: TimeoutConfig) -> Self
pub fn request_checksum_calculation(
    self,
    request_checksum_calculation: RequestChecksumCalculation,
) -> Self
pub fn response_checksum_validation(
    self,
    response_checksum_validation: ResponseChecksumValidation,
) -> Self
pub fn behavior_version(self, behavior_version: BehaviorVersion) -> Self
pub fn interceptor(self, interceptor: impl Intercept + 'static) -> Self
pub fn push_interceptor(&mut self, interceptor: SharedInterceptor)
```

Context7 source (aws-sdk-rust `sdk/s3/src/config.rs`) confirms the same
methods and their doc comments, e.g.:

> "Forces this client to use path-style addressing for buckets."
> (`pub fn force_path_style(mut self, force_path_style: impl Into<bool>) -> Self`)

Endpoint resolution with a custom endpoint falls back to path-style for
bucket names that are not valid as virtual-hosted subdomains. The endpoint
ruleset test in the SDK source shows bucket `99_ab` at a custom endpoint
resolving to `http://…/99_ab` (bucket in the path), not as a subdomain.

Client construction (docs.rs `aws_sdk_s3::client::Client`, 1.166.0):

```rust
let config = aws_config::load_from_env().await;
let client = aws_sdk_s3::Client::new(&config);
```

> "Note: Client construction is expensive due to connection thread pool
> initialization, and should be done once at application start-up."

Each operation is a method on `Client` returning a fluent builder whose
`send()` is invoked to dispatch, and the underlying HTTP request "can be
modified with the `customize_operation` function on the fluent builder".

### HTTP transport / middleware

- The default feature set of `aws-sdk-s3` 1.166.0 (crates.io version
  metadata) is `["sigv4a", "http-1x", "default-https-client", "rt-tokio"]`.
- `aws-smithy-http-client` documents its default client as "Enable default
  HTTP client implementation (based on hyper 1.x)" with an `rt-tokio`
  feature. An older docs.rs source comment says "Default HTTP and TLS
  connectors that use hyper 0.14.x and rustls" for the legacy
  `hyper_014` module, which is feature-gated (`hyper-014`: "Deprecated"
  per the same crate docs). With defaults on 1.166.0 the `http-1x` stack
  is selected, not `http-02x`/`hyper-014`.
- Custom transport is injected through `http_client(impl HttpClient +
  'static)` on the config builder; request middleware is injected through
  `interceptor` / `push_interceptor` (`impl Intercept + 'static`) or
  per-operation via `customize_operation`.

**Unconfirmed:** the exact hyper minor version bound transitively by
`aws-smithy-runtime` 1.17.1 was not pinned down in this research. It does
not matter for the adapter if transport is only customized through
`http_client`/`Intercept`, but "we run hyper 1.x" must not be stated as a
guaranteed version pin until the lockfile is inspected.

### Credentials

`credentials_provider` accepts any `ProvideCredentials + 'static`.
Context7 (aws-credential-types source) confirms `Credentials` itself
implements `ProvideCredentials` and provides:

```rust
/// Creates `Credentials` from hardcoded access key, secret key, and session token.
pub fn from_keys(access_key_id: &str, secret_key: &str, session_token: Option<&str>) -> Credentials
```

(feature `hardcoded-credentials`; the doc comment warns it is NOT secure to
hardcode credentials and to prefer SDK credential providers). For S3Drive the
adapter must accept a provider built from the OS credential store at startup
and must not log the secret; the exact `ProvideCredentials` plumbing is an
adapter-wave task, not a research blocker.

## 3. Core object operations (single bucket = file objects)

Signatures below are verbatim from the `aws-sdk-s3` 1.166.0 fluent builders
on docs.rs (`operation/<op>/builders/struct.<Op>FluentBuilder.html`).

### 3.1 Read / write one file object

```rust
// GetObject
pub fn range(self, input: impl Into<String>) -> Self
    // "Downloads the specified byte range of an object."
pub fn part_number(self, input: i32) -> Self
    // "Part number of the object being read. This is a positive integer
    //  between 1 and 10,000. Effectively performs a 'ranged' GET…"
pub fn version_id(self, input: impl Into<String>) -> Self
pub fn if_match(self, input: impl Into<String>) -> Self
pub fn if_none_match(self, input: impl Into<String>) -> Self

// PutObject
pub fn body(self, input: ByteStream) -> Self
pub fn content_length(self, input: i64) -> Self
pub fn if_match(self, input: impl Into<String>) -> Self
pub fn if_none_match(self, input: impl Into<String>) -> Self
pub fn checksum_sha256(self, input: impl Into<String>) -> Self
pub fn checksum_crc32(self, input: impl Into<String>) -> Self
pub fn checksum_md5(self, input: impl Into<String>) -> Self
```

`GetObjectOutput` exposes `pub body: aws_smithy_types::byte_stream::ByteStream`
(streaming), plus `content_length`, `content_range`, `e_tag` and
`version_id` fields. There is no whole-object download function in the base
client; ranged reads are expressed with `range("bytes=<start>-<end>")` on
`GetObject`, matching the core read path: staging file / block cache miss →
one ranged GET per needed range.

### 3.2 Metadata, listing, delete, copy

```rust
// HeadObject: same conditional inputs as GetObject
pub fn if_match(self, input: impl Into<String>) -> Self
    // "Return the object only if its entity tag (ETag) is the same as the
    //  one specified; otherwise, return a 412 (precondition failed) error."
pub fn if_none_match(self, input: impl Into<String>) -> Self
pub fn version_id(self, input: impl Into<String>) -> Self

// ListObjectsV2
pub fn prefix(self, input: impl Into<String>) -> Self
pub fn delimiter(self, input: impl Into<String>) -> Self
pub fn max_keys(self, input: i32) -> Self
    // "By default, the action returns up to 1,000 key names."
pub fn continuation_token(self, input: impl Into<String>) -> Self
    // "ContinuationToken is obfuscated and is not a real key."
pub fn start_after(self, input: impl Into<String>) -> Self
pub fn into_paginator(self) -> ListObjectsV2Paginator
    // "Paginators are used by calling send().await which returns a
    //  PaginationStream."

// DeleteObject / DeleteObjects
pub fn if_match(self, input: impl Into<String>) -> Self   // DeleteObject
pub fn delete(self, input: Delete) -> Self               // DeleteObjects
    // Delete::builder().objects(ObjectIdentifier).quiet(bool).build()
    // Per-key failures come back in DeleteObjectsOutput::errors(),
    // not as operation errors.

// CopyObject
pub fn copy_source(self, input: impl Into<String>) -> Self
    // "Specifies the source object for the copy operation. The source
    //  object can be up to 5 GB…"
pub fn if_match(self, input: impl Into<String>) -> Self
pub fn if_none_match(self, input: impl Into<String>) -> Self
pub fn metadata_directive(self, input: MetadataDirective) -> Self
```

Paginator behavior (SDK source, `list_objects_v2/paginator.rs`, via
Context7): the loop reads `next_continuation_token` from each response,
stops when the token is empty/absent, stops when the service repeats the
same token (`stop_on_duplicate_token`, to avoid infinite loops), feeds the
token back via `input.continuation_token`, and terminates on error instead
of spinning. The adapter should use `into_paginator()` and must not
hand-roll token loops without the duplicate/empty-token guards.

### 3.3 Multipart lifecycle

```rust
// CreateMultipartUpload
pub fn bucket(self, input: impl Into<String>) -> Self
pub fn key(self, input: impl Into<String>) -> Self
pub fn checksum_algorithm(self, input: ChecksumAlgorithm) -> Self
// NOTE: the 1.166.0 CreateMultipartUploadFluentBuilder has NO
// if_match / if_none_match methods (verified by enumerating every
// pub fn in the builder page). Conditional creation for multipart files
// must therefore be set on CompleteMultipartUpload, see section 5.

// UploadPart
pub fn part_number(self, input: i32) -> Self   // 1..=10,000
pub fn body(self, input: ByteStream) -> Self
pub fn upload_id(self, input: impl Into<String>) -> Self
pub fn checksum_sha256(self, input: impl Into<String>) -> Self

// CompleteMultipartUpload
pub fn multipart_upload(self, input: CompletedMultipartUpload) -> Self
pub fn upload_id(self, input: impl Into<String>) -> Self
pub fn if_match(self, input: impl Into<String>) -> Self
pub fn if_none_match(self, input: impl Into<String>) -> Self
pub fn checksum_sha256(self, input: impl Into<String>) -> Self

// AbortMultipartUpload: bucket, key, upload_id
// ListParts: part_number_marker(impl Into<String>), max_parts(i32), upload_id
// ListMultipartUploads: key_marker, upload_id_marker, max_uploads(i32)
//   "Sets the maximum number of multipart uploads, from 1 to 1,000…"
```

AWS multipart limits (official, `AmazonS3/latest/userguide/qfacts.html`,
verbatim table):

| Item | Specification |
| --- | --- |
| Maximum object size | 48.8 TiB |
| Maximum number of parts per upload | 10,000 |
| Part numbers | 1 to 10,000 (inclusive) |
| Part size | 5 MiB to 5 GiB. There is no minimum size limit on the last part of your multipart upload. |
| Maximum number of parts returned for a list parts request | 1000 |
| Maximum number of multipart uploads returned in a list multipart uploads request | 1000 |

The same page states: "when your object size reaches 100 MB, you should
consider using multipart uploads instead of uploading the object in a
single operation." The single-operation ceiling documented in the AWS
checksum guide is: "You can send a `PUT` request to upload an object of up
to 5 GB in a single operation." Staging files below the multipart
threshold go through one conditional `PutObject`; larger files go through
create → upload parts (bounded concurrency, section 8) → conditional complete.

## 4. Errors: typed variants vs `Unhandled` + code

Verified by enumerating the docs.rs enum pages for 1.166.0. Operation
errors are returned as `SdkError<<Op>Error>` from `send().await`.

| Operation error enum | Typed variants besides `Unhandled` |
| --- | --- |
| `GetObjectError` | `InvalidObjectState`, `NoSuchKey` |
| `HeadObjectError` | `NotFound` (helper: `is_not_found()`) |
| `PutObjectError` | `EncryptionTypeMismatch`, `InvalidRequest`, `InvalidWriteOffset`, `TooManyParts` |
| `CopyObjectError` | `ObjectNotInActiveTierError` |
| `ListObjectsV2Error` | `NoSuchBucket` |
| `AbortMultipartUploadError` | `NoSuchUpload` |
| `UploadPartError` | — (only `Unhandled`) |
| `CreateMultipartUploadError` | — (only `Unhandled`) |
| `CompleteMultipartUploadError` | — (only `Unhandled`) |
| `DeleteObjectError` / `DeleteObjectsError` / `ListPartsError` / `ListMultipartUploadsError` | — (only `Unhandled`) |

Critical consequence for conditional writes: **`PreconditionFailed` (412)
and `ConditionalRequestConflict` (409) are not typed variants of any of
these enums.** The generated `Unhandled` variant's deprecation note,
verbatim on every enum page:

> "Matching `Unhandled` directly is not forwards compatible. Instead,
> match using a variable wildcard pattern and check `.code()`:
> `err if err.code() == Some(\"SpecificExceptionCode\") => { /* handle the error */ }`
> See `ProvideErrorMetadata` for what information is available for the error."

So the adapter must classify 412/409 (and `InvalidPart`, `NoSuchUpload` on
operations where they are untyped, `BadDigest`, HTTP status) via
`SdkError` code/metadata (`err.code()`, `ProvideErrorMetadata`), not via
variant matching. The same applies to `InvalidPart`: it does not appear as
a typed variant of `UploadPartError` or `CompleteMultipartUploadError` in
1.166.0; it can only arrive as an `Unhandled` code. Any adapter error enum
that maps these must be built on the error code string/status, with the
typed variants (`NoSuchKey`, `NotFound`+`is_not_found()`, `NoSuchUpload` on
abort, …) as shortcuts where they exist.

`SdkError` wrapping still has to be handled by the adapter: construction
failures (missing required builder fields, e.g. `Delete` without
`objects`), timeouts and dispatch failures surface as `SdkError` kinds
outside the operation enum. **Unconfirmed:** the exact `SdkError` kind
list for 1.166.0 was not enumerated in this research; the adapter wave must
pin it from `aws-smithy-runtime-api` 1.23.0 docs before writing match arms.

## 5. Conditional writes as file-level optimistic concurrency

AWS documentation (`AmazonS3/latest/userguide/conditional-writes.html`,
current at check date), verbatim key sentences:

> "To use conditional writes, you must use AWS Signature Version 4 to sign
> the request."
> "The `If-None-Match` header prevents overwrites of existing data by
> validating that there's not an object with the same key name already in
> your bucket."
> "If there's an existing object, the write operation fails, resulting in
> a `412 Precondition Failed` response."
> "You can also receive a `409 Conflict` response in the case of concurrent
> requests if a delete request to an object succeeds before a conditional
> write operation on that object completes. When using conditional writes
> with `PutObject`, uploads may be retried after receiving a `409 Conflict`
> error. When using `CompleteMultipartUpload`, the entire multipart upload
> must be re-initiated with `CreateMultipartUpload` to upload the object
> again after receiving a `409 Conflict` error."
> "If-Match … If the ETag doesn't match, the operation fails with a
> `412 Precondition Failed` response."
> "You will receive a `404 Not Found` response if a concurrent delete
> request to an object succeeds before a conditional write operation on
> that object completes… You should reupload the object when you receive
> a `404 Not Found` response."

Builder docs say the same per operation, e.g. `PutObjectFluentBuilder`:

> `if_none_match`: "Uploads the object only if the object key name does
> not already exist in the bucket specified. Otherwise, Amazon S3 returns
> a `412 Precondition Failed` error. … If a conflicting operation occurs
> during the upload S3 returns a `409 ConditionalRequestConflict`
> response. On a 409 failure you should retry the upload. Expects the
> '*' (asterisk) character."

> `if_match` on `CompleteMultipartUpload`: "Uploads the object only if the
> ETag … value provided during the WRITE operation matches the ETag of the
> object in S3. If the ETag values do not match, the operation returns a
> `412 Precondition Failed` error. … On a 409 failure you should fetch the
> object's ETag, re-initiate the multipart upload with
> `CreateMultipartUpload`, and re-upload each part."

Adapter semantics that follow (single file object, no other layers):

- Create-new-file: `if_none_match("*")` on `PutObject`, or on
  `CompleteMultipartUpload` for multipart files. Never on
  `CreateMultipartUpload` alone (AWS-documented APIs for `If-None-Match`
  are exactly `PutObject`, `CompleteMultipartUpload`, `CopyObject`).
- Overwrite-known-version: capture ETag from `HeadObject`/`GetObject` at
  open time, send it as `if_match(etag)` at commit. A 412 means another
  client changed the file: keep the local staging intact and surface a
  conflict; do not retry the same write blindly.
- 409 `ConditionalRequestConflict`: retryable for `PutObject` (bounded,
  section 8); for multipart it requires a fresh `CreateMultipartUpload` and
  re-upload of all parts — the adapter must treat this as a new upload
  attempt with its own attempt budget, not as a part retry.
- Permissions (AWS docs): `If-None-Match` requires `s3:PutObject`;
  `If-Match` requires `s3:PutObject` **and** `s3:GetObject`.

`CopyObject`'s `if_match`/`if_none_match` condition on the *destination*
key per the same AWS page (listed APIs), with source conditions under
separate headers on the builder; destination-condition semantics for
providers differ, see section 9.

## 6. Checksums and ETag facts

`ChecksumAlgorithm` in `aws_sdk_s3::types` 1.166.0, variants verbatim:
`Crc32`, `Crc32C`, `Crc64Nvme`, `Md5`, `Sha1`, `Sha256`, `Sha512`,
`Unknown`, `Xxhash3`, `Xxhash64`, `Xxhash128`.

There is **no Blake3 variant** and no `checksum_blake3` builder method on
`PutObject`/`UploadPart`/`CompleteMultipartUpload` (builder method lists
were enumerated; only crc32/crc32c/crc64nvme/sha1/sha256/sha512/md5/xxhash*
appear). BLAKE3 can still be used internally (e.g. cache integrity), but
it cannot be sent to S3 as a native checksum with this SDK.

AWS checksum documentation (current), verbatim:

> "The `CRC64NVME` checksum algorithm is the default checksum algorithm
> used for checksum calculations."
> "When an object is uploaded as a multipart upload, the entity tag (ETag)
> for the object is not an MD5 digest of the entire object. Instead,
> Amazon S3 concatenates the bytes for the MD5 digests together and then
> calculates the MD5 digest of these concatenated values. During the final
> ETag creation step, Amazon S3 adds a dash with the total number of parts
> to the end."
> "If an object is created by either the multipart upload process or the
> `UploadPartCopy` operation, the object's ETag is not an MD5 digest,
> regardless of the method of encryption."
> "the ETag only reflects changes to the content of an object, not changes
> to its metadata."

Multipart checksum types (AWS table): full-object checksums are supported
only for `CRC64NVME`, `CRC32`, `CRC32C`; `SHA1`, `SHA256`, `MD5`, `XXHASH*`,
`SHA512` are composite-only. Composite requires consecutive part numbers
starting at 1. Because the SDK auto-calculates a default checksum when
none is supplied (AWS docs: "the SDK automatically calculates a checksum
value for you"), the adapter must explicitly choose
`request_checksum_calculation` / per-request `checksum_*` inputs rather
than inheriting defaults that may differ per provider; provider checksum
support is not uniform (section 9).

## 7. Transfer Manager

There are two distinct crates; do not confuse them:

- `aws-s3-transfer` **1.0.0** (2026-11-18, MSRV 1.96.0) — the crate named
  by the current AWS SDK for Rust developer guide:
  > "The transfer manager is distributed in the `aws-s3-transfer` crate,
  > separate from the `aws-sdk-s3` crate."
  > "For an upload larger than the multipart threshold, the transfer
  > manager runs a multipart upload and sends the parts concurrently. A
  > smaller upload is sent as a single `PutObject` request."
  > "The transfer manager retries failed requests and bounds the amount
  > of data buffered in memory with a memory budget."
  > "You build one client and share it. The client is cheap to clone, and
  > clones share the same runtime, memory budget, and concurrency limits."
  > "Sharing one `SdkConfig` … The two clients still build their own
  > connections, so they don't share a connection pool."
  The crate docs add: it "splits large transfers into concurrent part
  requests …, retries each failed part individually, and sizes its
  concurrency and memory use to the host"; by default transfer work runs
  on "threads the transfer manager creates and owns"
  (`RuntimeConfig::managed`), while `RuntimeConfig::multi_thread_tokio`
  runs on the caller's Tokio runtime. An optional `sdk-v1` feature enables
  conversions to/from `aws-sdk-s3` types and passing S3-specific settings
  "such as path-style addressing".
- `aws-sdk-s3-transfer-manager` **0.4.0** (2026-11-06, MSRV 1.94.1) — an
  older, separately versioned crate ("A high performance Amazon S3
  transfer manager for Rust", docs.rs `aws_sdk_s3_transfer_manager`).
  Its API was not deep-verified in this research; if it is ever used, its
  builders must be re-read from its own docs.rs pages, not assumed equal
  to `aws-s3-transfer`.

Applicability to the core file path (documented vs not):

- The developer guide documents the transfer manager's *download* as:
  discover size/ETag (HeadObject with validation on), then concurrent
  ranged GetObjects each carrying "an `If-Match` condition set to the
  discovered ETag".
- **Unconfirmed:** whether `aws-s3-transfer` 1.0.0 exposes conditional
  `If-Match`/`If-None-Match` on its upload completion (the equivalent of
  `CompleteMultipartUpload` conditionals in section 5) was not found in the
  pages fetched. Until that is confirmed from its operation builders, the
  file-commit path must use `aws-sdk-s3` directly: only the base client
  is confirmed to offer conditional put and conditional complete.
- The managed runtime spawns transfer-manager-owned threads and its own
  HTTP transport by default. Under the resource budget (section 8) that mode is
  rejected for the daemon: if the transfer manager is used at all (e.g.
  bulk staging import/export, not the per-file commit path), it must be
  pinned to `RuntimeConfig::multi_thread_tokio` with an explicit memory
  budget, and treated as an additional retry layer (section 8.1).
- MSRV 1.96.0 vs 1.94.1 for `aws-sdk-s3`: adopting `aws-s3-transfer`
  raises the toolchain floor for the whole workspace. Recorded as a cost,
  not a blocker (local rustc is 1.100.0).

## 8. Resource budget (binding requirements for the adapter)

S3Drive runs as a long-lived Windows service/daemon. The adapter must not
burn CPU or RAM in the background. The following are testable requirements
for the adapter wave, derived from the documented SDK behavior above.
Numeric limits are adapter policy (marked as such), not SDK facts.

### 8.1 Retry: one budget, exponential backoff with jitter, no dense loops

Documented SDK facts:

- `RetryConfig` (via `aws-types` 1.8.0 / `aws-config` 1.15.0, re-exported
  into the S3 config builder as `retry_config(RetryConfig)`):
  > "`pub fn standard() -> RetryConfig` — Creates a default RetryConfig
  > with RetryMode::Standard and max attempts of three."
  > "`pub fn adaptive()` — … RetryMode::Adaptive and max attempts of
  > three."
  > "`pub fn disabled()` — Creates a RetryConfig that has retries
  > disabled…"
  Methods `with_max_attempts`, `with_initial_backoff`, `with_max_backoff`,
  `with_retry_mode`, `with_use_static_exponential_base` exist.
- The January 2026 behavior version "enables retries by default".

Requirements:

1. The adapter owns **one** retry budget per logical operation. If the SDK
   retry config is left enabled, the adapter-level retry wrapper must be
   disabled for that operation class, and vice versa. Nested retries
   multiply: SDK 3 attempts × adapter 5 attempts × transfer-manager
   per-part retries is a defect, not redundancy.
2. Effective total attempts per logical operation (all layers combined,
   including synchronous 409 handling for `PutObject`): **≤ 5** by
   default, configurable down to 1. Test: a fault-injecting stub server
   counts requests per logical operation and fails the test if the count
   exceeds the configured budget.
3. Backoff is exponential with jitter and a cap (initial/backoff/max from
   `RetryConfig` fastened to explicit values, not defaults inherited from
   `BehaviorVersion::latest`). No fixed-interval or zero-delay retry loop.
   Test: recorded inter-request delays are non-decreasing in expectation
   and never below the configured initial backoff (minus jitter bound).
4. Non-retryable conditions are never retried at any layer: 412
   `PreconditionFailed` (terminal conflict), 401/403 auth, `NoSuchKey`/
   `NotFound` on reads, `InvalidRequest`/`BadDigest`. 409
   `ConditionalRequestConflict` on `PutObject` consumes the same total
   budget as other retries; on multipart complete it restarts the upload
   as a **new** logical attempt (section 5), it does not retry the complete call.
5. `RetryConfig::disabled()` (or `with_max_attempts(1)`) must be set
   explicitly wherever the adapter implements its own loop, so the SDK
   layer can never add hidden attempts.

### 8.2 Concurrency: bounded semaphore, no unbounded spawn

Requirements:

1. All S3 requests pass through a single `tokio::sync::Semaphore` (or
   equivalent) per client/endpoint with a configured permit limit
   (default policy value to be set by the adapter wave; the limit must be
   enforced in code, not by convention). Multipart part uploads, ranged
   GETs for one file, and concurrent file operations all draw from the
   same pool. Test: with the limit set to N, a stub server never observes
   more than N in-flight requests.
2. No `tokio::spawn` per file/block/part without first acquiring a permit
   and a memory slot. Part buffers for multipart uploads are accounted
   against a byte budget (sum of in-flight part sizes ≤ configured
   maximum), charged before reading staging data into memory.
3. The transfer manager, if used anywhere, must run with
   `RuntimeConfig::multi_thread_tokio` (caller's runtime) and an explicit
   memory budget — its default managed runtime creates its own threads
   and transport (section 7), which violates the no-extra-threads rule. Test:
   thread count of the process does not grow after a transfer completes.

### 8.3 Background work: debounce and pause, never continuous polling

Requirements:

1. Listing/reconciliation (`list_objects_v2` paginator) runs on a timer
   with a minimum interval (policy default: ≥ 60 s between full scans,
   configurable) and a **debounce**: remote-change checks requested while
   a scan is running or within the quiet window coalesce into at most one
   follow-up scan. No `loop { list; }` polling of the bucket.
2. Background scans acquire the same semaphore permits (section 8.2) at lowest
   priority: foreground file I/O is never starved by a scan. A scan that
   cannot get a permit within a bounded wait is skipped, not queued
   unboundedly.
3. Between paginator pages the scan sleeps a configured minimum pause and
   honors cancellation (service shutdown, mount teardown) between pages.
   Test: with the stub server, request rate during an idle scan never
   exceeds 1 page per configured pause, and shutdown stops the scan
   without issuing further page requests.
4. Abandoned multipart uploads are cleaned up opportunistically during
   those bounded scans (`list_multipart_uploads` + `abort_multipart_upload`
   for stamps older than a configured cutoff), never by a separate tight
   loop.

### 8.4 Connections: one client per endpoint, shared pool, no per-request clients

Requirements:

1. Exactly one `aws_sdk_s3::Client` per (endpoint, credentials, region)
   tuple, built once at adapter construction and cloned (cheap) for tasks.
   Per docs (section 2), client construction is expensive because of connection
   thread pool initialization; constructing a client per request/file is
   a defect. Test: instrumented client-construction counter stays at 1
   per endpoint for the process lifetime.
2. Keep-alive pooling stays at SDK defaults unless explicitly configured
   once on the shared `http_client`; the adapter must not create a new
   HTTP client per operation. Two `SdkConfig`s (base client + transfer
   manager) do **not** share a connection pool (developer guide, section 7) —
   if both are used, that duplication must be a deliberate, documented
   choice.
3. Idle connections must not spin threads: no per-request connector
   rebuilds, no busy-wait on connection return. **Unconfirmed:** exact
   idle-pool sizing knobs exposed by the default hyper-1.x client were
   not enumerated here; the adapter wave must read them from
   `aws-smithy-http-client` 1.5.x docs before setting any pool size, and
   leave defaults otherwise.

### 8.5 What "good" looks like in tests

- Stub-server request counting proves sections 8.1(2), 8.2(1), 8.3(3).
- A 60-second idle soak with an empty mounted bucket issues zero S3
  requests outside scheduled, permit-bounded scans.
- Memory: multipart upload of a large staging file holds at most
  `concurrency × part_size` bytes of part buffers (section 8.2(2)), verified by
  allocation accounting or by construction (buffers allocated only after
  permit + byte-budget charge).

## 9. Provider differences

Legend: **Documented** = found in the provider's current official docs at
check date (2026-12-17 research; page dates noted). **Unconfirmed** = not
found in official docs fetched here; must be probed against a live
endpoint before the adapter relies on it. Provider support below is only
needed at the level "one bucket, file objects"; no cross-provider
placement is designed.

### 9.1 AWS S3 (primary)

- **Documented:** virtual-hosted addressing is the default model; the SDK
  endpoint ruleset falls back to path-style for non-DNS-compatible bucket
  names (section 2), and directory buckets require virtual-hosted requests
  ("Path-style requests are not supported" — builder docs). Conditional
  writes (section 5), multipart limits (section 3.3), checksum algorithms (section 6) as above.
- Region comes from the `Region` in config; endpoint override via
  `endpoint_url` for VPC/Outposts/custom endpoints (builder docs).

### 9.2 Cloudflare R2

Official pages fetched: "S3 API compatibility" (dateModified 2026-11-10),
"Conditional operations" (2026-11-10), "Limits" (2026-12-15), "S3"
get-started (2026-11-12).

- **Documented:** endpoint `https://<ACCOUNT_ID>.r2.cloudflarestorage.com`;
  region is `auto` — "an empty value and `us-east-1` will alias to the
  `auto` region". Get-started examples set `region_name='auto'` /
  `region: "auto"` ("Required by AWS SDK, not used by R2").
- **Documented (conditional writes):** "The conditional headers on
  `PutObject` (such as `If-Match` and `If-None-Match`) are evaluated
  atomically against the committed bucket state… when multiple clients
  concurrently issue `PutObject` with `If-None-Match: *` for a previously
  absent key, at most one write succeeds while its object exists, and
  every other write evaluated while that object exists fails with
  `412 PreconditionFailed`." Same atomic guarantee for
  `CompleteMultipartUpload`._create-only must be sent on complete_:
  "Conditions sent only on `CreateMultipartUpload` do not provide
  create-only semantics." Condition failure on complete aborts the upload
  and returns `404 NoSuchUpload` for later part calls. ETag comparison:
  `If-Match` strong, `If-None-Match` weak; dates at one-second precision.
  `CopyObject` destination conditions use R2-specific
  `cf-copy-destination-if-*` headers and are marked beta — do not reuse
  AWS destination-conditional semantics on R2.
- **Documented (limits):** object size 5 TiB per object (4.995 TiB
  effective); maximum upload 5 GiB single-part (4.995 GiB with footnote) /
  4.995 TiB multipart; maximum upload parts **10,000**; object key length
  **1,024 bytes**; metadata 8,192 bytes; "Maximum concurrent writes to the
  same object name (key): 1 per second" (higher rates return 429).
- **Documented (checksums):** CRC64NVME full-object only; CRC32/CRC32C/
  SHA1/SHA256 composite only (compatibility table). The adapter's chosen
  checksum for R2 must be within that set.
- **Unconfirmed:** path-style vs virtual-hosted support. The official
  pages fetched define only the account endpoint and never state an
  addressing style; third-party pages claim both work. The adapter must
  treat R2 addressing as a per-endpoint probe (`force_path_style` on/off
  against a scratch bucket), not as a documented fact.

### 9.3 MinIO

Official page fetched: MinIO AIStor "Core Settings" (current at check
date).

- **Documented:** path-style is the default acceptance mode —
  "Omitting this setting [MINIO_DOMAIN] directs MinIO AIStor to only
  accept the default path-style requests." Virtual-hosted addressing
  requires setting `MINIO_DOMAIN` on every node **plus** wildcard DNS
  (`*.minio.example.net`), a TLS certificate covering the wildcard, and
  proxy `Host` preservation. Example: path-style
  `minio.example.net/mybucket`, virtual-host `mybucket.minio.example.net/`.
- Adapter consequence: for a stock MinIO endpoint, set
  `force_path_style(true)`; only enable virtual-hosted when the deployment
  is known to be configured for it.
- **Unconfirmed:** whether the deployed MinIO version evaluates
  `If-Match`/`If-None-Match` atomically on `PutObject` /
  `CompleteMultipartUpload`. No official MinIO page stating conditional
  write semantics was fetched in this research. Optimistic concurrency on
  MinIO must be probed (concurrent conditional creates, exactly-one-wins)
  before it is advertised; until then the adapter must be able to run
  MinIO in "conditional writes unavailable" mode (fail commit on detected
  change after the fact, or require exclusive-writer mode).

### 9.4 Backblaze B2 (S3-compatible API)

Official pages fetched: "Introduction to the S3-Compatible API"
(updated 2025-12-11) and "S3 Put Object" (updated 2023-06-01), plus the
B2 files overview (updated 2026-05-07).

- **Documented:** endpoint form
  `https://s3.<region>.backblazeb2.com/<your-bucket-name>/<your-key>`
  (bucket in path); a B2 account is associated with a single region;
  SigV4 only. "Buckets in Backblaze B2 are versioned by default" —
  deleting by name removes only the most recent version. HTTPS only.
  "IAM roles, Object Tagging, and Website configuration are not currently
  supported"; SSE-KMS not supported (SSE-B2/SSE-C only); only canned
  bucket ACLs `private`/`public-read`. There is a limit of 100 buckets per
  account.
- **Documented (multipart part size):** the S3 Create Multipart Upload
  documentation states "The accepted part size byte range is 5 MB
  (5,000,000 bytes) to 5 GiB (5,368,709,120) bytes" — note decimal MB at
  the low end, unlike AWS's 5 MiB. Multipart part numbers run 1–10,000
  (S3 Upload Part Copy page). The 5 GB single-file maximum is documented
  for the B2 Native API/CLI ("The maximum single file size that you can
  upload using the CLI or the Native API is 5 GB"); the equivalent
  single-`PutObject` ceiling on the S3-compatible API was **not**
  separately confirmed — **Unconfirmed** for S3 `PutObject`.
- **Unconfirmed (conditional writes):** the official "S3 Put Object"
  header table lists Cache-Control/Content-*/Expires/ACL/object-lock/SSE
  headers and does **not** list `If-Match` or `If-None-Match`. No official
  B2 page fetched documents conditional-write semantics. Do not claim B2
  optimistic concurrency until probed on a live bucket (conditional
  create with `*`, conditional overwrite with stale ETag).
- Because buckets are versioned by default, B2 ETag/`version_id` handling
  differs from AWS unversioned buckets: conditional headers evaluate
  against the current version (AWS rule quoted in section 5), and deletes do not
  purge older versions. The adapter must not assume delete == gone on B2.

### 9.5 Custom endpoints (generic rule)

- **Documented (SDK mechanics):** any endpoint can be set with
  `endpoint_url(...)`; addressing forced with `force_path_style(bool)`;
  region and static/helper credentials through the section 2 builders. With a
  custom endpoint, non-virtual-hostable bucket names fall back to
  path-style automatically (section 2).
- Everything else (conditional writes, checksum algorithms, multipart
  limits, strong read-after-write) is per-endpoint behavior, not an SDK
  guarantee. The adapter needs a provider profile with explicit flags —
  `conditional_writes: confirmed|unavailable|unknown`, `checksum_algorithms`
  supported set, path-style requirement — populated by the conformance
  probe in section 10, defaulting to **unknown = treated as unavailable** for
  commit safety.

Summary table (documented column only; "—" = not documented in pages fetched):

| Aspect | AWS S3 | Cloudflare R2 | MinIO | Backblaze B2 |
| --- | --- | --- | --- | --- |
| Region model | Config `Region` | `auto` (empty/`us-east-1` alias) | — (Unconfirmed, see note)* | Account's single region (`us-west-004`-like) |
| Addressing | Virtual-hosted default; path-style fallback ruleset | — (Unconfirmed) | Path-style default; virtual-host only with `MINIO_DOMAIN` | Path-form endpoint documented |
| Conditional put/complete | Documented, atomic, SigV4 required | Documented, atomic; create-only must be on Complete | — (Unconfirmed) | — (Unconfirmed; headers absent from PutObject docs) |
| Max parts | 10,000 | 10,000 | — | 10,000 (part-number range documented) |
| Part size | 5 MiB–5 GiB | 5 GiB max upload per part (4.995 GiB eff.) | — | 5 MB (decimal)–5 GiB |
| Single-PUT ceiling | 5 GB | 5 GiB (4.995 GiB eff.) | — | — for S3 API (5 GB documented for Native API) |
| Key length | (AWS docs, not fetched here → Unconfirmed in this research) | 1,024 bytes | — | File names up to 1,024 bytes (B2 files overview) |

\* MinIO region handling was not documented on the page fetched; any
region string is a probe item, not a documented fact. (Cell corrected
during adapter wave if the conformance probe contradicts it.)

## 10. Conformance probe required before adapter wave

For each provider profile (AWS, R2, MinIO, B2, custom), run against a
scratch bucket and record verbatim results; only then flip flags in section 9.5:

1. Addressing: `force_path_style(true/false)` × HeadBucket/PutObject.
2. Conditional create: two concurrent `if_none_match("*")` writes of the
   same key — exactly one succeeds, other gets 412 (`PreconditionFailed`
   code), for both `PutObject` and multipart complete.
3. Conditional overwrite: `if_match(stale_etag)` fails 412; `if_match(current)`
   succeeds; missing-key `if_match` behavior recorded (AWS: 404).
4. Ranged GET: `range("bytes=a-b")` returns exactly the slice;
   `part_number` on a multipart object.
5. Multipart: minimum part size accepted, last-part smaller than minimum,
   complete with conditional headers, abort then `ListParts` error code,
   `ListMultipartUploads` pagination markers.
6. Checksums: chosen algorithm on put/upload-part/complete; `BadDigest`
   code on mismatch; behavior when SDK default checksum is left enabled.
7. Errors: capture raw XML codes for NoSuchKey/NotFound/NoSuchUpload/
   InvalidPart on this provider — the adapter's code-based classification
   (section 4) is only as good as these strings.
8. Limits: single-PUT ceiling, key-length handling, concurrent-write
   throttling (R2: 429 beyond 1 write/s/key).

## 11. Blockers and open questions

1. **Firecrawl credits exhausted** during this research (0 credits left,
   plan resets 2026-12-21). Fallback used direct fetches of official
   documentation (AWS, docs.rs, Cloudflare, Backblaze, MinIO). No fact in
   this document depends on a secondary summary; the firecrawl step of the
   planned context7 → Ref → firecrawl chain is recorded here as blocked,
   not silently skipped.
2. **412/409 and `InvalidPart` are untyped** (`Unhandled` + `code()`) in
   `aws-sdk-s3` 1.166.0 (section 4). Adapter error design must be code-based;
   typed-variant-only matching would miss every conditional-write failure.
3. **B2 and MinIO conditional writes are unconfirmed** in official docs
   fetched (sections 9.3–9.4). Optimistic concurrency cannot be promised on those
   providers until section 10 probes pass.
4. **R2 addressing style unconfirmed** in official pages fetched (section 9.2).
5. **Transfer manager conditional-complete support unconfirmed** (section 7);
   core commit path stays on `aws-sdk-s3` until proven otherwise.
6. **`SdkError` kind enumeration and default HTTP-client pool knobs**
   were not fully enumerated (sections 4, 8.4) — adapter wave must pin them from
   `aws-smithy-runtime-api` 1.23.0 / `aws-smithy-http-client` 1.5.x docs.
7. **AWS key-length limit** was not fetched from AWS docs in this pass
   (R2/B2 values above are documented). Do not hardcode a key limit for
   AWS from memory; fetch it in the adapter wave.

## 12. Sources

- crates.io registry API (`/api/v1/crates/<name>`), checked 2026-12-17:
  `aws-sdk-s3`, `aws-config`, `aws-credential-types`, `aws-smithy-types`,
  `aws-smithy-runtime`, `aws-smithy-runtime-api`, `aws-types`,
  `aws-s3-transfer`, `aws-sdk-s3-transfer-manager`, `opendal`, `rust-s3`.
- docs.rs `aws-sdk-s3` 1.166.0: `client::Client`, `config::Builder`,
  operation fluent builders and error enums for get/put/head/list/delete/
  copy/multipart operations, `types::ChecksumAlgorithm`,
  `operation::list_objects_v2` paginator; docs.rs `aws-config` 1.15.0 /
  `aws-types` 1.8.0 `RetryConfig`; docs.rs `aws-s3-transfer` 1.0.0 crate
  root and client operation list; docs.rs `aws-smithy-http-client`.
- Context7 (`/awslabs/aws-sdk-rust`): `sdk/s3/src/config.rs`,
  `sdk/s3/src/config/endpoint.rs`, `sdk/s3/src/operation/put_object/builders.rs`,
  `sdk/s3/src/operation/list_objects_v2/paginator.rs`,
  `sdk/s3/src/operation/get_object.rs`, `sdk/s3/src/types/_delete.rs`,
  `sdk/aws-credential-types/src/credentials_impl.rs`.
- Ref (`ref_search_documentation`): located the aws-sdk-rust S3 README,
  examples tree and aws-config README used as entry points above.
- AWS documentation: multipart upload limits (`qfacts.html`), conditional
  writes (`conditional-writes.html`), checking object integrity
  (`checking-object-integrity.html`, `checking-object-integrity-upload.md`),
  SDK for Rust Transfer Manager guide (`transfer-manager-s3.html`),
  GitHub releases for `awslabs/aws-sdk-rust` (2026-11-29, 2026-12-14).
- Cloudflare R2 documentation: `r2/api/s3/api/`,
  `r2/api/s3/conditional-operations/`, `r2/platform/limits/`,
  `r2/get-started/s3/`.
- MinIO AIStor documentation: `aistor/reference/aistor-server/settings/core/`
  (MINIO_DOMAIN / path-style section).
- Backblaze B2 documentation: `apidocs/introduction-to-the-s3-compatible-api`,
  `apidocs/s3-put-object`, `apidocs/s3-create-multipart-upload` (part-size
  range), `docs/cloud-storage-files`.
- Local toolchain check: `rustc 1.100.0 (0ef1bc386 2026-11-09)`,
  `cargo 1.100.0 (3acc79c0c 2026-11-05)`.
