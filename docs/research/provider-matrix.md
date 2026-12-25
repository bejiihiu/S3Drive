# S3 provider capability matrix

Checked on 2026-12-20 against each provider's own documentation. Every claim
carries a source id resolved in section 11. Where a provider's docs are silent, the
cell says "not documented" — that is a finding, not a gap: S3Drive must fail
closed on anything unproven.

Reading the tables:

- **documented** — stated in the provider's current official docs (source id, page date).
- **not documented** — no official statement found; treat as unsupported until the probe in section 10 passes.
- **measured (secondary)** — an independent, dated measurement exists, but the provider has not published the behaviour itself.

Scope matches the prior provider research: one bucket holds file objects,
writes are a single `PutObject` or a multipart upload, reads are ranged
`GetObject`, and conditional writes exist so one client cannot silently
overwrite another client's newer version.

## 1. Matrix

| | AWS S3 | Cloudflare R2 | Backblaze B2 (S3 API) | MinIO AIStor | Wasabi |
| --- | --- | --- | --- | --- | --- |
| Conditional `PutObject` | documented, atomic [aws-cw] | documented, atomic [r2-cw] | **not documented**; measured 501 [adv] | documented; `If-Match` on absent key broken until Sep 2025 [mi-compat][mi-21526] | **not documented** [wb-api][wb-intro] |
| Conditional `CompleteMultipartUpload` | documented [aws-cw] | documented, atomic; failure aborts the upload [r2-cw] | **not documented** [b2-cmp] | **not documented** [mi-compat] | **not documented** |
| Conditional `CreateMultipartUpload` | not supported — conditions exist only on put/complete/copy [aws-cw] | accepted as initiation-time check, not retained [r2-cw] | not documented | documented [mi-compat] | not documented |
| Max object | 48.8 TiB [aws-qf] | 5 TiB (4.995 TiB effective) [r2-lim] | 10 TB large file [b2-large] | ~48 PiB (10,000 × 5 TiB) [mi-lim] | 5 TB [wb-obj] |
| Single-request ceiling | 5 GB [aws-cw] | 5 GiB (4.995 GiB) [r2-lim] | console 5 GiB, CLI/Native 5 GB, S3 `PutObject` ceiling unstated [b2-files] | 5 TiB [mi-lim] | 5 GB [wb-obj] |
| Part size | 5 MiB – 5 GiB, last part free [aws-qf] | max 5 GiB/part (4.995 GiB) [r2-lim] | 5 MB – 5 GB; Live Read fixed part 5,000,000–5,368,709,120 B [b2-large][b2-create] | 5 MiB – 5 TiB, last part 0 B – 5 TiB [mi-lim] | 5 MB – 5 GB [wb-mpu] |
| Max parts | 10,000 [aws-qf] | 10,000 [r2-lim] | 10,000 [b2-part] | 10,000 [mi-lim] | inherits the AWS model, no number stated [wb-mpu] |
| Range GET | documented, one range per GET [aws-get] | documented (`Range`, `partNumber`) [r2-compat] | implied by Live Read byte-range GET [b2-create] | documented (S3 surface) [mi-compat] | not documented |
| Checksums | CRC64NVME default + CRC32/32C, SHA1/256/512, MD5, XXHASH64/3/128; `x-amz-checksum-mode: ENABLED` [aws-int][aws-get] | CRC64NVME full-object only; CRC32/32C, SHA1, SHA256 composite only [r2-compat] | SHA-1 per part (native model); no checksum header in S3 `PutObject` list [b2-large][b2-put] | CRC32, CRC32C, CRC64NVME, SHA1, SHA256 + MD5/SHA512/XXHASH* as extensions [mi-compat] | MD5 always; extras available, precalculated value only under 96 MB [wb-ck] |
| Addressing | virtual-hosted default, path-style allowed for general purpose buckets [aws-get] | both styles appear in official examples, no policy sentence [r2-pre] | path form `s3.<region>.backblazeb2.com/<bucket>/<key>` [b2-intro] | path-style default; virtual-host only with `MINIO_DOMAIN` [mi-core] | both, path-style recommended [wb-intro] |
| Region | real region, endpoint per region [aws-get] | `auto` (empty / `us-east-1` alias) [r2-compat] | account's single region [b2-intro] | not documented (any region string accepted) | any region for SigV4, `us-east-1` default [wb-intro] |

## 2. Conditional writes

### AWS S3

`If-Match` and `If-None-Match` are documented on exactly three write
operations: `PutObject`, `CompleteMultipartUpload`, `CopyObject` [aws-cw].
SigV4 is mandatory. Semantics that matter for a file commit:

- existing key + `If-None-Match: *` → `412 Precondition Failed`; the first
  write to finish wins, later ones fail 412 [aws-cw].
- `If-Match` with a stale ETag → 412; `If-Match` on a key with no current
  version or a delete marker → `404 Not Found`, and the docs say to reupload [aws-cw].
- a concurrent delete during a conditional write → `409 Conflict`
  (`ConditionalRequestConflict`); `PutObject` may be retried, a multipart
  upload must be re-initiated from `CreateMultipartUpload` [aws-cw].
- `If-None-Match` applies to the current version only; in a versioned bucket a
  current delete marker counts as absent [aws-cw].
- an in-progress multipart upload is invisible to conditional writes: another
  client's conditional `PutObject` can land mid-upload and the later
  `CompleteMultipartUpload` then fails 412 [aws-cw].
- permissions: `If-None-Match` needs `s3:PutObject`; `If-Match` needs
  `s3:PutObject` and `s3:GetObject` [aws-cw].

### Cloudflare R2

The same four headers are accepted on `PutObject` and
`CompleteMultipartUpload`, plus `If-Modified-Since` / `If-Unmodified-Since` [r2-cw].
Details that differ from AWS in ways the adapter must encode:

- `If-Match` uses strong comparison (weak ETags never match), `If-None-Match`
  uses weak comparison; ETags must be double-quoted; dates compare at
  one-second precision [r2-cw].
- conditions on `CreateMultipartUpload` are evaluated once at initiation and
  **not stored with the upload id** — create-only semantics require the header
  on `CompleteMultipartUpload` [r2-cw].
- a failed condition on complete *aborts* the upload; later `UploadPart`,
  `ListParts` and `CompleteMultipartUpload` return `404 NoSuchUpload` [r2-cw].
- a bucket-lock rule returns `409 ObjectLockedByBucketPolicy` before the
  condition is evaluated, and that 409 does not abort the upload [r2-cw].
- ambiguous writes (timeout before response) are reconciled by retrying with
  the same `If-None-Match: *` plus a unique `x-amz-meta-write-id` [r2-cw].
- `CopyObject` destination conditions use R2-specific `cf-copy-destination-if-*`
  headers, are beta, and are not atomic with source conditions [r2-cw].

### Backblaze B2

Not documented. The S3 `Put Object` header table (page dated 2023-06-01) lists
cache/content headers, ACL, object-lock and SSE headers, and no conditional
header [b2-put]; the S3 `Complete Multipart Upload` page shows no conditional
headers either [b2-cmp]; the S3-compatible API overview's "Differences from AWS
S3" section does not mention conditional writes [b2-intro]. One independent
measurement dated 2026-12-04 reports B2 answering `501 NotImplemented` to
`If-None-Match: *` on `PUT` [adv]. Treat B2 as having no optimistic concurrency
until section 10 disproves it.

### MinIO AIStor

Documented, broader than AWS in one respect and narrower in another [mi-compat]:

| Header | Operations listed |
| --- | --- |
| `If-Match` | GetObject, HeadObject, PutObject, CopyObject, DeleteObject, CreateMultipartUpload |
| `If-None-Match` | GetObject, HeadObject, PutObject, CopyObject, CreateMultipartUpload |
| `If-Modified-Since` | GetObject, HeadObject |
| `If-Unmodified-Since` | GetObject, HeadObject |

`CompleteMultipartUpload` is absent from that table, so conditional completion
is undocumented even though `CreateMultipartUpload` is listed. MinIO merged
conditional writes in February 2023, before AWS shipped them, and supports
`If-Match` as well as `If-None-Match` [mi-blog]. There is a real defect
history: `PutObject` with `If-Match` against a *missing* key returned `200` and
created the object on `RELEASE.2025-07-23T15-54-02Z`, where AWS returns 404 —
reported 2025-08-20, closed 2025-09-06 [mi-21526]. Any deployment older than
that fix can silently violate `If-Match` on absent keys, which is exactly the
create-only case S3Drive depends on.

### Wasabi

Not documented. The S3 API reference describes variations from AWS in ACLs,
encryption, pagination and error codes and never mentions conditional
headers [wb-api]; the REST API introduction's error table has no
`PreconditionFailed` entry [wb-intro]. Probe before enabling.

## 3. Multipart

| | AWS | R2 | B2 | MinIO | Wasabi |
| --- | --- | --- | --- | --- | --- |
| min part | 5 MiB (last part exempt) [aws-qf] | no minimum stated, max 5 GiB/part [r2-lim] | 5 MB, all but last [b2-large] | 5 MiB, last part 0 B allowed [mi-lim] | 5 MB [wb-mpu] |
| max part | 5 GiB [aws-qf] | 5 GiB (4.995 GiB) [r2-lim] | 5 GB [b2-large] | 5 TiB [mi-lim] | 5 GB [wb-mpu] |
| max parts | 10,000 [aws-qf] | 10,000 [r2-lim] | 10,000 [b2-part] | 10,000 [mi-lim] | no number stated [wb-mpu] |
| max object | 48.8 TiB [aws-qf] | 5 TiB [r2-lim] | 10 TB [b2-large] | ~48 PiB [mi-lim] | 5 TB [wb-obj] |
| oddity | reference model | re-uploading a part replaces it; a failed re-upload loses the original [r2-compat] | decimal 5 MB, not 5 MiB | part sizes far above S3 | standard |

Concurrent-upload limits: none of the five publishes a cap on parallel
uploads. R2 caps concurrent writes **per key** at 1/second (429 above
that) [r2-lim]; MinIO caps total concurrent API requests per cluster via
`MINIO_API_REQUESTS_MAX`, auto-derived from host RAM [mi-core]. AWS publishes
per-prefix request rates instead (section 7).

## 4. Range GET

- **AWS** — `Range` follows RFC 9110, one range per GET only ("Amazon S3
  doesn't support retrieving multiple ranges of data per `GET` request");
  `partNumber` (1–10,000) performs a ranged GET of one part and returns
  `x-amz-mp-parts-count`; responses carry `Accept-Ranges` and `Content-Range` [aws-get].
- **R2** — `Range` and `partNumber` both implemented on `GetObject` and
  `HeadObject` (on HEAD, `Range` has no effect) [r2-compat].
- **B2** — no Range section, but B2's own Live Read documentation describes
  "an S3 Get Object or S3 Head Object request with a byte range", which is the
  provider asserting ranged reads work [b2-create].
- **MinIO** — `GetObject` and `GetObjectAttributes` are listed [mi-compat].
- **Wasabi** — not documented in the pages read.

Suffix ranges (`bytes=-N`) are mentioned by none of the five. AWS only links
RFC 9110 for `Range` semantics [aws-get]; whether a provider implements the
suffix form, returns 416, or returns the whole object is a probe item.

## 5. Checksums

**AWS** — `CRC64NVME` is the default. The accepted set is CRC32, CRC32C,
CRC64NVME, SHA1, SHA256, SHA512, MD5, XXHASH64, XXHASH3, XXHASH128; S3
recomputes server-side and rejects a mismatch [aws-int]. Full-object checksums
exist only for CRC64NVME/CRC32/CRC32C; the rest are composite-only. Reads
return the stored checksum when the request sets `x-amz-checksum-mode: ENABLED`,
including `x-amz-checksum-type` (`COMPOSITE` | `FULL_OBJECT`) [aws-get].
Multipart ETags are not MD5 digests.

**R2** — a strict subset: CRC64NVME full-object only, CRC32/CRC32C/SHA1/SHA256
composite only. SHA512, MD5 and the XXHASH family are absent from the
table [r2-compat]. R2's official presigned-URL example carries
`x-amz-checksum-mode=ENABLED` in the signed query string [r2-pre], but the
compatibility table lists no checksum feature on `GetObject` — response
checksum mode is probable, unconfirmed.

**B2** — the native model is SHA-1 per part, mandatory on part upload; a
whole-file SHA-1 only if the client supplies `large_file_sha1`; downloading a
large file returns `none` in `X-Bz-Content-Sha1` [b2-large]. The S3 `Put
Object` header table lists no `x-amz-checksum-*` and no `Content-MD5` [b2-put],
so the S3-API checksum surface is undocumented.

**MinIO** — accepts a checksum on write, returns it on read and through
`GetObjectAttributes`. CRC32, CRC32C, CRC64NVME, SHA1, SHA256 are the
AWS-defined set; MD5, SHA512, XXHASH64, XXHASH3 and XXHASH128 are MinIO
extensions [mi-compat]. Listings report algorithm and type, and the digest
itself when the caller may read the object.

**Wasabi** — MD5 is applied to every upload by default; additional CRC/SHA
checksums are supported per object, and a precalculated value is accepted only
under 96 MB, where a mismatch rejects the upload [wb-ck]. The full algorithm
list is not enumerated in the page read; CRC64NVME works through CLI/API but
not the console [wb-ck].

## 6. Addressing

| | Endpoint / host | Style | Region |
| --- | --- | --- | --- |
| AWS | `s3.<region>.amazonaws.com` [aws-get] | virtual-hosted default; path-style works for general purpose buckets; directory buckets virtual-only [aws-get] | real region |
| R2 | `https://<ACCOUNT_ID>.r2.cloudflarestorage.com` [r2-compat] | path-style and virtual-hosted both appear in official examples [r2-pre] | `auto`; empty or `us-east-1` alias to it [r2-compat] |
| B2 | `https://s3.<region>.backblazeb2.com/<bucket>/<key>` [b2-intro] | bucket in path | one region per account; buckets cannot leave it [b2-intro] |
| MinIO | deployment FQDN [mi-core] | path-style unless `MINIO_DOMAIN` is set (needs wildcard DNS, wildcard TLS SAN, Host preservation) [mi-core] | undocumented |
| Wasabi | `s3.wasabisys.com` or the region URL [wb-intro][wb-api] | both; path-style recommended for bucket-name flexibility [wb-intro] | any region string signs, `us-east-1` default [wb-intro] |

Wasabi carries a trap the adapter must respect: "Using the incorrect URL will
enable you to do a GET, but not a PUT or DELETE function" [wb-api]. A wrong
region host fails writes, not reads, so a read-only smoke test will not catch it.

The prior research listed R2 addressing as unconfirmed. There is still no
policy sentence, but the presigned-URL page publishes both
`https://<ACCOUNT_ID>.r2.cloudflarestorage.com/my-bucket/image.png` (path-style,
AWS CLI output) and `https://my-bucket.<ACCOUNT_ID>.r2.cloudflarestorage.com/image.png`
(SDK example), so both styles are documented by example [r2-pre]. Keep the
per-endpoint probe: the account endpoint and a custom domain behave differently.

## 7. Rate limits, keys, consistency, versioning, unfinished uploads

| | Rate limits | Key / name length | Consistency | Versioning | Aborting unfinished MPUs |
| --- | --- | --- | --- | --- | --- |
| AWS | 3,500 PUT/COPY/POST/DELETE or 11,000 GET/HEAD per second per partitioned prefix; 503 slowdown while scaling [aws-perf] | 1,024 bytes UTF-8 [aws-keys] | strong read-after-write for PUT/DELETE, atomic per-key updates; no locking for concurrent writers, last timestamp wins [aws-cons] | optional, delete markers [aws-cw] | `AbortIncompleteMultipartUpload` / `DaysAfterInitiation` [aws-life] |
| R2 | 1 write/s per key (429 above); 50 bucket-management ops/s; 100 Gbps per account, throttled not rejected [r2-lim] | 1,024 bytes; metadata 8,192 bytes [r2-lim] | strong read-after-write globally; last writer wins; conditional writes atomic [r2-cons] | not documented in pages read | default lifecycle rule expires MPUs 7 days after initiation; `AbortIncompleteMultipartUpload` configurable [r2-life] |
| B2 | 429 exists as a code, no published number [b2-intro] | 1,024 bytes for file names [b2-files] | not documented in pages read | every bucket versioned by default; delete-by-name removes only the newest version [b2-intro] | not verified |
| MinIO | no per-key limit published; cluster-wide `MINIO_API_REQUESTS_MAX`; 429 on thread pressure; 507 above `MINIO_DRIVE_MAX_USAGE_PCT` [mi-core] | 1,024 bytes (safe mode) / 4,096 (extended); 255 bytes per path segment [mi-lim] | not documented in pages read | unlimited per object by default, capped by `MINIO_API_OBJECT_MAX_VERSIONS` [mi-core] | server-wide stale-upload cleanup, `MINIO_API_STALE_UPLOADS_EXPIRY` default 24h, scan every 6h; but `AbortIncompleteMultipartUpload` is listed as unsupported with `PutBucketLifecycle` [mi-core][mi-compat] |
| Wasabi | `RequestRateLimitExceeded` code exists, no published number [wb-intro] | `KeyTooLongError` code exists, no number published [wb-intro] | "always consistent" for any operation following another [wb-intro] | optional versioning [wb-obj] | incomplete MPUs deleted after ~31 days automatically; `AbortIncompleteMultipartUpload` supported [wb-mpu] |

MinIO's lifecycle row is a contradiction inside one vendor's docs: the
compatibility page says the action is unsupported with `PutBucketLifecycle`,
while the core-settings page describes per-bucket `AbortIncompleteMultipartUpload`
as a supported action distinct from the built-in stale-upload
sweeper [mi-compat][mi-core]. Do not build a design on either sentence alone.

Other quirks that change client behaviour. MinIO: `ListMultipartUploads`
requires the exact object name as a prefix [mi-compat]; keys where one object
is a prefix of another make `LIST` return an empty result set at the collision
point [mi-lim]; user metadata is capped at 2 KiB, request headers at 8 KiB [mi-lim].
Wasabi rejects 4-byte UTF-8 characters (emoji) in file names with a 400 [wb-obj] —
for a drive mapping local filenames to keys, that is a per-provider validation
rule, not a cosmetic detail. B2's S3 surface is the narrowest: no IAM roles, no
object tagging, no website configuration, only canned ACLs
`private`/`public-read`, no SSE-KMS, no browser `POST` to presigned URLs, HTTPS
only, 100 buckets per account [b2-intro].

## 8. What changed versus the prior provider research

The prior document (`docs/research/s3-provider.md`, checked 2026-12-17) is
correct on AWS and R2 mechanics. The corrections:

1. **AWS key length** — previously unfetched; documented at 1,024 bytes [aws-keys].
2. **R2 addressing** — was "Unconfirmed"; both styles now documented by
   example, still without a policy statement [r2-pre].
3. **MinIO conditional writes** — was "Unconfirmed"; now documented per
   operation [mi-compat], with two qualifiers: `If-Match` on a missing key was
   wrong until the September 2025 fix [mi-21526], and `CompleteMultipartUpload`
   is still absent from the table.
4. **B2 conditional writes** — was "Unconfirmed"; still undocumented, now with
   a dated independent measurement reporting `501 NotImplemented` [adv].
   Downgrade from "unknown" to "assume unavailable".
5. **B2 part size** — the prior note attributed the 5 MB – 5 GiB range to the
   Create Multipart Upload page; on that page the range belongs to the Live
   Read `x-backblaze-live-read-part-size` header [b2-create]. The general
   multipart range (5 MB – 5 GB) is documented under Large Files [b2-large].
6. **B2 single-PUT ceiling on the S3 API** — still undocumented. What exists:
   console uploads to 5 GiB, CLI/Native API to 5 GB, large files to 10 TB [b2-files][b2-large].
7. **MinIO limits** — were blank; documented: ~48 PiB object, 5 TiB per PUT,
   parts 5 MiB – 5 TiB, 1,024-byte names, 2 KiB metadata [mi-lim].
8. **MinIO checksums** — new: nine algorithms, five of them MinIO extensions,
   plus checksums in listings [mi-compat].
9. **Wasabi** — absent from the prior document. Added: 5 TB objects, 5 GB
   single PUT, 5 MB – 5 GB parts, ~31-day MPU sweep, region-URL write trap,
   emoji rejection [wb-obj][wb-mpu][wb-api].
10. **R2 `CreateMultipartUpload` conditions** — the prior quote was right but
    truncated: the condition is checked at initiation, never stored, never
    re-evaluated [r2-cw].

## 9. Capability flags this implies

The provider profile behind the adapter's `Capabilities` needs, at minimum:

- `conditional_put`: confirmed | unavailable | unknown (unknown = treat as unavailable)
- `conditional_complete`: same three states — R2 yes, AWS yes, MinIO undocumented, B2/Wasabi unknown
- `conditional_create_mpu`: yes only for MinIO and R2-with-caveat, and R2's caveat makes it useless for create-only semantics
- `checksum_algorithms`: per-provider set, not the AWS superset
- `checksum_response_mode`: whether `x-amz-checksum-mode: ENABLED` actually returns headers
- `addressing`: path-style required | either | virtual-hosted required
- `max_part_size_bytes`, `min_part_size_bytes`, `max_parts`, `max_object_bytes`
- `write_rate_per_key`: 1/s on R2, unpublished elsewhere
- `delete_is_tombstone`: true on B2 by default (versioned buckets)

Advertising a flag the endpoint has not passed section 10 is the failure mode this
matrix exists to prevent.

## 10. Live probe suite for CI

Run per endpoint against a scratch bucket, record status codes and raw error
`<Code>` strings, fail the job on any deviation. Every row is something the
docs do not state or state incompletely.

1. **Addressing** — `HeadBucket` and `PutObject` with path-style forced on and
   off. Expect exactly one style to work on stock MinIO; R2 and AWS should
   accept both. On Wasabi additionally probe a GET against the wrong region
   host, documented to succeed while PUT fails [wb-api].
2. **Conditional create, concurrent** — 8 parallel `PutObject` with
   `If-None-Match: *` on an absent key. Expect one 200 and seven 412
   `PreconditionFailed`. Any 200/200 pair means the header is ignored (the B2
   and pre-fix MinIO failure mode) [adv][mi-21526].
3. **Conditional create, multipart** — upload two parts, then
   `CompleteMultipartUpload` with `If-None-Match: *` against an existing key.
   Expect 412; on R2 additionally expect `404 NoSuchUpload` for that upload id
   afterwards [r2-cw].
4. **Conditional overwrite** — `PutObject` with `If-Match` and a stale ETag
   (expect 412) and the current ETag (expect 200); `If-Match` on an absent key
   (AWS documents 404 — record the real answer, since MinIO returned 200 here
   until September 2025).
5. **Conditional complete on MinIO** — the undocumented case. Send
   `If-None-Match: *` on `CompleteMultipartUpload` and record honoured,
   ignored or rejected. Do not flip the flag on a guess.
6. **Multipart boundaries** — a part of exactly the provider minimum (B2's
   decimal 5,000,000 differs from AWS's 5 MiB by 242,880 bytes), a last part of
   0 bytes, a part one byte over the maximum, 10,001 parts. Record the error
   code each produces (`EntityTooSmall`, `EntityTooLarge`, `TooManyParts`).
7. **Ranged GET** — `bytes=a-b`, `bytes=a-`, and the suffix form `bytes=-N`.
   Expect 206 with a correct `Content-Range` for the first two; record what the
   suffix form does.
8. **Checksum round-trip** — write with the provider's documented algorithm,
   read back with `x-amz-checksum-mode: ENABLED`, confirm the header and
   `x-amz-checksum-type` return. Then send a wrong digest and confirm
   `BadDigest`. Repeat per algorithm the profile claims.
9. **Rate behaviour** — for R2, two writes to the same key inside one second
   and expect 429; elsewhere record the throttling signal (AWS 503 `Slowdown`,
   MinIO 429/507, Wasabi `RequestRateLimitExceeded`).
10. **Listing and MPU enumeration** — `ListMultipartUploads` with a prefix (on
    MinIO the exact object name) and pagination markers; `ListParts` after an
    abort (expect `NoSuchUpload`).
11. **Key-name edges** — a 1,024-byte key; a 4-byte UTF-8 character in the key
    (Wasabi documents 400); a key that is a prefix of another key (MinIO
    documents a broken `LIST` there).
12. **Stale-upload cleanup** — confirm the sweep interval so the adapter's own
    opportunistic abort does not fight it: R2 7 days, MinIO 24h, Wasabi ~31
    days, AWS and B2 only with a configured lifecycle rule.

## 11. Sources

Checked 2026-12-20 unless the provider's own page date is given.

AWS
- [aws-cw] https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
- [aws-qf] https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html
- [aws-get] https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
- [aws-int] https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html
- [aws-keys] https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html
- [aws-cons] https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html
- [aws-perf] https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-design-patterns.html
- [aws-life] https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html

Cloudflare R2
- [r2-compat] https://developers.cloudflare.com/r2/api/s3/api/
- [r2-cw] https://developers.cloudflare.com/r2/api/s3/conditional-operations/
- [r2-lim] https://developers.cloudflare.com/r2/platform/limits/
- [r2-cons] https://developers.cloudflare.com/r2/reference/consistency/
- [r2-life] https://developers.cloudflare.com/r2/buckets/object-lifecycles/
- [r2-pre] https://developers.cloudflare.com/r2/api/s3/presigned-urls/

Backblaze B2
- [b2-intro] https://www.backblaze.com/apidocs/introduction-to-the-s3-compatible-api
- [b2-put] https://www.backblaze.com/apidocs/s3-put-object
- [b2-cmp] https://www.backblaze.com/apidocs/s3-complete-multipart-upload
- [b2-create] https://www.backblaze.com/apidocs/s3-create-multipart-upload
- [b2-part] https://www.backblaze.com/apidocs/s3-upload-part
- [b2-files] https://www.backblaze.com/docs/cloud-storage-files
- [b2-large] https://www.backblaze.com/docs/cloud-storage-large-files

MinIO AIStor
- [mi-compat] https://docs.min.io/aistor/developers/s3-api-compatibility
- [mi-lim] https://docs.min.io/aistor/reference/aistor-server/thresholds/
- [mi-core] https://docs.min.io/aistor/reference/aistor-server/settings/core/
- [mi-blog] https://min.io/blog/leading-the-way-minios-conditional-write-feature-for-modern-data-workloads
- [mi-21526] https://github.com/minio/minio/issues/21526

Wasabi
- [wb-api] https://docs.wasabi.com/apidocs/wasabi-api
- [wb-intro] https://docs.wasabi.com/apidocs/rest-api-introduction
- [wb-obj] https://docs.wasabi.com/docs/working-with-buckets-and-objects
- [wb-mpu] https://docs.wasabi.com/docs/how-does-wasabi-handle-multipart-uploads
- [wb-ck] https://docs.wasabi.com/docs/additional-checksums

Independent measurement
- [adv] https://blog.accessdevops.com/blog/conditional-writes-if-none-match — 2026-12-04; used only where it is the sole evidence and flagged. Not a vendor source.

## 12. Still unconfirmed

1. **B2 conditional writes.** No first-party statement either way. One dated
   measurement says 501. Must pass sections 10.2–10.4 before the flag flips.
2. **Wasabi conditional writes, ranged GET, and the full checksum algorithm
   list.** The API reference documents variations from AWS in other areas and
   is silent here, which reads as "not implemented", but that is inference.
3. **MinIO conditional `CompleteMultipartUpload`.** Absent from the table while
   `CreateMultipartUpload` is present; the semantics of conditions on
   `CreateMultipartUpload` alone are also undocumented.
4. **Suffix ranges** (`bytes=-N`) on all five.
5. **R2 response checksum mode.**
6. **R2 addressing policy.** Both styles documented by example; no sentence
   names the canonical one for the account endpoint.
7. **MinIO and B2 consistency models** on reads after writes.
8. **B2 lifecycle support for `AbortIncompleteMultipartUpload`.**
9. **Per-provider ceilings on concurrent uploads.**
10. **AWS multipart maximum object size** is quoted as 48.8 TiB from the limits
    page; that page has historically said 5 TiB for the same figure, so re-read
    it whenever the adapter hardcodes the number.
