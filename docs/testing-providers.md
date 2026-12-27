# Testing the provider against a real endpoint

`crates/s3drive-provider-s3` has two layers of tests. Unit tests and the fake
store in `s3drive-fault-tests` answer "does our code do what we meant". They
cannot answer "does this bucket honour `If-None-Match: *`", "does a ranged GET
return the slice we asked for", or "is the multipart upload visible in
`list_uploads`". Those are wire facts about a provider, and the only honest way
to learn them is to talk to one.

`crates/s3drive-provider-s3/tests/provider_it.rs` is that suite. It uses the
public `ObjectStore` interface only, so it survives refactoring inside the
adapter, and every scenario runs against a bucket you point it at. It runs
against local MinIO, a Cloudflare R2 bucket, a Backblaze B2 bucket -- the code
does not know which.

## Environment

| variable | required | meaning |
| --- | --- | --- |
| `S3DRIVE_IT_ENDPOINT` | yes | base URL, e.g. `http://127.0.0.1:9000`. **Unset means the whole suite skips.** |
| `S3DRIVE_IT_BUCKET` | yes | a bucket that already exists and that the credentials may write to |
| `S3DRIVE_IT_KEY` | yes | access key id |
| `S3DRIVE_IT_SECRET` | yes | secret access key |
| `S3DRIVE_IT_REGION` | no | signing region, default `us-east-1` (`auto` on R2) |
| `S3DRIVE_IT_PROVIDER` | no | label used in the printed report, e.g. `minio`, `r2`, `b2`; default `unknown` |

Path-style addressing is forced: MinIO and B2 answer nothing else, Wasabi
recommends it, and R2 accepts it.

The suite never creates the bucket. That keeps a typo from writing into a
bucket nobody meant to touch, and creating a bucket is a one-liner for every
provider anyway.

The `providers` CI job sets all six variables itself (see below); everything in
this document is for a local run against an endpoint of your choosing.

## Getting an endpoint

### MinIO

MinIO stopped shipping pre-compiled community binaries: as of 2026-12-24
`https://dl.min.io/server/minio/release/windows-amd64/minio.exe` answers
`410 Gone`, the GitHub releases carry no assets, and the Docker Hub repository
`minio/minio` answers `404`, so the familiar
`docker run -p 9000:9000 minio/minio server /data` no longer pulls. The
downloads that remain are AIStor builds, which start but deny every S3
operation without a licence:

```
WARN: No valid license found, running in offline mode. All S3 operations are
denied. Please install a valid license using 'mc license update' to restore
service.
```

So there are three ways to get a real endpoint:

1. **Build the community server from source** (Go 1.24+):

   ```powershell
   go install github.com/minio/minio@latest
   # or: git clone https://github.com/minio/minio && cd minio && go build -o minio.exe
   $env:MINIO_ROOT_USER="minioadmin"; $env:MINIO_ROOT_PASSWORD="minioadmin"
   minio.exe server C:\temp\minio-data --address 127.0.0.1:9000
   ```

   Not verified on this workstation (no Go toolchain here); it is the
   documented build path, not a tested recipe.

2. **AIStor with a licence.** Same server, same API, plus a licence file
   (`mc license update <file>`). Until the licence is installed every S3 call
   is denied, which shows up as failures across the suite (and, for the
   conditional scenarios, as a SKIP whose stated reason is the denial code) --
   no licence, no verification.

3. **Any other S3-compatible server.** The suite is not MinIO-specific. What
   the author of this suite actually ran it against was SeaweedFS, which is a
   real object store with a real S3 front end:

   ```powershell
   # windows_amd64.zip from https://github.com/seaweedfs/seaweedfs/releases
   weed.exe server -dir=C:\temp\weed-data -s3 -s3.port=8333 `
       -master.port=9333 -volume.port=8080 -filer.port=8888 -ip=127.0.0.1
   mc alias set local http://127.0.0.1:8333 minioadmin minioadmin
   mc mb local/s3drive-it
   ```

Create the bucket once, then run the suite:

```powershell
$env:S3DRIVE_IT_ENDPOINT="http://127.0.0.1:8333"
$env:S3DRIVE_IT_BUCKET="s3drive-it"
$env:S3DRIVE_IT_KEY="minioadmin"
$env:S3DRIVE_IT_SECRET="minioadmin"
$env:S3DRIVE_IT_REGION="us-east-1"
$env:S3DRIVE_IT_PROVIDER="seaweedfs"

cargo test -p s3drive-provider-s3 --test provider_it -- --nocapture
```

`--nocapture` is what shows the `PROBE` and `SKIP` lines; without it they are
swallowed unless the test fails. The suite is split by responsibility -- 
`provider_it.rs` (the capability probe and the conditional-write scenarios),
`provider_it_objects.rs` (bytes in and out at the edges), `provider_it_listing.rs`
(pagination) and `provider_it_multipart.rs` (the upload lifecycle) -- so
`--tests` runs all four. Tests keep their own
`it/<run-uuid>/<test-name>/` prefix, so they are isolated from each other and a
parallel run cannot collide. Load is capped separately: the suite holds a
global gate that lets **one** test talk to the endpoint at a time by default,
because a single-node server answers `SlowDown: Too many simultaneous request
count` once `cargo test` fans every test thread at it -- and a suite that fails
on its own parallelism measures the endpoint's thread budget, not the contract.
Raise it for a cloud bucket with `S3DRIVE_IT_CONCURRENCY=8`.

An endpoint that accepts a request and never answers will hang the test that
made it: the adapter deliberately has no request timeout of its own (deadlines
belong to the layer above), so the CI job below carries a 20-minute job
timeout.

Without the environment the suite is green and says nothing was verified:

```
SKIP provider_it: S3DRIVE_IT_ENDPOINT is not set -- no S3-compatible endpoint
configured, so nothing in this suite touched a real provider.
```

## What a SKIP means

Three different things, and it matters which one you got:

- **`SKIP provider_it: S3DRIVE_IT_ENDPOINT is not set`** -- no endpoint, no
  verification. A green CI run of this suite proves nothing unless that line is
  absent.
- **`SKIP <test>: unsupported (code ...)`** -- the endpoint was reached and
  answered, and the answer was "I do not honour this header". The scenario is
  skipped *because a probe said so*, and the engine's obligation for such a
  profile (refuse conditional writes instead of sending a header that would be
  ignored) is asserted in the same run. This is the expected path on B2 and
  Wasabi.
- **A half-configured run panics** rather than skipping: endpoint set, key or
  bucket or credential missing. Silently skipping that would report green for
  a suite that never touched the network.

A failure is never turned into a skip. If a provider ignores a conditional
header the probe did not cover -- say `CompleteMultipartUpload` -- the scenario
fails loudly, because the adapter claimed a capability it does not have.

## In CI: the `providers` job

`.github/workflows/ci.yml` runs this suite for real in the `providers` job
(ubuntu-latest, 20-minute timeout). It exists because every other job gets the
skip path: a green tick that never touched a network. The job turns that into a
pass or a fail:

1. Downloads the pinned SeaweedFS release for Linux (`4.59`, the binary, not
   `chrislusf/seaweedfs:latest`) and checks it against the `.md5` the project
   publishes beside it. Pinned because the suite's verdict is a statement about
   *one* server version: a silent upgrade would change the answer without
   changing a line of the workflow.
2. Starts `weed server -s3` on loopback with the same flags as the local recipe
   above (S3 8333, master 9333, volume 8080, filer 8888,
   `-volume.minFreeSpace=0`) and a single-identity `s3.json`, so the run
   exercises signing instead of anonymous access. A container is deliberately
   not used: it would advertise its bridge address, and every redirect the
   gateway hands out would point somewhere the runner cannot reach as "local".
3. Waits for readiness with a deadline rather than a sleep: `curl` on the S3
   port until the gateway answers HTTP at all, then `aws s3 mb` for the bucket
   (the suite never creates one). Bucket creation is retried a few times --
   during the first seconds of a cold start the filer can answer `500`, which
   says nothing about the contract.
4. Runs all four scenario binaries with `--nocapture`, then checks the *log*
   instead of trusting the exit code: no `SKIP provider_it: S3DRIVE_IT_ENDPOINT
   is not set`, no per-scenario `SKIP`, a `PROBE` line, and at least 18 passed
   scenarios. A run that skipped is a red job here, which is the whole point.

The credentials in the job (`s3drive` / `s3drive-test-secret`) belong to the
throwaway server it starts on `127.0.0.1`; they are not a secret.

What this covers is the full contract against one real endpoint: conditional
writes (both probes come back confirmed), single objects and ranges, listing
pagination, multipart and abort. What it cannot cover is provider-specific
behaviour: B2 and Wasabi answering those same probes with "unsupported" and
being held to the engine's refusal path instead, R2's `auto` region, and the
write-checksum and key-edge rows at the end of this document. Those stay manual
runs against that provider.

To reproduce the job by hand, run the same four binaries against the same
server as in the recipe above:

```bash
cargo test -p s3drive-provider-s3 --test provider_it --test provider_it_objects \
  --test provider_it_listing --test provider_it_multipart -- --nocapture
```

and read the log the same way: `grep` for `SKIP` and for the `PROBE` lines.

## A pool of real endpoints: the chunk engine's live suite

The chunk engine has its own environment-gated live contract:
`crates/s3drive-fault-tests/tests/chunk_live.rs`. It runs a real
`S3Store` adapter against the endpoint you name, over a real catalog,
fleet, control plane and `ChunkStore` — so it measures the same path a
pool volume takes, not the adapter in isolation.

| variable | required | meaning |
| --- | --- | --- |
| `S3DRIVE_CHUNK_LIVE_ENDPOINT` | yes | base URL, e.g. `http://127.0.0.1:8333`. **Unset means all six tests print one `skip:` line and pass without touching the network.** |
| `S3DRIVE_CHUNK_LIVE_BUCKET` | yes (when the endpoint is set) | an existing bucket the credentials may write to |
| `S3DRIVE_CHUNK_LIVE_KEY` / `S3DRIVE_CHUNK_LIVE_SECRET` | yes (when the endpoint is set) | signing keys; never printed |
| `S3DRIVE_CHUNK_LIVE_REGION` | no | signing region, default `us-east-1` (`auto` for R2) |
| `S3DRIVE_CHUNK_LIVE_PROVIDER` | no | label `s3`/`r2`/`b2`/`minio`/`custom`, default `custom` |
| `S3DRIVE_CHUNK_LIVE_PREFIX` | no | an optional key prefix the whole run lives under |

The suite never creates the bucket, and a half-configured run — an
endpoint set but a key or the bucket missing — panics instead of
skipping, for the same reason the `provider_it` suite above refuses to
report green for a run that never touched the network. Every key goes
under `chunk-live/<run-uuid>/<test-name>/<member>/`, and each test
cleans up under its own unique prefix.

```powershell
$env:S3DRIVE_CHUNK_LIVE_ENDPOINT="http://127.0.0.1:8333"
$env:S3DRIVE_CHUNK_LIVE_BUCKET="s3drive-live"
$env:S3DRIVE_CHUNK_LIVE_KEY="minioadmin"
$env:S3DRIVE_CHUNK_LIVE_SECRET="minioadmin"

cargo test -p s3drive-fault-tests --test chunk_live -- --test-threads=1
```

`--test-threads=1` is deliberate: the scenarios share one bucket and one
ordering story, and a run that fans them out measures the endpoint's
thread budget. Locally without the variables the suite is green and
quiet:

```
test result: ok. 6 passed; 0 failed; 0 ignored
skip: S3DRIVE_CHUNK_LIVE_ENDPOINT is not set ...
```

The six scenarios, each a pool story on the wire:

| test | what it pins down |
| --- | --- |
| `raw_single_member_roundtrips_cow_copy_list_delete` | one member, `single`: create-new pieces, head and catalog rows, ranged reads across chunk borders and at the edges, `expected_checksum`, zero-byte files, a CoW overwrite that reuses unchanged chunks, a ref-clone `copy` that moves no bytes, keyset listing, and a conditional delete that turns the file into GC candidates |
| `mirror_two_prefix_members_serves_the_surviving_replica` | two members on one bucket, `mirror-2`: a physically deleted copy is served from the surviving replica after a remount |
| `ec42_six_prefix_members_reads_healthy_and_reconstructs_degraded` | six members, `ec-4-2`: healthy reads, reconstruction from five and from four shards, and an honest `Unavailable` at three |
| `multipart_out_of_order_parts_resume_across_remount_complete_and_conflict` | parts arrive out of order, resume across a remount, complete is idempotent, a conflicting complete is refused and cleaned, and `abort` leaves nothing |
| `conditional_head_cas_has_exactly_one_winner` | the probe first (no conditional writes → a loud failure, not a skip), then concurrent publishes of the same base: exactly one wins, the loser gets `PreconditionFailed` |
| `conditional_delete_and_gc_respect_the_provider_guard` | the delete probe under a wrong etag; a confirmed endpoint gets guarded deletes and a GC sweep that frees everything, an endpoint without the answer gets deferrals and no unconditional delete |

Honest limits of this suite as shipped: it has been compiled, type-checked
and exercised on its skip path, but **none of the authors have run it
against a real endpoint** — there were no keys in the build environment.
The first live run is still to happen (any of S3, R2, SeaweedFS 4.59);
providers without conditional writes fail the CAS scenario loudly with
the remedy in the message, by design.

What covers the chunk engine without an endpoint is the fault suite in
the same crate: `chunk_crash.rs` (the crash matrix — piece intents,
transaction states, lost answers, GC windows, multipart resumes),
`chunk_soak.rs` (a seeded oracle that writes, reads, commits and crashes
through a real catalog and fleet over fake members; `S3DRIVE_CHUNK_SOAK_SEEDS`
and `S3DRIVE_CHUNK_SOAK_STEPS` set how many seeds and steps a run
takes), `chunk_hostile.rs` (lying members, tampered control records,
forged restore envelopes) and `s3drive-manifest`'s `limits.rs` (format
caps and fuzzing at the parser boundary). Those members are real
`ObjectStore` implementations holding bytes in memory, so they answer
everything except the wire; the live suite above is the wire's half.

## What the scenarios prove

| test | what it pins down |
| --- | --- |
| `probe_reports_conditional_support_and_the_gate_agrees` | prints per-endpoint `If-None-Match` support for put and for multipart complete; proves a profile that failed the probe is *refused before the request* and writes nothing |
| `conditional_create_wins_then_fails_with_precondition_failed` | two `If-None-Match: *` writes on one key: 200 then 412, and the loser did not overwrite the winner |
| `conditional_overwrite_accepts_current_etag_and_rejects_stale_one` | `If-Match` with the current etag overwrites; with the superseded etag it is 412 and the newer bytes stay |
| `conditional_copy_refuses_an_existing_destination` | create-only copy onto an existing destination is 412 and the destination keeps its bytes |
| `conditional_multipart_complete_refuses_an_existing_key` | conditional complete is 412 and the existing object is untouched; probed separately from put, because a provider can honour one and not the other |
| `conditional_get_honours_the_etag_it_is_guarded_by` | a read guarded by a superseded etag is 412, by the current one it returns the current bytes |
| `empty_object_roundtrips_as_zero_bytes` | a zero-byte object writes, heads as zero and reads back as zero bytes |
| `single_byte_object_roundtrips` | one byte is not a special case of zero or of many |
| `eight_mebibyte_object_roundtrips_byte_for_byte` | 8 MiB through one put and one read, compared by SHA-256 (a shifted or zeroed body keeps its length, a hash does not) |
| `range_get_returns_exactly_the_requested_span` | middle slice, offset-to-EOF, and the last 64 bytes; the middle read also reports the whole object size |
| `head_reports_size_key_and_the_written_etag` | head agrees with the write: same size, same revision, same key |
| `missing_object_is_not_found` | `get` and `head` on an absent key are `NotFound` carrying the key, not provider-code soup |
| `delete_removes_only_the_named_object` | the named object is gone, its neighbour is not |
| `copy_duplicates_the_bytes` | the copy hashes equal to the source and outlives the source's deletion |
| `read_verifies_an_expected_checksum` | a matching expected checksum is verified and echoed; a wrong one is `ChecksumMismatch` and no bytes are handed out |
| `listing_walks_every_page_of_two` | five objects, `max_keys=2`: pages of 2/2/1, every key exactly once, truncation flag and continuation token agree with the walk and the walk terminates |
| `multipart_two_parts_assemble_into_the_same_bytes` | two 5 MiB parts complete into a 10 MiB object whose hash is the concatenation of the parts |
| `aborted_multipart_disappears_from_list_uploads` | `list_uploads` sees the upload before the abort, not after, and `list_parts` answers `NoSuchUpload` -- the path recovery uses after a crashed writer |

## Where this has been run

| endpoint | version | date | result |
| --- | --- | --- | --- |
| CI job `providers`, SeaweedFS release binary on `ubuntu-latest` | 4.59 | -- | not yet observed: the first run of the job is pending, see below |
| SeaweedFS, `weed server -s3` on 127.0.0.1:8333 (path-style, static keys) | 4.59 | 2026-12-24 | 17 passed, 1 failed: `empty_object_roundtrips_as_zero_bytes` (see below). Both conditional probes came back `confirmed` |
| MinIO AIStor, local binary | `RELEASE.2026-09-19T17-05-25Z` | 2026-12-24 | unusable without a licence: every S3 operation denied at the gateway |
| No endpoint configured | -- | 2026-12-24 | 18 tests green through the skip path, 0.01 s |

A "last run against X" line is worth keeping current: the capability matrix
(`research/provider-matrix.md`) is documentation, this table is evidence. The CI
row is filled in once the job has actually gone green on the runner; until then
it is a claim about the workflow, not evidence about a server.

### Not yet observed in CI

The `providers` job is written against the recipe above but has not produced a
green run on GitHub's runners: Actions is blocked on billing for this
repository, so nothing in `.github/workflows` has executed since the job was
added. Everything up to the suite itself was verified without a runner -- the
workflow parses, `actionlint` is clean, every `run:` body is valid shell, the
log-assertion step was exercised against synthetic cargo output (18 passed =
green; a per-scenario `SKIP`, the endpoint-less `SKIP`, 17 passed, or a missing
`PROBE` line = red), and the pinned release, its md5, the tarball layout
(`weed` at top level) and the image-free `weed server` invocation match what the
2026-12-24 local run used. What is unverified is the part only a runner can show:
cargo build on Linux and the suite's timing there. The first green run should
move this section and the table row from "pending" to a date.


### Fixed finding: a zero-byte object could not be read back

On SeaweedFS 4.59 the empty-object scenario used to fail, in the adapter rather
than in the test:

```
read the empty object back: Provider { code: Some("InvalidRange"),
  message: "The requested range is not satisfiable" }
```

`get_range` sent a `Range` header unconditionally, and for a zero-byte object the
only expressible request is `bytes=0-`, which is unsatisfiable by definition: a
0-byte representation has no byte 0. A strict endpoint answered `416`
(SeaweedFS did; AWS tolerates the request and returns 200 with an empty body,
which is why this never showed up on S3).

Fixed in `c30ea5a`: a whole-object read (offset 0, open-ended) now goes out as a
plain `GET` with no `Range` header, and the body length comes from
`Content-Length`. Every other span still uses `Range`, and `416` on a non-empty
span remains an error. The scenario is green against SeaweedFS 4.59
(18 of 18 live scenarios pass); the assertion was never weakened.


## What it deliberately does not cover

- **Write-time checksums.** `PutRequest.checksum` must carry the provider's own
  encoding (base64 for S3 native algorithms). Sending the wrong encoding buys a
  `BadDigest` from the provider, which tests the caller's encoding, not the
  adapter. Read-side verification is covered because it is computed locally.
- **The wire suffix range** (`bytes=-N`). `ByteRange` is start-based, so the
  trait cannot express it; the tail case is asked for as an explicit
  `[size-N, size-1]` span. Whether a provider implements the suffix form at all
  is open in the capability matrix.
- **Conditional delete with `if_none_match`.** The SDK has no such builder
  field and the adapter refuses the request pre-flight; the unit tests cover
  the refusal, and there is nothing on the wire to check.
- **Versioned buckets.** `Capabilities::versioning` is false in the harness, so
  `Revision.version_id` stays empty. Delete markers and version ids need their
  own suite with a versioned bucket.
- **Key-name edges and rate limits** (1,024-byte keys, emoji keys, 429/503
  behaviour, part-size boundaries). These are rows 1, 6, 9 and 11 of the live
  probe suite in `research/provider-matrix.md` section 10 and need a deliberate,
  provider-specific profile -- they are not part of this contract suite.
- **Every provider except SeaweedFS.** CI drives one endpoint, and it is the one
  that answers "yes" to both conditional probes. The branches that only appear
  on other providers -- B2 and Wasabi refusing a conditional header, R2's `auto`
  region, an endpoint whose `CompleteMultipartUpload` ignores `If-None-Match`
  while its `PutObject` honours it -- exist only as manual runs against that
  provider. A green `providers` job says the adapter still works against a
  demanding endpoint; it says nothing about B2, Wasabi or R2.

## Cleanup

Every test removes its objects and aborts its uploads under
`it/<run-uuid>/<test-name>/` at the end. Cleanup is best effort: a leftover
after a failed assertion is harmless and stays inside that prefix, so a later
run cannot collide with it. A tidy probe bucket is a nicer probe bucket, not a
correctness requirement.
