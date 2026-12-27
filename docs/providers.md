# Providers

A practical guide to the S3-compatible endpoints S3Drive targets: what
to put in the mount configuration, what each provider has actually
confirmed, and what to check before trusting one in production.

The source of record for every provider claim here is the
[provider capability matrix](research/provider-matrix.md) (checked
2026-12-20, with per-claim sources); this page is the operating
summary. Where a provider's documentation is silent, that is recorded
as a finding: the engine treats anything unconfirmed as unavailable.

## How the engine treats an unknown provider

The adapter's `Capabilities` default to honest-unknown: conditional
writes `Unknown` (treated as unavailable), multipart/copy/range reads
off. A commit or delete that needs a write condition fails with a typed
error (`FsError::ConditionalWritesUnavailable`, surfaced to
applications as `STATUS_MEDIA_WRITE_PROTECTED`) unless the endpoint's
capabilities say `Confirmed` — there is no silent fallback to
unconditional writes. The way to state them is
`[mounts.<name>.capabilities]` (below). The only way to write without
conditions is explicit configuration (`unconditional_commits = true` on
the mount), which trades optimistic concurrency for the provider's
last-writer-wins behaviour.

So a provider with unproven conditional writes still mounts and works;
what it does not get is the guarantee that two clients cannot silently
overwrite each other. See
[architecture/consistency-and-recovery.md](architecture/consistency-and-recovery.md)
for what that guarantee protects.

The same rule covers the upload shape. A commit that does not fit one put
goes through the multipart lifecycle, so an endpoint whose `multipart` was
never confirmed gets no upload: the commit is refused with
`FsError::MultipartUnavailable` (`STATUS_FILE_TOO_LARGE` on the volume)
before a single byte leaves the machine, and the message names the size
limit this profile really has. Commits at or below the single-put threshold
(8 MiB by default, and every empty file) still land as one conditional put,
so a provider without multipart is usable for small files and honest about
the rest.

A volume also has a size limit that is ours, not the endpoint's. Providers
number parts 1..=10 000 and reject 10 001, so no commit can be larger than
`multipart.part_size × 10 000`: 1.22 TiB with the 128 MiB default, 312.5 GiB
with 32 MiB. Two guards keep a document from promising more than that:

- the mount refuses a `volume_size` past the product with both numbers and the
  part size that would cover it, so a 1 TiB volume with a 32 MiB cut is a load
  error rather than a surprise on the first big file;
- the engine refuses a commit whose size would need part 10 001
  (`FsError::TooManyParts`, `STATUS_FILE_TOO_LARGE` on the volume) before
  `CreateMultipartUpload`, naming the `part_size` that would fit — nothing is
  uploaded, instead of 10 000 parts and a failure on the next one.

Raising the endpoint's own limits does not move that line: AWS's ~48.8 TiB
object ceiling already assumes parts of hundreds of megabytes, and its part
count stops at the same 10 000. What a volume can hold is `part_size` times
that count; the volume's `volume_size` is a claim shown to Windows and must fit
inside it.

## The mount's capability profile

The engine's defaults describe an endpoint nobody checked. Saying what the
endpoint actually honours is part of the mount document, because the
alternative — a volume that mounts and then refuses every save — is a bad
way to learn it:

```toml
[mounts.production.capabilities]
conditional_writes = "confirmed"    # If-Match / If-None-Match on put, delete, copy
conditional_complete = "confirmed"  # the same on CompleteMultipartUpload
conditional_delete = "confirmed"    # If-Match on DeleteObject
multipart = "confirmed"             # multipart at all
checksums = ["sha256"]              # checksums the endpoint accepts
addressing = "auto"                 # auto (virtual-hosted) or path (MinIO-style)
```

| Field | Values | Meaning |
| --- | --- | --- |
| `conditional_writes` | `confirmed` / `unavailable` / `unknown` | probed and honoured / probed and ignored / not probed (the default) |
| `conditional_complete` | the same three | a multipart complete may answer differently from a put; `unknown` follows `conditional_writes` |
| `conditional_delete` | the same three | `If-Match` on a delete — the axis garbage collection and piece moves rely on; measured only by `probe --write`, `unknown` follows `conditional_writes` |
| `multipart` | the same three | a commit above the single-put threshold (8 MiB by default) takes the multipart lifecycle; without it such a commit is refused before an upload starts |
| `checksums` | list of algorithm names | what `put` / `upload-part` / `complete` may carry; an empty list claims nothing |
| `addressing` | `auto` / `path` | not a probe result: `path` forces `endpoint/bucket/key`, which MinIO and most S3 clones need |

`confirmed` is a claim, not a wish: fill it in from the section 10 probe run
against this exact endpoint (see the matrix and
[testing-providers.md](testing-providers.md)). `s3drive probe --mount
<name> --write` runs that probe from the installed binary and writes the
measured table for you, so the usual way to fill this in is one command
([cli.md](cli.md#provider-capabilities-and-keys)). A mount whose document never
answers `conditional_writes` prints a note when it starts and refuses every
commit; `s3drive config validate` accepts such a document, because a mount
that can only read is a legitimate shape. Stating `multipart` or
`conditional_complete` alone is not that answer — neither of them lets a
plain put carry a condition.

### When to use `unconditional_commits`

`unconditional_commits = true` on the mount commits without a write
condition. Use it when all three hold:

1. the endpoint is confirmed to ignore conditions (so no profile is
   available), and
2. this volume is the only writer of its keys — no other client, no second
   mount, no sync tool, and
3. losing a concurrent write is acceptable, because the provider's
   behaviour is now last-writer-wins.

Everywhere else the answer is a provider with confirmed conditional writes.
The flag is deliberately not switched on by a probe failure or by a missing
profile: an engine that silently drops the guarantee is worse than one that
refuses the write.

An empty object is a readable object. A whole-object read (offset `0`,
open-ended) goes out as a plain `GET` with no `Range` header — the only
form every endpoint answers for a zero-byte object; a `Range` header is
sent only for a non-empty span. `bytes=0-` looks equivalent but is still
a range claim, and a strict endpoint answers `416 InvalidRange` when the
object is empty (AWS tolerates it, SeaweedFS 4.59 does not). A 416 on a
non-empty span remains an error: only a whole-object read may claim zero
bytes.

## Inside a pool

A pool mounts one or more buckets as one volume
([architecture](architecture/chunks.md),
[commands](cli.md#s3drive-pool)), and each bucket is a **member** with its
own entry in the pool document. The pool stores files as immutable chunks
and writes every chunk as *pieces* — one member object per piece — so
three facts about members come straight from the single-bucket rules
above:

- **A member's capabilities gate writes.** Every piece write is a
  conditional create (`If-None-Match: *`), and a member must confirm it
  honours conditions before it is offered one: the placement engine
  filters a member whose profile says otherwise out of every piece
  placement. A member without confirmed conditional writes can hold
  copies but takes no new ones. `s3drive pool member probe` measures
  each member the way `s3drive probe` measures a mount (`--write` for
  the write side); the operator states the answer with
  `pool member add --conditional-writes` when a probe is not possible.
- **Conditional deletes are a second axis, measured separately.** The pool
  deletes pieces under the etag it recorded, so a member that ignores
  `If-Match` on a delete is a member whose garbage never goes away. The
  probe measures it — but only under `--write`, because the check deletes
  its scratch object under a condition, and a read-only probe leaves the
  answer `unknown`. A member whose answer is not confirmed has its piece
  deletes deferred rather than sent unconditionally; the operator's
  `pool member add|update --conditional-delete confirmed` is still the
  opt-in when a probe is not possible, and `s3drive doctor` warns while
  the axis is unanswered.
- **The control member is the strictest one.** Heads, manifests,
  transaction records and the journal chain all live on the pinned
  control member and are all conditional writes, so a pool refuses to
  mount unless its control member states `conditional_writes =
  "confirmed"` — and its sealed credentials have to be present, because
  the chain key that signs the journal is derived from them.
- **A member's usage figure is a report with an age, not a measurement.**
  Where a provider publishes one (AWS's `BucketSizeBytes`, R2's
  `payloadSize`, B2's `byteCount`, Wasabi's `RawStorageSizeBytes`, a MinIO
  quota reading), the pool stores it with its source and the time it was
  read; it is delivered late — daily for AWS, R2 and Wasabi — and
  best-effort, so it may not arrive at all. Where a provider publishes
  none, the member simply has no reported figure: nothing is invented, and
  the pool's `Free` still exists from its own ledger. Either way the
  figure is kept strictly separate from the pool's arithmetic — `Used` is
  the *larger* of the ledger and the report, never the sum.
- **One checksum, one wire form.** The pool's checksum convention is the
  adapter's: a digest is an algorithm plus a value in that algorithm's
  wire form — base64, which is what `x-amz-checksum-sha256` carries on the
  wire. The same spelling is stored in the catalog, compared on a move and
  sent to members; hex exists only for display. A row or a plan that holds
  another spelling is a typed refusal naming both shapes, never a silent
  re-encode — re-encoding is how a value that looked right fails
  `BadDigest` on a real endpoint.

## Provider profiles

### AWS S3

| Setting | Value |
| --- | --- |
| Endpoint | `s3.<region>.amazonaws.com` (region endpoint) |
| Region | a real region |
| Addressing | virtual-hosted default; path-style allowed for general purpose buckets (directory buckets are virtual-host-only) |

Conditional writes (`If-Match` / `If-None-Match`) are documented and
atomic on `PutObject`, `CompleteMultipartUpload` and `CopyObject` —
the reference model for S3Drive's optimistic concurrency. Two
concurrent conditional creates: exactly one 200, the loser gets 412. A
concurrent delete during a conditional write returns 409
(`ConditionalRequestConflict`); a `PutObject` may be retried, a
multipart upload must be re-initiated. An in-progress multipart upload
is invisible to another client's conditional put — the later complete
fails 412, which is why the engine's commit path aborts and stops on a
conflict instead of retrying. Conditional deletes are documented too:
`DeleteObject` honours `If-Match`, the one axis of the three the
adapter uses that AWS confirms end to end.

Limits: 5 GB single request, parts 5 MiB – 5 GiB (last part free),
10,000 parts, ~48.8 TiB per object (the limits page has historically
quoted other figures for the same number — re-read it before
hardcoding), keys up to 1,024 bytes. Unfinished multipart uploads are
cleaned only by a configured lifecycle rule
(`AbortIncompleteMultipartUpload`).

### Cloudflare R2

| Setting | Value |
| --- | --- |
| Endpoint | `https://<ACCOUNT_ID>.r2.cloudflarestorage.com` |
| Region | `auto` (empty or `us-east-1` alias to it) |
| Addressing | both styles documented by example; no policy sentence — probe the account endpoint |

Conditional `PutObject` and `CompleteMultipartUpload` are documented
and atomic. Conditional `DeleteObject` is not documented — there is no
blanket guarantee here, so the probe decides. Details that matter to
the adapter: `If-Match` uses strong
comparison, `If-None-Match` weak, ETags must be double-quoted;
conditions on `CreateMultipartUpload` are checked once at initiation
and *not* stored with the upload id, so create-only semantics must send
the header on complete; a failed condition on complete **aborts the
upload** and later calls for that upload id return
`404 NoSuchUpload`. The engine's multipart flow accounts for both.

Limits: 5 TiB objects (4.995 TiB effective), 5 GiB single request and
per part, 10,000 parts, keys 1,024 bytes. R2 caps concurrent writes
**per key** at 1/second — a 429 above that; the retry policy sees it as
transient.

### Backblaze B2 (S3 API)

| Setting | Value |
| --- | --- |
| Endpoint | `s3.<region>.backblazeb2.com/<bucket>/<key>` (bucket in path) |
| Region | the account's single region; buckets cannot leave it |
| Addressing | path-style |

Conditional writes are **not documented** — the S3 `PutObject` header
table lists no conditional header, and one independent measurement
(2026-12-04) reports `501 NotImplemented` for `If-None-Match: *` on
`PUT`. Conditional deletes are in the same boat. Treat B2 as having no
optimistic concurrency until a live probe
disproves that: the engine will refuse conditional commits and ask for
the explicit opt-in above. Every bucket is versioned by default, so a
delete by name removes only the newest version.

Limits: parts 5 MB – 5 GB (decimal MB, not MiB — the minimum differs
from AWS's by 242,880 bytes), 10,000 parts, 10 TB large files; the
single-`PutObject` ceiling on the S3 API itself is undocumented. The
native model checksums parts with SHA-1; the S3-API checksum surface is
undocumented. The S3 surface is otherwise the narrowest of the five
(no IAM roles, no object tagging, only canned ACLs, HTTPS only).

### MinIO (AIStor)

| Setting | Value |
| --- | --- |
| Endpoint | the deployment FQDN |
| Region | not modelled; any string is accepted (`us-east-1` is the usual pick) |
| Addressing | path-style by default; virtual-hosted only with `MINIO_DOMAIN` (wildcard DNS + TLS SAN). Use `force_path_style = true` |

Conditional `PutObject` is documented (broader than AWS: `If-Match`
also on `DeleteObject` and `CreateMultipartUpload`), **with a
qualification**: `If-Match` against a *missing* key returned 200 and
created the object on releases before the September 2025 fix — exactly
the create-only case S3Drive depends on. Deployments older than that
fix cannot be trusted with `If-Match` even though the feature is
documented. Conditional `CompleteMultipartUpload` is **absent** from
the compatibility table, so conditional completion is unproven here
too; the documented delete header makes MinIO the one non-AWS endpoint
worth probing for the delete axis.

Limits: 5 TiB single PUT, ~48 PiB objects, parts 5 MiB – 5 TiB, keys
1,024 bytes (safe mode), user metadata capped at 2 KiB. Quirks the
engine cares about: `ListMultipartUploads` requires the exact object
name as a prefix (which matches how recovery lists uploads for one
key), and a key that is a prefix of another key makes `LIST` return an
empty result set at the collision point. Stale uploads are swept
server-wide every 24 h by default — shorter than most providers, which
the recovery grace periods comfortably exceed.

### Wasabi

| Setting | Value |
| --- | --- |
| Endpoint | `s3.wasabisys.com` or the region URL |
| Region | any string signs; `us-east-1` default |
| Addressing | both styles; path-style recommended |

Conditional writes are **not documented** — the API reference describes
variations from AWS in other areas and never mentions conditional
headers, and the error table has no `PreconditionFailed` entry.
Conditional deletes are equally undocumented. Probe
before enabling. A trap to remember: a wrong region host lets **GET**
succeed while **PUT/DELETE fail**, so a read-only smoke test will not
catch a misconfigured endpoint. Wasabi rejects 4-byte UTF-8 characters
(emoji) in file names with a 400 — for a drive mapping local filenames
to keys that is a validation rule, not a cosmetic detail.

Limits: 5 TB objects, 5 GB single PUT, parts 5 MB – 5 GB, 10,000 parts
(inherits the AWS model). MD5 is applied to every upload by default;
a precalculated checksum value is accepted only under 96 MB.
Incomplete multipart uploads are swept automatically after ~31 days.

## Conformance probe

A capability flag is only ever flipped by a live probe against a
scratch key, never by a doc quote. The full suite — twelve checks from
addressing style through conditional-write races, multipart boundaries,
checksum round-trips and stale-upload sweeps — is specified in
[provider-matrix.md section 10](research/provider-matrix.md#10-live-probe-suite-for-ci).

`docs/research/s3-provider.md` used to end with "there is no probe
binary yet". There is one: `s3drive probe`, built on the same client the
adapter uses, running the subset of section 10 that does not need a scratch
bucket of its own:

| section 10 item | `s3drive probe` |
| --- | --- |
| 10.1 addressing | yes — `HeadBucket` path-style and virtual-hosted, both tried |
| 10.2 conditional create | yes — a scratch key, then the same create again; `412` is the answer that confirms the flag |
| 10.3 conditional complete | with `--write` (it needs a multipart upload to ask) |
| 10.4 conditional overwrite | not yet (`If-Match` with a stale etag — the engine's conflict path covers it in the live suite) |
| conditional delete | with `--write` — a delete of the scratch object under a wrong etag has to fail with `412`, then a delete under the fresh etag confirms the flag |
| 10.6 multipart boundaries | with `--write`: two parts at the 5 MiB minimum; the error codes per boundary are the live suite's job |
| 10.7 ranged GET | yes — one span, compared byte for byte |
| 10.8 checksum round-trip | with `--write`: SHA256 written, read back and checked locally |
| 10.2 race (eight parallel creates) | no — the CI suite (`tests/provider_it*`) is where a race belongs |
| 10.9–10.12 rates, listing, key edges, sweeps | no — those need a bucket designed for it |

The probe writes one object under `<prefix>/.s3drive/probe/<uuid>` (plus a
two-part upload with `--write`) and deletes both again. It never claims
anything it did not ask: a check it skipped stays `unknown`, which the
engine treats as unavailable.

The conditional delete question is asked twice, because a single
question cannot tell an honoured condition from an ignored one: a
delete under the *correct* etag answers `204` on both a strict and a
condition-ignoring endpoint. So the probe first deletes under an etag
that cannot match — `412` means the header is read, `204` means it was
ignored and the object is gone — and only then deletes under the fresh
etag (`204` = confirmed). A refusal code (`501`, `InvalidArgument`, …)
is an answer too: `unavailable`, and the engine stops sending guarded
deletes. `412` on the fresh etag, a `409`, or a vanished object record
nothing (`unknown`) — they are broken expectations, not a capability
answer. Without `--write` the question is not asked at all: it deletes
the scratch object, and a profile written from a skipped check would be
a guess.

The two checks that decide the `conditional_writes` flag remain section 10.2
(one 200, then 412 on the same key — a 200 means the header is ignored)
and section 10.5 (conditional complete on MinIO — do not flip the flag on a
guess); the CI suite additionally runs eight parallel creates, where any
200/200 pair means the header is ignored.

## Before production

| Check | Why |
| --- | --- |
| Run `s3drive probe --mount <name> --write` against this exact endpoint | a doc quote is not a capability; account endpoints and custom domains behave differently, and the command records what it measured |
| Confirm conditional writes (sections 10.2–10.4) before `Confirmed` | silently ignoring `If-Match` loses other clients' writes — the failure the capability gate exists to prevent |
| Confirm conditional multipart complete (sections 10.3, 10.5) | R2 aborts the upload on a failed condition; MinIO does not document it at all |
| Confirm conditional delete (`--write`) on non-AWS endpoints | AWS documents `If-Match` on `DeleteObject`; MinIO documents it; R2, B2 and Wasabi do not — a member whose answer is not confirmed defers garbage collection |
| Verify addressing style and the region host | MinIO wants path-style; a wrong Wasabi region host passes reads and fails writes |
| Verify multipart boundaries (section 10.6) | B2's decimal 5 MB minimum is not AWS's 5 MiB; a part one byte over the maximum and 10,001 parts must produce the documented errors |
| Verify ranged GET forms (section 10.7) | one range per GET is documented; the suffix form `bytes=-N` is documented by none of the five |
| Verify stale-upload cleanup interval (section 10.12) | R2 7 days, MinIO 24 h, Wasabi ~31 days, AWS/B2 only with a lifecycle rule — the recovery grace must fit inside it |
| Check the MinIO version | `If-Match` on absent keys was broken before the September 2025 fix |
| Check name rules against your users' files | Wasabi rejects emoji in keys; MinIO breaks `LIST` at prefix collisions |
| Decide the trade for unproven providers | mount without optimistic concurrency (explicit `unconditional_commits`), or choose a provider with confirmed conditional writes |
