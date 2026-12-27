# FAQ

## Will the drive be there after a reboot?

Only if the logon task is installed, which is what `s3drive setup` writes by
default: a Task Scheduler entry (`S3Drive-Mount`) with an on-logon trigger runs
`s3drive mount --all` in your session, so the letter appears when you sign in.

The other two autostart modes exist and do not bring the drive back:

- `service` registers the SCM entry `S3Drive` (`start= auto`) and keeps it
  running, but a service has no session and a drive letter is a session object —
  the volume does not appear until you run `s3drive mount` yourself. Setup warns
  about this on the summary screen and again in its report when you pick it.
- `none` registers nothing at all: mount by hand after a reboot.

`s3drive service autostart status` tells you whether the task is in the
scheduler; `s3drive setup reconfigure` switches modes and removes whatever the
old one left.

## Does it work today?

Yes, as a drive — in a build compiled with the `winfsp-host` feature.
The storage core is built and tested — the S3 provider, the SQLite
metadata index, the two-layer cache and the namespace layer — together
with the file engine (staging, conditional commits, crash recovery),
the consistency layer and a CLI whose config, cache, status, doctor
and service commands work. On top of that, `s3drive mount` brings a
configured volume up as a drive letter (WinFsp 2.2 must be installed) —
a single bucket through a `[mounts.<name>]` table, or a chunk-based pool
through `[pool]` — and `s3drive unmount` or Ctrl+C takes it down again;
the mount lifecycle is exercised by live tests against a real volume.
`s3drive setup` installs the machine from one exe, and `s3drive update
check` asks GitHub for a newer release. What is still ahead: a scheduled
update check. The chunk engine's live contract — the env-gated run
against real endpoints — is in the tree
(`S3DRIVE_CHUNK_LIVE_*`, see
[testing providers](testing-providers.md)); it skips without an endpoint
and its first live run is still pending. See the
[status section of the README](../README.md#status).

Building without the `winfsp-host` feature gives you a binary that
does everything except mount; its `mount` command exits with code 3
and a hint to rebuild.

## Can I have more than one drive?

Yes. Give each bucket its own `[mounts.<name>]` table with its own drive
letter, and `s3drive mount --all` brings all of them up in one session:
one process per volume, held together by a small supervisor that starts
them, reports one line per mount, and takes them all down when it ends.
`s3drive mounts` says what is live (`up`, `not mounted`, `broken`), and
`mount --all` is safe to run twice — a volume that is already up is
reported as `already up`, not started again.

Each volume keeps its own index, its own staging and its own cache
budget, so the numbers in `[cache] max_size` and
`[global] max_concurrent_requests` are **per mount**, not per machine:
three mounts can hold three times the disk cache and send three times
the requests. A mount can be left out of `--all` with `enabled = false`
and still started by name. The full design is in
[multi-volume mounts](architecture/multi-mount.md).

The one thing several drives cannot share is a **managed** bucket: its keys are
entry ids from each mount's own index, so two mounts of one bucket would write
the same path to two keys and drift apart silently. Give each drive its own
bucket, or use `namespace = "native"` (paths are keys, several writers are
allowed) when two machines really do share one bucket.

## What is a pool, and when would I want one?

A `[pool]` table is a second kind of volume: one drive letter whose
bytes are spread over one or more buckets and stored as immutable
chunks — with copies or erasure-coded pieces where the pool's protection
says so, a catalog that says exactly where every piece is, and garbage
collection, rebalancing and repair as explicit commands. A single bucket
mounted directly is simpler and is the right shape for most cases; a
pool is for when one bucket is not enough room, or when the bytes should
survive more than one bucket failing. Members do not have to be distinct
buckets: each member's configured prefix is part of every physical key
the pool derives, so two members can share one bucket as long as their
prefixes are disjoint — the same prefix, or one prefix nested inside the
other, on one bucket is refused when the document loads. A pool is one writer: a second
mount of the same pool is refused, not reconciled. The design is on
[the chunk storage page](architecture/chunks.md) and the commands in
[the CLI reference](cli.md#s3drive-pool).

## I have a pool from an older build — what now?

Pools created before chunks stored whole objects and kept a v2 catalog;
this build refuses to open one until it is converted. The conversion is
`offline`: unmount the pool, make sure the document no longer carries
the removed keys (`[pool.replication]`, `mode = "attach"`), make sure the
control member has its sealed key file, and run
`s3drive pool migrate <name>` — `--dry-run` first, to see what it will
read and write. The old catalog is kept as `catalog.v2.bak` and the old
snapshots of that pool cannot be restored afterwards, so take a fresh
`pool catalog snapshot` once the migration is done. The details are in
[the chunk storage page](architecture/chunks.md#migrating-a-v2-pool).

## Which S3 providers are supported?

The provider adapter is written against `aws-sdk-s3` and targets any
S3-compatible endpoint: AWS S3, Cloudflare R2, MinIO, Backblaze B2 and
custom deployments. Support is not uniform, and the project is honest
about it:

- **AWS S3**: conditional writes (`If-Match`/`If-None-Match`) are
  documented and atomic — the basis of S3Drive's optimistic
  concurrency, and the one answer a pool's control member must give.
  Conditional deletes (`If-Match` on `DeleteObject`) are documented too.
- **Cloudflare R2**: conditional writes are documented and atomic;
  create-only conditions must be sent on the multipart *complete*
  call, which the adapter accounts for. Conditional deletes are not
  documented.
- **MinIO** and **Backblaze B2**: conditional-write semantics are not
  documented in their official pages, so optimistic concurrency cannot
  be promised there until probed against a live endpoint. (MinIO does
  document `If-Match` on `DeleteObject`; B2 documents nothing
  conditional.)

The details, with sources, are in the
[S3 provider research](research/s3-provider.md). A conformance probe
per endpoint profile precedes any claim of support.

## What is the difference between native and managed mode?

Both are namespace modes for mapping bucket keys to Windows paths
(see [namespace core](architecture/namespace.md)):

- **Native mode** maps paths to keys 1:1 under a configurable prefix.
  The bucket stays fully transparent to other S3 tools. The trade-off:
  directories are pure prefixes, so renaming a directory rewrites the
  keys of the whole subtree and is not atomic — the same limitation
  every S3 client has.
- **Managed mode** keeps an authoritative index in the bucket under a
  reserved service prefix; file data is addressed by entry id, not by
  path. Renames become cheap index operations, and empty directories
  work. The trade-off: the bucket is dedicated to S3Drive and opaque
  to other tools — and one mount owns it, because the ids that make
  renames cheap come from that mount's own index (see below).

## What happens when two clients write the same file?

In **native** mode, on providers with conditional writes, the second commit
fails with a precondition error: the local staging copy is kept and the conflict
is surfaced to the caller instead of silently overwriting the newer
remote version. On providers where conditional writes are unproven, a
commit that needs a condition is refused with that reason rather than
pretending the guarantee exists — unless the document opts into
last-writer-wins with `unconditional_commits = true`.

In **managed** mode there is no such conflict to detect: each mount's object
keys are entry ids from that mount's index, so two mounts of one bucket write
the same path to two different keys and never collide. That is why
`namespace = "managed"` accepts only `consistency = "exclusive"` (one writer,
held by a lock) or `"readonly"`; the configuration layer refuses
managed + optimistic with an explanation instead of letting the volumes drift.

## What if I want only one writer at all?

Set `consistency = "exclusive"`. The mounting volume takes a lock object
on the namespace (`<prefix>/.s3drive/locks/exclusive.json`) and a second
exclusive mount on the same prefix refuses to start, naming the machine
that holds it. Unmounting removes the lock; a mount that was killed
leaves it behind, and it stops blocking once it is a day old (a take-over
prints a warning naming the previous holder). Two things to know: the
lock only binds mounts whose document says `exclusive` — an `optimistic`
mount on the same prefix does not look for it — and the endpoint has to
have `conditional_writes = "confirmed"`, because the lock is a
conditional create. The details are in
[consistency and recovery](architecture/consistency-and-recovery.md#exclusive-mode-one-writer-by-a-lock-object).

A **managed** namespace is refused with `consistency = "optimistic"`, because
its object keys are entry ids from the mount's own index: two mounts of one
bucket would map the same path onto two keys and drift apart without ever
reporting a conflict. Managed mounts are `exclusive` (one writer) or
`readonly` (none). `optimistic` belongs to the native namespace, where the path
*is* the key and the commit's write condition catches the second writer.

## How do I send a report?

```console
s3drive doctor --bundle %USERPROFILE%\Desktop\s3drive-report
```

That writes a folder with the build and its features, the configuration as the
mount sees it, `status --json`, the doctor report, the mount list, the metric
surface and the install manifest, and prints where it went. It needs no bucket
and no mounted volume, so it works on the machine that is broken. Nothing in it
is a secret: keys live in `credentials.dpapi` and never in the document, and
every line that names a key is dropped while the bundle is written. Compress the
folder and attach it — the file list is in
[the CLI reference](cli.md#the-support-bundle).

## How does caching work?

Two layers, described in the
[architecture docs](architecture/workspace.md):

- **L1** is an in-memory cache, byte-weighed and capped by
  configuration.
- **L2** is a disk cache backed by the SQLite index, with integrity
  verification on read.

Dirty staged data — writes not yet committed to S3 — is pinned and
never evicted. The persistent transaction journal (part of the
metadata store) is what makes staged writes recoverable after a crash.

## Where do credentials live?

Never in the configuration file — and not in the OS credential store:
there is no Credential Manager entry anywhere in the code. The keys sit
in one DPAPI-encrypted file, `%ProgramData%\S3Drive\credentials.dpapi`
by default, sealed to the machine for a service install and to the
user's profile for a logon-task install (useless on another machine
either way). A mount reads that file and signs with those keys; only
`use_installer_credentials = false` switches it to the SDK's own chain
(environment variables, shared config/SSO, web identity, ECS, IMDS).
The configuration file carries endpoints, buckets, cache and retry
settings only.

## How can a filesystem sit on a flat key store?

S3 has no directories, no empty directories, no atomic rename, and it
happily stores keys Windows rejects (`CON.txt`, trailing dots). The
namespace layer validates names against Windows rules and never
silently renames, truncates or "fixes" anything — an unusable name is
a typed error naming the offending input. The design is documented in
[namespace core](architecture/namespace.md).

## What does it cost to run idle?

The resource budget is part of the design, not an afterthought: one
retry budget per operation, a bounded concurrency semaphore, one
shared HTTP client per endpoint, and background scans that are
debounced and pause between pages instead of continuously polling the
bucket. The measurable requirements are written down in the
[S3 provider research](research/s3-provider.md#8-resource-budget-binding-requirements-for-the-adapter).
