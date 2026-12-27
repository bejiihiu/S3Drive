# Changelog

All notable changes to S3Drive are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Releases are cut from this file: on the tag, `[Unreleased]` becomes
`## [X.Y.Z] - YYYY-MM-DD` and a fresh `[Unreleased]` opens above it. The tag
and `[workspace.package] version` must agree, so the changelog entry, the
version bump and the tag ship together — see
[docs/release.md](docs/release.md).

## [Unreleased]

### Breaking

- **Pool storage is chunk-based, and the old whole-object pool is gone.**
  A pool volume now stores every file as immutable chunks placed across
  its members as pieces, with manifest generations, a copy-on-write plan,
  garbage collection, per-piece rebalancing and repair. The whole-object
  pool — the `s3drive-federation` crate, its `objects`/`locations` catalog
  tables, its placement by file, its import/attach modes, its recovery and
  its CLI semantics — is removed. See
  [docs/architecture/chunks.md](docs/architecture/chunks.md).
  An existing pool does not open until it is converted (below).
- **The pool catalog is schema v3.** Opening a v2 catalog is a typed
  refusal that names `s3drive pool migrate`; the conversion is offline,
  resumable and keeps the old file as `catalog.v2.bak`. The old pool
  snapshots are not restorable afterwards — the chunk snapshot format has
  no compatibility with them — so take a fresh
  `s3drive pool catalog snapshot` once migrated.
- **A pool's control member needs sealed credentials and confirmed
  conditional writes.** The control chain key (which signs the journal,
  and with `dedup = "pool"` also derives chunk ids) is derived from the
  control member's sealed secret, and heads and journal records are
  conditional writes; a control member that signs with the SDK chain or
  has not confirmed conditional writes now refuses to mount. `s3drive
  doctor` checks both.
- **Removed configuration keys.** `[pool.replication]`,
  `[[pool.replication.rules]]` and `[[pool.members]] mode = "attach"` are
  refused at load, each refusal naming the key and the replacement
  (protection lives in `[pool.chunks]`; a foreign bucket is ingested with
  `mode = "import"` plus `s3drive pool import`). `[pool] volume_size` is
  refused too: a pool's total comes from its capacity mode.
- **Changed JSON schemas.** `s3drive status --json` is schema 2 (the pool
  block is back, on the chunk model), `s3drive pool status --json` is
  schema 3, `doctor --bundle`'s `pool.json` is schema 2 and `bundle.json`
  is schema 2. A script that parsed the whole-object shapes needs
  updating.
- **Flat pool CLI.** There is no `pool chunks` subtree and no
  whole-object flags: `pool import` takes `--prefix/--remove-source`
  (the old `--adopt/--copy/--policy` are gone), `pool verify` takes
  `--deep/--sample/--chunk/--member`, and two new pool exit codes exist
  (`25` integrity, `26` chunk-model refusal) beside the five the pool
  already had.

### Added

- The chunk storage engine for pools (`s3drive-chunk` and its crates):
  every file is cut into fixed-size chunks (16 MiB default; 4, 8, 32 and
  64 MiB selectable), each chunk is immutable and digest-verified per
  1 MiB block, and a file version is an immutable canonical-CBOR manifest
  generation with its own revision (`c<generation>-<digest>`), so
  editing a large file re-sends only the chunks that changed.
- Durability modes for pool data (`[pool.chunks].protection`):
  `single` (one piece), `mirror-2` (two pieces on distinct declared
  failure domains) and `ec-4-2` (systematic Reed-Solomon 4+2 — six shard
  objects, 1.5× storage, any four verified shards rebuild a missing one),
  with per-directory rules (`[[pool.chunks.rules]]`, longest prefix wins).
- Piece placement across members: the placement engine chooses a member
  per piece under the directory rules, and the mirror/EC distinct-domain
  rule is a hard filter, not a hope. A member that has not confirmed
  conditional writes is never offered a piece.
- Content dedup inside a pool: `dedup = "pool"` keys chunk ids from the
  control chain key, so identical content is stored once; `off` (the
  default) keeps ids random and stores no content hash anywhere.
- Garbage collection for pool data: `s3drive pool gc` marks unreachable
  chunks, sweeps them after a grace period with re-checks and conditional
  deletes (a delete without a recorded etag is deferred, never sent
  unconditionally), and sweeps orphaned manifests and heads on the
  control member. `s3drive pool snapshot create/list/show/delete` pin
  generations so their chunks survive GC.
- Capacity that speaks chunks: the pool reports logical, unique, stored
  data, parity and physical bytes, and the drive letter's total/free are
  the allocation numbers under the default protection (a mirror divides
  by two, EC by 1.5), so Windows sees how many logical bytes fit, not how
  many raw ones.
- `s3drive pool migrate` — the offline, resumable v2→v3 converter, with
  `--dry-run` pricing and `--max-bytes` budgeting; old copies are deleted
  only after the new generation verifies, and the v2 catalog is kept as
  `catalog.v2.bak` for rollback.
- `s3drive pool head` and `s3drive pool manifest` read a file's head
  record and decode a manifest generation; `s3drive pool catalog
  restore` rebuilds a catalog from the signed snapshot and MAC-chained
  records on the control member (the chunk format only — a local
  envelope file is not a restore source); `s3drive pool rebuild-index`
  adopts the catalog's files into the mount index, including foreign
  keys ingested by `pool import`.
- Chunk crash, soak and hostile test suites: the crash matrix over piece
  intents, transaction states, lost answers, GC windows and multipart
  resumes; a seeded oracle soak; and hostile-member scenarios (wrong
  bytes, tampered control records, forged restore envelopes) that pin
  the engine's fail-closed answers.
- The probe measures conditional deletes. `s3drive probe --write` and
  `s3drive pool member probe <pool> <id> --write` ask the endpoint to
  delete its scratch object under `If-Match` — first under an etag that
  cannot match (`412` proves the header is read; a `204` there means it
  was ignored), then under the fresh one (`204` = confirmed) — and
  record the answer as `conditional_delete` in `[capabilities]`. Without
  `--write` the question is not asked and the answer stays `unknown`
  (a member probe keeps the operator's stated answer instead of
  overwriting it). `s3drive doctor` warns while the axis is unanswered —
  a new `pool conditional delete` pool check for members, and a mount
  warning when commits are guarded but deletes are not — and the
  installer's endpoint check notes the same without blocking the
  install. Unattended files accept `conditional_delete` in
  `[capabilities]`.
- The chunk engine's live contract and benchmark: an environment-gated
  `chunk_live` suite (`S3DRIVE_CHUNK_LIVE_*`) that runs a real S3
  adapter over a real catalog, fleet and control plane through six
  scenarios — raw round-trip with CoW/copy/list/delete, a mirror that
  serves the surviving replica, EC reconstruction at five and four
  shards, multipart resume across a remount, a concurrent head CAS with
  exactly one winner, and conditional deletes with GC deferral — plus a
  `cargo bench --bench chunks` target (13 measurements: chunk digests,
  split/plan, the CoW plan, EC encode and reconstruct, the block cache).
  Both skip or stay cheap without an endpoint; see
  [docs/testing-providers.md](docs/testing-providers.md) and
  [docs/benchmarks.md](docs/benchmarks.md).
- Chunk metrics: seventeen names under `s3drive_chunks_` (writes, reads,
  bytes, reuse, block cache, erasure, integrity failures, transactions by
  outcome, GC, rebalance, manifest fetches) — see
  [docs/observability.md](docs/observability.md).

### Changed

- Pool volumes mount with their own recovery first: piece intents and
  chunk transactions are settled before the filesystem journal, so a
  piece that never landed cannot be mistaken for a file the drive should
  show. `mount --sweep` also clears stale chunk spool directories and
  uploads; `--readonly` is now a pool flag (no lock, no recovery, and
  refused while unfinished work remains).
- `s3drive status` and `s3drive doctor` are chunk-aware: the pool block
  reports the chunk numbers, a `healthy`/`degraded` state with reasons,
  and stale open work; doctor runs eleven pool checks (catalog schema,
  registry, the control key and its confirmed writes, confirmed
  conditional deletes, declared domains, open work, GC candidates,
  ledger-vs-pieces, refs, legacy records).
- `pool verify` compares manifests, refs, pieces and the ledger, with
  `--deep` reading every chunk and shard whole; `pool repair`
  reconstructs missing EC shards from four verified ones and mirror
  copies from a verified sibling, always onto a domain the survivors do
  not hold; `pool rebalance` moves pieces under byte and operation
  budgets, a rate cap and a concurrency cap.
- Benchmarks follow the model: the placement, capacity and catalog
  targets measure pieces and the v3 chunk catalog, and the federation
  targets are gone.
- The documentation matches what shipped: the provider guide, the CLI
  reference and the installer describe the measured conditional delete
  (the two-step `--write` probe, the doctor warnings, the installer
  note), the benchmark guide carries the `chunks` target with indicative
  numbers, the testing guide documents the chunk engine's live suite,
  and the chunk storage page records the shipped read-path fixes.
- `s3drive pool rebalance` and `s3drive pool member drain` now emit
  `s3drive_chunks_rebalance_bytes_moved_total` — the metric was in the
  documented surface, but nothing filled it until now.
- A commit that finds the one active transaction slot for its file and
  next generation already taken — two writers starting from the same
  base generation — answers the filesystem's precondition failure,
  naming the transaction that holds the slot, instead of an opaque
  catalog error.
- `s3drive doctor` warns when `pool.chunks.gc_grace_hours` is 0: without
  a grace, a sweep deletes a chunk the moment it becomes unreachable.
- Internal cleanups with no behaviour change: the pool `verify` and
  `member` commands and the transaction recovery/restore modules were
  split into single-responsibility files under the size rules, the piece
  provenance formulas have one home in `s3drive-pool`, and the chunk
  vocabulary (`ChunkId`/`FileRef`/`ChunkEncoding`/`Protection`) is owned
  by `s3drive-manifest` and re-exported, not copied.

### Fixed

- `s3drive pool catalog restore` now asks the members what they hold:
  every piece object of a live generation or pinned snapshot is checked
  on its member's adapter (a HEAD comparing presence, the expected size
  and the recorded etag), and a disagreement refuses with exit `24`
  writing nothing; a member that cannot answer is an honest failure
  (exit `1`), not a silent pass. `--dry-run` runs the same pass.
- Two members of one pool share a bucket only with disjoint prefixes:
  equal or nested `prefix` values on the same `(endpoint, bucket)` are
  refused when the document loads (the message names both members), and
  `pool import` skips keys under another member's prefix on the same
  bucket as a second guard.
- `[pool.chunks].max_manifest_bytes` above the 64 MiB default now
  reaches the publish path and the control plane: values up to 256 MiB
  were accepted by the document but silently capped at 64 MiB before.
- An object key over S3's 1024-byte limit — the member prefix included —
  is refused before any member is asked, on every operation, instead of
  failing late at the provider.

- Three hostile findings closed. A read whose `expected_checksum` is not
  SHA-256 over the whole file is refused before any member is asked,
  instead of after the bytes arrived. A publish whose manifest
  references a missing, unready or mismatched chunk is aborted before
  the manifest or head is written — the head can no longer name a
  generation the catalog cannot back. And a replica that answers wrong
  bytes is marked `stale` in the catalog on the read path (best effort,
  confirmed mismatches only), so the next read starts elsewhere without
  waiting for `pool verify`.

### Removed

- The `s3drive-federation` crate and every whole-object pool path: the
  whole-object `objects`/`locations` catalog tables, file-level
  placement and admission, whole-object multipart/read/write/import/
  recovery, the old pool CLI semantics and their tests and benchmarks.
- The `attach` member mode and its passthrough, `[pool.replication]`,
  `[[pool.replication.rules]]`, and the old `pool import`
  `--adopt/--copy/--policy` flags (see Breaking above for the
  replacements).

### Migration notes

For an existing pool, in order:

1. Unmount it. The conversion takes the pool's exclusive lock.
2. Edit the document: remove `[pool.replication]` and any
   `mode = "attach"` member (the refused keys are named with their
   replacement); `s3drive config validate` says what is left. Protections
   move to `[pool.chunks].protection` and `[[pool.chunks.rules]]`.
3. Make sure the control member has usable sealed credentials
   (`s3drive pool member add <pool> <id> --write-config` seals them) and
   states `conditional_writes = "confirmed"` — measure it with
   `s3drive pool member probe <pool> <id>` if unsure.
4. `s3drive pool migrate <name> --dry-run` to see the size, then the real
   run (optionally split with `--max-bytes` and continued with
   `--resume`). Exit `25` means some files failed and are listed;
   re-run to finish them.
5. After the swap: mount again (the first open adopts the new
   revisions), run `s3drive pool rebuild-index <name>` so the drive
   shows the converted files, and take a fresh
   `s3drive pool catalog snapshot <name>`.
6. Rollback, if needed: stop, restore `catalog.v2.bak` over
   `catalog.db`, run the previous build. Bytes the migration wrote are
   ignored by the old build and can be deleted by hand.

Single-bucket mounts (`[mounts.<name>]`) are not affected: they do not
go through the pool storage at all.

## [0.1.0] - 2026-12-25

### Added

- Conflicts are a product feature instead of a dead end (`s3drive-config`,
  `s3drive-fs`, `s3drive-cli`, `s3drive-consistency`). A commit that loses its
  conditional write now copies the local bytes into
  `mounts/<name>/conflicts` before anything else happens, writes the JSON record
  that `status` and `doctor` already read, and acts on the new
  `[mounts.<name>] on_conflict` policy (`manual`, the default: park the file and
  return `FsError::Conflict` with both paths; `local`: copy the bucket's version
  to `<id>.remote`, then overwrite under the revision just read; `remote`: adopt
  the bucket's revision and release staging). `s3drive conflicts list` shows the
  parked writes (text or `--json`), `s3drive conflicts resolve <NAME> <ID>
  --keep local|remote` decides one through the same commit machinery a mount
  uses, and a policy that cannot see the bucket's side — a dead endpoint, a
  vanished object, a second writer between the look and the put — parks the
  record instead of guessing. A crash-resumed put takes the same path, and a
  record written before the `size` field existed still parses.
  See [docs/architecture/consistency-and-recovery.md](docs/architecture/consistency-and-recovery.md#conflicts)
  and [docs/cli.md](docs/cli.md#resolving-conflicts).
- Namespace discovery and the catalog in the bucket (`s3drive-catalog`,
  `s3drive-cli`, `s3drive-fs`, `s3drive-metadata`): the engine never listed a
  bucket, so a mount of a bucket that already had objects in it looked like an
  empty volume and another client's new names never appeared. Two verbs now
  close that gap. `s3drive namespace rebuild [NAME]` walks the bucket (one
  listing per directory prefix, four in flight, one writer) and imports what
  the index does not know yet — native mounts get the tree with each object's
  size, etag and `LastModified`; managed mounts get a count of service and
  foreign objects and no entries. It is idempotent (a second pass imports
  nothing), reports progress every 25 pages, stops between pages on Ctrl+C
  (exit 4, the import so far stays) and counts Windows-unusable keys instead of
  renaming them; `mount --rebuild-index` runs the same pass before recovery and
  before the drive letter exists, and refuses `--all`. `--json` prints the
  report as one document. Managed trees gain a control plane in the bucket:
  every create, rename, commit and purge writes
  `<service prefix>/catalog/entries/<id>.json`, a clean unmount writes
  `<service prefix>/catalog/snapshot.json`, and `s3drive namespace restore
  [NAME]` rebuilds an empty index from them — keeping the entry ids the data
  objects are keyed by, inserting parents first, and refusing with a typed
  `Inconsistent` error when the snapshot and the records disagree. A catalog
  write that fails never fails the filesystem operation; it is counted and
  reported at unmount. See
  [docs/architecture/namespace.md](docs/architecture/namespace.md#discovery-a-bucket-that-existed-before-the-volume)
  and
  [docs/cli.md](docs/cli.md#indexing-a-bucket-that-already-has-files).
- `s3drive doctor --bundle <dir>` (`s3drive-cli`): the pre-flight check now
  writes the folder a support ticket needs — build and features, the
  configuration as this build reads it (re-printed through the parser, and
  anything that came from a hand-edited file passed through a line filter that
  drops every line naming a key), `status --json`, the doctor report, the mount
  list with presence, the log note (this build writes to the Windows event log,
  not to a file), the metric surface, the install manifest, and `bundle.json`
  listing what went in. A directory rather than an archive on purpose: Windows
  has no `tar`, and a zip writer would be a dependency for a feature that exists
  to work when nothing else does. It needs no bucket, no mounted volume and no
  working document — a document that does not parse becomes `config.error.txt`
  — and it never carries a key or the DPAPI blob. The exit code stays the
  report's (0 clean, 1 with a failed check), and the folder is written either
  way. See [docs/cli.md](docs/cli.md#the-support-bundle).

- `s3drive probe` (`s3drive-cli`, `s3drive-provider-s3`): a live capability
  measurement for one mount's endpoint. `HeadBucket` in both addressing styles,
  a conditional create on a scratch key under the mount's prefix
  (`If-None-Match: *` answering `200` and then `412`), and a ranged read that is
  compared byte for byte; `--write` adds a SHA256 round-trip and a two-part
  (5 MiB per part) multipart upload, runs only when asked, and records the
  measured `[mounts.<name>.capabilities]` table in the document — previous file
  copied to `<config>.bak`, the edit confined to that one table (comments and
  ordering survive), the new text renamed into place, the diff printed. The
  probe deletes its scratch object and aborts its upload before returning; an
  endpoint that never answered fails the command (exit 1) instead of producing a
  profile, and one that answered "no" leaves the profile unproven (exit 5).
  `s3drive doctor` now reports an unproven profile as a WARN naming that
  command, and the setup wizard probes the endpoint before it writes the
  configuration instead of installing a volume that mounts and refuses every
  save (the installer takes the probe as an injected `Prober` — it still carries
  no S3 client; the unattended file gained `probe = true` and an optional
  `[capabilities]` section, mutually exclusive by design).

- External changes are found at open (`s3drive-fs`, `s3drive-config`,
  `s3drive-cli`): the first look at a file now `HEAD`s its object and adopts
  the size and revision another client moved — the entry is dated with the
  moment the difference was noticed, not with a time from the bucket, since
  an S3 `HeadObject` answer carries no modifiable timestamp to adopt. So the
  volume
  stops handing out metadata nobody has checked since. The adopted revision is
  also the base of the next commit, which turns the first write after an
  external change from a false conflict into a successful commit; a vanished
  object is `FsError::NotFound` (`STATUS_OBJECT_NAME_NOT_FOUND`) instead of an
  empty file, and a dead endpoint leaves the index in charge of reads with a
  warning. `[mounts.<name>] revalidate_on_open` (default `true`) and
  `revalidate_ttl_ms` (default `5000`, `0` = every open) decide the price; no
  timers, no polling, one `head` per entry per window. The read model is now
  written down in
  [docs/architecture/consistency-and-recovery.md](docs/architecture/consistency-and-recovery.md#external-changes-and-the-consistency-model).

- Live metrics in the release build (`s3drive-cli`, `.github/workflows/release.yml`):
  the shipped `s3drive.exe` is built with `winfsp-host` **and** `metrics`, so
  `s3drive metrics`, `s3drive metrics --serve` and
  `s3drive mount --metrics-listen ADDR` answer on an installed machine instead
  of reporting "metrics are not enabled in this build" — which is what a release
  built from the previous flag combination did, against a CHANGELOG and an
  observability guide that sold them. The release smoke now runs `s3drive
  metrics` and fails the tag unless it prints a sample; a `winfsp-metrics` CI
  job builds the exact release line, the one combination no other job compiled.
- Recovery and orphan counters reach the scrape (`s3drive-cli`): the CLI's
  `metrics` feature now enables `s3drive-consistency/metrics`. `mount` runs that
  crate's journal pass and orphan sweep before the drive letter exists, so the
  counters were being compiled as no-ops and `s3drive_consistency_*` never
  appeared even in a metrics build.
- Live metrics of a mounted volume (`s3drive-cli`): `s3drive mount
  --metrics-listen ADDR` answers `GET /metrics`
  from inside the mounting process, on one named thread that exists only
  when the flag is given and stops with the unmount; the endpoint binds
  loopback unless `--allow-remote` is passed. The file engine now reports
  bytes read and written, read/write operation counts, io and metadata
  latency histograms, and the upload queue depth and parts on the wire
  (`s3drive-fs`). See
  [docs/observability.md](docs/observability.md#watching-a-mounted-volume).
- Multi-volume mounts (`s3drive-cli`): `s3drive mount --all` is a launcher
  that starts one `s3drive mount <name>` process per enabled mount, holds
  them in a Job Object that kills them with it, checks their start-up for a
  bounded 30 seconds and then blocks in one `WaitForMultipleObjects`;
  `s3drive unmount --all` fans out over the per-mount stop events;
  `s3drive mounts` answers `up` / `not mounted` / `broken` for each
  configured mount and `status` carries the same marker. The logon task,
  the installer and repair keep launching `mount --all`, which now mounts
  the whole document instead of being refused — see
  [docs/architecture/multi-mount.md](docs/architecture/multi-mount.md).
- A mount can be left out of `--all` with `enabled = false`
  (`s3drive-config`); it stays configured, keeps its drive letter, and is
  still mountable by name.
- A dead dispatcher ends the mount (`s3drive-winfsp`): when WinFsp reports
  an abnormal dispatcher stop, the process releases the letter and exits
  `1` instead of waiting forever on an event nobody will set.
- Updates take the mounts down first (`s3drive-updater`): `apply` runs
  `s3drive unmount --all` before stopping the service, reports a drive
  that will not let go as a typed `MountInUse` error, and asks the logon
  task to mount again after a healthy swap.
- Selective pinning (`s3drive-cache`, `s3drive-config`, `s3drive-cli`):
  keeping a file local is a product feature instead of a library call.
  `[mounts.<name>] pins = ["photos/2024", "docs/report.pdf"]` warms and pins
  those paths on the way up, `s3drive cache pin|unpin <path>` does the same by
  hand straight on the block directory (no engine, so the volume does not have
  to be mounted), and `s3drive status` reports the pinned byte total next to
  the dirty count, read without opening an engine. Pinning flips the flag
  eviction already respects, so it is the existing policy aimed at files; dirty
  blocks are left alone, a pin list that would push pinned data past
  `cache.max_size` is skipped and reported instead of applied, and unpin only
  clears the pins: the bytes become reclaimable again and go at the next
  insert-driven eviction, not inside the unpin call itself. See
  [docs/cli.md](docs/cli.md#pinning-and-prefetching) and
  [docs/architecture/storage-and-cache.md](docs/architecture/storage-and-cache.md#pinning-and-warming).
- Prefetch, reachable (`s3drive-cache`, `s3drive-cli`): `CacheEngine::prefetch`
  was library surface nobody called. `s3drive cache prefetch <path>` fetches a
  path's blocks into the cache through the same store, block size and budgets a
  mount uses, under the prefetch semaphore, cancellable with Ctrl+C, and reports
  what it moved. `PrefetchReport` gained `fetched_bytes`; the cache counts
  `prefetch_fetches`/`prefetch_bytes` in its snapshot and, with the `metrics`
  feature, on the process surface (`s3drive_cache_prefetch_fetches_total`,
  `s3drive_cache_prefetch_bytes_total`, and the `s3drive_cache_pinned_bytes`
  gauge).
- Block cache (`s3drive-config`): `cache.read_ahead_blocks` is the inline
  read-ahead window `cache_mode = "aggressive"` uses (default 2, `0` off,
  capped at 256). It was a cache-crate field nothing could set, so aggressive
  mode always read two blocks ahead; now the document decides, and the window
  still runs inside the permit the triggering read holds.
- Core value types and contracts (`s3drive-core`): object keys, file
  ids, revisions and etags, byte ranges, conditional read/write
  requests, checksums, multipart part types and listing outcomes.
- Storage contract (`s3drive-storage`): the `ObjectStore` trait over
  one bucket of file objects — ranged get, conditional put, head,
  list page, delete, copy and the multipart lifecycle, with
  cancellation on every call.
- Shared utilities (`s3drive-utils`): human byte-size parsing and the
  centralized retry policy (exponential backoff, equal jitter, cap,
  cancellation-aware).
- Configuration (`s3drive-config`): TOML configuration with global,
  cache and per-mount sections (multipart, retry, volume size,
  `capabilities`), validation and `S3DRIVE_*` environment overrides;
  credentials are never stored in the file, only the path of the key
  file.
- Credentials (`s3drive-credentials`): the DPAPI-sealed key file as one
  shared payload plus one `CryptProtectData`/`CryptUnprotectData` pair,
  written by `s3drive setup` and read by `s3drive mount`. A mount whose
  key file is missing stops instead of falling back to the SDK chain.
- Mount capabilities (`s3drive-cli`): `[mounts.<name>.capabilities]`
  reaches the adapter, so a confirmed endpoint can commit;
  `conditional_complete` gates the multipart complete separately from
  the put, and `unconditional_commits` is the documented escape hatch.
  A mount whose document states no profile says so before serving.
- Exclusive mounts (`s3drive-cli`): `consistency = "exclusive"` is enforced
  instead of only parsed. A mount writes
  `<prefix>/.s3drive/locks/exclusive.json` with a conditional create before
  it settles anything, so a second exclusive mount on the same prefix is
  turned away and told which machine holds it; a clean unmount removes the
  lock (conditionally, so a lock that changed hands stays), a mount that
  fails gives it back, and a lock a killed mount left behind stops blocking
  once it is past its 24-hour TTL — with a warning naming the previous
  holder. The document is refused at load when `exclusive` is asked for on
  an endpoint without `conditional_writes = "confirmed"`, because the lock
  is a conditional create. See
  [docs/architecture/consistency-and-recovery.md](docs/architecture/consistency-and-recovery.md#exclusive-mode-one-writer-by-a-lock-object).
- Telemetry (`s3drive-telemetry`): one-shot `tracing` initialization
  with `EnvFilter` and optional JSON output.
- Namespace core (`s3drive-namespace`): Windows-safe path validation
  (reserved device names, trailing characters, case rules, length
  limits), native and managed key mapping, and the in-memory metadata
  index with two-phase delete semantics.
- S3 provider (`s3drive-provider-s3`): `ObjectStore` adapter over
  `aws-sdk-s3`, conditional writes, multipart including in-progress
  upload listing; MinIO integration is environment-gated.
- Metadata store (`s3drive-metadata`): SQLite (WAL) index with ordered
  migrations, a persistent transaction journal and a staging registry
  for crash recovery.
- Block cache (`s3drive-cache`): byte-bounded in-memory L1 and a
  BLAKE3-verified disk L2, with dirty/pinned protection — staged data
  is never evicted.
- Consistency layer (`s3drive-consistency`): crash recovery over the
  journal, revision-conflict resolution (the local copy is saved before
  any keep/discard decision) and orphan sweeps for staging and
  interrupted multipart uploads.
- File engine (`s3drive-fs`): Windows file semantics over the
  namespace index, block cache and object store — open handles with
  shared staging, conditional commits with journal + entry landed in
  one transaction, delete-pending, indexed rename and recovery.
- Windows service shell (`s3drive-service`): SCM control through
  `sc.exe`, the service runner with a stop token, and the logon-task
  autostart for interactive mounts; session-0 mount requests are
  refused, not faked.
- CLI (`s3drive-cli`): `config validate/show`, `cache inspect/clear`,
  `status`, `doctor`, the full `service` surface, and `mount`/`unmount`
  that in a `winfsp-host` build run a real volume (see below) and in a
  plain build report the distinct "engine not linked" exit code.
- WinFsp adapter (`s3drive-winfsp`): the full callback surface over the
  file engine — the exhaustive NTSTATUS mapping, volume parameters derived
  from configuration, names, file info, open/create/overwrite, listings,
  security descriptors, delete-pending, sizes and timestamps, rename, and
  the dispatcher-to-Tokio bridge with per-class deadlines and a clean
  shutdown. A live compatibility harness (below) exercises it against a
  real WinFsp volume; what the adapter refuses, and what the live matrix
  still does not cover, is stated in
  [docs/architecture/winfsp-adapter.md](docs/architecture/winfsp-adapter.md).
- Mount lifecycle (`s3drive-winfsp`, `s3drive-cli`): a configured
  bucket mounts as a drive letter in a foreground `s3drive mount`
  process when the CLI is built with the `winfsp-host` feature;
  `s3drive unmount` reaches it across processes through a
  session-local named event and waits for the letter to disappear;
  Ctrl+C takes the same clean path down. Without the feature the
  commands keep the distinct "engine not linked" exit code (3).
- Mount configuration (`s3drive-config`): per-mount
  `dispatcher_threads` (default 8, 1..=64) and a `deadlines` section
  (`metadata_ms`/`io_ms`/`commit_ms`, defaults 30000/120000/300000,
  bounded to 1 s..1 h, non-decreasing across classes); the process-wide
  `global.max_concurrent_requests` caps provider requests.
- Mount recovery (`s3drive-cli`): `s3drive mount` settles what an earlier
  crash left behind before the drive letter exists — the consistency pass
  over the journal, an orphan sweep of the staging root, and the engine's
  own scan that finishes the interrupted puts — and prints a line per
  pass. `--sweep` turns the orphan report into a removal (nothing dirty or
  pinned is touched), `--no-recover` mounts on top of the wreckage for
  diagnostics and warns. A bucket that does not answer costs the remote
  half of the passes, never the mount; see
  [docs/cli.md](docs/cli.md) and
  [docs/architecture/consistency-and-recovery.md](docs/architecture/consistency-and-recovery.md).
- Live mount tests (`s3drive-winfsp`): a compatibility harness that
  runs against a real WinFsp volume, environment-gated so plain test
  runs skip it; a CI job exercises it on a WinFsp runner.
- Self-updater (`s3drive-updater`): a crate and an `update` verb in the
  shipped executable that check GitHub Releases, verify a downloaded
  artifact, swap the installed binary in place with a staging directory
  next to it and roll back on failure.
- Installer (`s3drive-installer`): wizard, unattended install, repair,
  reconfigure and uninstall, reachable as `s3drive setup` in the shipped
  executable (the `installer` crate binary remains for CI), with the
  collected plan validated against the configuration layer.
- Release pipeline (`.github/workflows/release.yml`): a `v*` tag builds
  `s3drive-cli` on the msvc host (setup and update are default features, so the
  wizard and the updater are inside that one executable), checks the tag
  against `[workspace.package] version`, smoke-runs `--version`,
  `setup --help` and `update --version`, publishes a single `s3drive.exe` plus
  `SHA256SUMS.txt`, and fails if any published asset digest does not match the
  local hash.
- Fault injection suite (`s3drive-fault-tests`): one-shot store faults
  (dropped part uploads, lost multipart completions, 412/409, short 206,
  failing aborts), crash windows against real SQLite WAL + staging + cache,
  corruption runs over blocks, sidecars, database and WAL, seeded schedules,
  writer/reader races, and an environment-gated process-kill test.
- Provider contract CI (`.github/workflows/ci.yml`): a `providers` job downloads
  a pinned SeaweedFS release, starts its S3 gateway on the runner, creates the
  bucket and runs the whole live provider suite against it, then fails the build
  when any scenario skipped — a suite that skips for lack of `S3DRIVE_IT_ENDPOINT`
  is green while proving nothing.
- Documentation: workspace, namespace and WinFsp adapter architecture,
  WinFsp API research and a working WinFsp↔Tokio bridge spike, S3
  provider research plus a provider capability matrix, crate selection,
  a core audit, and user guides (getting started, CLI reference, FAQ).
- Project files: AGPL-3.0 license, README, issue and pull request
  templates, contribution guide, code of conduct, security policy,
  changelog and CI workflow.
- Benchmarks (`s3drive-bench`): Criterion suites over the hot paths —
  key and path validation, case folding, conversions, the config size
  parser and retry maths; the cache's L1, L2, single-flight and
  eviction paths; index lookup, listing and subtree rename; staging
  reads and writes plus the multipart commit. Development-only
  (`publish = false`, `criterion` in dev-dependencies, `harness =
  false`), never run in CI; see [docs/benchmarks.md](docs/benchmarks.md).
- Metrics (`s3drive-telemetry`): a named counter surface over the
  `metrics` facade — cache hits/misses/fetches/evictions/hash
  failures, file-engine opens, commits, commit latency, conflicts,
  failures by class, recovery outcomes, an in-flight gauge,
  consistency recovery verdicts, removed orphans, and updater checks,
  applies and rollbacks. Prometheus rendering (`render()`, real
  histogram buckets) is a `prometheus` feature; the recording crates
  each have a `metrics` feature. No listener, no thread, no timer:
  off by default, local only; see
  [docs/observability.md](docs/observability.md).
- `s3drive metrics` (`s3drive-cli`, behind the new `metrics` feature):
  prints this process's Prometheus scrape text, or serves it at `/metrics`
  with `--serve ADDR`. The endpoint binds loopback unless `--allow-remote` is
  passed, answers one request at a time from the command's own thread, and is
  gone when the command exits; `mount` installs the recorder but serves
  nothing. A build without the feature prints "metrics are not enabled in this
  build" and exits 0. See [docs/cli.md](docs/cli.md#reading-metrics) and
  [docs/observability.md](docs/observability.md).
- Architecture and provider documentation: the storage and cache
  layers, the consistency and recovery story, the Windows
  compatibility matrix of the mounted volume, and a practical provider
  guide with per-endpoint capabilities and a pre-production checklist
  ([docs/architecture/storage-and-cache.md](docs/architecture/storage-and-cache.md),
  [docs/architecture/consistency-and-recovery.md](docs/architecture/consistency-and-recovery.md),
  [docs/compatibility.md](docs/compatibility.md),
  [docs/providers.md](docs/providers.md)).
- CLI (`s3drive-cli`): `status` and `doctor` read what a mount left on disk
  instead of leaving it to the log. `s3drive status [NAME] [--json]` gains an
  `engine` block per mount — open journal operations by state, dirty and
  pinned staging bytes, staging files that lost bytes, conflicts waiting for a
  decision, the block cache shard with `l2_available`, and the retry stamps
  previous recovery passes left in the journal — read without opening an
  engine (the index read-only over WAL). `--json` prints the same report on a
  versioned schema (`schema: 1`). `s3drive doctor` adds five engine checks as
  PASS/WARN/FAIL lines and exits 1 only when one of them, or an existing
  probe, actually failed; a warning such as pending operations or a degraded
  block cache leaves the exit code at 0. See
  [docs/cli.md](docs/cli.md#status-and-the-engine-state).

- Multipart resume (`s3drive-fs`, `s3drive-metadata`): a large upload that
  died is finished instead of restarted. The journal (schema v3) remembers the
  provider upload id, the layout the parts were cut with and every part the
  provider accepted, so the next attempt asks `ListParts`, compares each part's
  etag and size, and sends only what is missing — after a crash, after a failed
  part, or on a later mount's recovery pass. An upload the provider no longer
  knows is started over from the staged bytes, which are never dropped. The
  complete now carries the object checksum when the endpoint confirmed SHA-256:
  the composite value S3 defines for a multipart object (SHA-256 over the raw
  digests of its parts), and every part carries its own digest, so a body that
  does not match fails at the endpoint. See
  [docs/architecture/consistency-and-recovery.md](docs/architecture/consistency-and-recovery.md#multipart-resume).
- Autostart modes (`s3drive-installer`): `autostart = "none"` is a third
  choice next to `logon-task` and `service` — nothing is registered and the
  drive comes back when a person runs `s3drive mount --all`. The wizard offers
  all three with a line each saying what happens to the drive after a reboot,
  and the unattended file takes any of the three (missing means
  `logon-task`; anything else is an error naming the field). After creating the
  logon task, setup asks the scheduler to start it once, so the drive is there
  without signing out; a machine that refuses shows that step as `skip` with
  the reason. See
  [docs/installer.md](docs/installer.md#autostart-what-actually-mounts).

### Changed

- Managed mounts are single-writer (`s3drive-config`, `s3drive-installer`):
  `namespace = "managed"` now accepts only `consistency = "exclusive"` or
  `"readonly"`, and `managed` + `optimistic` is a load error that names the
  field and the way out. The keys under a managed namespace are entry ids from
  the mount's own index, so two mounts of one bucket wrote the same path to two
  different keys: nothing collided, nothing returned 412, and the volumes drifted
  apart with no conflict to report — the opposite of what `optimistic` promised
  and of what the architecture page described. The installer writes the valid
  pair (`managed` + `exclusive`, whose lock needs a confirmed profile, so the
  endpoint check is now what makes a managed install writable); a check that does
  not confirm writes leaves the mount `readonly` instead of handing the namespace
  to a lock the provider would ignore; the unattended file gained an optional
  `consistency` line that defaults to the namespace's mode. **A machine installed
  by an earlier build carries `managed` + `optimistic` and will not load until
  the document names `consistency = "exclusive"` (with a confirmed profile) or
  `"readonly"`**; see
  [docs/architecture/consistency-and-recovery.md](docs/architecture/consistency-and-recovery.md#managed-namespaces-are-single-writer-and-the-config-says-so).
- Default autostart (`s3drive-installer`): an install now registers the logon
  task, elevated or not. It is the only mode that puts a drive letter back —
  the service runs in session 0, where no letter exists, and its body does not
  mount yet. Choosing `service` still registers and starts the SCM entry, but
  the summary screen warns before the machine is touched and the report
  repeats that no drive will appear; the installer docs claimed the service
  "brings the mount back at boot", which was never true. `s3drive service
  install` is unchanged and still works on its own.
- Block cache (`s3drive-cache`): the block size is configuration, not a
  4 KiB constant. `cache.block_size` (64 KiB..=4 MiB, whole allocation
  units, 256 KiB by default) decides the unit of a fetch, an eviction and a
  dirty range, so a 1 MiB sequential read is four GETs instead of 256. The
  disk layer stamps its layout with the size and drops a directory written
  with another one (blocks are keyed by index, and an index is a different
  offset at a different size); see
  [docs/architecture/storage-and-cache.md](docs/architecture/storage-and-cache.md).
- Block cache (`s3drive-cache`): `CacheEngine::get_range` fetches its blocks
  concurrently under `fetch_concurrency` permits (4 by default), keeping the
  assembled bytes in block order. A 1 MiB range over 64 KiB blocks went from
  ~251 ms to ~63 ms with a per-block latency in the criterion bench; the
  extra RAM is `fetch_concurrency * block_size`.
- File engine (`s3drive-fs`): a commit at or below
  `EngineConfig::put_threshold` (8 MiB by default, `0` = always multipart;
  an empty file is always one put) is a single conditional `PutObject`
  instead of create + part + complete, and it carries the SHA-256 of the
  bytes when the provider confirmed the algorithm. Multipart parts of a
  larger commit now upload in parallel under `multipart.max_concurrency`
  (capped at 16, memory bounded by concurrency × part size); a part failure
  keeps the upload (it is what the resume continues from) instead of aborting
  it, and only a refused complete aborts.
- Configuration (`s3drive-config`, `s3drive-installer`): `multipart.part_size`
  defaults to `128MiB` (was `32MiB`) and `multipart.max_concurrency` to `2`
  (was `8`), so a commit holds the same 256 MiB of part buffers in two bigger
  parts. A provider numbers parts 1..=10000, so the old default could only
  ever commit 312.5 GiB while the document advertised a 1 TiB volume; 128 MiB
  reaches 1.22 TiB. **A document that keeps `32MiB` next to the default 1 TiB
  volume is now refused at load** — raise `part_size` (128 MiB covers 1 TiB) or
  lower `volume_size`. The installer offers the new defaults and refuses a part
  size that cannot fill the volume it writes.
- Configuration (`s3drive-config`): `[mounts.<name>]` refuses a key this build
  does not read, the way `[cache]` already did. A hand-written `enable = false`
  or `driveletter = "T:"` used to parse and be ignored, and the volume started
  anyway; the typo is now a load error with the key named. Every key the table
  accepts is a real field, so a document written by this build keeps loading.

### Removed

- Configuration (`s3drive-config`): `[cache].metadata_cache_ttl_secs`, and the
  `S3DRIVE_METADATA_CACHE_TTL_SECS` override that patched it. Nothing read the
  value — there is no metadata or listing cache with a TTL in this version — so
  it parsed, validated and changed nothing. A document that still sets it is
  refused at load with the key named: `[cache]` now rejects unknown keys,
  because a hand-written document that carries a setting this build does not
  read is either a typo or a leftover, and pretending to honour one is the
  silent lie this project does not ship.

### Fixed

- External changes carry the bucket's time (`s3drive-core`, `s3drive-provider-s3`,
  `s3drive-fs`): an open that adopts an object somebody else moved stamped it
  with this mount's clock, so a file written last week reported being written the
  moment it was opened. `ObjectMetadata` now carries the `LastModified` that
  `HEAD` and `LIST` already report, and revalidation writes that into the index;
  the local clock is the fallback only when the answer had no time.
- Multipart progress is recorded one row per part (`s3drive-metadata`, journal
  schema v4): every recorded part used to rewrite the whole `parts_done` JSON
  list on the operation row, so a large upload paid quadratic writes — measured
  1.4 s and a 71 KB blob at 1000 parts, ~3.5 GB of JSON rewritten and a
  megabyte-wide `UPDATE` by part 10 000. The parts now live in `journal_parts`
  keyed by `(op_id, part_number)`: one ~60-byte upsert per part, one `SELECT`
  per resume, a delete when the upload is replaced, and recovery reads every
  operation's parts in one query. The v3 → v4 migration backfills the old list
  and empties the column; an unreadable legacy list is ignored rather than
  failing the open, because the parts are a hint a resume re-checks against
  `ListParts`. See
  [docs/architecture/consistency-and-recovery.md](docs/architecture/consistency-and-recovery.md#where-the-parts-live).
- A volume can no longer promise more than it can write (`s3drive-config`,
  `s3drive-fs`): `volume_size` and `multipart.part_size` were independent
  numbers, so a mount advertised 1 TiB through a cut that tops out at 312.5 GiB
  — a bigger file uploaded 10 000 parts, failed on part 10001 with a bare
  `InvalidPartNumber`, and left an upload the journal kept for a resume, so
  every later attempt walked the same parts and failed the same way. The config
  layer now refuses `volume_size > part_size × 10 000` with both numbers and the
  cut that would cover the volume, and the engine refuses a commit whose size
  would need part 10 001 with `FsError::TooManyParts`
  (`STATUS_FILE_TOO_LARGE` on the volume) as the first thing the multipart path
  does, before `CreateMultipartUpload`, naming the `part_size` that would fit.
  Pinned by `mount::tests::a_volume_bigger_than_the_part_count_covers_is_refused`
  and `multipart::tests::a_cut_past_the_last_part_number_is_refused`.
- Timestamps are writable (`s3drive-winfsp`): `SetFileTime` /
  `File::set_modified` failed with `ERROR_ACCESS_DENIED` on every file, so
  `touch`, `tar -x`, `robocopy /COPY:T` and every tool that stamps an output
  broke on the volume. A request that only names a time arrives with
  `0xFFFFFFFF` in the attribute word — WinFsp's `INVALID_FILE_ATTRIBUTES`,
  "the caller asked for nothing there" — and the attribute check read it as a
  request for every bit the adapter does not model. The sentinel (and `0`) now
  means "leave the attributes alone", so the time is stored and nothing else on
  the entry moves. Pinned live by
  `live_meta::a_timestamp_write_moves_the_write_time_and_nothing_else`.
- A write's size is the one the next `stat` reports (`s3drive-winfsp`,
  `s3drive-fs`): the volume declared a one-second file-info cache and nothing
  invalidated it, so a file written and immediately `stat`ed or mapped read back
  its previous length (a 64 KiB write showed `0`, and a mapping taken in that
  window was zero bytes). This crate cannot invalidate the driver's cache, so
  the volume declares a zero timeout instead of a cache it cannot correct, and
  the pending-size overlay now applies while the close that publishes the bytes
  is still running. Pinned live by
  `live_meta::a_size_a_write_just_gave_is_the_one_the_next_stat_reports`.
- Mount capabilities (`s3drive-config`, `s3drive-cli`): the write notice is
  owed by the one answer a commit depends on. `CapabilitiesConfig::is_unproven`
  no longer means "all three capabilities unknown" — a document that stated
  only `multipart` or `conditional_complete` silenced the "the volume will
  mount and refuse to write" note while `conditional_writes` was still
  `unknown`, and the first save failed without a word. Now only an unanswered
  `conditional_writes` prints the note.
- File engine (`s3drive-fs`): a commit that needs a multipart upload is
  refused when the provider never confirmed multipart, instead of staging the
  whole file and translating the endpoint's refusal afterwards. The refusal is
  `FsError::MultipartUnavailable` (`STATUS_FILE_TOO_LARGE` on the volume),
  raised before `create_multipart`, and it names the largest commit this
  profile can take. Commits at or below the single-put threshold still land;
  `capabilities.multipart` was documented as a gate and read by nothing until
  now.
- File engine (`s3drive-fs`): a read is no longer a write. Opening a file
  read-only no longer adopts the staging file a crashed writer left behind,
  no longer reads those unconfirmed bytes, and no longer publishes them on
  `close` - so a reader can neither change a file it only looked at nor be
  handed the commit's conflict. Staged bytes are the writer's: only a handle
  that may write adopts them, and the close of the **last writer** is the one
  that commits, even when readers still hold the entry. Existing `close`
  semantics for writers, `flush`, delete-pending and recovery are unchanged;
  see [docs/architecture/consistency-and-recovery.md](docs/architecture/consistency-and-recovery.md).
- S3 provider (`s3drive-provider-s3`): an empty object is readable. A
  whole-object read goes out as a plain `GET`; a `Range` header is sent
  only for a non-empty span, because `bytes=0-` on a zero-byte object is
  unsatisfiable and a strict endpoint answers 416 `InvalidRange` (AWS
  tolerates it). A 416 on a non-empty span stays an error, and the
  whole-object size comes from `Content-Length`, so a truncated body is
  still refused. See [docs/providers.md](docs/providers.md).
- Block cache (`s3drive-cache`): a resource fault on the disk layer no
  longer reaches the reader or the mount. A cache root the host refuses
  (no rights, a file where the directory belongs) opens the engine
  degraded — L1 and the network, one `warn`, `CacheEngine::l2_available()`
  false — instead of failing every mount in every mode; a store the disk
  refuses on the read path (`BlockTooLarge` under a small budget,
  `Internal` from a read-only directory, `Io` from a full volume) is
  counted in the new `cache_write_failures` counter and the fetched bytes
  are served from L1 anyway; an L2 lookup that fails is a miss, not an
  error. Calls that need a disk to mean anything refuse typed without one:
  `put_block` (durability) and the flag pair `mark_dirty`/`mark_clean` plus
  `pin`/`unpin`, so `false` from a flag keeps one meaning — "the block is not
  in the disk layer" — instead of doubling as "there is no disk layer". See
  [docs/architecture/storage-and-cache.md](docs/architecture/storage-and-cache.md).

### Notes

- Mounting works in a `winfsp-host` build: one configured mount per
  foreground process, unmount signalled across processes, deadlines
  and dispatcher threads from the configuration. A build without the
  feature reports the "engine not linked" exit code with a hint to
  rebuild.
- One executable ships everything: `mount`, `status`, `doctor`, the service
  surface, `setup` (wizard, unattended, repair, reconfigure, uninstall) and
  `update` (check and apply). The crate binaries remain for CI and debugging,
  and a copy named `installer.exe` or `updater.exe` still answers as those
  verbs.
- Exit codes stay distinguishable for scripts: `2` is a command line that did
  not parse, `3` is "engine not linked", `4` is a run that finished with
  incomplete steps (`setup`, `mount --all`, `unmount --all`, `cache pin` or
  `cache prefetch`; it used to share `2` with the usage error), `5` is a probe
  that ran and could not prove the endpoint accepts writes, and `10` is "a newer
  release exists" from `update check`.
- Metrics are a library surface plus an opt-in `s3drive metrics` verb: the
  facade and instrumentation compile behind per-crate `metrics` features and
  Prometheus export is a `prometheus` feature. A default build installs no
  recorder and serves nothing; the release build turns both on, so an installed
  `s3drive.exe` answers `metrics` and `mount --metrics-listen` without being
  rebuilt.
- Fault injection found four defects, now fixed and pinned by tests: an
  interrupted part upload left a multipart behind, a short 206 body was
  cached and zero-filled, a staging file that lost bytes was extended
  instead of refused, and a journal row stamped in the future was
  invisible to mount recovery.
- The project is licensed under AGPL-3.0-only.
