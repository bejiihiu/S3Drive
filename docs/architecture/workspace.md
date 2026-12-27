# Workspace architecture

Cargo workspace for a Windows drive over S3-compatible storage, written
through local staging, read back with ranged requests. A single bucket
mounts as one volume; a pool of buckets can also mount as one volume, and
its storage is chunk-based — immutable chunks, manifest generations,
per-piece placement — and has its own page ([chunk-based pool
storage](chunks.md)).

## Crates in this wave

| Crate | Responsibility | May depend on |
| --- | --- | --- |
| `s3drive-core` | Validated value types: `ObjectKey`, `FileId`, `Revision`/`Etag`, byte ranges, conditional reads/writes, checksums, multipart part types, object metadata and listing outcomes | `serde`, `thiserror`, `uuid` |
| `s3drive-utils` | The utilities more than one crate needs: human byte-size and bandwidth parsing, the single centralized retry policy (exponential backoff, equal jitter, cap, cancellation-aware), time helpers, encoding helpers, and reparse-safe filesystem primitives (atomic write, junction-safe open) | `tokio`, `tokio-util`, `rand`, `thiserror` |
| `s3drive-storage` | The `ObjectStore` trait and its request/outcome types: ranged get, conditional put, head, list page, delete, copy, and the multipart lifecycle (create / upload-part / complete / abort / list-parts). Every call carries a `CancellationToken`; byte-range, `if_match`/`if_none_match` and expected-checksum verification are expressed in the request types. No provider SDK types appear here | `s3drive-core`, `bytes`, `tokio-util`, `thiserror` |
| `s3drive-config` | TOML configuration: `[global]`, `[cache]`, `[mounts.<name>]` with `deadlines`, `multipart`, `retry` and `capabilities` sub-sections, validation, and `S3DRIVE_*` environment overrides. Secrets are never in the file by design — only the path of the key file | `s3drive-core`, `s3drive-namespace`, `s3drive-utils`, `serde`, `toml`, `thiserror` |
| `s3drive-credentials` | The DPAPI-sealed key file: one payload format and one `CryptProtectData`/`CryptUnprotectData` pair, shared by `s3drive setup` (writes) and `s3drive mount` (reads) | `thiserror`, `windows` |
| `s3drive-telemetry` | One-shot `tracing` initialization at process start: synchronous `fmt` subscriber with an `EnvFilter` directive and optional JSON lines. The `non_blocking` writer is deliberately not used (background thread + unbounded queue versus zero idle cost). Also owns the metric surface: every metric name and the `Metrics` handle over the `metrics` facade, with Prometheus rendering behind the `prometheus` feature (recorder only — no listener, no upkeep thread); counting crates opt in through their own `metrics` feature | `tracing-subscriber`, `metrics`, `metrics-exporter-prometheus` (optional), `thiserror` |

Dependency direction is strictly one-way, innermost first:
`core` <- `storage`, `utils` <- `config`, `telemetry` standalone.
`s3drive-provider-s3` is the only crate that depends on a provider SDK;
it implements `s3drive-storage::ObjectStore` against `s3drive-core`
types.

Conventions enforced across the workspace:

- Errors are `thiserror` enums in library crates; `anyhow` is reserved for
  the application boundary (the future binary's `main`). No `unwrap` or
  `expect` on production paths.
- No background threads, timers or polling loops in library crates. Work
  happens on caller tasks; retry sleeps sit on the tokio timer driver.
  Background scans (later waves) are debounced and pause between pages,
  never a tight loop.
- One retry budget per logical operation, owned by `s3drive-utils`.
  Provider SDK retry configuration underneath the adapter must be disabled
  so attempts cannot multiply across layers.
- Clippy runs with `-D warnings` (see `workspace.lints`); `unsafe_code` is
  warned in the workspace lints and therefore denied under that command.
- No god files or god modules: a module past roughly 500-600 lines is split by
  responsibility (types, I/O, policy, errors each get their own file), and a
  crate that grows a second responsibility becomes two crates.
- Each crate owns its internals. The public surface is the minimum neighbours
  need — contract traits, boundary types, error enums. Everything else is
  private or `pub(crate)`. Rewriting internals must not force a single edit in
  any other crate; if it does, the boundary is drawn wrong, and the fix is the
  boundary, not the neighbour.
- Neighbour types do not leak: an API exposes foreign types only when they are
  part of a declared contract (`s3drive-core`, `s3drive-storage`), never as a
  side effect of an implementation detail.

## Later crates (built, described elsewhere)

The tables above cover the first waves. The remaining crates exist in
this workspace now; each has its own design document (the pool crates in
[chunk-based pool storage](chunks.md)) or a `README`
level description in the code:

| Crate | Responsibility |
| --- | --- |
| `s3drive-namespace` | Windows path <-> object key mapping, native and managed modes, empty directories, case rules; the in-memory index |
| `s3drive-provider-s3` | The only crate allowed to depend on `aws-sdk-s3`; implements `ObjectStore`, classifies provider error codes, disables SDK-internal retries, probes endpoint capabilities |
| `s3drive-metadata` | SQLite (WAL) local index via `rusqlite`, ordered migrations gated by `PRAGMA user_version`; also holds the persistent transaction journal for staged writes and crash recovery |
| `s3drive-cache` | L1 in-memory cache (byte-weighed, capped by config) and L2 disk cache backed by the metadata index; dirty staged data is never evicted |
| `s3drive-consistency` | Revision checks, conflict surfacing, crash recovery over the journal, orphan sweeps |
| `s3drive-catalog` | The two directions between the local index and the bucket's objects: discovery (`namespace rebuild`, a delimiter walk that imports what the index does not know) and the managed control plane (one catalog record per mutation, a whole-tree snapshot on a clean close, `namespace restore`) |
| `s3drive-fs` | The file engine: Windows file semantics over namespace, cache and store; staging, conditional commits, delete-pending, rename |
| `s3drive-winfsp` | WinFsp adapter bridging dispatcher callbacks to `s3drive-fs`; the only crate depending on the `winfsp` bindings, and the home of the live-mount compatibility tests |
| `s3drive-service` | Windows service lifecycle, the logon autostart task and the interactive-session guard for mount commands |
| `s3drive-cli` | The `s3drive` binary: config, cache, status, doctor, service, mount/unmount, and the `pool` command tree over the chunk model |
| `s3drive-installer` | The installer: wizard, unattended install, repair, uninstall; its own `installer` binary |
| `s3drive-updater` | Self-update from GitHub Releases: check, verify, download, swap, rollback; its own `updater` binary |

## The pool crates

The pool — one volume over one or more S3-compatible buckets, storing
everything as immutable chunks — is thirteen production crates and a
development-only bench crate, layered strictly. Each one has one job,
and the jobs below never skip a layer:

| Crate | Responsibility |
| --- | --- |
| `s3drive-pool` | What a pool *is*, as data: the members, the capacity and placement policies, the chunk-key vocabulary, failure domains, and every rule that decides whether such a description is honest (protection vs declared domains, reserved prefixes). No I/O, no clock |
| `s3drive-manifest` | The file format contract: chunk ids, the canonical-CBOR manifest, the head record, their limits and validations. Pure — no I/O |
| `s3drive-erasure` | Systematic Reed-Solomon 4+2: encode a chunk into six shards, reconstruct from any four verified ones. Pure |
| `s3drive-fleet` | The member fleet: one `ObjectStore` adapter per member, runtime health (an EWMA tracker), lifecycle transitions, capability synthesis over the set, live reload, and the pinned control member's adapter |
| `s3drive-capacity` | The arithmetic of "how much can we still take": per-member total/used/reserved/free, per-piece admission, and the chunk view — logical, unique, data, parity, physical, and the allocation numbers Windows sees |
| `s3drive-placement` | The one implementation of the pool's `Placement` trait, per piece: hard filters (health, capacity, ceilings, conditional writes, excluded domains), an integer score, seven strategies, directory rules |
| `s3drive-catalog` | The pool catalog: schema v3 SQLite over chunks, pieces, files, generations, refs, the piece journal, transactions, uploads, snapshots, GC candidates and the capacity ledger; plus the read-only v2 reader the migration uses, and the MAC helpers the control chain is keyed with. It also holds the single-bucket discovery and managed-tree catalog, which the pool side does not touch |
| `s3drive-replication` | Piece accounting: what a chunk's pieces add up to, in which order a read should try them, whether an EC chunk is readable, and which repair task has to be made where. Accounting and ordering, never bytes |
| `s3drive-transaction` | The chunk transaction engine: the state machine, the control plane (manifests, heads, records, the signed journal chain, the snapshot envelope), the publish protocol, crash recovery, catalog restore and the v2→v3 migration |
| `s3drive-chunk` | The storage engine: chunking and digests, the piece writer and reader with the 1 MiB block cache, the multipart seam over the spool, and the `ObjectStore` implementation the file engine talks to |
| `s3drive-gc` | Mark-and-sweep over the catalog's reachability: candidates with a grace period, re-checked conditional piece deletes, and the orphan manifest/head sweep |
| `s3drive-rebalancer` | Even the pool out, one piece at a time: the plan (a reason for every piece it leaves alone), the byte throttle, one move executed with verification, and the drain step that empties a member before it may leave |
| `s3drive-analytics` | Usage history and modelled cost on the chunk model — logical/unique/physical bytes, files, chunks, pieces, per-member daily traffic — read-only over what the catalog already recorded; it writes only its own daily samples |
| `s3drive-bench` | Criterion suites over the hot paths, including the pool's placement, capacity, catalog and chunks targets; development-only |

The dependency direction is one-way, innermost first:
`pool`, `manifest`, `erasure` <- `fleet`, `capacity`, `placement` <-
`catalog` <- `replication`, `transaction`, `gc`, `rebalancer`,
`analytics` <- `chunk`. `placement` hangs off `pool` alone, because it
implements the pool's own trait and needs nothing the catalog holds.
Two edges run against the layering, and both are deliberate:
`catalog` depends on `capacity`, because the ledger's free-space
arithmetic *is* `s3drive_capacity::free_of` — one formula for "how much
room is left" shared by the ledger, the admission path, `pool status`
and the mount's capacity source; and `chunk` depends on the crates it
orchestrates (`transaction`, `gc`, `replication`, `placement`,
`capacity`, `catalog`, `fleet`, `manifest`, `erasure`) because it is the
store that assembles them.

How the pool reaches the rest of the workspace: `s3drive-chunk`
implements the `s3drive-storage::ObjectStore` trait, so the file engine,
the cache and the WinFsp adapter cannot tell a pooled volume from a
single-bucket one; `s3drive-cli` assembles the pool (fleet, catalog,
control plane, capacity, placement, store) for both `mount <pool>` and
every `pool` verb through one door, and edits the `[pool]` table of the
configuration document.

## Binary layout: one multi-call executable

Distribution is a single executable, `s3drive.exe`, shipped via GitHub
Releases. It is a multi-call binary: it behaves differently depending on
how it was invoked.

- **Subcommands** (the normal path): `s3drive install` (interactive wizard
  and unattended reconfigure/repair/uninstall), `s3drive mount`,
  `s3drive unmount`, `s3drive status`, `s3drive doctor`, completion
  generation, and the service entry point used by the Windows Service
  Control Manager.
- **`argv[0]` dispatch**: copies/links named `s3drive-service.exe`,
  `s3drive-installer.exe` or `s3drive-mount.exe` next to the main binary
  skip argument parsing and enter that role directly. This is what the
  installer registers with SCM: the service binary path points at
  `s3drive-service.exe`, which is the same file.

The planned `apps/` layout keeps the binary package separate from library
crates:

```
apps/
  s3drive/            # the single binary crate (package + [[bin]])
    src/
      main.rs         # argv0 dispatch, then clap subcommand routing
      installer.rs    # wizard / unattended install, repair, uninstall
      service.rs      # SCM entry, delegates to s3drive-service
      mount.rs        # foreground mount (debugging, fallback to logon task)
      cli.rs          # user commands, delegates to s3drive-cli
tests/
  compatibility/      # Win32 behaviour suite against a mounted volume
  providers/          # conformance probes per endpoint profile
packaging/
  windows/            # installer assets, service registration scripts
```

Today the binary lives in `crates/s3drive-cli` (`[[bin]] name =
"s3drive"`), with the installer and updater as separate binaries next to
it; an `apps/` move, if it happens, is a mechanical relocation and not a
design decision this document depends on.

## Configuration shape

The file this workspace parses (see `s3drive-config` tests for the full
example):

```toml
[global]
log_level = "info"
max_concurrent_requests = 64

[cache]
directory = "C:/ProgramData/S3Drive/cache"
max_size = "100GB"
# Bytes per cached block: the unit of a fetch, an eviction and a dirty
# range. 64KiB..=4MiB in whole 4KiB allocation units, default 256KiB.
# Changing it drops the on-disk cache (a block index means another offset
# at another size).
block_size = "256KiB"

[mounts.production]
endpoint = "https://s3.example.com"
region = "auto"
bucket = "my-projects"
prefix = "workspace"
drive_letter = "S:"
# Whether `s3drive mount --all` -- and the logon task that runs it -- starts
# this one. Default true; a disabled mount keeps its letter, its index and
# its cache, and `s3drive mount <name>` still mounts it.
enabled = true
volume_size = "1TiB"
namespace = "managed"
# exclusive (one writer, held by a lock object), readonly, or optimistic.
# `optimistic` belongs to namespace = "native": managed keys are entry ids
# from this mount's own index, so two writers would map one path to two keys
# and never see a conflict -- the pair is refused at load.
consistency = "exclusive"
cache_mode = "standard"
# WinFsp dispatcher threads for this volume: each synchronous callback
# parks its thread for the length of a store call, so this is the
# concurrency the volume can actually serve (1..=64, default 8).
dispatcher_threads = 8

# Per-class ceilings for one adapter operation, in milliseconds. Each
# value must sit in 1_000..=3_600_000 and the classes must not shrink
# from metadata to io to commit. Defaults: 30_000 / 120_000 / 300_000.
[mounts.production.deadlines]
metadata_ms = 30000
io_ms = 120000
commit_ms = 300000

[mounts.production.multipart]
# Bytes per part and how many parts of one commit may be in flight
# (1..=16, default 2). The second number is a memory bound: a commit
# holds at most max_concurrency * part_size bytes of parts.
# The first one bounds the largest file: providers take 10000 parts and
# no more, so part_size * 10000 is what a volume can commit at all
# (128MiB -> 1.22TiB) and volume_size has to fit inside it.
part_size = "128MiB"
max_concurrency = 2

[mounts.production.retry]
max_attempts = 5
initial_backoff_ms = 250
max_backoff_ms = 30000

# What the endpoint was confirmed to honour. An empty table (the default)
# means "nobody checked": the volume mounts, warns, and refuses writes
# that need a condition. `consistency = "exclusive"` above is itself a
# conditional create, so it needs `conditional_writes = "confirmed"` --
# measured by `s3drive probe --mount production --write`, or stated here.
# See docs/providers.md for the meaning of each value and when
# unconditional_commits is the right trade.
[mounts.production.capabilities]
conditional_writes = "confirmed"    # confirmed / unavailable / unknown
conditional_complete = "unknown"    # unknown follows conditional_writes
multipart = "unknown"
checksums = []
addressing = "auto"                 # auto / path
```

A few more keys live on `[mounts.<name>]` itself rather than in the
capabilities table, because they decide what the volume may do rather than
what the endpoint is:

```toml
[mounts.production]
# (the keys above)
unconditional_commits = false       # the documented escape hatch
use_installer_credentials = true    # read the DPAPI file setup wrote
# credentials_file = "D:/s3drive/credentials.dpapi"   # default: ProgramData
revalidate_on_open = true           # ask the bucket on the first open
revalidate_ttl_ms = 5000            # how long one answer stands; 0 = every open
```

One honest limit on the parsing itself: both `[cache]` and every
`[mounts.<name>]` table refuse unknown keys (`deny_unknown_fields`), so a typo -
`enable = true`, `driveletter = "S:"` - stops the load with the key named
instead of being read past. Before 0.1.0 the mount tables accepted anything;
that is no longer true, and `s3drive config validate` reports the same error the
mount would. The `[pool]` table refuses unknown keys at every level for the
same reason.

A document may also hold **at most one `[pool]`** — a pool volume over
one or more buckets, which mounts as a drive letter exactly like a mount
does (`s3drive mount <pool-name>`; `mount --all` includes it, governed by
its own `enabled` flag). A pool is always a managed, catalog-addressed
namespace, so it states no `namespace`; and it states no `volume_size`
either: the total comes from its capacity mode and the free space from
its ledger. The `[pool.chunks]` table inside it is permanent, not a
feature switch — it is always present, with defaults:

```toml
[pool.chunks]
chunk_size = "16MiB"          # 4MiB | 8MiB | 16MiB | 32MiB | 64MiB
protection = "single"         # single | mirror-2 | ec-4-2
dedup = "off"                 # off | pool
block_cache_mb = 64           # the engine's 1 MiB block cache, 0..=4096
read_concurrency = 4          # 1..=16
write_concurrency = 2         # 1..=8
gc_grace_hours = 24           # 0..=720 (0 allowed; doctor warns)
max_manifest_bytes = "64MiB"  # 1MiB..=256MiB

[[pool.chunks.rules]]         # per-directory protection, longest prefix wins
path = "media/"
protection = "ec-4-2"
```

A pool that asks for `mirror-2` or `ec-4-2` must declare enough distinct
failure domains across its members (two for a mirror, six for EC) — a
shortfall is a load error. The keys of the pre-chunk pool
(`[pool.replication]`, `[[pool.replication.rules]]`, and
`[[pool.members]] mode = "attach"`) are removed and refused, each refusal
naming the key and the replacement. The
[chunk-based pool storage page](chunks.md) is the architecture;
[the CLI reference](../cli.md#s3drive-pool) has the commands that write and
read that table.

A deadline that expires fails the adapter operation with
`STATUS_IO_TIMEOUT`, so the classes mean something: `metadata_ms`
covers lookups and listings (a couple of index calls), `io_ms` one read
or write of file content, `commit_ms` the operations that talk to the
object store — commits and deletes. Equal values are allowed; a longer
class followed by a shorter one is rejected as a typo.

`global.max_concurrent_requests` caps simultaneous provider requests
across the whole process (default 64, at least 1); the per-mount
`dispatcher_threads` and these deadlines reach the adapter through the
same configuration.

Layering: built-in defaults, then the TOML file, then `S3DRIVE_*`
environment overrides, then CLI flags at the application layer. Credentials
are never read from this file. A mount reads the DPAPI-sealed key file
`s3drive setup` wrote (machine scope for a service install, user scope
for a logon task) or, when `use_installer_credentials = false`, the
SDK's own credential chain; the Windows credential store plays no part.
