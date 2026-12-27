# Observability: logs and metrics

S3Drive runs on someone's own machine. Logs answer "what happened", metrics
answer "how often and how much" — and both stay on that machine. There is no
phone-home, no analytics endpoint, no vendor SDK: the metric surface is a local
registry a process builds for itself, and it stays empty until whoever starts the
process asks for it.

The logging half is in `s3drive-telemetry` (synchronous `fmt` subscriber, see the
crate docs). This document is about the metric half.

## Shape

One crate owns the names, everyone else calls into it:

- `s3drive-telemetry::metrics::names` — every metric name and label key, as
  constants. A dashboard is written against these strings, so they are declared
  once and never spelled out at a call site.
- `s3drive-telemetry::metrics::Metrics` — a zero-sized handle with one method per
  metric (`cache_hit_l1()`, `fs_error(class)`, `updater_applied()`, ...). It
  records through the [`metrics`](https://docs.rs/metrics) facade.
- `s3drive-telemetry::metrics::prometheus` — optional (feature `prometheus`):
  builds the Prometheus recorder, installs it once, and renders the scrape text
  on request.

The library crates that count things (`s3drive-cache`, `s3drive-fs`,
`s3drive-consistency`, `s3drive-updater`) each have a `metrics` feature, **off by
default**. With it off there is no dependency on the facade and no extra work on
any path. With it on, each increment is one push into the facade, which is a
no-op until a recorder is installed — so the counters are safe to emit from a
library and from a test.

## Turning it on

Two steps, both explicit, plus one optional third for reading it from
another process.

### 1. Build the counting crates with their feature

The features are per crate, so the process that wants metrics asks for them.
For the shipped command line that is one feature, named after what it does:

```console
cargo build -p s3drive-cli --features metrics
```

which turns on `prometheus` in `s3drive-telemetry` and `metrics` in
`s3drive-cache`, `s3drive-fs`, `s3drive-consistency`, `s3drive-updater`,
`s3drive-chunk`, `s3drive-gc` and `s3drive-transaction` — the
counting crates this binary actually drives. `s3drive-consistency` belongs in
that list because `mount` is a caller: it settles the journal and sweeps orphans
before the drive letter exists (see *Watching a mounted volume*), so leaving the
feature out compiles those emitters to no-ops and the `s3drive_consistency_*`
families silently disappear from the scrape; the chunk crates belong for the
same reason, because a pool volume runs through them. An embedding application asks for
them itself:

```toml
# in the crate that owns the process (the service, or a test harness)
[dependencies]
s3drive-telemetry = { path = "../../crates/s3drive-telemetry", features = ["prometheus"] }
s3drive-cache = { path = "../../crates/s3drive-cache", features = ["metrics"] }
s3drive-fs = { path = "../../crates/s3drive-fs", features = ["metrics"] }
s3drive-consistency = { path = "../../crates/s3drive-consistency", features = ["metrics"] }
s3drive-updater = { path = "../../crates/s3drive-updater", features = ["metrics"] }
s3drive-chunk = { path = "../../crates/s3drive-chunk", features = ["metrics"] }
s3drive-gc = { path = "../../crates/s3drive-gc", features = ["metrics"] }
s3drive-transaction = { path = "../../crates/s3drive-transaction", features = ["metrics"] }
```

Nothing in the workspace enables them by default on purpose: the default build
stays a plain file system, not a monitored one.

**The released executable already has them.** The release pipeline builds
`s3drive-cli` with `s3drive-cli/winfsp-host,s3drive-cli/metrics`, so on an
installed machine nothing has to be rebuilt for either half of this document:
`s3drive metrics` prints a scrape, `s3drive metrics --serve` serves it, and
`s3drive mount <name> --metrics-listen ADDR` answers `/metrics` from the volume's
own process. A build from source without the feature is the only thing that
prints "metrics are not enabled in this build" — and `mount --metrics-listen` is
refused there rather than ignored. Two CI jobs hold that line: `features`
compiles every counting crate with its feature, and `winfsp-metrics` builds the
exact release line (`winfsp-host` and `metrics` together), which no other job
covers.

### 2. Install the recorder at startup

```rust,ignore
// before the first volume is mounted: samples recorded earlier are dropped,
// not buffered
let metrics = s3drive_telemetry::metrics::Prometheus::install()?;
```

`install()` registers the recorder with `metrics::set_global_recorder` exactly
once. At the crate level a second call returns
`PrometheusError::AlreadyInstalled` — that is a startup ordering bug in an
embedding application, not something to retry. The `s3drive` binary keeps the
handle in one process-wide slot and hands out clones, so its own commands can
install without stepping on each other.

In the shipped CLI the commands that do work install it: `s3drive mount`
before it opens the engine, and `s3drive metrics` before it renders. Both only
in a `metrics` build — the default build never installs anything.

From then on `metrics.render()` returns the Prometheus text payload:

```
# TYPE s3drive_fs_errors_total counter
s3drive_fs_errors_total{class="storage"} 3
# TYPE s3drive_fs_commits_total counter
s3drive_fs_commits_total 41
# TYPE s3drive_fs_commit_seconds histogram
s3drive_fs_commit_seconds_bucket{le="0.1"} 39
...
# TYPE s3drive_fs_in_flight_ops gauge
s3drive_fs_in_flight_ops 0
```

### 3. Read it out (optional)

A scraper needs one thing: an endpoint that returns that string. The CLI can
be one, on request:

```console
> s3drive metrics
# TYPE s3drive_cli_scrapes_total counter
s3drive_cli_scrapes_total 1

> s3drive metrics --serve 127.0.0.1:9099
serving metrics on http://127.0.0.1:9099/metrics (Ctrl+C to stop)
```

`metrics` without a flag renders once and exits. `--serve` answers `GET
/metrics` (200, `text/plain; version=0.0.4`) and everything else with 404,
binds loopback unless `--allow-remote` says otherwise, and stops on Ctrl+C.
There is no authentication: the flag exists for an operator who wants the
endpoint on a real interface, not for making the endpoint safe. What it can
leak is bounded by the cardinality rules below — counters and fixed label
values, never a path, a key or a credential.

```yaml
# prometheus.yml — scrape the local endpoint, nothing leaves the machine
scrape_configs:
  - job_name: s3drive
    static_configs:
      - targets: ["127.0.0.1:9099"]
```

The endpoint belongs to the process that runs it: a registry is memory, not a
file. `--serve` is for a process that is itself worth watching; `render()` stays
available programmatically, which is all a test or an embedding application
needs. To watch a *volume*, the endpoint has to live inside the mounting
process - see below.

### Watching a mounted volume

A mount is the process worth scraping: it is the one holding the cache, the
staging files and the bucket traffic. Ask for an endpoint while mounting:

```console
> s3drive mount production --metrics-listen 127.0.0.1:9101
settling the work an earlier run left behind in production (Ctrl+C gives up)
...
mounted production on S: (4 dispatcher threads, 32 concurrent operations)
serving metrics on http://127.0.0.1:9101/metrics
  waiting for `s3drive unmount production` or Ctrl+C

> curl -s http://127.0.0.1:9101/metrics | grep -E 'bytes_(read|written)|upload'
```

The payload is this volume's registry, family by family: the cache counters, the
file engine's byte counts, operation rates, latencies and upload gauges, the
`cli` scrape counter — and the `s3drive_consistency_*` verdicts from the pass
that ran while the volume was coming up (`outcome=recovered` / `skipped`, and
`orphans_removed` when `--sweep` removed something). Those last two come from
the mount's own recovery, so on a clean start they are simply absent: `0` is not
recorded.

Rules, all of them deliberate:

- **One flag, one process.** `--metrics-listen` names the endpoint of the
  volume that process mounts. `mount --all` starts one process per volume, so
  it refuses the flag; mount each volume by name with its own address.
- **Loopback unless told otherwise.** A non-loopback address without
  `--allow-remote` is refused before the engine opens, with the same sentence
  `s3drive metrics --serve` uses. There is still no authentication: the flag
  is for an operator who means to expose it.
- **It fails before the drive letter.** The address is bound before the engine
  is built, so a taken port is a plain mount error and never a volume that
  comes up without the endpoint it asked for.
- **It stops with the unmount.** The accept loop watches a shutdown signal;
  `s3drive unmount` (or Ctrl+C) takes the volume down, then the endpoint, then
  the command returns. A process that dies another way stops it too - the
  thread never outlives the endpoint value.
- **It is the one background thread, and only opt-in.** A mount without the
  flag starts no thread and no runtime for metrics, exactly as before. With
  the flag, the thread runs the same current-thread runtime and accept loop
  `metrics --serve` uses, and is idle (no timer, no wakeup) between scrapes.
- **It needs a `metrics` build.** Without the feature the flag is refused
  rather than ignored: mounting without the endpoint that was asked for would
  be a quiet lie.

`GET /metrics` answers exactly as `s3drive metrics --serve` does (200,
`text/plain; version=0.0.4`, everything else 404), from the same registry, and
counts itself in `s3drive_cli_scrapes_total`.

```yaml
# prometheus.yml - one target per mounted volume
scrape_configs:
  - job_name: s3drive-volume
    static_configs:
      - targets: ["127.0.0.1:9101"]
```

`render()` stays available programmatically, which is all a test
or an embedding application needs.

### What is deliberately not here

- **No exporter listener.** `metrics-exporter-prometheus` can spawn one
  (`with_http_listener`, its `http-listener` feature). That is a server plus a
  runtime to drive it, an accept loop the crate owns and nobody can bound. The
  workspace dependency is declared `default-features = false` so the listener
  cannot sneak in through a feature union. The one endpoint that does exist —
  `s3drive metrics --serve` — is written here: a current-thread runtime and an
  accept loop that answers one request at a time, alive only while the flag is
  given, gone when the command exits.
- **No upkeep timer.** Histogram buckets and idle series are only expired when
  someone calls `Prometheus::upkeep()`. Rendering needs no upkeep; a process with
  a long-running histogram calls it from a loop it already runs. The CLI
  endpoint does not arm one either: a scrape renders, it does not sweep.
- **No thread, no timer, no wakeup** anywhere else in this path. `mount` starts
  no metrics thread unless `--metrics-listen` names one, and that thread ends
  with the volume (see above).

## The metric catalogue

Counters end in `_total`. Names are printed here exactly as they are scraped (the
exporter runs without `with_recommended_naming`, so no second `_total` is
appended).

### Cache (`s3drive-cache`)

Emitted where the engine already keeps its atomic counters, so `CacheStats` (what
`doctor`/`status` reads) and the scrape cannot disagree.

| Name | Type | Meaning |
| --- | --- | --- |
| `s3drive_cache_l1_hits_total` | counter | served from L1 (memory), hash re-verified |
| `s3drive_cache_l2_hits_total` | counter | served from L2 (disk), hash verified |
| `s3drive_cache_misses_total` | counter | nothing in either layer |
| `s3drive_cache_offline_misses_total` | counter | miss refused because the cache is offline |
| `s3drive_cache_fetches_total` | counter | logical network fetches (single-flight leaders, not retries) |
| `s3drive_cache_evictions_total` | counter | L2 entries evicted to stay inside the disk budget |
| `s3drive_cache_hash_failures_total` | counter | blocks whose BLAKE3 did not match; never served |
| `s3drive_cache_write_failures_total` | counter | L2 stores the disk refused on the read path; the read was served from L1 or the network anyway |
| `s3drive_cache_prefetch_fetches_total` | counter | blocks an explicit `prefetch` pulled from the network; the share of `fetches` a caller asked for |
| `s3drive_cache_prefetch_bytes_total` | counter | bytes those prefetches carried |
| `s3drive_cache_pinned_bytes` | gauge | disk bytes currently under the pinned flag, as of the last snapshot; pins come and go, so it reads as a level |

A climbing `write_failures` rate means the cache is not keeping what it reads —
a full volume, a read-only cache directory, a budget below the block size. It is
a capacity signal, not an error signal: nothing failed for the caller. The same
story is visible without a recorder through `CacheStats::write_failures` and
`CacheStats::l2_available` (`false` = the engine opened without its disk layer
and reads run from L1 and the network).

### File engine (`s3drive-fs`)

| Name | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `s3drive_fs_opens_total` | counter | - | files opened (by path or by entry id) |
| `s3drive_fs_commits_total` | counter | - | commits that finished; a flush of a clean file is not one |
| `s3drive_fs_commit_seconds` | histogram (s) | - | wall time of one commit attempt, failed attempts included |
| `s3drive_fs_conflicts_total` | counter | - | writes refused because the object moved under the base revision |
| `s3drive_fs_errors_total` | counter | `class` | failures by class |
| `s3drive_fs_recovery_outcomes_total` | counter | `outcome` | what an offline recovery scan settled |
| `s3drive_fs_in_flight_ops` | gauge | - | reads and writes in flight right now |
| `s3drive_fs_bytes_read_total` | counter | - | bytes handed back by content reads |
| `s3drive_fs_bytes_written_total` | counter | - | bytes taken in by content writes |
| `s3drive_fs_read_ops_total` | counter | - | content reads that came back |
| `s3drive_fs_write_ops_total` | counter | - | content writes that came back |
| `s3drive_fs_io_seconds` | histogram (s) | - | wall time of one content read or write, failed ones included |
| `s3drive_fs_metadata_seconds` | histogram (s) | - | wall time of one metadata lookup against the index |
| `s3drive_fs_upload_queue_depth` | gauge | - | commits inside the engine that have not finished uploading |
| `s3drive_fs_uploads_active` | gauge | - | multipart parts on the wire right now |

Rates that read straight off this table: `rate(bytes_written_total[1m])` is the
volume's write throughput, `rate(bytes_read_total[1m])` its read throughput,
`read_ops`/`write_ops` the operation rates, `upload_queue_depth` how many files
are queued to go up and `uploads_active` how many parts are actually moving.
Bytes are counted where the handle serves them, so the engine's own reads
during a commit (assembling a part out of staging) are not reported as somebody
reading the volume - a write is not a read.

`io_seconds` covers the handle-facing read and write, `metadata_seconds` the
index lookups behind them (a path resolve or an entry fetch). Both record every
attempt, failed ones included, so `count(io_seconds)` is "operations attempted"
and `read_ops + write_ops` is "operations that came back". The three latency
histograms share one fixed bucket list (`SECONDS_BUCKETS`).

`class` values: `conflict`, `storage`, `metadata`, `index`, `cache`, `core`,
`io`, `corrupt`, `request`, `cancelled`, `timeout`, `unsupported`. The set is
closed on purpose — an alert on a label needs a value list that does not grow
with the error enum.

`outcome` values: `resumed`, `rolled_back`, `conflict`, `deferred`, `purged`,
`cleaned`, `failed`.

### Consistency (`s3drive-consistency`)

| Name | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `s3drive_consistency_recovery_outcomes_total` | counter | `outcome` | what a journal recovery pass did |
| `s3drive_consistency_orphans_removed_total` | counter | — | staging files and multipart uploads an orphan sweep actually removed |

`outcome` values: `recovered` (an operation settled — resumed, closed, discarded,
abandoned, or its upload aborted), `skipped` (left for a later pass: a fresh or
undatable upload), `failed` (the pass itself errored and will be retried, once).
A dry-run orphan `scan` removes nothing and therefore counts nothing.

### Chunk storage (`s3drive-chunk`, `s3drive-gc`, `s3drive-transaction`, `s3drive-cli`)

One closed family under `s3drive_chunks_`, emitted by the storage engine a
pool volume runs on — and by the pool's own commands: the piece bytes a
`pool rebalance` or `pool member drain` actually moved count into the
rebalance counter below. The full story of what each one counts is on
[the chunk storage page](architecture/chunks.md#metrics).

| Name | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `s3drive_chunks_writes_total` | counter | - | chunks committed |
| `s3drive_chunks_reads_total` | counter | - | chunks served |
| `s3drive_chunks_bytes_written_total` | counter | - | logical bytes written |
| `s3drive_chunks_bytes_read_total` | counter | - | logical bytes read back |
| `s3drive_chunks_reused_total` | counter | - | chunks reused (CoW/dedup) instead of rewritten |
| `s3drive_chunks_block_cache_hits_total` | counter | - | 1 MiB blocks served from the engine's cache |
| `s3drive_chunks_block_cache_misses_total` | counter | - | blocks fetched from a member |
| `s3drive_chunks_erasure_encodes_total` | counter | - | EC encodes |
| `s3drive_chunks_erasure_reconstructs_total` | counter | - | EC reconstructions |
| `s3drive_chunks_integrity_failures_total` | counter | - | digests that did not match |
| `s3drive_chunks_transactions_total` | counter | `outcome` | file transactions settled: `committed` / `aborted` |
| `s3drive_chunks_gc_deleted_total` | counter | - | chunks swept |
| `s3drive_chunks_gc_bytes_freed_total` | counter | - | logical bytes freed by a sweep |
| `s3drive_chunks_gc_candidates` | gauge | - | marked candidates right now |
| `s3drive_chunks_rebalance_bytes_moved_total` | counter | - | piece bytes a rebalance or drain moved |
| `s3drive_chunks_manifest_fetches_total` | counter | - | manifests fetched from the control plane |
| `s3drive_chunks_manifest_errors_total` | counter | - | manifest fetches that failed verification |

`0` is not recorded for the outcome-labelled transaction counter either: a
clean run shows no `aborted` series at all, not a zero one.

### Updater (`s3drive-updater`)

| Name | Type | Meaning |
| --- | --- | --- |
| `s3drive_updater_checks_total` | counter | release checks performed |
| `s3drive_updater_available_total` | counter | checks that found a newer release |
| `s3drive_updater_applied_total` | counter | cycles that left the new binary running |
| `s3drive_updater_rollbacks_total` | counter | cycles that put the previous binary back |

A check that could not tell (`rate limit`, `404`, missing digest) counts as a
check and not as available: "could not tell" must never read as "nothing new". A
`--dry-run` apply counts as neither applied nor rolled back.

### Command line (`s3drive-cli`)

| Name | Type | Meaning |
| --- | --- | --- |
| `s3drive_cli_scrapes_total` | counter | scrape payloads handed out: one per `s3drive metrics`, one per answered `/metrics` request |

It exists so a freshly started process renders something meaningful: samples
recorded before the recorder was installed are dropped, and this one is
recorded by the act of rendering. A scrape that shows it climbing is reaching a
live endpoint with an empty history; one that does not find it is reaching
something else.

## Cardinality rules

Every label value here comes from a fixed list, and that is the only reason this
surface is safe to leave on:

- no per-key, per-path, per-bucket or per-entry labels — a cache hit does not
  name the block it hit;
- label sets are enums in code (`ErrorClass`, `RecoveryOutcome`,
  `ConsistencyOutcome`), so a new value is a deliberate edit in one file;
- `0` is not recorded: an outcome that did not happen produces no sample, which
  is why a graph can show a gap where a counter stayed flat.

## What it costs

- Default build: nothing. No facade dependency, no branch, no thread.
- With the counting features on: one atomic increment already existed in the
  cache; the facade push is a second, cheap operation next to it. Opens, commits
  and recovery passes are not hot paths.
- With the `prometheus` feature on: one registry in memory, plus one lock-free
  push per sample. Still no background work.
- With `metrics --serve` running: one runtime and one accept loop on the
  command's own thread, alive only while the flag is given. It answers one
  request at a time and waits on the socket otherwise; no timer runs between
  requests. `mount --metrics-listen` is the same loop on one named thread,
  alive while that volume is mounted.
- The in-flight gauge is an RAII guard: it goes up when a read or a write starts
  and comes down when that call's future is dropped, including on cancel and on
  early return. The upload queue depth and the parts-on-the-wire gauge work the
  same way, so a commit that fails or is cancelled takes its count back.

## How this is tested

- Facade tests in `s3drive-telemetry` install a local recorder
  (`metrics::with_local_recorder`) and assert the samples arrive — counters,
  gauges returning to zero, histogram values, label values.
- `prometheus` feature: a local recorder built the same way `install()` builds it
  renders the text payload, and `install()` refuses a second recorder.
- The CLI (`s3drive-cli` tests, run with `--features metrics` in CI): the verb
  renders a payload that carries `s3drive_cli_scrapes_total` and the count grows
  from one scrape to the next; a second caller gets a handle instead of an
  `AlreadyInstalled` failure; the endpoint on an ephemeral loopback port answers
  `GET /metrics` with 200, the exposition content type and the whole body, and
  404 for another path; a wildcard address is refused without `--allow-remote`.
- Two build-time facts are tests too, because losing either compiles and passes
  everything else: one reads the crate manifest and fails when the `metrics`
  feature stops turning on a counting crate this binary drives
  (`s3drive-consistency` above all), the other reads `release.yml` and fails when
  the release build drops `winfsp-host` or `s3drive-cli/metrics`. The release
  workflow then runs the built `s3drive.exe metrics` as a smoke step and fails
  the tag if it prints no sample.
- The background endpoint a mount uses is tested directly, without WinFsp: it
  is spawned on an ephemeral loopback port, a scrape comes back with this
  process's samples (an `s3drive_fs_*` family included), `shutdown()` joins the
  thread and the port stops answering, and a wildcard address is refused
  without the flag. `mount --all` with `--metrics-listen` is refused
  unconditionally, before anything starts: a supervised run spawns children and
  none of them owns the endpoint.
- Each counting crate has one test with the feature on that drives its real path
  (cache counters, an actual commit through the engine harness, a recovery pass,
  an apply cycle) and asserts the sample, so a hook that stops firing fails a
  test instead of quietly flat-lining a dashboard. The engine test also checks
  the byte counts, the io/metadata histograms and that both upload gauges come
  back to zero after a commit.
