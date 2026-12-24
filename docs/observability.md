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
`s3drive-cache`, `s3drive-fs` and `s3drive-updater` — the counting crates
this binary actually links. An embedding application asks for them itself:

```toml
# in the crate that owns the process (the service, or a test harness)
[dependencies]
s3drive-telemetry = { path = "../../crates/s3drive-telemetry", features = ["prometheus"] }
s3drive-cache = { path = "../../crates/s3drive-cache", features = ["metrics"] }
s3drive-fs = { path = "../../crates/s3drive-fs", features = ["metrics"] }
s3drive-consistency = { path = "../../crates/s3drive-consistency", features = ["metrics"] }
s3drive-updater = { path = "../../crates/s3drive-updater", features = ["metrics"] }
```

Nothing in the workspace enables them by default on purpose: the default build
stays a plain file system, not a monitored one.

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
file. `s3drive mount` records while it runs but serves nothing, so scraping a
mounted volume's counters needs an endpoint inside the mounting process — not
in this build. Until then `--serve` is for a process that is itself worth
watching, and `render()` stays available programmatically, which is all a test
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
- **No thread, no timer, no wakeup** anywhere else in this path. `mount` gains
  no thread either: it installs a recorder and goes on mounting.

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

A climbing `write_failures` rate means the cache is not keeping what it reads —
a full volume, a read-only cache directory, a budget below the block size. It is
a capacity signal, not an error signal: nothing failed for the caller. The same
story is visible without a recorder through `CacheStats::write_failures` and
`CacheStats::l2_available` (`false` = the engine opened without its disk layer
and reads run from L1 and the network).

### File engine (`s3drive-fs`)

| Name | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `s3drive_fs_opens_total` | counter | — | files opened (by path or by entry id) |
| `s3drive_fs_commits_total` | counter | — | commits that finished; a flush of a clean file is not one |
| `s3drive_fs_commit_seconds` | histogram (s) | — | wall time of one commit attempt, failed attempts included |
| `s3drive_fs_conflicts_total` | counter | — | writes refused because the object moved under the base revision |
| `s3drive_fs_errors_total` | counter | `class` | failures by class |
| `s3drive_fs_recovery_outcomes_total` | counter | `outcome` | what an offline recovery scan settled |
| `s3drive_fs_in_flight_ops` | gauge | — | reads and writes in flight right now |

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
  requests.
- The in-flight gauge is an RAII guard: it goes up when a read or a write starts
  and comes down when that call's future is dropped, including on cancel and on
  early return.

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
- Each counting crate has one test with the feature on that drives its real path
  (cache counters, an actual commit through the engine harness, a recovery pass,
  an apply cycle) and asserts the sample, so a hook that stops firing fails a
  test instead of quietly flat-lining a dashboard.
