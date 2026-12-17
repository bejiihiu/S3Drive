# Crate selection for the core workspace

> Scope note (team-lead decision, supersedes earlier federation plans): this
> selection covers the **core only** — one bucket, local staging + multipart
> upload, SQLite local index, cache, transaction journal, WinFsp mount,
> CLI + Windows service. Chunk-based federation, placement, rebalancing,
> deduplication and erasure coding are **deferred and not selected here**.
> Erasure coding, in one line: deferred, no EC crate is chosen now (the
> best-known candidate, `reed-solomon-erasure` 6.0.0, last released
> 2022-09-23, is stale anyway). Binary manifest formats are likewise not
> needed: serialization is TOML for config and JSON/SQLite rows for the
> journal and index.

Verification method: every version below is the **latest stable** release
(`max_stable_version`) on crates.io, checked against the crates.io API on
**2026-12-17** and cross-checked in the published `Cargo.toml` of the
downloaded crate package (edition, `rust-version`, features, dependencies).
MSRV = the `rust_version` field on crates.io for that exact version (`—`
when the crate declares none). A crate built by an edition-2024 consumer
only needs a compatible compiler, so MSRV is the operative criterion; the
whole runtime set below was additionally compiled as an edition-2024
scratch crate on rustc 1.100.0 (`cargo check --all-targets`, exit 0)
exercising the exact features listed. Effective MSRV floor of the set is
**1.94.1** (from `aws-sdk-s3`); pin `rust-toolchain.toml` at or above it.

## Resource budget (selection criterion for every wave)

- Idle CPU ≈ 0%: no polling loops, no ticking timers. Background work is
  event-driven (channel receives, SCM callbacks, IO completion) or
  debounced with pauses (WAL checkpoint only after journal commits flow;
  cache eviction on access, not on a timer).
- RSS is bounded by configuration: cache byte capacity (weighed), SQLite
  page cache pragma, semaphore permits × part buffer size, bounded
  channels everywhere. No `buffer_unbounded`, no unbounded queues.
- Concurrency is capped by a `tokio::sync::Semaphore`
  (`max_concurrent_requests`, `max_concurrency` for multipart parts);
  provider request rate is capped separately by `governor`.
- Every background-capable crate below is profiled for idle threads,
  memory caps, and hot-path copies/locks/sync calls. Crates with
  uncontrolled background behaviour were rejected (see Rejected).

## Recommended set

### SQLite local index (content never stored as BLOBs)

| Crate | Latest stable (released) | MSRV | License | Why / features | Resource profile | Risks / alternatives |
|---|---|---|---|---|---|---|
| `rusqlite` | 0.44.0 (2026-12-10) | 1.89.0 | MIT | Sync API is the right shape for a local WAL index driven by sync WinFsp callbacks and one dedicated DB thread. `default-features=false, features=["bundled"]` compiles SQLite from source (no system `sqlite3.lib` hunt on Windows). WAL via `PRAGMA journal_mode=WAL`, checkpoint via `wal_checkpoint_v2`. | Idle: zero threads of its own. Memory: `PRAGMA cache_size=-(KiB)` caps page cache; `PRAGMA mmap_size` stays 0. Hot path: one lock-free handoff — bounded `mpsc` channel to a single dedicated connection thread, so no `spawn_blocking` per query and no executor starvation; blocking calls never run on async workers. | `sqlx` 0.9.1 (2026-11-18, MSRV 1.94.0, MIT OR Apache-2.0) rejected: compile-time query checks need `DATABASE_URL`/offline cache in CI, its pool owns connection tasks, and async SQLite still funnels to blocking IO internally — more machinery for a single-file local index. `libsql` 0.10.0 (2026-10-13, no MSRV declared) rejected: oriented at remote/replicated Turso-style operation, far heavier than needed. Bundled build needs a C compiler (MSVC targeting `windows-msvc`, or MinGW gcc on `windows-gnu` — verified working on the latter). |
| migrations | — (own runner) | — | — | Ordered SQL migrations applied in one transaction per step, gated by `PRAGMA user_version`; lives in the metadata crate. | Startup-only cost; zero idle/runtime cost. | `rusqlite_migration` 2.9.0 (2026-11-23, Apache-2.0) is **incompatible** with rusqlite 0.44.0 — verified: its `rusqlite ^0.43.0` requirement and 0.44's `libsqlite3-sys` both claim `links="sqlite3"`, resolution fails (exit 101). Pinning rusqlite back to 0.43 was rejected (not latest). `refinery` 0.10.0 (2026-10-02, MSRV 1.92, MIT) viable but brings a migrator CLI/abstraction larger than the ~30-line runner this schema needs. |

### Async runtime, CLI, config, byte plumbing

| Crate | Latest stable (released) | MSRV | License | Why / features | Resource profile | Risks / alternatives |
|---|---|---|---|---|---|---|
| `tokio` | 1.54.2 (2026-12-11) | 1.85 | MIT | Runtime. Features: `rt-multi-thread, macros, sync, time, signal` — deliberately not `full` (drops `process`/`net` surface we get via the SDK stack anyway). | Idle: workers park on a condvar; the timer driver only wakes for real timers (retry sleeps, debounce). Memory: cap via `Builder::worker_threads` (default = cores, override in config) — parked stacks are virtual, RSS stays small; cap `max_blocking_threads` low because the SQLite thread is dedicated, not `spawn_blocking`. Hot path: stay off blocking calls; hash large buffers only after acquiring the semaphore. | None material. Pinning feature-minimal sets keeps compile time sane. |
| `clap` | 4.6.10 (2026-11-24) | 1.85 | MIT OR Apache-2.0 | CLI derive API. Features: default + `derive`. | Startup/exit only; not present in the daemon's hot path. One parse per process invocation. | — |
| `clap_complete` | 4.6.12 (2026-11-16) | 1.85 | MIT OR Apache-2.0 | Shell completions generated on demand by a CLI subcommand (`generate` API writing to a `Vec<u8>`/file — verified against 4.6.12). | On-demand only; zero idle cost. | — |
| `serde` | 1.0.230 (2026-12-08) | 1.71 | MIT OR Apache-2.0 | `derive` feature. The one serialization framework for config/journal rows. | Zero-cost derives; allocations only where the data shape demands them. Keep structs free of `HashMap` in hot paths. | — |
| `toml` | 1.2.3+spec-1.1.0 (2026-11-25) | 1.85 | MIT OR Apache-2.0 | Config file format (TOML 1.1). Default features (`parse, display, serde`). Note: Cargo warns that the `+spec-1.1.0` build metadata in the requirement is ignored — harmless, the resolved version is exactly this one. | Parsed once at startup (and on explicit reload). Zero idle cost. | Secrets never go in TOML (see Windows secrets). |
| `serde_json` | 1.0.157 (2026-12-07) | 1.71 | MIT OR Apache-2.0 | JSON for the journal/diagnostic bundle and `doctor` output — human-inspectable by design. | Per-operation small documents only; never on the data path. Streaming writer for the diagnostic bundle to avoid holding it in RAM. | Chosen over CBOR/postcard: no binary manifest format in core scope, and JSON rows in SQLite are debuggable with stock tools. |
| `bytes` | 1.12.2 (2026-11-17) | 1.57 | MIT | `Bytes`/`BytesMut` for range/part buffers handed between WinFsp, cache and the SDK. | Refcounted sharing avoids copies when a buffer is sliced for range reads; the one unavoidable copy is staging-file assembly, bounded by part size. `BytesMut` growth is caller-controlled. | There is no `bytes-util` crate (404 on crates.io) — `bytes` alone covers this layer. |
| `futures-util` | 0.3.34 (2026-08-11) | 1.71 | MIT OR Apache-2.0 | `StreamExt`/`TryStreamExt` combinators for paged listing and part streams. Default features. | Combinators are zero-cost when polled; the hazard is combinator choice, not the crate: `buffer_unbounded` is banned by policy, use `buffered(n)` tied to the semaphore. | The `futures` facade (same version/date) is not added separately; `futures-util` + `futures-core` (transitive) suffice. |
| `tokio-util` | 0.7.20 (2026-10-09) | 1.85 | MIT | `default-features=false`; `tokio_util::sync::CancellationToken` + `child_token()` for per-operation/request cancellation trees (verified to compile with default features off). | One atomic flag per token; no threads, no timers. Cancellation propagates only when tasks poll their selectors. | — |

Config layering decision: plain `serde` + `toml` + clap `env` overrides,
merged in the config crate (defaults → file → env → CLI). `figment`
0.10.19 (2024-05-17, crate edition 2018, no MSRV declared, still on
`toml ^0.8`) is stale and rejected. `config` 0.15.27 (2026-09-30,
MSRV 1.88) is alive and viable with `default-features=false,
features=["toml"]`, but rejected for now: its default feature set drags
in yaml/ini/ron/json5 parsers we do not want in the binary, and the
three-layer merge we need is a few dozen lines over `toml`+`serde`.

### Errors, logging, metrics

| Crate | Latest stable (released) | MSRV | License | Why / features | Resource profile | Risks / alternatives |
|---|---|---|---|---|---|---|
| `thiserror` | 2.0.21 (2026-09-23) | 1.77 | MIT OR Apache-2.0 | Typed errors per library crate (`#[derive(Error)]` + `#[from]`). | Compile-time only, zero runtime cost. | — |
| `anyhow` | 1.0.105 (2026-11-23) | 1.68 | MIT OR Apache-2.0 | Application boundary only (daemon/CLI `main`), never in library crates. | Backtrace capture happens on error construction at the boundary — accepted there, absent from the hot path. | `snafu` 0.9.2 (2026-07-21, MSRV 1.65) and `eyre` 0.6.14 (2026-08-11, MSRV 1.65.0) are alive, verified alternatives — rejected as duplicates of the thiserror+anyhow split, not on quality. |
| `tracing` | 0.1.45 (2026-12-14) | 1.71.0 | MIT | Structured events/spans, `std` (default). | Disabled levels cost one atomic load per callsite. Default filter `info`; `trace` in the I/O engine is off in production because the JSON layer allocates per event. | — |
| `tracing-subscriber` | 0.3.24 (2026-12-14) | 1.71.0 | MIT | `default-features=false, features=["fmt","env-filter","json"]` (no `ansi` — service logs go to file). `EnvFilter` parsed once at startup. | A synchronous `fmt` writer behind a per-line lock: correct for a service writing to a file at info volume, and idle cost is exactly zero when nothing logs. The `non_blocking` writer (extra worker thread + queue) is **not** used by default — unbounded log queues are a classic silent-RSS-growth path; if log volume ever demands it, it must come with a drops-on-full bounded channel policy. | Filter strings are config, not code — a bad filter can flood disk; validate at startup and cap log file rotation in packaging. |
| `metrics` | 0.25.1 (2026-12-01) | 1.85 | MIT | Counter/histogram facade at emission sites. | Atomic increments on the hot path (nanoseconds, no locks, no allocation). Memory risk is cardinality, not rate: labels must be closed enums (provider kind, operation, outcome) — never paths, keys or file ids. | — |
| `metrics-exporter-prometheus` | 0.19.0 (2026-11-30) | 1.85 | MIT AND Apache-2.0 | `default-features=false, features=["http-listener"]` (push-gateway client left out). | Idle: one hyper accept loop parked in `select` — 0% CPU. Cost lands only on scrape: rendering allocates proportional to series count, which the cardinality rule above keeps small. Bind to localhost by default; validate the listen address from config. | Rendering CPU spikes under huge label cardinality — mitigated by the closed-label rule, enforced in review. |

### Hashing, random IDs, secrets on Windows

| Crate | Latest stable (released) | MSRV | License | Why / features | Resource profile | Risks / alternatives |
|---|---|---|---|---|---|---|
| `blake3` | 1.8.9 (2026-12-01) | — (crate edition 2024) | CC0-1.0 OR Apache-2.0 OR Apache-2.0 WITH LLVM-exception | Content integrity for staged parts and cache verification. Default `std` only — **no `rayon` feature**: parallelism comes from chunk-level tasks bounded by our semaphore, not from a thread pool we do not control. | Single-threaded SIMD hashing per buffer (AVX2/AVX-512/NEON auto-detected); zero idle cost, no pool threads. Large-buffer hashing runs after semaphore acquisition and yields between parts. | No MSRV declared on crates.io; compiled fine on the verified toolchain. |
| `sha2` | 0.11.3 (2026-11-30) | 1.88 | MIT OR Apache-2.0 | SHA-256 for provider checksums and manifest-adjacent digests where the provider expects SHA-256. Default features. | Hardware SHA extensions where present; streaming `Digest` API avoids whole-buffer copies. | — |
| `rand` | 0.10.5 (2026-12-09) | 1.85 (crate edition 2024) | MIT OR Apache-2.0 | Jitter for retry backoff, random component of IDs. Note the 0.10 API: use `rand::random()` / `rng()` (verified compiling); the old `thread_rng()` spelling is gone. | Thread-local ChaCha stream, reseeded rarely; cost is per retry/ID operation only. | — |
| `getrandom` | 0.4.4 (2026-12-07) | 1.85 | MIT OR Apache-2.0 | Direct OS-entropy fills (`getrandom::fill`, verified) for keys/nonces where `rand` abstraction is unwanted. Also pulled transitively by `rand`/`uuid-rng`. | One syscall per fill, on create/key paths only. | — |
| `uuid` | 1.29.3 (2026-11-17) | 1.89.0 | Apache-2.0 OR MIT | File/transaction/upload IDs: `features=["v7","serde"]`. UUIDv7 is time-ordered (sorts like the journal needs) and carries the `rng` (getrandom) source internally. | 16-byte values; generation cost is one entropy draw per new entity. | `ulid` 3.0.0 (2026-07-16, MIT, no MSRV declared) is a fine alternative (also time-ordered, text-native); UUIDv7 chosen because 16-byte BLOB keys in SQLite halve index size vs 26-char text and serde support is first-class. Content checksums are never used as IDs (dedup is out of scope). |

Secrets — two paths, split by who runs the process:

- **Daemon/service secrets (primary): direct DPAPI via `windows`.**
  `CryptProtectData`/`CryptUnprotectData` with
  `CRYPTPROTECT_LOCAL_MACHINE`, blob stored in a file under the service
  data directory with a restrictive ACL. Microsoft documents the flag
  semantics exactly as needed: with `CRYPTPROTECT_LOCAL_MACHINE` the
  data is associated with the computer instead of an individual user,
  so any account on that machine can decrypt it — which is what makes
  the interactive CLI (user session) able to provision a secret that a
  `LocalSystem` service later reads, and vice versa. Default DPAPI
  (same-user binding) would fail across that boundary. Trade-off is
  explicit: machine-bound protection means any local process running
  as any user can decrypt the blob file if it can read it — hence the
  ACL is part of the design, and secrets are additionally never logged
  (tracing redaction on the config/secret types).
- **`keyring` 4.2.0 (2026-08-29, MSRV 1.88.0, MIT OR Apache-2.0) —
  interactive/user-session path only, not the service path.**
  Features: default `v1` (on Windows: `windows-native-keyring-store`,
  i.e. Credential Manager via CredWrite/CredRead; the v1 `Entry` API
  is what compiles — verified). Credential Manager stores are
  per-user/per-logon-session, so credentials written by the CLI are
  not reliably visible to a `LocalSystem` service; that mismatch is a
  known footgun and is why keyring is not the primary path. It remains
  the right convenience store when the daemon runs in the user's
  session (per-user install mode). Idle cost of either path: one
  syscall at startup/config-change; zero threads, zero polling.
  Credential Manager also imposes size limits on stored blobs —
  another reason the DPAPI blob file (our own format, sized by us) is
  primary for service secrets.
- `windows` 0.101.0 (2026-11-30, MSRV 1.85, MIT OR Apache-2.0) —
  narrow features only: `Win32_Security_Cryptography`,
  `Security_Cryptography_DataProtection`, `Win32_Security_Credentials`.
  Two verified API facts for this version: the DPAPI blob type is
  `CRYPT_INTEGER_BLOB` (the old `CRYPTOAPI_BLOB` name is gone), and
  `CryptProtectData::<windows::core::PCWSTR>` is the callable shape.
  Compile-cost warning: the `windows` crate is huge; enabling broad
  feature sets (or `full`) inflates build time noticeably — keep the
  list minimal per crate.

### Cache, rate limiting, retry

| Crate | Latest stable (released) | MSRV | License | Why / features | Resource profile | Risks / alternatives |
|---|---|---|---|---|---|---|
| `moka` | 0.12.16 (2026-08-09) | 1.71.1 | (MIT OR Apache-2.0) AND Apache-2.0 | L1 in-memory cache (blocks/metadata listings). `features=["future"]`; **`max_capacity` + byte weigher** (`v.len() as u32`, verified) so the cap is in bytes, plus TTL for metadata. Note 0.12 had breaking API changes — pin games are not possible, this exact version is the contract. | Memory: capacity is a *best-effort* bound under concurrent inserts (upstream wording) — budget at ~80% of the configured cache bytes to absorb overshoot, and count entries at our layer too. Idle: no polling loop in our usage; TTL expiry is evaluated against the internal timer wheel on access/maintenance, not a ticking thread we spawn. Hot path: lock-free reads, segmented write locks — safe to hold no lock across `.await`. | Disk-cache eviction (size-weighted LRU/LFU with dirty-pinning) is **not** delegated to moka: it lives in the SQLite index where pinning and integrity state already are. `lru` 0.19.2 (2026-11-23, MSRV 1.85.0, MIT) verified alive but rejected for L1: synchronous-only (`NonBlockingCache` aside, it wants a `Mutex` around it in async code) and no byte-weigher/TTL story. |
| `governor` | 0.10.4 (2025-12-16) | — (crate edition 2018) | MIT | Per-provider request *rate* (GCRA), complementing the semaphore's *concurrency* cap. `default-features=false, features=["std","jitter"]` — no `dashmap` (no per-key states), no `quanta` clock. Verified 0.10 API: `RateLimiter::direct(quota)` one-arg constructor, `Quota::per_second(NonZeroU32)` returns `Quota` directly. | One atomic GCRA check per request attempt; direct limiters hold O(1) state. Keyed limiters are rejected by policy: per-key state is unbounded memory growth. Zero idle cost — no timer thread without `quanta`. | Concurrency without rate (or vice versa) misbehaves against provider quotas during multipart bursts; the two mechanisms compose deliberately. |
| retry | own util (no crate) | — | — | Exponential backoff + full jitter + `Retry-After`, cancellation-aware, error classification (retryable vs permanent) done once in `s3drive-utils`. | Sleeps via `tokio::time` (timer driver, parked otherwise); every retry re-acquires governor+semaphore permits, so retries cannot amplify load past the caps. | `backoff` 0.4.0 is dead (last release 2021-12-14, edition 2018) — rejected outright. `tokio-retry` 0.3.2 (2026-06-09, MSRV 1.85, MIT) and `retry` 2.3.0 (2026-11-21) are alive alternatives, but neither integrates CancellationToken + governor permits + `Retry-After` classification without wrapping that approaches the size of the util itself; the owned util keeps one centralized retry policy (no nested SDK-level retries on top — the SDK retry config is set to not multiply attempts, details in the provider wave). |

### Windows service and Win32

| Crate | Latest stable (released) | MSRV | License | Why / features | Resource profile | Risks / alternatives |
|---|---|---|---|---|---|---|
| `windows-service` | 0.8.1 (2026-05-08) | 1.71.0 (crate edition 2021) | MIT OR Apache-2.0 | SCM integration: status reporting, stop/pause events mapped onto our `CancellationToken`. Verified 0.8.1 shape: `windows_service::service::ServiceType`. | Idle: the service control handler thread blocks in the dispatch call — 0% CPU. No polling of SCM state. | Graceful-shutdown budget: SCM expects timely `SERVICE_STOP_PENDING` heartbeats — report progress from the shutdown path, do not let a long checkpoint block it. |
| `windows` | 0.101.0 (2026-11-30) | 1.85 | MIT OR Apache-2.0 | See secrets section. Feature list stays per-crate minimal. | Pure FFI declarations; runtime cost is the Win32 call itself (startup-only for DPAPI). | Two `windows` majors will coexist once WinFsp lands (its sys crate pins `windows` 0.61.x — observed in the build log); that is a compile-time/RAM cost to budget in CI, not a correctness issue. |

### Tests and benchmarks (dev-dependencies only, never shipped)

| Crate | Latest stable (released) | MSRV | License | Why / features | Resource profile | Risks / alternatives |
|---|---|---|---|---|---|---|
| `cargo-nextest` | 0.9.154 (2026-12-14) — a binary tool, published on crates.io but **not** a library dependency | 1.91 (to build from source) | Apache-2.0 OR MIT | Test runner in CI/local: install the prebuilt binary (`cargo install cargo-nextest --locked` was the source path; prefer the release binary/CI action), do not add it to `[dependencies]`. | CI-time only. | — |
| `criterion` | 0.8.2 (2026-02-04) | 1.86 (crate edition 2021) | Apache-2.0 OR MIT | Micro-benchmarks (range-read assembly, hash, cache hit path). `default-features=false, features=["async_tokio"]` verified compiling — drops `rayon`/`plotters` from the default set. | Machine-time only; benches must not run in CI gates without thresholds. | — |
| `proptest` | 1.12.0 (2026-10-10) | 1.88 | MIT OR Apache-2.0 | Property tests for namespace/path rules, range math, journal state transitions; regression corpus checked in. | Test-time only; shrink cases minimized to keep CI output small. | `quickcheck` 1.1.0 (2026-02-10, MSRV 1.85.0, Unlicense OR MIT) verified alive — rejected as a second property framework doing the same job with weaker shrinking/stateful support. |
| `testcontainers` | 0.29.2 (2026-12-12) | 1.89 | MIT OR Apache-2.0 | Docker-backed integration tests. Default features (ring TLS for bollard). | CI-only; container lifecycle owned by the test, `watchdog` feature off. | Requires Docker in CI for the S3 suites — MinIO suites are the compatibility gate, unit/property suites run Docker-free. |
| `testcontainers-modules` | 0.16.0 (2026-12-13) | 1.89 (crate edition 2021) | MIT | `default-features=false, features=["minio"]` (verified compiling). | CI-only. | Image updates move independently of `testcontainers` — pin module version per above. |

### Core stack owned by neighbouring waves (versions verified here)

| Crate | Latest stable (released) | MSRV | License | Note |
|---|---|---|---|---|
| `aws-sdk-s3` | 1.166.0 (2026-12-14) | 1.94.1 (crate edition 2021) | Apache-2.0 | Compiles with default features on `x86_64-pc-windows-gnu` (verified, exit 0). This MSRV is the workspace floor. Provider-wave risks to settle there: SDK-internal retry must not stack under our centralized policy, and the default HTTPS client stack (aws-lc-rs path) vs `legacy-https-client` (rustls) choice affects native build prerequisites on `windows-msvc`. |
| `winfsp` | 0.13.3+winfsp-2.1 (2026-12-14) | — (crate edition 2024) | LGPL-3.0-only | **Does not build on the current dev host** (verified failure): `winfsp-sys` runs bindgen and this machine has no libclang (`LIBCLANG_PATH` unset), on the `windows-gnu` target. Production/CI needs the `x86_64-pc-windows-msvc` target plus LLVM/libclang installed. LGPL-3.0-only also needs a conscious distribution decision before release. Its DLL-side worker threads are parked on the IO queue at idle (0% CPU), but thread count is WinFsp's, not ours — another reason the mount count belongs in config review. |

## Rejected / deferred summary

- `sqlx` 0.9.1, `libsql` 0.10.0 — wrong shape for a single-file sync WAL index (above).
- `rusqlite_migration` 2.9.0 — incompatible with rusqlite 0.44.0 (verified links conflict).
- `figment` 0.10.19 — stale (2024-05-17). `config` 0.15.27 — viable, deferred until layered merging outgrows the hand-rolled merge.
- `snafu` 0.9.2, `eyre` 0.6.14, `lru` 0.19.2, `quickcheck` 1.1.0 — alive but duplicative.
- `backoff` 0.4.0 — dead since 2021. `tokio-retry`/`retry` — alive, superseded by the owned cancellation-aware util.
- `reed-solomon-erasure` 6.0.0 (2022-09-23), `liberasurecode` 1.0.3 (2019; the `-rs` name returns 404) — EC deferred with the federation scope; no EC crate selected.
- `ciborium` 0.2.2 (2024-01-24) / `postcard` 1.2.0 (2026-11-21) — binary serialization not needed in core scope; TOML + JSON + SQLite rows cover config/journal/index. Revisit only if a future on-disk format demands it.

## Recommended workspace dependencies

```toml
[workspace.dependencies]
# runtime
tokio = { version = "1.54.2", features = ["rt-multi-thread", "macros", "sync", "time", "signal"] }
rusqlite = { version = "0.44.0", default-features = false, features = ["bundled"] }
aws-sdk-s3 = "1.166.0"
winfsp = "0.13.3+winfsp-2.1"            # see build-host prerequisite above
windows = { version = "0.101.0", features = ["Win32_Security_Cryptography", "Security_Cryptography_DataProtection", "Win32_Security_Credentials"] }
windows-service = "0.8.1"
keyring = "4.2.0"                      # interactive-session path only; service secrets use DPAPI

# async plumbing
bytes = "1.12.2"
futures-util = "0.3.34"
tokio-util = { version = "0.7.20", default-features = false }

# config / serialization
serde = { version = "1.0.230", features = ["derive"] }
serde_json = "1.0.157"
toml = "1.2.3"                          # resolves to 1.2.3+spec-1.1.0 on crates.io

# cli
clap = { version = "4.6.10", features = ["derive"] }
clap_complete = "4.6.12"

# errors / logging / metrics
thiserror = "2.0.21"
anyhow = "1.0.105"                     # binary boundary only
tracing = "0.1.45"
tracing-subscriber = { version = "0.3.24", default-features = false, features = ["fmt", "env-filter", "json"] }
metrics = "0.25.1"
metrics-exporter-prometheus = { version = "0.19.0", default-features = false, features = ["http-listener"] }

# hashing / ids / random
blake3 = "1.8.9"                       # no rayon feature, by design
sha2 = "0.11.3"
rand = "0.10.5"
getrandom = "0.4.4"
uuid = { version = "1.29.3", features = ["v7", "serde"] }

# cache / rate limiting
moka = { version = "0.12.16", features = ["future"] }
governor = { version = "0.10.4", default-features = false, features = ["std", "jitter"] }

```

Dev-dependencies (declared per crate, listed here for one inventory): `criterion = { version = "0.8.2", default-features = false, features = ["async_tokio"] }`,
`proptest = "1.12.0"`, `testcontainers = "0.29.2"`,
`testcontainers-modules = { version = "0.16.0", default-features = false, features = ["minio"] }`.
`cargo-nextest` 0.9.154 is installed as a tool binary, not a dependency.

One-line justification per crate is in the tables above; the load-bearing
decisions are: rusqlite-bundled over sqlx/libsql for the sync WAL index,
DPAPI-machine-bound blobs over Credential Manager for service secrets,
owned retry util over the dead `backoff` crate, moka-with-byte-weigher
capped at 80% of budget, and feature-minimal everything (no `full`, no
`rayon`, no push-gateway, no ansi) to keep idle CPU at zero and RSS a
config decision rather than a dependency accident.
