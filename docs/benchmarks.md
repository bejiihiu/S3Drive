# Benchmarks

Criterion benchmarks for the hot paths of the core. They exist for two
reasons: to catch a regression before it ships, and to answer design
questions (block size, cache layering, concurrency) with a number instead
of a guess.

The numbers are not produced in CI. A smoke pass of the four pool
targets does run there: the `chunks-bench` job executes
`chunks`, `catalog`, `capacity` and `placement` with `-- --test` on an
ubuntu runner — every benchmark once, asserting instead of timing, so a
bench that stopped building or drifted from the API it describes fails
the job in seconds. The other targets (`pure`, `cache`, `namespace`,
`fs`, `sqlite`) are compiled by `cargo clippy --all-targets` and never
run in CI; the number-bearing runs stay a local command. The
benchmarks live in `crates/s3drive-bench`,
which is a `publish = false` package whose only job is measuring; the
library crates keep their dependency trees clean, `criterion` is a
`dev-dependency` and every target sets `harness = false`, so
`cargo test --workspace` does not run them.

## Running

```bash
cargo bench -p s3drive-bench --bench pure       # validation, paths, conversions, retry maths
cargo bench -p s3drive-bench --bench cache      # L1, L2, single-flight, eviction
cargo bench -p s3drive-bench --bench namespace  # index lookup, listing, subtree rename
cargo bench -p s3drive-bench --bench sqlite     # the same index, persisted: WAL rename + reads
cargo bench -p s3drive-bench --bench fs         # staging read/write, multipart commit
cargo bench -p s3drive-bench --bench placement      # one piece placement decision as the pool grows
cargo bench -p s3drive-bench --bench capacity       # free, totals, piece admission, footprints
cargo bench -p s3drive-bench --bench catalog        # chunk catalog commits, piece lookups, listing pages
cargo bench -p s3drive-bench --bench chunks         # chunk split/digests, CoW plan, EC, block cache
```

Useful variations:

```bash
# one group only (the argument is a regex over the benchmark id)
cargo bench -p s3drive-bench --bench cache -- cache_l1_hit

# smoke run: every benchmark once, no statistics -- what a pre-commit check wants
cargo bench -p s3drive-bench --bench fs -- --test

# compare against a named baseline from an earlier run
cargo bench -p s3drive-bench --bench cache -- --save-baseline before
cargo bench -p s3drive-bench --bench cache -- --baseline before
```

Criterion writes its reports to `target/criterion/<group>/<bench>/report`
(HTML, plus `estimates.json` under the hood). The workspace shares one
target directory, so a baseline survives switching between worktrees —
which is exactly what makes "before" and "after" runs comparable.

## What is measured, and why

**`pure`** — the functions paid on every filesystem callback: `ObjectKey`
validation, segment validation, `LogicalPath::parse`, case folding, the
small `Revision`/`ByteRange` conversions, the config byte-size parser, and
the retry backoff arithmetic (jitter included, without sleeping). Anything
here in the microseconds is a problem, because one metadata operation
stacks a dozen of them.

**`cache`** — the three read paths and the write cost:

- *L1 hit*: moka lookup plus the BLAKE3 re-verification the engine does
  before handing bytes out, so the 1 MiB number is mostly hash throughput.
- *L2 hit*: a real file read from the disk layer, the same BLAKE3 check,
  and promotion into L1. Measured on a freshly opened engine that holds 64
  seeded blocks, each key read exactly once, so L1 is provably empty and
  the benchmark is asserted to report `BlockSource::Disk`.
- *single-flight*: N concurrent gets of one cold block (N = 1, 8, 64) with
  the leader held open until every follower has queued. Every iteration
  asserts one fetch, so a broken coalescer fails the benchmark instead of
  quietly getting faster.
- *range*: a cold 1 MiB range over 64 KiB blocks — sixteen fetches — against
  a fetcher that pays a fixed delay per block (`DelayFetcher`). Nothing is
  cached between iterations (a fresh file id each time) and every iteration
  asserts one fetch per block, so the number is "how many block fetches
  overlap" and nothing else. This is the one benchmark with a latency model
  on purpose: without one every fetch is free and the question disappears.
- *eviction*: an insert that lands over the disk budget, i.e. the cost a
  full cache pays for every newly fetched block.

**`namespace`** — the in-memory index that the SQLite store must match:
path resolution, a child lookup in a 100-entry directory, `path_of`, a
listing of 100 and of 10101 children, and a rename of a directory holding
10101 entries. Managed mode, because that is what a mount runs by default
and the mode where a directory rename is index-only — the keys are
id-shaped, so the rename never walks the subtree.

**`fs`** — the engine over an in-memory object store: a read of a staged
(dirty) block at 4 KiB and at 4 MiB (the read that must never touch the
network), a 4 KiB overwrite into a dirty block (staging write, data sync,
staging registry row), and a 15 MiB commit through a 5 MiB part size —
create, three part uploads, complete, journal and entry landing in one
transaction.

**`sqlite`** — the same namespace index as `namespace`, but through
`MetadataDb` (`s3drive-metadata`): a real file in the OS temp directory,
WAL, `synchronous = NORMAL` (see below). Same 100×100 tree, so the two
suites answer the same question at two layers: rename of a directory with
10100 descendants, rename of one file, a 100-child listing and a deep
path lookup. `NORMAL` is deliberate — production opens `FULL`, which adds
one fsync per commit, and that cost is equal before and after any
index-side change, so it would only dilute the SQL work these numbers are
about. The file is created and deleted per suite; nothing here touches a
real volume.

### The pool targets

The `pool` targets measure the pieces of a pool volume that sit on hot
paths and are pure arithmetic or catalog work: placement decisions, the
capacity admission, and the chunk catalog's own statements. They run over
an in-memory catalog and in-memory candidate sets, so — like every suite
here — the numbers are local CPU and SQL work: no network, no disk, no
fsync.

- **`placement`** — one piece placement decision at 10, 100 and 1000
  candidates, all seven strategies, with no rules and with one
  `projects/` rule per strategy. The candidates all pass every hard
  filter (ceilings sized so nothing is filtered out), free, weight, cost
  and latency vary per member, and every 16th member has no latency
  sample — the path where `latency-aware` substitutes the median. The
  per-decision cost at 1000 members is the number to watch; it should be
  flat against 10. `affinity` without a rule is benched too, as the
  refusal it is.
- **`capacity`** — the arithmetic shapes a pool pays on hot paths:
  `free_of` summed over N members (what a status line does), `pool_totals`
  as one pass, `admit_piece` for a 1 MiB piece (placed anywhere, and on a
  named member), plus the chunk-side shapes: the protection footprint at
  1/16/64 MiB under `single`/`mirror-2`/`ec-4-2`, and `usage_of` over a
  run of file and chunk rows. Quota policy, no reservations, no reported
  usage — the arithmetic must not depend on either being present.
- **`catalog`** — the chunk catalog calls a mount makes on almost every
  operation: `commit_generation` on a new file and on an overwrite,
  `pieces_of_chunk` for a raw and an EC-4-2 chunk, and
  `list_live_files` over a ten-thousand-file catalog at three page sizes
  plus a page that starts from a cursor nine thousand keys in. All
  through the same door the store pays (`spawn_blocking` and its lock),
  so the numbers are the store's cost, not a sqlite microbenchmark.

### The `chunks` target

`chunks` measures the chunk engine's own CPU work, all of it pure
computation over in-memory buffers: chunk digests (SHA-256 over the
chunk plus per-1-MiB-block digests at 16 and 64 MiB), the split/plan
arithmetic (zero-copy slices and the chunk plan), the copy-on-write
plan for a 4-chunk generation with one changed chunk, Reed-Solomon 4+2
encode and reconstruct (one data shard missing) on a 16 MiB chunk, and
the engine's 1 MiB block cache (hit, miss, verified insert with
eviction, block digest verification).

Indicative numbers, one machine, criterion's default release profile
run with `--warm-up-time 0.2 --measurement-time 0.5` (2026-12-27):

| Benchmark | Time | Throughput |
| --- | --- | --- |
| `chunk_digests/16mib` | ~14.9 ms | ~1.05 GiB/s |
| `chunk_digests/64mib` | ~59.6 ms | ~1.05 GiB/s |
| `chunk_split_plan/split_bytes_16mib_by_4mib` | ~270 ns | — (zero-copy slices) |
| `chunk_split_plan/plan_chunks_16mib_by_4mib` | ~13 ns | — |
| `chunk_split_plan/plan_chunks_1000_chunks` | ~7.8 ns | — |
| `chunk_cow_plan/4_chunks_one_changed` (16 MiB) | ~28 ms | ~570 MiB/s |
| `erasure_encode_16mib/4_2` | ~23.6 ms | ~680 MiB/s |
| `erasure_reconstruct_16mib/4_2_one_data_shard_missing` | ~59.3 ms | ~270 MiB/s |
| `chunk_block_cache/hit_1mib` | ~204 ns | — |
| `chunk_block_cache/miss_1mib` | ~75 ns | — |
| `chunk_block_cache/insert_verified_1mib_with_eviction` | ~874 µs | ~1.1 GiB/s |
| `chunk_block_cache/verify_block_digest_1mib` | ~663 µs | ~1.47 GiB/s |
| `chunk_block_verify/verify_block_1mib_of_4mib_chunk` | ~888 µs | ~1.1 GiB/s |

These are synthetic, local-CPU numbers, and two honest limits apply.
First, the usual one: order of magnitude, machine-bound, read the
interval — a digest of a 16 MiB chunk takes ~15 ms and EC encode ~24 ms
*on that host*, and other hardware moves both lines. Second, one these
numbers cannot answer: nothing here measures a live provider — every
byte stays in memory, so member round trips, egress shaping and
per-request latency are outside the suite. What it catches is a
regression in the arithmetic a pool volume pays per chunk, which is
exactly the part that would otherwise hide behind the network.

No snapshot numbers for these are published here: run them on the machine
that matters, and read criterion's interval, not the third digit.

## Reading the output

```
cache_l1_hit/4096B      time:   [11.8 µs 12.5 µs 13.1 µs]
                        thrpt:  [299 MiB/s 313 MiB/s 330 MiB/s]
```

The three numbers are the confidence interval: lower bound, estimate,
upper bound. A wide interval means a noisy machine, not a fast or slow
implementation — re-run before believing a small delta. `thrpt` appears
where the benchmark declares a throughput in bytes or elements, and is
the number to compare across sizes (latency per call hides what a larger
block buys).

Comparisons only mean something on the same machine, with the same
toolchain and an idle system. Absolute values are I/O- and scheduling-
bound and vary by a factor of several between machines; treat them as
order of magnitude.

One caveat specific to `cache_range`: `DelayFetcher` sleeps, and the
Windows timer granularity is coarse (~15.6 ms by default), so a 5 ms
"latency" is measured as ~15.6 ms per block. That is fine for the
question the benchmark asks — how many waves the range takes — but it
makes the absolute number look like a slow network rather than a sleep
floor.

## What these benchmarks do not cover

- **The network.** The object store is in memory. Every number here is
  local work; a real provider adds a round trip per call, and that
  dominates anything below ~100 µs here.
- **WinFsp.** No dispatcher threads, no NTSTATUS path, no callback
  admission. The adapter's latency under a real mount is a separate
  measurement (`tests/compatibility` and the live `winfsp-live` job).
- **A real disk.** Cache and staging files go to the OS temp directory.
  The disk layer's numbers depend heavily on that filesystem (this is why
  the L2 and staging numbers move most between machines).
- **Retry sleeps.** The retry benchmarks measure the delay arithmetic
  only; the tokio sleep itself is the timer driver's business.
- **SQLite.** Before `sqlite` existed, the persistent store was covered only
  indirectly, through the in-memory reference semantics. It has its own
  suite now, with one caveat: every connection there runs
  `synchronous = NORMAL`, so the numbers exclude the per-commit fsync a
  `FULL` mount pays.
- **Memory.** No allocation counting; a path that allocates more than it
  used to shows up as time, slowly, not as a number.

## Snapshot

One machine, one day, `--release`, nothing else running. Order of
magnitude only, for orientation when reading a fresh run. Repeat runs of
the same binary on this host drift by up to ~3x on the I/O-bound numbers
(criterion prints that drift as a change line under each estimate), and a
couple of `namespace_list` runs came out 10% apart with no code change —
read the interval, not the third digit.

| Benchmark | Time |
| --- | --- |
| `object_key/shallow_4_segments` | 0.4–1.1 µs |
| `validate_segment/plain` | ~0.27 µs |
| `logical_path/parse_4_segments` | ~2.2 µs |
| `retry_backoff/equal_jitter` | ~86 ns |
| `cache_l1_hit/4096B` | ~12 µs |
| `cache_l1_hit/1048576B` | ~1.4 ms |
| `cache_l2_hit/4096B` | ~350 µs |
| `cache_l2_hit/1048576B` | ~4 ms |
| `cache_single_flight/64_waiters` | ~600 µs |
| `cache_range/1mib_64kib_blocks` | ~63 ms (was ~251 ms serial) |
| `cache_eviction/insert_over_budget` | ~13 ms |
| `namespace_lookup/resolve_path_str_shallow` | ~3.2 µs |
| `namespace_list/10101_children` | ~70 µs |
| `namespace_rename/dir_with_10101_entries` | ~5.5 µs |
| `sqlite_rename/dir_with_10101_entries` | ~340 µs |
| `sqlite_rename/one_file` | ~450 µs |
| `sqlite_read/list_100_subdirs` | ~845 µs |
| `sqlite_read/resolve_path_str_deep` | ~245 µs |
| `fs_read_after_write/block_4kib` | ~190 µs |
| `fs_read_after_write/block_4mib` | ~12 ms |
| `fs_staging_write/4kib_into_dirty_block` | ~1 ms |
| `fs_commit/multipart_3x5mib` | ~25–28 ms (parts overlap since the concurrency work) |

Four of those were worth a second look when they first appeared:

- **`namespace_rename/dir_with_10101_entries`** used to walk the whole
  subtree recomputing object keys. In managed mode those keys are id-shaped
  and came out identical, so the walk was pure waste — it cost ~44 ms per
  rename of a 10k-entry directory. It now skips the walk in managed mode
  (native keeps it: there the key *is* the path, so every descendant must
  follow it) and lands at ~5.5 µs, a ~10 000× drop. The rename still
  touches the parent link, the name and the entry's own row, and nothing
  else.
- **`fs_staging_write/4kib_into_dirty_block`** is ~1 ms for 4 KiB because
  every write syncs the staging file before the registry row is written.
  That ordering is the crash story, not an accident.
- **`cache_range/1mib_64kib_blocks`** was ~251 ms because `get_range`
  awaited its blocks one at a time: sixteen round trips in series. The
  blocks are independent, so they now go out under a semaphore of four and
  the same read lands at ~63 ms (four waves of four, which on this host is
  four times the ~15.6 ms timer floor). The default is `fetch_concurrency`
  in `CacheConfig`; the RAM cost of a bigger window is
  `fetch_concurrency * block_size` on top of the bytes asked for.
- **`sqlite_rename/dir_with_10101_entries`** carried the same walk in the
  persistent store: `refresh_subtree_keys_on` ran the recursive CTE, rebuilt
  every descendant path and rewrote its key — 10101 UPDATEs inside the
  transaction, for keys that were already right. It now returns early in
  managed mode and lands at ~340 µs (a ~8 000× drop). What is left is not
  the rename: it is the `path_of` cycle guard, i.e. a `COUNT(*)` over the
  whole table on every path rebuild. That is a separate hot path and a
  separate question.
