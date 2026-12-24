# Benchmarks

Criterion benchmarks for the hot paths of the core. They exist for two
reasons: to catch a regression before it ships, and to answer design
questions (block size, cache layering, concurrency) with a number instead
of a guess.

Nothing here runs in CI. The benchmarks live in `crates/s3drive-bench`,
which is a `publish = false` package whose only job is measuring; the
library crates keep their dependency trees clean, `criterion` is a
`dev-dependency` and every target sets `harness = false`, so
`cargo test --workspace` neither builds nor runs them.

## Running

```bash
cargo bench -p s3drive-bench --bench pure       # validation, paths, conversions, retry maths
cargo bench -p s3drive-bench --bench cache      # L1, L2, single-flight, eviction
cargo bench -p s3drive-bench --bench namespace  # index lookup, listing, subtree rename
cargo bench -p s3drive-bench --bench fs         # staging read/write, multipart commit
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
- **SQLite.** The namespace benchmarks run on `InMemoryIndex`, the
  reference semantics. The persistent store's cost is a different
  benchmark (writes, WAL, migrations) and is not covered yet.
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
| `cache_eviction/insert_over_budget` | ~13 ms |
| `namespace_lookup/resolve_path_str_shallow` | ~3.2 µs |
| `namespace_list/10101_children` | ~70 µs |
| `namespace_rename/dir_with_10101_entries` | ~5.5 µs |
| `fs_read_after_write/block_4kib` | ~190 µs |
| `fs_read_after_write/block_4mib` | ~12 ms |
| `fs_staging_write/4kib_into_dirty_block` | ~1 ms |
| `fs_commit/multipart_3x5mib` | ~63–77 ms |

Two of those were worth a second look when they first appeared:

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
