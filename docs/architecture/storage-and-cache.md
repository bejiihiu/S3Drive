# Storage and cache

How S3Drive talks to an S3-compatible endpoint, and how it keeps blocks
close to the application. The layers, bottom up:

```
s3drive-core        value types: keys, revisions, ranges, conditions
s3drive-storage     the ObjectStore contract and its error taxonomy
s3drive-provider-s3 the only crate that knows aws-sdk-s3
s3drive-cache       L1 (memory) + L2 (disk) block cache
s3drive-utils       the one retry policy everything routes through
```

## The `ObjectStore` contract

`s3drive-storage::store::ObjectStore` is one bucket of file objects
behind an adapter. The surface is deliberately narrow: ranged get,
conditional put, head, one listing page, delete, server-side copy, and
the multipart lifecycle (create / upload-part / complete / abort /
list-parts / list-uploads). Request types carry the interesting
decisions — a byte range, an `if_match`/`if_none_match` condition, an
expected checksum — so no provider SDK type leaks into callers.

Every method takes an owned `CancellationToken`. Tokens form trees
(service shutdown → mount → operation); implementations must stop
promptly when theirs fires, and the token is the only cancellation
mechanism — there is no second one hiding in request structs.

`list_uploads` is the one method with a default implementation, and the
default is a loud `InvalidRequest`, not an empty page. A caller doing
abandoned-upload cleanup must be told "unsupported" explicitly;
silence would look like "nothing to clean up" and hide the mess.

### Part numbering is finite, and it bounds an object

The multipart lifecycle numbers parts 1..=10 000; there is no part 10 001.
Two consequences the layers below have to live with:

- **the largest object a volume can commit is `part_size × 10 000`.** That is
  why `multipart.part_size` defaults to 128 MiB (1.22 TiB) and not 32 MiB
  (312.5 GiB), and why `MountConfig::validate` refuses a `volume_size` past the
  product instead of accepting a promise the commit path cannot keep;
- **the commit's RAM bill is `part_concurrency × part_size`**, because a part is
  read out of staging into memory before it is a request. The default pair
  (2 × 128 MiB) is the same 256 MiB that 8 × 32 MiB used to be: the part got
  bigger, the buffer bill did not.

The engine refuses a commit that would need part 10 001 with
`FsError::TooManyParts` before it creates the upload, and the refusal names a
`part_size` that would fit. A resumed upload is subject to the same check: a cut
that cannot finish is not continued, it is refused.

### One retry budget, and it is not the layers below

Retry semantics are the caller's business, driven by
`StorageError::is_retryable` through the centralized policy in
`s3drive-utils::retry` (exponential backoff, equal jitter, hard cap,
cancellation-aware sleeps, five total attempts by default and a hard
cap of five at store construction). Each layer is configured so attempts
cannot multiply:

- the provider adapter disables the SDK's internal `RetryConfig`
  (`s3drive-provider-s3/src/config.rs`, "SDK-inner retries OFF");
- the block cache's fetcher is single-shot — one miss is one fetch
  call, with no loop and no policy knob (`s3drive-cache` crate docs,
  "One retry budget, and it is not ours").

A second budget anywhere would multiply the store's attempts instead of
replacing them. The test `a_transient_failure_is_one_fetch_attempt`
pins this: a miss reaches the fetcher exactly once and the typed
transient error travels back up for the layer that owns the budget.

One special case in the contract docs worth repeating: a
`ConditionalConflict` on multipart complete is **not** a retry of the
complete call — the whole upload must be restarted (new create, all
parts again), which counts as a new logical attempt upstream.

## One contract, two implementations

The `ObjectStore` trait has two production implementations, and the
layers above cannot tell them apart:

- `s3drive-provider-s3::S3Store` — one bucket behind the S3 adapter. A
  single-bucket mount (`[mounts.<name>]`) talks to this directly.
- `s3drive-chunk::ChunkStore` — the pool volume: every file cut into
  immutable chunks, every chunk placed as pieces across the members, its
  own manifest generations, block cache and multipart seam. Its answers
  are built from the pool catalog and the control plane, not from one
  bucket.

Everything this page says about the contract — cancellation, the retry
budget, capabilities, error classification — holds for both. What the
chunk store adds (the piece protocol, the durability modes, garbage
collection) is on [the chunk storage page](chunks.md); what follows here
is the cache and the adapter rules both share.

## Capabilities

`s3drive-storage::capabilities::Capabilities` records what an endpoint
actually supports, as probed — not as hoped:

| Field | Meaning |
| --- | --- |
| `conditional_writes` | `Confirmed` / `Unavailable` / `Unknown`; `Unknown` is treated as unavailable for commit safety |
| `conditional_complete` | the same three for `CompleteMultipartUpload`; `Unknown` follows `conditional_writes` |
| `conditional_delete` | a separate axis, answered by `ObjectStore::conditional_delete` (default `Unknown`): a write answer is never taken as a delete answer, because a guarded delete a provider ignores is a piece whose bytes never go away. The pool's GC and mover defer a delete when the member's delete answer is not `Confirmed` |
| `multipart` | the multipart lifecycle is supported at all |
| `checksums` | algorithms the provider accepts on put/upload-part/complete |
| `path_style` | requests must use `endpoint/bucket/key` |
| `versioning`, `copy`, `range_reads` | the rest of the write/read surface |

`Unknown` is the safe default: silently assuming conditional writes on
a provider that ignores them loses other clients' data.
`supports_condition` only admits a condition when the support is
`Confirmed`; the file engine turns the refusal into a typed error
rather than a silent fallback (see the capability gate in
[consistency-and-recovery.md](consistency-and-recovery.md)). How each
known provider scores is in [../providers.md](../providers.md).

## Error classification

`StorageError` (`s3drive-storage/src/error.rs`) is shaped the way the
filesystem layer needs, not the way a provider spells things:
`Cancelled`, `NotFound { key }`, `PreconditionFailed`,
`ConditionalConflict`, `ChecksumMismatch`, `InvalidRequest`,
`NoSuchUpload`, the two pool failures -- `InsufficientCapacity` with
`member`/`needed`/`free`, and `Unavailable` with `member`/`reason` -- and
a catch-all `Provider { code, message }` that keeps the provider code
verbatim.

`is_retryable` is the retry gate: precondition failures, not-found,
checksum and invalid-request errors are permanent; `ConditionalConflict`
is retryable for a single put (the caller re-checks the revision first)
but not across a multipart complete; a `Provider` error is retryable
only when its code is a throttling/transient spelling (`SlowDown`,
`RequestTimeout`, `Throttling*`, `ServiceUnavailable`, `InternalError`,
bare `500`/`503`/`429`). An unclassified or codeless error is never
retryable. A full member (`InsufficientCapacity`) and an unreachable one
(`Unavailable`) are permanent for the call that met them: the first needs
the bytes placed elsewhere or split, the second needs another member or
another copy, so the retry policy must not loop on either.

The S3 adapter classifies by **code**, not by typed enum variant
(`s3drive-provider-s3/src/error.rs`). The ugly fact the module exists
for: in `aws-sdk-s3` 1.166.0 the codes this project cares most about —
`PreconditionFailed` (412), `ConditionalRequestConflict` (409),
`InvalidPart` — are *not* typed variants on any operation error; they
arrive as `Unhandled` with a code string. Variant matching would miss
every conditional-write failure, so `classify_code` matches the wire
spellings, including the bare numbers `412`/`409`/`404` some providers
surface instead of a code.

Failures that never reached the provider get synthetic codes that are
deliberately not provider spellings: `SdkTimeout`, `SdkDispatchFailure`,
`SdkResponseError`, `SdkStreamError`, `SdkCredentialsNotLoaded`. A
dispatch failure (DNS/TLS/refused connection) may be retried once
honestly — the request probably never landed — but an empty credential
chain is terminal: retrying cannot conjure credentials and only delays
the failure. The credential case is detected by downcasting the
connector error's cause chain, not by matching messages that the SDK
may reword.

## The S3 adapter's client rules

`s3drive-provider-s3/src/config.rs` builds one `aws_sdk_s3::Client`
per store (construction spins up the connection pool, so one per
request would be a defect) and pins the decisions that keep behaviour
predictable:

- `RetryConfig::disabled()` — the adapter owns the single budget;
- `RequestChecksumCalculation::WhenRequired` — the SDK must not
  auto-send a default CRC64NVME a provider may reject;
- `BehaviorVersion` pinned to an explicit value — `latest()` would let
  an SDK minor silently change retry and timeout semantics;
- `force_path_style` mirrors into `Capabilities::path_style`, the one
  capability that is a config fact rather than a probe result;
- credentials come from the SDK default chain, static zeroized keys, or
  a caller-built provider — never from a file this crate reads;
- a concurrent-request semaphore caps in-flight calls
  (`max_concurrent_requests`, default 64, shared with the config
  layer's default).

## The two-layer block cache

`s3drive-cache` caches blocks keyed by
`(file_id, revision, block_index)` — a stale revision can never be
served as current, because it is a different key.

### Block size

A block is the unit of a fetch, an eviction and a dirty range: the byte
range of block `index` is `[index * block_size, (index + 1) * block_size)`.
`s3drive-config` owns the number a person may type — `cache.block_size`,
64 KiB to 4 MiB in whole 4 KiB allocation units, **256 KiB by default** —
and the file engine takes its block arithmetic from the cache it was wired
over, so one number decides how many GETs a read costs and how much RAM an
in-flight block takes.

The default is a trade, not a measurement: 256 KiB turns a 1 MiB
sequential read into four GETs instead of 256 (at 4 KiB, the old fixed
constant), while a small file still costs one fetch of a bounded size.
Bigger blocks buy fewer round trips and lose on small reads and on L1
hash cost per hit (`docs/benchmarks.md` has the L1/L2 numbers by size).

### Layout: the block size is part of the bytes on disk

Block files are named after the block key, never after the byte offset,
so a directory written with one block size describes different offsets
under another. The cache root therefore carries a layout marker
(`<root>/layout`, written before the cachegirl instance directory is
opened); an engine that finds a different block size — or a directory old
enough to have no marker — **drops the instance's blocks** and starts
cold, logging the old and new size. Everything in there is
re-downloadable, and a cache that answers with a block from another
offset would be worse than an empty one.

### L1 — memory

A `moka` future cache with a byte weigher. The byte limit is a
mandatory constructor argument, not an optional knob ("an unbounded
cache is not a cache"); because moka's weighted capacity is a
best-effort bound under concurrent inserts, the configured L1 budget is
spent at 80% (`effective_l1_capacity`) to absorb overshoot. moka's
maintenance runs lazily on access; the engine adds no thread for it.

### L2 — disk

One file per block plus a text sidecar, at
`<cache root>/<instance>/blocks/<fingerprint>.bin[.meta]`, where the
fingerprint is the BLAKE3 hash of the block key. The resource
bookkeeping — registration of every block file, leases ("while at
least one lease is held, the resource cannot be physically deleted"),
and instance-scoped crash recovery — is delegated to `cachegirl`; the
instance id is fixed (`s3drive-cache-v1`), so startup recovery never
removes the current instance's directory while it reclaims dirs left
behind by dead runs. What stays in this crate:

- **integrity**: the sidecar carries the key, length, BLAKE3 hex and
  dirty/pinned flags; reads verify the hash and treat a mismatch as a
  miss (file deleted, counter bumped), never as data. Writes are atomic
  (tmp file in the same directory, sync, rename over), so a crash
  mid-write leaves either the old block or a stray tmp — never a torn
  block under the real name.
- **the byte budget**: hard for clean blocks, best effort under
  protection. Insert-driven LRU eviction runs until the tracked size
  fits again, and stops at dirty or pinned blocks. Protected data can
  therefore hold the total over budget — loudly and by design; the
  test `a_cache_of_only_protected_blocks_stays_over_budget` pins that
  behaviour. Dirty (bytes still owed) and pinned (in use) blocks are
  never eviction candidates, full stop.
- **the index**: a plain `HashMap` under a lock, rebuilt by scanning
  sidecars at open. The scan is recorded debt — with hundreds of
  thousands of blocks it stops being cheap — deliberately not solved
  here so the crate stays usable standalone.

cachegirl's cleanup passes and quota are *not* used: its quota is
checked at creation against a size hint the block path does not pass,
and its cleanup is TTL/priority-driven while this cache wants an exact
byte total. Eviction on insert is the only reclaimer; there are no
background threads and no timers anywhere in the cache.

### The chunk engine's own cache

A pool volume adds a second, smaller cache inside the store:
`ChunkStore` keeps verified **1 MiB blocks of chunks** in memory
(`[pool.chunks].block_cache_mb`, default 64 MiB, 0 disables), keyed by
the immutable chunk id and block index. It is not a rival to the cache
above and never touches its disk layer: it exists because a chunk's
blocks are content-addressed and immutable, so a block read back once
can be served again with no re-verification and no invalidation — CoW
and dedup reuse the same chunks, and the entries stay valid until GC
frees the chunk. The filesystem's L1/L2 stays primary; this one removes
repeat member GETs for blocks the layer above has already evicted.

### The read path

L1 (verified, revision-checked) → L2 (hash-verified, promoted into L1)
→ single-flight network fetch. Concurrent requests for the same block
coalesce onto one leader fetch; followers wait on a watch channel and
get the same bytes or the same failure. If the leader is cancelled the
whole flight fails and the next caller becomes a new leader — a wasted
fetch, never a correctness problem.

A read larger than one block is assembled from blocks, and the blocks are
independent: `get_range` fetches them concurrently under a semaphore of
`fetch_concurrency` permits (**4 by default**), which is how many block
fetches one range may have on the wire and also the extra RAM it may hold
(`fetch_concurrency * block_size` on top of the bytes asked for). The
results are collected in block order, so the answer is deterministic and
the first failure is the caller's; every block still goes through the
single-block path, so hits, the disk layer and single-flight behave the
same for a range as for one block. A single 4 KiB read out of a 256 KiB
block is still one fetch of 256 KiB — that is the price of picking the
block size, and the reason it is a knob.

Read-ahead in aggressive mode runs inside the permit its own block already
holds, so it never takes a second one (a limit of 1 would otherwise
deadlock on itself).

The fetcher itself is an engine-side type (`s3drive-fs/src/fetcher.rs`,
`StoreBlockFetcher`): it resolves the file id to the entry's object key
through the index, asks the store for the block's range, and refuses
bytes whose etag differs from the one the block key was minted for.
That revision guard is why reads are allowed to be unconditional —
comparing revisions after the fact gives the same guarantee at zero
capability cost.

### When the cache directory is not there

L2 has one job — keep blocks across restarts — and it is never the layer
that decides whether a byte can be served: the bucket and the network
are. So the cache treats its own directory as a resource it may not get:

- **at open**: a cache root the host refuses (no rights, a file where the
  directory belongs, a volume that is gone) costs the L2, not the mount.
  The engine comes up with L1 and the network, logs one `warn`, and
  reports it through `CacheEngine::l2_available()` and
  `CacheStats::l2_available`. This holds in every mode, including
  `Minimal`, where read-through is not persisted anyway.
- **on the read path**: a store that fails (`BlockTooLarge` under a budget
  smaller than the block, `Internal` from a directory that stopped taking
  writes, `Io` from a full volume) is counted as
  `cache_write_failures` and logged once; the fetched bytes are served
  from L1 regardless. A lookup that fails is a miss, not an error, and
  the read goes to the network.
- **on the durability and flag paths**: `put_block` exists to make staged
  bytes survive a crash, and `mark_dirty` / `mark_clean` / `pin` / `unpin`
  exist to track state that only lives on disk. With no disk layer all five
  refuse, typed — a silent success for `put_block` would claim bytes a crash
  would lose, and a silent `false` for the flags would read as "the block is
  not here" when the truth is "there is no disk". A `false` from a flag
  therefore keeps one meaning: the block is not in the disk layer.

The boundary is pinned from both sides in
`crates/s3drive-fault-tests/tests/resources.rs`: the ACL, quota and
broken-directory tests assert that reads and mounts survive, and the
staging tests assert that a refusal which really matters is still typed.

### Modes

`CacheMode` decides what a read-through fetch stores:

| Mode | Behaviour |
| --- | --- |
| `Minimal` | fetched blocks live in L1 only; disk footprint tracks only explicitly staged blocks |
| `Standard` | L1 + L2, so reads survive restarts (the default) |
| `AggressivePrefetch` | standard plus inline read-ahead: after a network fetch the next `read_ahead_blocks` neighbours are fetched before the call returns (capped at 256 by a sanity check) |
| `Offline` | never touches the network; hits serve, misses fail with a typed `OfflineMiss` |

Offline promises access to what was already downloaded; it does not
promise that anything queued locally will sync later.

The read-ahead window is `cache.read_ahead_blocks` in the document (default 2,
`0` turns it off, `256` is the sanity cap), so `cache_mode = "aggressive"` costs
as much latency per read as the operator asked for. The window is deliberately
not a separate concurrency: it reuses the permit the triggering read already
holds, so it can never deadlock on itself however small `fetch_concurrency` is.
Warming a path *without* paying that latency on a read is what
`s3drive cache prefetch` is for.

`AggressivePrefetch` read-ahead is inline on purpose — deterministic
and bounded, at the price of latency on that one read. Fire-and-forget
warming belongs to the explicit `CacheEngine::prefetch` API: bounded by
a semaphore (`prefetch_concurrency`, default 4), driven by the caller,
cancellable, and reporting a `PrefetchReport` (requested / fetched /
already cached / failed / cancelled / the bytes the fetched blocks
carried) instead of failing on cancellation. `s3drive cache prefetch`
is that API with a command line in front of it.

### Pinning and warming

The `pinned` flag already existed as the second half of the eviction
policy; what made it a feature is that a file, not a block, is what a
person decides to keep. Three pieces, one flag:

- **the pin** — `pins = ["photos/2024", "docs/report.pdf"]` in a mount
  table, and `s3drive cache pin <path>` for the one-off. A path resolves
  through the mount's index to a file id (and, for warming, the revision
  the blocks are minted for); a directory means every file under it.
  Pinning flips the flag on the blocks the disk layer already holds, for
  every revision of that file — pinning is about "this file on my disk",
  and a block cached under an older revision is still on the disk.
- **the warm** — `CacheEngine::prefetch`, or a mount doing it on the way
  up for its `pins` list. Prefetching is not implied by pinning: "keep
  what I read" and "go get this" cost different things, and a mount that
  silently downloaded every pinned path would be a surprise measured in
  gigabytes. `CacheEngine::pin_blocks_of` therefore never fetches;
  `CacheEngine::prefetch` never pins.
- **the report** — `PinReport` (blocks found, changed, already in state,
  dirty blocks skipped, bytes) and `PrefetchReport` (including
  `fetched_bytes`). The CLI prints them; `status` prints the pinned byte
  total of the mount's shard, read from the sidecars without an engine.

`s3drive cache pin` and `unpin` deliberately run on the directory with no
engine open: the sidecars are the source of truth for the flags, a pin needs
no fetcher, and the moment a person has time for housekeeping is usually not
the moment a volume is mounted. A pin made while a volume *is* mounted is
picked up at the next mount — the running engine keeps its own copy of the
flags in memory — and a block the engine later rewrites keeps the flag it
saw, so the two can disagree about *when* they noticed, never about bytes.

Two consequences worth stating plainly, because they are the risks of the
feature and not accidents:

- **pinned bytes are not reclaimable.** Eviction stops at them, so a cache
  whose pinned blocks alone exceed `cache.max_size` stays over budget —
  the existing `a_cache_of_only_protected_blocks_stays_over_budget` test
  pins that behaviour. The mount-side pins apply this as a guard: a file
  that would push pinned data past the budget is skipped and reported
  instead of applied. `unpin` evicts once in the same call, so handing
  blocks back actually frees the disk.
- **a pin outlives the reason for it.** Nothing expires a pin: a pinned
  file nobody reads stays on disk until `s3drive cache unpin` (or the
  document changes and the volume is remounted). That is the whole
  point, and it is also the way a cache fills up with data a person
  forgot about; `status` and `cache inspect` report the total so it is at
  least visible.

## Why SQLite holds no file bytes

`s3drive-metadata` is five tables — `entries`, `journal_operations`,
`journal_parts`, `staging_files` and `meta` — and the rule is stated in its
module docs:
**metadata only, file contents never become blobs here.** The reasons
are structural rather than stylistic:

- the data path is block-shaped and cache-shaped; SQLite would be a
  third copy of bytes that already exist in staging and L2, with its
  own write amplification on top;
- the database is the crash-recovery source of truth and runs
  `synchronous = FULL` on purpose — one fsync per *metadata* commit is
  affordable precisely because commits are tiny and rare compared to a
  data path that never touches the database;
- eviction and orphan sweeps need cheap yes/no questions about files
  (dirty? pinned? referenced?), which is what the `staging_files`
  registry answers — a blob column would make every eviction decision
  a database read of the payload's shadow.

The full durability story — what those tables protect and how recovery
uses them — is in [consistency-and-recovery.md](consistency-and-recovery.md).
