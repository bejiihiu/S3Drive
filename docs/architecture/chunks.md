# The storage pool: chunk-based storage

A pool is a Windows drive letter whose bytes live on one or more
S3-compatible **members**. What makes it a pool is not routing: it is how
the bytes are stored. Every file is cut into immutable chunks; every chunk
is stored as one or more *pieces* — member objects placed by failure
domain; every file version is an immutable manifest over chunk references.
The catalog, the control plane and the piece protocol around them are what
this page describes.

The seam above is unchanged: the file engine, its staging area and the
block cache talk to an `ObjectStore` and do not know what answers on the
other side. The crate map and the dependency direction are in
[workspace.md](workspace.md#the-pool-crates); the command surface is in
[the CLI reference](../cli.md#s3drive-pool).

A single bucket mounted directly (`[mounts.<name>]`) does not go through
any of this: it is the transport-level direct mode. A chunked single
bucket is simply a one-member `[pool]`.

## What a pool is

One `[pool]` table of the configuration document describes the members,
their declared failure domains, the capacity policy, the placement policy,
the pinned **control member** and the chunk policy
(`[pool.chunks]`). The description is validated at load, so a document
that loads is one the pool's own rules accept — including the rule that
the protection a path asks for must fit the failure domains the document
declares.

Everything shared lives in two places:

- the **catalog** — one SQLite file per pool at
  `%ProgramData%\S3Drive\pools\<name>\catalog.db`, schema **v3** — is the
  metadata authority: which files exist, which generation is current,
  which chunks each generation references, which member holds which piece
  of which chunk, the capacity ledger, the piece journal and the
  transaction tables;
- the **control plane** — objects under `<reserved_prefix>/chunks/…` on
  the pinned control member — holds the immutable manifests, the file
  heads, the transaction records, the snapshots and the signed journal
  chain. It is what makes the catalog rebuildable from the bucket.

Each member keeps its own sealed key file; secrets never enter the
document. The control member's sealed secret is a hard requirement: the
control-plane chain key and (with dedup on) the chunk ids are derived
from it, so a pool whose control member signs with the SDK's own chain
has nothing to derive a key from and refuses to mount.

## Chunks, manifests, generations

### Chunking

A file is cut into fixed-size chunks. `[pool.chunks].chunk_size` selects
the profile — 4 MiB, 8 MiB, 16 MiB (default), 32 MiB or 64 MiB — and the
last chunk of a file is whatever remains. A file at or below the chunk
size is one raw chunk; a zero-byte file is a manifest with no chunks and
no pieces at all. Chunks are immutable: an edit produces a new chunk, it
never rewrites one.

Integrity is SHA-256 everywhere the bytes are checked: each chunk carries
a content digest, each **1 MiB block** of a chunk carries its own digest,
and the manifest anchors the block digest list with one digest over the
concatenation. Every byte a read serves has been verified against a block
digest — there is no unverified path to the caller.

### Manifests and heads

A file version is one **manifest generation**: canonical CBOR (RFC 8949
deterministic encoding, enforced by decoding and re-encoding), holding
the file's chunk table — index, chunk id, size, digest, encoding, block
digest anchor — and nothing about placement. The catalog owns where the
pieces live; a manifest never names a member, so moving or repairing
pieces never touches it.

Each file has one **head record** (strict JSON) on the control member:
epoch, file reference, current generation, manifest key and digest, size,
chunk size, a `deleted` flag and the commit time. Heads are written with
`CreateNew` for generation 1 and with `If-Match` afterwards — never
unconditionally — so two writers cannot both publish.

### Generations and the revision

Every commit creates generation `G+1` and a new revision the filesystem
layer stores: `c<G+1>-<manifest sha16>`. The revision changes on every
commit and never on a move or repair. Old generations stay readable —
their manifests remain in the control plane and the catalog keeps their
metadata — until garbage collection frees them, unless a snapshot pins
them (see below).

### Copy-on-write

When a commit changes part of a file, the chunks that did not change are
**reused**: the new manifest references the old chunk ids for them, and
only the changed bytes go over the network. The file engine still streams
the full logical content from staging; the reuse happens in the engine's
plan, per chunk, matched by size, digest and encoding. A `A → B → C' → D`
edit writes one new chunk and three manifest references.

## The control plane

Everything shared sits under `<reserved_prefix>/chunks/` (by default
`.s3drive/chunks`) on the pinned control member:

| Key | Content | Write rule |
| --- | --- | --- |
| `manifests/<file_ref>/<gen:020>.cbor` | manifest CBOR | `CreateNew` always; identical bytes are an idempotent retry, different bytes are a collision |
| `heads/<file_ref>.json` | the head record | `CreateNew` (gen 1) or `If-Match` (previous etag); a lost answer is resolved by reading back — the same digest adopts the write, a different one is a conflict |
| `transactions/<txn_id>.json` | the transaction record | `CreateNew` at prepare, `If-Match` afterwards |
| `snapshots/<id>.json` | one snapshot's pinned generations | `CreateNew` |
| `catalog/snapshot.json` | the signed catalog snapshot envelope | rewritten after the configured number of commits, on a clean close, and after a GC sweep that freed chunks |
| `journal/<seq:020>.json` | one journal record | `CreateNew`; the next seq is bumped in the same local transaction that commits the operation |

Every journal record carries `{epoch, seq, kind, payload, prev_mac, mac}`
where `mac = blake3::keyed_hash(chain_key, prev_mac ‖ seq ‖ payload)` and
the chain key is derived from the control member's sealed secret. A
record whose MAC or link fails refuses the restore at that seq
(`ChainBroken`) rather than replaying past it. The old
`.s3drive/journal/` records left behind by a pre-chunk pool are ignored —
harmless leftovers a doctor check points at.

## The catalog: schema v3

The catalog is one SQLite file (WAL, `synchronous = FULL`, foreign keys
on, one `IMMEDIATE` transaction per step). Schema v3 is chunk-only: there
are no `objects` and no `locations` tables, and opening a v2 file is a
typed refusal that names `s3drive pool migrate` — see
[Migration](#migrating-a-v2-pool). The tables:

| Table | What it holds |
| --- | --- |
| `pool_state` | one row: name, epoch, last committed journal seq, format version |
| `members` | the member set as the catalog knows it: endpoint, bucket, prefix, mode (`managed`/`import`), weight, limit, failure domain, health, lifecycle |
| `chunks` | one row per distinct chunk: size, content digest, encoding (`raw`/`ec-4-2`), copies, the 1 MiB block digests, and a `ready` flag that flips only after verification |
| `chunk_pieces` | one row per piece: chunk, piece index, role (`primary`/`replica`/`shard`), member, physical key, a digest of how the key was derived, the piece's own checksum, the member etag, and a state (`present`/`unverified`/`missing`/`stale`) |
| `chunk_files` | one row per logical file: its `file_key` (the key the filesystem layer uses), its `file_ref` (a path-safe hash of that key), the current generation, size, manifest digest, head etag and live/deleted state |
| `chunk_generations` | one row per committed generation: manifest key and digest, size, chunk count, parent generation |
| `chunk_refs` | the derived index of what each generation references — what garbage collection marks from and what reads resolve against |
| `piece_journal` | the piece intents: `write_piece`/`move_piece`/`delete_piece`/`repair_piece`, each written before a byte leaves, append-only except its state |
| `capacity` | per member: the provider's reported figure (with its source and age) and `indexed_used`, the ledger's own sum of piece bytes |
| `reservations` | short-lived byte claims taken between admission and the member write |
| `chunk_transactions` / `chunk_txn_chunks` | one row per file commit in flight, its state machine and its per-chunk plan (planned/uploaded/verified/reused) |
| `chunk_uploads` / `chunk_upload_parts` / `chunk_upload_chunks` | the multipart seam: open uploads, the parts received, and the chunks already finalized inside them |
| `chunk_snapshots` / `chunk_snapshot_refs` | snapshots and the generations they pin |
| `chunk_gc_candidates` | chunks marked unreachable, with the time they were marked |
| `placement_counters`, `counters_daily` | placement round-robin and the per-member daily traffic sample |

The transaction SQL lives beside the rest of the catalog statements
(`pool::txns`), and the transaction crate is a thin layer over it.

Invariants the tests pin down:

1. one piece of one chunk at one index per member; mirror copies live on
   two members in distinct failure domains; an EC chunk has exactly one
   row per shard index;
2. `capacity.indexed_used` equals the sum of the member's piece bytes,
   adjusted in the same transaction as every piece insert and delete;
3. `chunk_refs` reference committed generations and existing chunks; a
   commit lands the generation, its refs and the file's head row in one
   transaction;
4. at most one active transaction per file and next generation;
5. `chunks.ready = 1` only after verification, and dedup reuse requires
   it;
6. snapshots reference committed generations, and their chunks are safe
   from GC.

## Physical layout: pieces

One member object per piece:

| Piece | Physical key (under the member's own prefix) | Rows |
| --- | --- | --- |
| raw chunk, `single` | `s3drive/chunks/r/<id[0..2]>/<id>` | one, `role = primary` |
| raw chunk, `mirror-2` | same key shape | two, on members in distinct domains |
| EC shard `s` (0..5) | `s3drive/chunks/e/<id[0..2]>/<id>/<s>` | six, all `role = shard` |

`s3drive/chunks/` is pool data — never under the `.s3drive/` control
prefix, and never adopted as a file by an import or an index rebuild.
Every piece is created `CreateNew` and never overwritten; a repair writes
only a missing key. The physical key is derived from the chunk id and
shard index **inside the member's own prefix** — the member table's
`prefix` is part of every key the pool derives. Two members may share one
bucket only when their prefixes are **disjoint**: prefixes of members on
the same `(endpoint, bucket)` may not nest into one another or be equal
(an empty prefix is the whole bucket, so it overlaps everything). A
document with overlapping prefixes is refused when it loads, naming both
members — otherwise a member importing foreign objects would list and
possibly delete another member's control and data objects. Each piece
row records a digest of the key derivation (prefix, pool name, chunk id,
shard), re-checked on every
read and move: a catalog row cannot silently point at a different
object in the bucket.

## The write path

### The piece protocol

Every piece goes through the same sequence, and the order is the design:

1. **candidates** — the fleet's members that are write-eligible, with
   their free space, weights, latencies, object ceilings and what each
   endpoint confirmed about conditional writes;
2. **placement** — one decision per piece (below);
3. **admission** — the capacity ledger answers whether the member can
   take the bytes; a refusal names the member, the need and the room;
4. **reserve** — a short catalog claim on those bytes, released in the
   commit; nothing is held across a network call;
5. **intent** — a `piece_journal` row opened *before* any byte leaves:
   chunk, index, destination, physical key, size and expected checksum;
6. **member write** — one `CreateNew` put with the piece's checksum
   attached. A `PreconditionFailed` is resolved by asking the member what
   it holds: our own bytes from an earlier attempt are adopted, anything
   else is a collision and is never overwritten;
7. **commit piece** — one catalog transaction: the piece row (`unverified`,
   with etag, size and checksum), the ledger delta, the reservation
   released, the intent applied, the pool's journal seq bumped;
8. **verify** — the transaction's verify step asks the member for the
   piece, compares size and recorded etag/checksum, and only then marks
   the piece `present`. A mismatch marks it `stale` and aborts the chunk
   transaction; unreferenced chunks go to GC.

A piece **delete** (what GC and the mover use) is the same discipline in
reverse: an intent first, then a delete carrying the etag the catalog
recorded — a piece with no recorded etag is deferred, never deleted
unconditionally. `NotFound` counts as success; only a confirmed delete
removes the row and moves the ledger, so `Free` never grows before the
bytes are actually gone. Whether a member honours `If-Match` on a
delete at all is what `s3drive pool member probe --write` measures; an
endpoint that ignores the header answers `unavailable` and the pool
defers its deletes rather than trusting them.

### The chunk commit

A file put (`put`, `copy`, `delete`, and the tail of a multipart) is a
transaction with a state machine — `prepare → generate → upload → verify
→ commit → complete` — recorded locally and on the control member:

1. **prepare** — the caller's write condition is checked against the
   current revision (unconditional commits are not a pool option), and a
   transaction row opens under an immediate lock; the control record is
   created;
2. **generate** — split, digest (content, blocks, anchor), and compare
   against the base generation: unchanged chunks are reused, the rest get
   new ids and a per-chunk plan;
3. **upload** — every piece of every new chunk through the piece
   protocol, under a bounded write concurrency (2 by default);
4. **verify** — every piece is asked back; EC's distinct-domain rule is
   re-asserted from the rows;
5. **commit** — build the manifest, verify its chunk table against the
   catalog first (every referenced chunk present, ready, and matching in
   size, digest and encoding — a mismatch aborts the transaction before
   anything is written), put the manifest `CreateNew`, commit the
   transaction row, **publish the head** (`If-Match` against the
   generation the caller based on), then one local transaction lands the
   generation, its refs and the file's new revision. The head is the
   visibility point and it goes first on purpose: a crash between the
   head and the local commit rolls *forward*, because the head already
   names a verified generation;
6. **complete** — the control record closes and one journal record lands
   per file commit (never per chunk or piece).

Two writers on one file: one commits; the other's condition fails and it
gets the filesystem's conflict, with its bytes kept in the mount's
conflict area. The active-transaction slot is one per file and next
generation, so two writers that started from the same base generation
meet the same refusal on the second commit — a precondition failure,
naming the transaction that holds the slot, not an opaque server error.

A **delete** tombstones the file (state, deleted time, generation bump, a
delete head published under `If-Match`) and touches no chunk bytes — the
old chunks become GC candidates and are freed after the grace period.

### Streaming writes: multipart on the seam

The file engine's multipart lifecycle is answered by the engine, not
passed through to a member. `create_multipart` opens a transaction and an
upload row (upload id `chk1:<uuid>`); each `upload_part` is hashed,
written to a local spool directory (`pools/<pool>/chunks/spool/`,
reparse-safe on Windows) and recorded; after every part the engine
finalizes the contiguous prefix — cutting complete chunks out of the
stream, writing their pieces, and recording what is done — so parts may
arrive out of order and a large upload becomes chunks as it goes.
`list_parts` and `list_uploads` are answered from the catalog, with
honest truncation markers. `complete_multipart` validates the part list,
finalizes the tail, verifies the composite SHA-256 over the part digests
when the caller sent one, and runs the same verify-commit path with the
caller's write condition. A failed part keeps the upload open; `abort`
marks it, removes the spool and forgets the rows. A crash leaves the
upload open for the filesystem's own recovery to resume, and `mount
--sweep` clears the ones nothing can resume any more.

## Durability: `single`, `mirror-2`, `ec-4-2`

`[pool.chunks].protection` decides how many pieces a chunk has and what
they are; `[[pool.chunks.rules]]` overrides it per directory (longest
prefix wins).

| Mode | Pieces per chunk | Stored per chunk | Rule |
| --- | --- | --- | --- |
| `single` (default) | 1 raw piece | 1× | placed by the placement policy |
| `mirror-2` | 2 raw pieces | 2× | the replica's domain must differ from the primary's |
| `ec-4-2` | 6 shards, systematic Reed-Solomon 4+2 | 1.5× | each shard on its own domain — six distinct ones |

Erasure coding is systematic: shards 0–3 are slices of the content, 4–5
are parity. A shard's size is `ceil(chunk_size/4)` rounded up to even, so
a 16 MiB chunk stores six ~4 MiB objects. A healthy read of one block is
one GET; a degraded read reconstructs from any four verified shards. The
codec does not detect corruption inside a shard — the caller verifies
each shard's digest before feeding the decoder, so a lying shard is
treated as missing.

**Failure domains are declared, not verified.** A domain is the label the
document gives a member (`provider:aws`, `bucket:host/name`, or a
`named:` label; derived from the provider when absent). S3 cannot prove
two buckets belong to different accounts, so the guarantee is exactly as
strong as the operator's honesty about their own infrastructure — the
docs and `pool status` say "declared" for that reason, and `doctor`
warns when the declared count falls short of what the protection needs
(the config load refuses a protection that cannot be placed at all).

## Dedup

`dedup = "off"` (the default): chunk ids are random, and nothing is
content-addressed — no plaintext content hash appears in any key, row or
control-plane object.

`dedup = "pool"`: a chunk's id is a keyed hash of its content, keyed from
the control chain key. The scope is this pool only — one pool never
deduplicates against another. Before writing, the engine looks the id up:
an existing ready chunk with the same size and digest is reused, a
different content under the same id is a typed collision (refused),
and a not-yet-ready chunk is a miss for this write (a random id is used
instead of waiting). Reference counting is mark-and-sweep — the GC's
reachability pass is the refcount — never a stored counter. Rotating the
chain key changes dedup ids: old chunks stay readable, and identical new
content gets a new id.

## Capacity

One formula answers "how much room is left", and everyone — the ledger,
admission, `pool status`, the mount's Windows numbers — reads it from the
same place:

```
per member:  Total = capacity_limit | provider total | 0
             Used   = max(indexed_used, reported figure)   # never the sum
             Reserved = Σ reservations in flight
             Pending  = bytes of unfinished uploads
             Floor    = max(member reserve_floor, pool reserve)
             Free     = max(0, Total − Used − Reserved − Pending − Floor)

pool:        pool totals over the members, in the capacity mode
             the document states (quota / provider / virtual)

chunks:      logical       = Σ live chunk_files.size
             unique        = Σ size of distinct reachable chunks
             data_stored   = Σ raw: size·copies ; ec: 4·shard_size
             parity_stored = Σ ec: 2·shard_size
             physical      = data_stored + parity_stored   (= Σ piece bytes)
```

The provider's own usage figure is a **report with an age**, kept strictly
separate from the ledger's arithmetic: compared, never added — `Used` is
the larger of the two, and the line that shows it says which one it was.
Where a provider publishes nothing, nothing is invented and `Free` still
exists, from the ledger.

What Windows sees is the **allocation** view, derived from the pool's
free bytes under the default protection — `single` divides by nothing,
`mirror-2` by 2, `ec-4-2` by 1.5 — so the drive letter's "x free of y"
tracks how many logical bytes the pool can still take, not how many raw
ones. A pool whose declared domains cannot support its default protection
is refused at load, not reported as zero.

## Placement, rebalancing, repair

### Placement

Placement is per piece. The engine resolves the owning file's logical
path once per commit and passes it with every piece request, so the
directory rules — affinity, balanced, weighted, cost-aware, latency-aware
— apply to the file's pieces, not to abstract keys. Hard filters run
before scoring: health and lifecycle, free space and reserves, the
member's object ceiling, and `require_condition` — a member that has not
confirmed conditional writes is never offered a piece, because every
piece write is a `CreateNew`. The mirror replica and each EC shard are
placed with the domains of their already-placed siblings excluded, so the
distinct-domain rule is enforced by the filter, not by hope. Decisions
are deterministic: the same request and candidates give the same member,
with a spread hash that differs per shard so EC pieces fan out.

### Rebalancing

`s3drive pool rebalance` plans over the members' piece bytes — a
deterministic greedy plan with a target per member, a reason printed for
every piece it leaves alone — and moves **pieces**: read the source
piece and verify its checksum, write it `CreateNew` at a destination the
placement chooses with the chunk's other domains excluded, verify,
swap the piece row in one transaction, delete the source under its
recorded etag. Manifests, heads and revisions do not move, so a mounted
volume notices nothing. Drops exist only for redundant mirror replicas
beyond the promised count; EC shards are never dropped, only moved or
repaired. Runs are bounded by `--max-bytes` and `--max-moves`, throttled
by `--max-bandwidth` and `--max-concurrency`, cancellable between
operations, and `--resume` finishes what an earlier run left open.
`s3drive pool member drain` empties a member the same way, and `detach`
refuses while the member still holds a single piece row. Both verbs
count the bytes they actually moved into
`s3drive_chunks_rebalance_bytes_moved_total`.

### Repair

`s3drive pool repair` puts missing pieces back. For a raw chunk the
source is a verified sibling on a different domain; for an EC chunk it
reconstructs the missing shards from any four verified shards, placing
each on a domain no surviving shard holds. Fewer than four readable
shards is unrecoverable and is reported as an integrity failure (exit
25) — that is the honest word for it, and the rest of the pool keeps
working. There is no background scheduler: repair is a command.

## The read path

1. The catalog resolves the file and its current generation; a key the
   catalog does not know is `NotFound` without a member being asked.
2. The caller's read condition is checked against the revision
   `c<gen>-<sha16>` before any network happens.
3. The overlapping chunks of the generation are fetched in parallel
   (bounded by `read_concurrency`), each block served from the engine's
   own **1 MiB block cache** — an in-memory, content-addressed cache
   keyed by chunk id and block index (`block_cache_mb`, default 64 MiB,
   0 disables). Content-addressed is what makes it safe: an immutable
   chunk's blocks never change, so CoW and dedup reuse hit it without
   invalidation, and a stale block cannot exist. This cache is not a
   second disk cache — the filesystem's L1/L2 stays primary; this one
   removes repeat member GETs for blocks the layer above has already
   evicted.
4. On a cache miss the block is fetched from a member and verified
   against its block digest; a mismatch is never served:
   - **raw**: the pieces are tried in a health-aware order (verified
     before unverified, primary before replica, healthier and faster
     members first), and a replica that answers wrong bytes is skipped
     for the next copy. A copy that is provably offline is *unreachable*,
     not missing — its 404 means nothing about the bytes; when no
     trustworthy copy answers, the answer is a typed `Unavailable`,
     never bytes under a revision they do not belong to.
   - **ec-4-2**: the block's data shard is one GET (shards are
     chunk_size/4, a multiple of 1 MiB). If that shard is missing or
     fails verification, any four verified shards are read whole and the
     block is reconstructed, then verified like any other.
5. A range is served from the assembled chunks, `fewer bytes only at
   EOF`; a caller's expected checksum is honoured when the range covers
   the whole file, and only a SHA-256 whole-file expectation is accepted
   — anything else is refused before a member is asked.

`head` is a catalog read — size, revision, modified time — and costs no
member call. `list_page` walks the catalog's live files in keyset pages.
`copy` is a manifest-level reference clone: the destination generation
points at the same chunk ids and no bytes move.

One degraded case the read path handles itself: when a copy answers
wrong bytes — a block digest or shard checksum that does not match what
the catalog recorded — the piece row is marked `stale` (best effort,
after the caller has already been served from a good copy) and the next
read starts elsewhere. Only a confirmed content mismatch moves the row:
a member that is offline, answers `404` or fails transport stays
`present`, because unreachable is not the same as corrupt. The mark
never moves the ledger — the bytes may still be there — and
`pool verify`/`pool repair` are what re-verify and fix a `stale` piece;
`read_order` puts it last but still tries it, and a successful repair
returns the piece to service.

## Garbage collection

Chunks become garbage when no live generation, active snapshot, open
transaction or open upload references them. GC is explicit —
`s3drive pool gc <name>` — and has two passes:

- **mark** (read-only): reachability from live generations, snapshot
  pins, non-terminal transactions and open uploads. Chunks not reachable
  and not already candidates are marked with a timestamp; a candidate
  that became reachable again is unmarked.
- **sweep** (under the pool's exclusive lock — a mounted pool refuses
  with exit 26): candidates older than the grace period
  (`gc_grace_hours`, default 24, `--grace` to override per run) are
  re-checked *inside* the sweep, then every piece is deleted
  conditionally — intent, member delete under the recorded etag,
  `NotFound` is success, an unreachable member defers the piece and it
  stays counted. Only when every piece is confirmed gone is the chunk
  row removed, in one transaction. `--dry-run` marks and reports
  without sweeping.

An **orphan metadata** sweep in the same run deletes control-plane
manifests and heads that no catalog row references and that are older
than the grace. The whole pass is idempotent to a crash at any point:
re-running it re-checks, re-derives and finishes.

## Snapshots and restore

`s3drive pool snapshot create` pins the current generation of one file or
of the whole pool: the pin lands in the catalog and as an immutable
control-plane record. Pinned chunks are protected from GC exactly like
live ones; `snapshot delete` drops the pin and the chunks become
candidates after the grace.

Separately from file snapshots, the pool keeps a **catalog snapshot**:
a signed envelope over the catalog's own tables, written after the
configured number of commits (`[pool.metadata].snapshot_every_mutations`),
on a clean close, and after a GC sweep that freed chunks. The envelope is
MAC'd with the chain key and carries the journal seq it was taken at.

A machine that lost its catalog rebuilds it from the control plane:

```console
s3drive pool catalog restore <name>          # --from-bucket is the default
s3drive namespace restore <mount>            # the mount's tree, for managed mounts
s3drive pool rebuild-index <name>            # the index adopts the catalog's files
```

The restore verifies the snapshot's MAC, epoch and digest, replays the
journal records above its seq (each verified against the chain), and
cross-checks the result before writing: every live generation's manifest
is fetched and digest-checked, its refs match the rows, and every
referenced chunk's pieces are **asked for on their members** — a HEAD of
each piece object on the member's own adapter, comparing the size the
catalog expects (the chunk's size for a raw piece, the EC shard size
otherwise) and the etag where the catalog recorded one. A piece that is
missing, the wrong size or under a different etag refuses with exit 24
and nothing is written; a member that cannot answer at all is an honest
failure (exit 1), not a silent pass — the restore would rather refuse
than declare a catalog valid whose bytes may be gone. A chain that fails
refuses at its seq. A fresh file is
written only — an existing catalog needs `--force`, which keeps the old
one as `catalog.db.bak`; `--dry-run` checks everything, HEAD pass
included, and writes nothing. Snapshots taken by the pre-chunk pool are
refused: their format describes tables that no longer exist.

## Migrating a v2 pool

A pool created by the pre-chunk build holds whole objects and a schema
v2 catalog. It cannot be opened by this build until it is converted:

```console
s3drive pool migrate <name> [--dry-run] [--max-bytes BYTES] [--resume]
```

Preconditions, each refused with the remedy named: no live mount (the
command takes the pool lock), a document the new config accepts (the
removed `[pool.replication]` and `mode = "attach"` keys are refused —
edit them first), the control member's sealed credentials present, and a
v2 catalog (a v1 file needs a v2 backup made with the 0.1.0 build
first).

The conversion is offline, resumable and reads every live object once:
each object is read through a verified copy, re-cut into chunks under
the pool's protection policy, written through the normal piece protocol
and committed as generation 1 under the object's existing file key;
after a generation verifies, the old copies are deleted under the etags
the v2 catalog recorded. A failure is recorded per key and the run
continues; a rerun finishes what is left, because a file whose
`chunk_files` row exists only owes its old-copy cleanup. `--dry-run`
prints objects, bytes and estimated pieces and touches nothing;
`--max-bytes` stops between files and `--resume` continues. Nothing is
written into the real catalog until the end: the new database is built
beside it and swapped in by rename, with the old file kept as
`catalog.v2.bak`. After the swap: remount (the first open adopts the new
revisions), `s3drive pool rebuild-index`, and a fresh
`s3drive pool catalog snapshot` — the old control records are not
restorable in the new epoch.

Rollback is: stop, restore `catalog.v2.bak` over `catalog.db`, run the
old binary. Bytes written to the new epoch are ignored by the old build
and can be deleted by hand.

## Importing foreign objects

There is no whole-object passthrough: a member mode `attach` no longer
exists. `mode = "import"` marks a member whose existing keys are foreign,
and `s3drive pool import <pool> <member> [--prefix P] [--remove-source]
[--dry-run] [--json]` **ingests** them: list the foreign keys (skipping
the pool's own prefixes — and, as a second guard behind the load-time
refusal, keys under another member's prefix on the same bucket), read
each object, verify what the provider
reports, cut it into chunks and commit it as a generation-1 file under
`foreign/<member>/<original key>`. The source is kept unless
`--remove-source` deletes it under its etag after the commit. Two
members holding the same path both ingest, each under its own prefix;
`pool rebuild-index` later adopts them into the mount index at the
original path, first wins, the loser stays visible under its
`foreign/…` name and is never overwritten. The pass is idempotent and
resumable: a key that already has a chunk file is skipped.

`s3drive pool rebuild-index <name>` itself is local and idempotent: it
walks the catalog's live files in bounded pages and adopts them into the
mount's index — `s3drive/data/<entry>` rows refresh their size and
revision, `foreign/<member>/<key>` rows appear at `<key>` — never
replacing a path the index already binds to a different key.

## Recovery: what a crash settles

A mount of a pool settles the pool's own journal *before* the
filesystem's, because a piece intent that never landed describes bytes
the filesystem side would otherwise ask for. The order on the way up:
the pool's exclusive lock (skipped by `--readonly`) → the chunk recovery
pass → the filesystem journal pass → the engine's own scan → the drive
letter. `--no-recover` skips all of it for diagnostics; `--sweep` also
clears stale chunk spool directories and uploads.

The recovery pass is idempotent and never deletes a member's bytes. It
walks, in order:

- **piece intents** — each asks its member one question, "do you hold
  these bytes?": a matching answer rolls the write forward and commits
  it; a mismatching answer is a foreign object and the claim is released;
  no answer leaves the intent open for the next pass. Moves finish their
  swap or roll back to the source; deletes retry under the recorded etag
  and refuse anything whose etag moved.
- **chunk transactions** — the crash point decides:

  | Crash point | Decision |
  | --- | --- |
  | during prepare/generate | roll back; empty chunk rows deleted |
  | during upload/verify | roll back; written pieces become GC candidates after the grace (an open multipart is left to the filesystem's recovery) |
  | after the manifest, before the head | roll back; the orphan manifest is swept later |
  | after the head, before the local commit | **roll forward** — the head names a verified generation, so it is applied |
  | head unreachable | left pending; retried on the next start |
  | a foreign head at the new generation | conflict lost: aborted, reported |

- **control records** — a local commit whose journal record or control
  record did not land is caught up (counted as *journal behind*), so the
  control plane and the catalog agree again.

The same decision table is what a restore replays onto a rebuilt
catalog.

## Limits and security posture

The invariants the engine enforces, and the honest edges around them:

- **A pool is one writer.** The pool takes one exclusive lock object on
  its control member; a second machine gets "one of them is already
  mounted". Head `If-Match` and the catalog's base-generation check are
  defence in depth behind that, not a replacement for it — a two-machine
  merge is not promised.
- **Every byte served is verified.** Block digests on every read, piece
  checksums on every write, move and repair, manifest digests on every
  fetch, and a re-derivation of each piece row's key digest and endpoint
  fingerprint before the row is trusted.
- **No silent overwrite.** Pieces, manifests, heads, transaction records
  and journal records are all conditional writes; a member that has not
  confirmed conditional writes is never asked for one.
- **The control plane is sealed.** The chain key is derived from the
  control member's sealed credentials; without them a pool does not
  mount. Rotation of those credentials starts a new chain and invalidates
  restore of pre-rotation records — the same honesty as before, now load
  bearing for every pool.
- **Domains are declared.** EC and mirror protections are as good as the
  labels the operator declares; nothing verifies them from the wire.
- **Ceilings.** A chunk is at most 64 MiB; a manifest is capped at
  `[pool.chunks].max_manifest_bytes` (64 MiB default, 256 MiB ceiling),
  and the same limit guards the manifest the control plane accepts on
  publish and reads back; a file is still bounded by the filesystem
  layer's `part_size × 10 000` (1.22 TiB at the default); a catalog
  snapshot envelope has its own cap. Limits are checked before
  allocation, and no physical key — including the member prefix — is
  allowed to pass S3's 1024-byte object-key limit: it is refused before
  any member is asked.
- **Dedup privacy.** With dedup off, no content hash is stored anywhere
  a bucket operator could see; with `dedup = "pool"`, ids are keyed
  hashes, not plaintext digests. No key material appears in manifests,
  snapshots, logs or error messages.
- **Repairs and deletes are conditional.** Nothing on a member is
  overwritten; a delete without a recorded etag is deferred, and so is
  a delete on a member whose delete answer the probe has not confirmed;
  a restore that finds a disagreement writes nothing.
- **Restoring unpinned history is not a thing.** Only the current
  generation of a live file and pinned snapshot generations are
  restorable; older generations may have been swept by GC, and the
  restore cross-check refuses a generation whose chunks are gone rather
  than restoring a file that cannot be read.

## Metrics

With the `metrics` feature on (the released build has it), the chunk
engine, the GC and the transaction layer emit one closed family under
`s3drive_chunks_`:

| Name | Type | Meaning |
| --- | --- | --- |
| `s3drive_chunks_writes_total` | counter | chunk writes committed |
| `s3drive_chunks_reads_total` | counter | chunk reads served |
| `s3drive_chunks_bytes_written_total` | counter | logical bytes written |
| `s3drive_chunks_bytes_read_total` | counter | logical bytes read back |
| `s3drive_chunks_reused_total` | counter | chunks reused by CoW or dedup instead of rewritten |
| `s3drive_chunks_block_cache_hits_total` | counter | 1 MiB blocks served from the engine's cache |
| `s3drive_chunks_block_cache_misses_total` | counter | blocks fetched from a member |
| `s3drive_chunks_erasure_encodes_total` | counter | EC encodes |
| `s3drive_chunks_erasure_reconstructs_total` | counter | EC reconstructions |
| `s3drive_chunks_integrity_failures_total` | counter | digests that did not match |
| `s3drive_chunks_transactions_total` | counter | file transactions, by `outcome` (`committed`/`aborted`) |
| `s3drive_chunks_gc_deleted_total` | counter | chunks swept |
| `s3drive_chunks_gc_bytes_freed_total` | counter | logical bytes freed |
| `s3drive_chunks_gc_candidates` | gauge | marked candidates right now |
| `s3drive_chunks_rebalance_bytes_moved_total` | counter | piece bytes moved |
| `s3drive_chunks_manifest_fetches_total` | counter | manifests fetched from the control plane |
| `s3drive_chunks_manifest_errors_total` | counter | manifest fetches that failed verification |

The full catalogue, and how to turn the surface on, is in
[observability](../observability.md).

## What this does not promise

- **One writer per pool**, and no cross-machine merge: the second mount
  is refused, not reconciled.
- **Domains are declared.** The distinct-domain guarantees for mirror
  and EC rest on the labels in the document.
- **GC is a command, not a janitor.** Nothing deletes anything on a
  timer; if `pool gc` is never run, deleted files' chunks stay until
  someone runs it.
- **Migration is a rewrite.** A v2 pool's conversion re-reads and
  re-writes every live object once; `--dry-run` prices it first, and the
  old snapshots of that pool are not restorable afterwards.
- **Egress is metered.** Rebalance, repair, import and migration all
  move bytes between members; the throttle bounds how fast, and the
  budgets bound how much. Defaults exist, and a provider bills for the
  traffic either way.
- **Degraded reads cost.** A healthy EC block read is one GET; a
  degraded one is four whole shards plus a reconstruction. Repair exists
  to make the cheap path the common one again.
