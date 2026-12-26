# Consistency and recovery

S3Drive writes can die in three places: the process is killed
mid-upload, the network drops right before the commit, or Windows goes
down with bytes still staged and nothing remote. This document is the
story of how the system settles that wreckage — by policy, never by
guessing. It covers the filesystem layer every volume shares (the
staging journal, the commit, conflicts); a pool volume has its own
journal underneath, and its recovery matrix, snapshots and catalog
restore live on
[the chunk storage page](chunks.md#recovery-what-a-crash-settles).

The layers involved:

```
s3drive-metadata     the journal + staging registry (SQLite, WAL)
s3drive-fs           the commit path and the offline recovery scan
s3drive-consistency  RecoveryManager, ConflictResolver, OrphanCollector
s3drive-fault-tests  the evidence that all of it holds
```

## The durability model, in one sentence

**Staging is the only copy of dirty bytes, and the cache only ever
serves committed content.**

- A write goes to a per-entry staging file, is `sync_data`'d, and only
  then recorded in the staging registry. The order is the whole crash
  story: recording before syncing would let a crash leave a "dirty"
  range full of holes, which recovery would faithfully upload as the
  user's data; the reverse just loses a write nobody was told was
  durable.
- A dirty block in staging always holds its *complete* content: before
  a partial overwrite marks a block dirty, the block's committed bytes
  are pulled in ("localized"), so no block is ever half-mine.
- Reads of clean blocks go through the cache under the entry's
  committed revision; reads of dirty blocks come from staging — but only
  for a handle that may write, or one that opened while a writer of the
  same engine still holds the entry. A read-only handle on its own reads
  the committed revision at the committed size. Staged bytes belong to
  the writer that staged them; a reader is not a party to them.
- Nothing in the cache is invalidated on a commit, because nothing in
  the cache was ever written: the new revision is a new block key, and
  the old key still names bytes that are what they say they are.

## Who commits

Three rules, and the rest follows from them:

- **Only a writer stages.** A handle opened read-only creates no staging
  file and never adopts one left behind by an earlier run: those bytes are
  unconfirmed (a crash, a dropped handle), and a reader that adopted them
  would report a file nobody agreed to and take on a commit it cannot
  answer for.
- **Only the close of the last *writer* publishes.** A writer's `flush`
  commits immediately; its `close` commits when it is the last writer
  holding the entry, even if readers still have it open — nothing else
  would ever publish those bytes. A writer that closes while another
  writer is still staging leaves the commit to that one, exactly as
  before.
- **A read-only close is bookkeeping.** It commits nothing, cannot be
  handed the commit's conflict, and can only fail on a delete somebody
  else already marked: the last close finishes that delete, whoever made
  it, because the handle count is all it was waiting for.

A crashed write that never reached the journal (`recover` reports
`examined=0`) leaves its bytes in staging with no operation to settle.
They are still the writer's: the next write-access open adopts them, reads
them, and publishes them on its close, and
`FileEngine::flush_entry` does the same on request. Nothing a reader does
short of writing can turn them into a revision.

## External changes and the consistency model

The index is a cache of the bucket that only this mount writes. A commit lands
a new etag in it; nothing else does. Another client, a lifecycle rule or a
console click moves the object while the volume is mounted, and until somebody
looks, the entry still claims the size and revision it had. This section says
exactly what that means.

**What the provider guarantees.** On AWS S3, Cloudflare R2 and the
S3-compatible endpoints S3Drive targets, a single object is strongly
consistent: a `GET`/`HEAD`/`LIST` after a successful `PUT` or `DELETE` sees the
new state, and a listing is consistent with those writes. S3Drive never relies
on more than that: it does not reconstruct read-after-write from anything else,
and it needs no second object to make a commit visible.

**What the mount does not guarantee.** `s3drive` is not a sync client:

- the size, times and revision a directory listing or a `getattr` reports come
  from the index, and the index catches up *when a file is opened*, not
  continuously. There is no watcher, no poll loop and no background timer: a
  volume nobody touches asks the bucket nothing, which is deliberate — the
  design has no timers anywhere;
- names are not discovered. An object another client *creates* has no entry in
  the index and the volume will not show it; only changes to objects the index
  already knows are noticed. Names come from the namespace, and reconciling a
  listing with it is a job for a future namespace rebuild, not for `open`;
- native mode has the same per-object check and the same limit; its keys are
  path-shaped, so an external rename looks like two unrelated events (an entry
  whose object is gone, and a name nobody has);
- `s3drive` reports what the bucket says, not what it will say. A change that
  lands between the check and the next read is a change nobody has seen yet.

**When a change becomes visible.** On the first `open` (or `getattr`, or the
adapter's open-by-id) after the object moved, and not before:

| Knob | Default | Meaning |
| --- | --- | --- |
| `[mounts.<name>] revalidate_on_open` | `true` | ask the bucket for the object's metadata on the first look |
| `[mounts.<name>] revalidate_ttl_ms` | `5000` | how long one answer stands per entry; `0` asks on every look |

The check is one `HEAD` per entry per TTL window, never per read: reads carry
the etag they started from and the block fetcher refuses bytes from a moved
object (`FsError::Cache`), so content is never a mix of two versions. The
adopted revision is also the base of the next commit, which is why the first
write after somebody else's change is a *successful* commit instead of a
conflict against a base nobody holds.

Three outcomes, and each is typed:

- **the object moved** — size, revision and modified time are written into the
  index and the caller sees the current object. The time is the bucket's own
  `LastModified`, not the moment this mount noticed: a file somebody else wrote
  last week reports last week, and the local clock is used only when the answer
  carried no time at all;
- **the object is gone** — `FsError::NotFound` (`STATUS_OBJECT_NAME_NOT_FOUND`
  to Windows). It is never an empty file: a vanished object reported as zero
  bytes is a silent data loss the person would act on. The entry itself stays
  in the index, because removing it is a namespace decision, not a read;
- **the bucket did not answer** — the index stands and a warning is logged.
  Reads fail open because a dead endpoint must not cost an open; writes stay
  fail-closed through the capability gate and the conditional commit, exactly
  as before.

`revalidate_on_open = false` is the cheap mode: no `head`, no index update,
zero extra latency, and an external change is found out at the next commit — as
a conflict, with the local bytes kept. The knob exists for endpoints where a
`HEAD` on every open costs more than a stale size does.

**Several clients at once.** In native mode, optimistic concurrency with a short
blind window: each mount commits against the revision it last saw. Within the TTL
two mounts may report different sizes for the same file; whoever writes first
wins the base, and the second one gets `FsError::Conflict`. Its bytes stay in
staging and are copied into the mount's conflict area before the decision is
reported, so the second writer can be told exactly where its version went (see
[Conflicts](#conflicts)). Nothing is merged, retried with a fresh base, or
repaired behind the user's back. A managed namespace has no such window because
it has no shared keys to compare — see the next section.

## Managed namespaces are single-writer, and the config says so

A managed namespace addresses file data by entry id (`.s3drive/data/<entry-id>`,
see [namespace](namespace.md#managed-mode)) and those ids come from *this
mount's* index. Two mounts of one bucket therefore build two indexes, and the
same path becomes two different keys: nothing overwrites anything, nothing
returns 412, and the two volumes recount the tree differently from the first
write on. Optimistic concurrency has nothing to check, because the objects the
two mounts write are not the same objects. That is the failure this mode cannot
report, and `optimistic` under `managed` was exactly how a document asked for it.

The rule in [`MountConfig::validate`](../../crates/s3drive-config/src/mount.rs)
follows from the address scheme, not from taste:

| `namespace` | `exclusive` | `optimistic` | `readonly` |
| --- | --- | --- | --- |
| `managed` | allowed (needs `conditional_writes = "confirmed"`) | **refused** | allowed |
| `native` | allowed (needs `conditional_writes = "confirmed"`) | allowed | allowed |

- a managed mount is `exclusive` (the lock below holds the one writer) or
  `readonly` (nobody writes, so nothing diverges);
- `optimistic` is a promise native mode can keep: there the path *is* the key,
  so a second writer commits against a revision both mounts can see and the
  write condition turns it into `FsError::Conflict` with the local bytes kept;
- the refusal names the field and the three ways out (`exclusive`, `readonly`,
  `namespace = "native"`), and it fires at load — before a drive letter, before
  a journal, before the first write.

A managed mount that cannot take the lock (an endpoint that never confirmed
conditional writes) is written `readonly` rather than `exclusive`: the volume
mounts, keeps its dedicated layout and refuses to save, which is honest, and it
is the same downgrade the installer's endpoint check applies
(`InstallPlan::without_writer_lock`). The alternative — a lock the provider
ignores — is the silent sharing this whole section exists to prevent.

Migrating a machine that has `namespace = "managed"` and
`consistency = "optimistic"` (the pair earlier installers wrote): either add
`consistency = "exclusive"` together with a confirmed profile
(`s3drive probe --mount <name> --write`), or `consistency = "readonly"` if the
volume is only read, or switch to `namespace = "native"` **only** if the bucket
is not already addressed by ids — switching re-addresses every object, so a
bucket already in use keeps its layout and gains a writer mode instead.

## Exclusive mode: one writer, by a lock object

`consistency = "exclusive"` means one writer at a time on one namespace. The
promise is worth nothing unless the second mount can find out that the first
one is there, so a mount takes a lock:

- the object is `<prefix>/.s3drive/locks/exclusive.json` — one per prefix,
  because a namespace is a bucket plus a prefix, not a mount table name. Two
  machines configured against the same prefix collide even when their
  `[mounts.<name>]` tables are named differently;
- it is written with a conditional create (`If-None-Match: *`), so exactly one
  of two mounts starting at the same moment wins. The loser is told who holds
  it and refuses to mount — before it settles a journal that is not its own,
  and before a drive letter exists;
- it records `mount`, `host`, `pid`, `taken_at` and the TTL the taker applied.
  A person staring at the bucket reads that, and so does the next mount.

There is no heartbeat, on purpose: the resource budget does not spend a timer
on a lock. `taken_at` is therefore the only evidence a lock carries, and two
rules follow from it:

- a record older than `LOCK_TTL` (24 hours, the same "nobody touched this in a
  day" grace the recovery pass uses) is treated as a mount that died. The
  newcomer takes it over **conditionally** — two mounts arriving at one dead
  lock still produce one winner — and prints a warning naming the previous
  holder, because two exclusive writers on one namespace is news;
- a record stamped in the future counts as abandoned too. It cannot be a live
  mount's recent touch, and honouring it would keep the namespace locked until
  wall-clock caught up (the same call the journal makes about a future-stamped
  operation).

A clean unmount removes the lock, and only its own: the delete carries the
revision this mount wrote, so a lock that changed hands stays where it is. A
mount that fails after taking the lock gives it back on the way out. What
survives is a killed process — its lock stands until the TTL runs out, and the
refusal names the object so an operator who knows that machine is gone can
delete it.

Two limits are documented rather than papered over:

- **The guarantee binds the mounts that ask for it.** An `optimistic` or
  `readonly` mount never looks for the lock, so mixing modes on one namespace
  defeats the point: the durable setup is the same document on every machine
  that mounts the prefix.
- **`exclusive` needs an endpoint that confirmed conditional writes.**
  `[mounts.<name>.capabilities].conditional_writes = "confirmed"` is a
  validation requirement, not a hint: the lock *is* a conditional create, and
  a provider that ignores the condition would hand one namespace to two
  machines at once. An unconfirmed document is refused at load, with the field
  named.

The lock also means an exclusive mount needs the bucket to answer at start:
recovery tolerates a dead endpoint, the lock does not, because a lock nobody
checked is exactly the silent lie the mode used to be.

## The journal

Every file write gets a journal row *before any bytes move*,
`s3drive-metadata/src/journal`. The lifecycle is strict:

```
pending -> staged -> uploading -> committed -> cleaned
```

Each transition may only go one step; `cleaned` is terminal and
recovery ignores it. Two exits that are not plain transitions exist on
purpose:

- `discard_journal` deletes a row that is still `pending` — nothing was
  staged, nothing was sent, so there is no remote state to forget.
- `abandon_journal` closes a row from any non-`cleaned` state. It is
  the one bypass of the one-step rule, and it exists because recovery
  has no other exit: work being thrown away (not skipped this round)
  must be able to stop resurrecting itself in every future sweep.

Two details that matter under crashes:

- `begin_journal` snapshots the object key at open, so a later rename
  cannot retroactively rewrite what an in-flight operation was
  uploading to.
- a multipart commit records its upload id, part layout and accepted parts
  on the same row (schema v3; the parts themselves moved to their own table in
  v4), which is what turns a crashed upload into a resume — see
  [Multipart resume](#multipart-resume).
- `recover_journal` finds every non-`cleaned` operation untouched since
  `stale_before`, bumps its retry count, and returns it. An operation
  stamped *in the future* — a clock that ran ahead and came back —
  counts as stale too: it cannot be a live writer's recent touch, and
  leaving it invisible would park the work until wall-clock caught up
  with the stamp.

### The atomic put-commit

`commit_file` is the one expressive transition: it lands the journal's
`uploading -> committed` **and** the entry's new size/revision in a
single SQLite transaction. Either both land or neither does, so the
index can never claim a revision the journal disagrees with — which is
what makes "the bucket has the bytes" a decidable question after a
crash instead of a guess.

## The commit path

`s3drive-fs/src/commit.rs` fixes the order as a contract:

1. journal `pending -> staged -> uploading` (with the staging path), so
   a crash from here on leaves a resumable record;
2. push the logical content to the bucket and land it under the **base
   revision's** write condition — the base captured when the operation
   began, not whatever the entry says now (a second operation would
   carry a fresher base and quietly defeat the conflict check the first
   one was founded on, so the open operation is reused);
3. `commit_file` — the atomic pair above;
4. journal `cleaned`, staging file removed.

Step 2 has two shapes, and which one a commit takes is a configuration
number, not a heuristic:

- **one conditional `PutObject`** when the file is at or below
  `EngineConfig::put_threshold` (8 MiB by default; `0` means "always
  multipart"). A small write does not need three round trips and an
  in-progress upload to sweep if the machine dies. When the provider
  confirmed SHA-256 the put carries the digest of the bytes being sent,
  so an endpoint that verifies bodies fails a corrupt upload instead of
  storing it; an unprobed provider gets no checksum rather than one it
  would silently ignore.
- **a multipart upload** above it. Parts are read out of staging one at
  a time into a window of `part_concurrency` (the configured
  `multipart.max_concurrency`, capped at 16), so the commit holds at most
  `part_concurrency * part_size` bytes in RAM while the parts are on the
  wire; completed parts are sorted back into part order, because the
  provider answers them in whatever order they finish.

An empty file is always a single put, threshold or not: providers reject a
multipart upload with no parts.

The number of parts is finite, and it is the largest object a volume can
commit: providers take parts 1..=10 000 and reject 10 001, so
`part_size × 10 000` is the ceiling — 1.22 TiB at the 128 MiB default. A
commit above it is refused by `multipart::too_many_parts` as the first thing
the multipart path does, with `FsError::TooManyParts` naming the size, the cut
and a part size that would fit; the config layer refuses a `volume_size` past
the same product at load. See
[../providers.md](../providers.md#the-mounts-capability-profile) for the
provider side.

A conflict at step 2 stops the upload: staging keeps the user's bytes,
the journal keeps the operation open, and the caller gets a typed
`FsError::Conflict` that names the copy in the conflict area. What happens
next is the mount's `on_conflict` policy — see [Conflicts](#conflicts).
Nothing is retried against a fresh base behind the user's back.

### Multipart resume

A multipart commit is the one shape that can be *continued*. The journal row
carries, next to the operation, the provider `upload_id` and the layout the file
was cut with (`object_size`, `part_size`); the parts the provider accepted live
in `journal_parts`, one row per `(op_id, part_number)` with the etag, size and
checksum the endpoint answered. Nothing else has to survive, because everything
else can be asked:

- **a failed part keeps the upload.** The parts that landed are exactly the
  work a retry should not repeat, so the commit returns the error and leaves
  them where they are. The next flush of the same file — or the next start's
  recovery — reads the journal, calls `ListParts`, keeps every part whose etag
  and size still match the record, and sends only the rest.
- **a refused complete aborts the upload.** A condition that failed, a
  checksum the provider rejected (`BadDigest`), a 409: none of those get
  better by completing the same upload again, and leaving it alive would only
  collect invisible parts. The journal's multipart record is cleared and the
  staged bytes stay, so the next attempt starts a new upload from them.
- **an upload the provider does not know is started over.** `ListParts` on an
  expired, aborted or never-seen id answers `NoSuchUpload`; the operation
  forgets the dead upload (aborting it best-effort), creates a new one, and
  sends every part — from staging, which is never touched by any of this.
- **a changed layout invalidates the record.** A file re-cut with a different
  `part_size` has different boundaries, so the remembered parts assemble a
  different object. The old upload is aborted and a new one cut.

The staging file is untouched through all four paths: it is the only copy of
the bytes, and resume is a promise about the *remote* half.

#### Where the parts live

`journal_parts` (schema v4) holds one row per accepted part —
`(op_id, part_number)` as the key, then etag, size, checksum. v3 kept the same
records as a JSON array in a column on the operation row, and that made
recording a part a rewrite of the whole list: writing part N cost as much as the
list it grew into, the total bytes written were quadratic, and the last part of a
10 000-part object was a single ~1 MB `UPDATE`. As rows it is one ~60-byte
upsert per part and the count does not enter the cost; a resume reads the set
back with one `SELECT`, and the recovery scans read every operation's parts in
one query rather than one per operation. The old `parts_done` column is emptied
by the v3 → v4 migration (its contents backfilled into the table first) and never
written again, so nothing can answer from a stale list.

The rows are a *hint*, not the truth: a resume compares them against
`ListParts` and re-sends whatever does not match. That is why an unreadable
`parts_done` in an old database is ignored by the upgrade instead of failing the
open — losing the list costs a re-upload of the parts, not a mount.

#### The checksum on a complete

When the endpoint confirmed SHA-256, every part goes out with its digest
(`UploadPart` checksums the body at the endpoint), and the complete carries
the object checksum. That value is **composite**, not a digest of the whole
file: S3 defines SHA-256 over a multipart object as the SHA-256 of the raw
part digests, concatenated in part order — full-object SHA-256 does not exist
for multipart uploads, and an endpoint that verifies would reject the wrong
shape. The digests come from the journal, so a resumed upload completes with
the checksum of the parts it actually sent, without reading staging twice.

An endpoint that never confirmed SHA-256 gets no checksum at all, on the parts
or on the complete: a value a provider silently ignores is worse than none.
A resumed upload stays homogeneous for the same reason: if a part it already
holds was sent without a digest (an attempt from before the provider was
probed), the remaining parts go without one too, rather than leaving the
provider a half-checksummed upload it can neither combine nor validate.


### The capability gate

A commit (or a delete) that needs a condition fails with
`FsError::ConditionalWritesUnavailable` unless the provider confirmed
conditional writes — or the configuration explicitly opted into
unconditional commits (`EngineConfig::unconditional_commits`, off by
default). An unconfirmed `If-Match` that a provider silently ignores is
exactly the silent overwrite the condition exists to prevent, so there
is no quiet fallback. Under the WinFsp adapter this surfaces as
`STATUS_MEDIA_WRITE_PROTECTED`.

## Recovery

Recovery exists twice, by design:

- **`RecoveryManager`** (`s3drive-consistency/src/recovery.rs`) — the
  explicit pass over the journal, usable with or without a store handle.
  This is the owner of a mount's first pass;
- **`FileEngine::recover`** (`s3drive-fs/src/recovery.rs`) — the offline
  scan with the engine's own machinery, which finishes the puts the pass
  above handed back.

They settle a committed operation identically (release the staging
copy, close the journal, leave the entry's revision alone); they differ
in what they can ask the bucket.

### The mount sequence

`s3drive mount` runs recovery on the way up, before the drive letter
exists, so a volume can never appear on top of a half-settled journal:

1. **the pool's chunk recovery**, when the volume is a pool: one pass
   over the piece intents and chunk transactions the chunk engine wrote,
   settled by what the members actually hold (see
   [chunk-based pool storage](chunks.md#recovery-what-a-crash-settles)).
   It runs first because a piece intent that never landed describes
   bytes the filesystem side would otherwise ask for; `--sweep` also
   clears stale chunk spool directories and uploads.
2. **`RecoveryManager::recover`** on the raw `MetadataDb`, before the
   index is shared with the cache and the engine. Both halves of this
   pass mutate the journal and the staging registry, and that is the only
   moment a `&mut` handle exists. Policy is the default one (a minute of
   freshness, resume staged bytes, a day of upload grace); the mount's
   own age is irrelevant because nothing else is writing yet.
3. **`OrphanCollector`** over the staging root — a dry run unless the
   command line asked for `--sweep`.
4. **`FileEngine::recover`**, once the engine exists: it re-uploads the
   operations the first pass resumed, rolls back the ones whose bytes are
   gone, and reports conflicts. This is the step that makes the size
   Windows shows the size the user wrote.

The bucket is optional for all three. A storage failure in steps 1 and 2
costs the remote half (stale multipart uploads, the upload side of the
orphan report) and not the mount, because an endpoint that does not
answer is not a reason to keep a volume down. Only an unreadable index
fails the mount: a volume built on a journal nobody can read would lie
about what is durable.

`--no-recover` skips all three passes and says so; `--sweep` turns the
orphan pass from a report into a removal and nothing else. Both are CLI
concerns (`crates/s3drive-cli/src/{recovery,mount,engine}.rs`); the two
recovery implementations know nothing about a command line.

### The offline scan

The hard case is a put that reached `uploading` before the process
died: `complete` may already have landed or may not, and the journal
cannot tell. Guessing either loses a user's write or commits somebody
else's content as ours — so recovery asks the bucket:

- same revision as the base → the upload never landed; redo it;
- different revision → compare the remote bytes against the content we
  can still assemble locally. Equal means our upload landed: commit it
  with the remote revision. Different means somebody else wrote, and
  the operation stays open as a conflict for the user to resolve.

An operation whose staging bytes are gone rolls back instead: the
journal is advanced to `committed` with the entry's *unchanged*
revision, which closes it without inventing content. The lost bytes
were bytes nobody was told were durable — the safe direction is the
index and the bucket continuing to agree.

A redo is not necessarily a whole object again: the operation's own
multipart record lets it send only the parts the provider is missing, and
an upload that is gone (expired, or aborted by the grace sweep below) is
started over from staging — see [Multipart resume](#multipart-resume).

A staging file that is *shorter* than its registry row claims is
refused, not repaired (`FsError::StagingCorrupt`, `STATUS_CRC_ERROR` at
the adapter): stretching it back would upload the gap as zeros.
Recovery reports the operation as failed and leaves it open — the row
is still dirty, so eviction and orphan sweeps leave the file alone and
the damage stays visible for a person.

The scan runs deletes before puts (a delete decides the entry's fate)
and ends by purging delete-pending entries whose journal is already
finished — the crash-after-cleanup case. Per-entry failures are
collected into the report instead of aborting the scan: one bad entry
must not keep the volume from mounting. The scan is idempotent.

### The recovery pass

`RecoveryManager` walks every unfinished operation oldest first under a
policy:

- `min_age` (default 60 s): only operations untouched that long are
  considered — the thing that keeps a pass from yanking an upload a
  live writer is still holding.
- `staged` policy (`Resume` by default, `Discard` opt-in): dirty staged
  bytes are resumed (and pinned first, so eviction cannot eat them
  before the caller retries) or deleted. A `Discard` is **refused** for
  an `uploading` operation whose object may have landed
  (`ConsistencyError::DiscardForbidden`) — there the local copy is the
  last thing that knows about the write, and refusing is the one answer
  that cannot make the bucket and the index disagree.
- `upload_grace` (default 24 h): abandoned multipart uploads for a key
  past the grace are aborted; fresh ones are left for a later pass. An
  upload whose timestamp the provider did not give in a readable form
  is never aborted — an upload we cannot date is not an upload we get
  to abort. Aborting a journal-owned upload past the grace is a policy
  call, not a loss: the operation's staged bytes are still the copy the
  engine re-uploads from, just as a whole object instead of a resume.
- `committed` operations: the bucket has the bytes; release the local
  copy and close the operation.

With `store = None` the pass still works — everything except aborting
remote uploads is local work — which is what makes recovery after a
network drop possible. Each settled operation is atomic on its own, so
a pass that dies halfway leaves a strictly smaller mess, never a
half-settled one.

### Recovery after a reinstall

The journal and the staging registry live in the local index
(`%ProgramData%\S3Drive\mounts\<name>\index.db`), so a wiped machine loses
more than a crash does: the tree itself. What survives is in the bucket.

**Native mounts** lose nothing that needs recovering: their keys *are* their
paths. The first mount on the new machine indexes the bucket again.

```console
s3drive namespace rebuild production
production: indexed 41207 objects on 44 pages: 40986 files and 221 directories added, 0 already known
```

Sizes, etags and file times come from the listing, so the volume shows what the
bucket holds, and the first write of every file still has the base revision for
its condition. What is *not* recovered is local-only state: pins, the conflict
area, and the staging files a crash left behind (which are not in the bucket at
all — an uncommitted write was, by definition, never durable).

**Managed mounts** need the catalog, because their data objects are opaque
blobs named by entry id and only the index knew which id was which name. Every
namespace mutation wrote a record to `<prefix>/catalog/entries/<id>.json`, and
a clean unmount wrote the whole tree to `<prefix>/catalog/snapshot.json`.

```console
s3drive namespace restore production
production: restored 41207 entries from the snapshot: 40986 files and 221 directories now resolve; data objects were not touched
```

The restore keeps the entry ids it reads (the data objects are keyed by them),
inserts parents first, and rebuilds paths from the parent links — so a directory
that was renamed after its descendants' records were written still comes back
under its current name. It writes into an empty index only: unmount the volume
(or move `index.db` aside) first, because a tree that already exists is
somebody's namespace and merging two trees is not a restore.

When the snapshot and the per-entry records disagree — a catalog write that
failed, a half-written upload of the catalog, a bucket somebody cleaned with
another tool — the command refuses with an `Inconsistent` error that names how
many entries each side knows and writes nothing. Two ways forward, both honest:
restore again after the missing records are recovered, or index the bucket from
scratch (a managed bucket cannot be re-indexed from its keys, so the second
option there is a new managed tree and a copy of the data objects).

The catalog is written where the mutation happens, so the freshest it can be is
"every change that landed". A mount killed with `taskkill` loses nothing that
the index had already written: each create, rename, commit and purge wrote its
record before the call returned. A catalog write that failed is reported at
unmount (`the namespace catalog is N write(s) behind the index …`) — that line
is the warning that a restore would see a gap.

## Conflicts

A conditional commit fails with 412 or 409 exactly when the object moved since
the base revision was taken. What happens next is the mount's
`[mounts.<name>] on_conflict`, and every branch starts the same way:
**`s3drive-fs/src/conflict.rs` copies the local bytes into the mount's
`conflicts` area before any decision is reported.** A branch may then drop the
local edit (remote wins) or overwrite the object (local wins), but by then a
copy already exists on disk — no resolution is ever the moment an edit
disappears. `s3drive-consistency/src/conflict.rs` owns the copy and the record;
the engine decides the branch.

| `on_conflict` | What the commit does |
| --- | --- |
| `manual` (default) | copies the local bytes to `<id>.local`, writes `<id>.json`, keeps staging and the journal open, and returns `FsError::Conflict` with both paths. The file waits for `s3drive conflicts resolve`. |
| `local` | copies the local bytes, downloads the bucket's version to `<id>.remote` (ranged reads, 8 MiB at a time), then overwrites the object under the revision it just read — a fresh `If-Match`, never an unconditional write. |
| `remote` | copies the local bytes, adopts the bucket's revision and size in the index, closes the journal, and releases the staging copy. The bytes that lost are still in the area. |

Two honesty rules sit on top of the table:

- **when the bucket cannot say what it holds**, an automatic policy does not
  guess. An unreachable endpoint, or an object that is gone, parks the record:
  a `local` overwrite without knowing the other side is a blind write.
- **a second writer between the look and the write** parks the file too. The
  retry of a `local` commit is still conditional, so losing that condition means
  both versions are already on disk and a person should choose; the record goes
  back to parked and `status` says so.

A record is one JSON file per conflict — `id`, `entry`, `object_key`, the local
and remote revisions, `size`, the `preserved` path, `resolution`, and
`created_ms` — plus the sibling `.local` copy and, for a `local` policy, the
`.remote` copy. The copy lands before the JSON, so a crash between the two
leaves an unreferenced `.local` file, never a record with a dangling path. A
record written by an older build without `size` still parses: the field is
`0`, "not recorded", never a claim of an empty file.

The same path is taken by a put that recovery resumes after a crash
(`FileEngine::recover`): if the bucket holds bytes that are not ours, the
operation goes through the policy instead of failing blind. The conflict reaches
the adapter as `FsError::Conflict` and out to applications as
`STATUS_FILE_LOCK_CONFLICT`; `s3drive conflicts list` shows it, and
`s3drive conflicts resolve` applies a decision through the same commit
machinery a mount uses (see [../cli.md](../cli.md#resolving-conflicts)).


## Orphan sweeps

`OrphanCollector` catches what recovery does not own, two kinds of
leftovers:

- staging files under the staging root that no registry row and no open
  journal operation points at, or that are registered but clean and
  unpinned (the upload finished, the row was never swept);
- multipart uploads in the bucket that no open journal operation owns
  and that have sat past their grace.

`scan` reports and touches nothing; `collect` does the same sweep and
then removes. Between the report and the removal a writer can appear,
so every deletion re-reads the registry row immediately before it acts:
dirty or pinned wins over the report, every time. The collector is
explicit — no timers, no background sweeper; the caller decides when a
run happens.

## Fault injection as evidence

`crates/s3drive-fault-tests` carries no production code: a fake object
store that breaks in deterministic, armed ways, and a "world" (SQLite
metadata, staging directory, block cache) that can be mounted, crashed,
and mounted again. Every test states the invariant it checks first, and
an armed injection that never fired fails the test — a crash window the
test did not actually visit proves nothing.

- **Crash windows** (`tests/crash_window.rs`): a lost complete response
  is settled by comparing bytes and resumed, not re-uploaded on top of
  a moved base; a complete that failed before applying is uploaded
  again; an interrupted part leaves no object behind; a failed part is
  finished by the next start, which sends only the missing parts (a
  crashed three-part file costs one part, not three); an upload the
  provider expired starts over from staging and still lands the whole
  file; a complete the provider refused on its checksum aborts and keeps
  staging; a complete on a checksum-confirming endpoint carries the
  composite SHA-256 of the parts; a failed abort warns and never replaces
  the original failure; a committed put only needs its local half
  finished; staging that vanished rolls back without inventing bytes; a
  lost put response for an empty file is settled by size; a locked
  metadata database is a typed error and a retry works; a future-stamped
  operation is still recovered; a broken listing fails the pass and the
  next one finishes it. The property
  test runs 16 seeded plans — one fault each, optionally a foreign
  write — and asserts the same invariant every time: *after a crash
  and one recovery pass, the file is entirely the old version or
  entirely the new one, the bucket never holds a partial object, and a
  second pass has nothing to do.*
- **Corruption** (`tests/corruption.rs`): a corrupt cache block is a
  miss, never garbage; a garbage sidecar is dropped at open; a deleted
  block file drops with its sidecar; a short read body is a typed
  error and is not cached; a truncated or garbage metadata database is
  a typed error; a torn WAL is replayed as far as it goes, a WAL full
  of garbage is refused or ignored; a newer schema version is refused
  and left alone; a corrupt entry or journal row is a typed error, not
  a panic; a truncated staging file is refused, never zero-filled.
- **Process kill** (`tests/process_kill.rs`): a real child process
  killed mid-write leaves a recoverable write (gated behind
  `S3DRIVE_FAULT_PROCESS=1`).
- **Races** (`tests/races.rs`): two volumes over one bucket, the same path in
  native mode — the
  second writer gets a conflict with its local bytes kept, never a
  silent overwrite; a reader during a commit gets the old version or an
  error, never a mix. Both are driven by a gate, not a sleep, so the
  outcome is the same on every machine.

The last point is the point of the whole layer: the worst-case crash
loses writes nobody was told were durable — and never corrupts a
committed object or serves stale bytes as current.
