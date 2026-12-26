# The storage pool

Several independent S3 buckets, mounted as one Windows drive. The file
engine, its staging area, its journal and the cache do not know they are
talking to a pool: they hand a key to an `ObjectStore` and get bytes,
metadata or a typed error back. This page is what answers on the other
side of that seam — what a pool is, what it promises, and where it stops.

The crate map and the dependency direction are in
[workspace.md](workspace.md#the-storage-pool-crates); this page is the
system. The command surface is in
[the CLI reference](../cli.md#s3drive-pool).

## What a pool is

A pool is a set of S3-compatible **members** described once, in one
`[pool]` table of the configuration document: which buckets exist, what
each endpoint honestly honours, where new objects may go, how many copies
a path keeps, and which member holds the **control area** — the pool's
exclusive lock and its off-machine recovery records. The description is
validated at load, so a document that loads is one the pool's own rules
accept.

A pool is always a *managed* volume: objects are addressed by catalog id,
not by path, so the namespace cannot drift from what the members hold. Its
consistency is `exclusive` (one writer) or `readonly`; `optimistic` is
refused, because a catalog-addressed namespace has no path key for a write
condition to guard.

Everything shared by the members lives in one place:

- the **document** (the `[pool]` table) says what the pool *claims*;
- the **catalog** — one SQLite file per pool, at
  `%ProgramData%\S3Drive\pools\<name>\catalog.db` — is what the pool
  *measured* and committed: which object exists, which member holds a copy
  of its bytes, at which physical key, under which state;
- every member keeps its own sealed key file; secrets never enter the
  document.

## The catalog is the router, and the authority

A read or a write never picks a member directly. The catalog resolves a
pool key to one primary copy and any number of replicas, each with a
physical key and the member's own etag. A key the catalog does not know is
`NotFound` without a single member being asked — the catalog is the router,
not a cache of guesses.

It is also the authority. The copy rows carry a state, and the read and
write paths trust only what the catalog can vouch for:

- `present` — verified against the member;
- `unverified` — written by the pool under that etag and never read back;
  the write path vouches for it, because it is the copy *this* revision
  put there;
- `stale` — the catalog knows the copy is **not** this revision's bytes
  (a rewrite that failed, a verify pass that saw the member move on). It
  is skipped exactly like an offline member;
- `missing` — the member itself said the bytes are gone.

The one-line rule: **bytes are only served from a copy the catalog can
vouch for.** When no copy is left, the answer is a typed `Unavailable`,
never bytes under a revision they do not belong to.

Because every mount of a pool opens the same catalog file, the router and
the authority are shared by construction — there is no per-mount view to
drift out of date. The catalog is also where the write journal and the
capacity ledger live, which is what makes the paths below recoverable and
accountable.

## The logical revision

The revision the filesystem layer stores for an entry is the pool's, not a
provider's: `objects.version` rendered as `"p7"` (quotes included, the
shape an `If-Match` header carries). Two consequences the whole subsystem
leans on:

- **a move does not change the revision.** Copying bytes from one member
  to another and flipping the catalog's location row leaves the version
  alone, so an open handle keeps reading and cached blocks stay valid;
- **a member's etag never reaches the layer above.** A member-side change
  or an etag rewritten by a copy cannot turn the next ordinary write into
  a false conflict.

Conditions the layer above sends are checked against the catalog first —
a mismatch costs no round trip — and then translated into the member's own
recorded etag, which catches a copy that changed behind the catalog's back.
An etag that names nothing this pool issued is refused: forwarding it could
pin an object to a copy that is about to move.

## The write path

A write is a sequence of steps, and the order is the design:

1. **policy** — resolve replication (how many copies, which failure
   domains) for the logical path, and settle the overwrite question: a
   live object is *not* re-placed.
2. **admission** — does anybody have room, and does the chosen member
   (the capacity crate's numbers).
3. **placement** — for a new key only: one decision per copy.
4. **intent** — a journal row opened *before* a byte leaves.
5. **reserve** — the ledger's claim on those bytes, on that member.
6. **member write** — with the *member's* condition and the checksum
   attached.
7. **commit** — one catalog transaction: the object row, the locations,
   the ledger, the reservation released, the intent applied, the pool
   watermark bumped.

The intent exists because a crash between the member's `200` and the
catalog commit would otherwise leave bytes nobody can route to; the
reservation exists because a 40 GiB object in flight must not be invisible
to the next admission decision.

Two rules keep the write honest:

- **an overwrite is not a placement decision.** A live object goes back to
  its current primary under the physical key the catalog recorded, and
  every copy it already has is rewritten — writing only the primary would
  leave a replica serving the previous bytes under the new pool revision.
  Nothing is re-placed; moving bytes is the rebalancer's job.
- **no silent unconditional write.** A caller who asked for a guard never
  gets a bare write, and a member the placement engine cannot prove
  honours conditions is never offered one. Placement filters such members
  out, and the write path refuses one that somehow arrived.

Replica failures after the primary lands follow the pool's
`on_replica_failure` policy: `degrade` (the default) commits what landed
and reports the object as below its promise, which `pool repair` can see;
`fail` refuses a *new* object outright and deletes what this put wrote.
An overwrite of an existing object cannot be un-written, so a replica
failure there always degrades — and the copy the catalog can no longer
vouch for is marked `stale` so no read is served from it.

A delete writes the tombstone first, so the key stops reading as a file
immediately, then deletes each copy with the etag the catalog recorded,
one journal row per member. Only a *confirmed* delete may remove a copy
row: a member nobody could reach, or one that answered and refused, may
still hold the bytes, so its row stays counted in the ledger.

## The read path

A read asks the catalog what the copies are, ranks them — a verified copy
before an unverified one, the primary before a replica, a member that is
not provably reachable last regardless of how important its copy is — and
walks the list.

- **Offline is not absent.** A `404` from a member means "I do not have
  these bytes" only when that member is provably reachable. From an
  endpoint whose DNS broke or whose region moved it means nothing, so the
  aggregate answer is `Unavailable`, which the layer above treats as
  fail-open — the filesystem must not create a new file on top of an
  object it was told had vanished. When every reachable copy says `404`
  and none was unreachable, the object really is gone.
- **Integrity where it can be checked, and never claimed where it
  cannot.** A whole-object read is verified against the catalog's
  whole-object digest — twice: inside the call, and again by the store
  itself, because a hostile member is exactly the case where the adapter's
  own verification is what is being tested. A ranged read is a slice, and
  a whole-object digest says nothing about a slice, so no digest is
  claimed there; what protects a ranged read is the pool revision, the
  answer's length against the range that was owed (a short body is a
  truncated answer, refused), and the state of the copy it came from.
- **A read writes nothing.** A copy that fails a check is marked in
  memory for this call and the next copy is tried. Recording "this copy
  is missing" is `pool verify`'s finding to make, not a read's — a read
  must not turn a cache miss into a catalog write.

`head` answers from the catalog — the pool's own size, time, content type
and checksum under the pool revision — and probes the copies in the same
order, so an object whose copies are all unreachable reports `Unavailable`
rather than handing out a size nobody can read.

## Capacity: an admission budget

The capacity crate turns per-member facts into four numbers — total, used,
reserved, free — and answers one question: may this write still go through?
The numbers have rules, and the rules are what keep a pool from writing
over a member that is already full:

- `Used` is the **larger** of the pool's own ledger and the provider's
  figure, never the smaller and never the sum. The ledger is exact about
  what this pool wrote and blind to everything else; the provider's figure
  counts the bytes the ledger cannot see.
- `Free` is the admission budget the pool enforces, saturating at zero,
  with a reserve kept back so a member is never filled to the last byte.
- A write that cannot be honoured is refused with the numbers attached,
  never clamped.

The provider figure is a **report with an age**, and it is kept strictly
separate from the pool's own arithmetic: it may be compared, never added
to the ledger's number. Where a provider publishes one it is labelled with
its source and its measurement time, and a figure older than a day is
marked stale — a stale high figure only makes the pool more conservative,
so nothing depends on freshness. Where a provider publishes none, the
member simply has no reported figure; nothing is invented, and `Free`
still exists, from the ledger.

## Replication: copies, not RAID

Replication here means copies. The pool decides whether it holds the
number of copies it said it would keep, and whether those copies sit in
failure domains far enough apart to be worth counting separately — two
buckets of one provider are two copies and one domain, and the accounting
says so.

The distinction the whole crate is built on: a copy whose member is
**offline** is *unreachable*, not *missing*. The bytes very probably still
exist; we simply cannot see them. Conflating the two would trigger a
repair that copies bytes over a healthy object and leave two copies behind
when the member returns. A copy the member answered `404` for is `missing`,
and that is the only shape of loss a repair acts on.

The accounting never moves bytes. It reads the rows the catalog holds plus
the health the caller observed, and answers: what the copies add up to,
in which order a read should try them, which copy has to be made where,
and how much of the pool is under its promise (`pool status` prints that
under-replication report).

## The rebalancer

Four jobs, in the order an operator meets them:

- **the plan.** `plan_balance` turns a capacity view and a scan of where
  copies live into a deterministic list of moves — plus cheap drops of
  redundant copies, which it prefers over moves because not writing a byte
  is cheaper than moving one. Every candidate it leaves alone gets a
  reason, so a `--dry-run` explains itself without prose. A drop is
  executed by `execute_drop`: it runs before the moves under the same
  throttle, journals a `delete` intent first, re-checks the promise right
  before deleting (the remaining verified copies and the failure domains
  the policy keeps — a drop that would break either is refused by name,
  its intent abandoned and nothing deleted), deletes the copy under its
  recorded etag, and removes the location row and its ledger bytes in one
  transaction. A drop costs a request, not a byte of egress: it spends the
  operation budget and never the byte budget, and the report counts the
  bytes it freed and the requests it made separately from any move.
- **the throttle.** Moves run under a byte budget per second and a
  bounded number in flight. There is no background task and no ticker:
  the throttle sleeps on the tokio timer only while a move actually waits.
- **one move.** `execute_move` carries one object: read under the source's
  etag, write created-new with the checksum, verify, swap the catalog's
  reference in one transaction, and only then delete the source. Every
  crash window in between is settled by looking at what a member actually
  holds, so a repeated move is idempotent and a half-finished one is
  finished or abandoned by the recovery pass — never doubled.
- **the drain step.** Emptying a member is a lifecycle, not a delete:
  moves run until the catalog says the member holds nothing, verification
  (a full pass) says what it holds matches the catalog, and the member
  stops at `verifying`. `detach` is the separate step that lets it go,
  and it is refused while any location remains.

## Recovery

Every write commits in two halves that cannot be made atomic: the bytes
land on a member, and the catalog records where they landed. The intent
row written before the member call is what closes that gap. The recovery
pass reads stale intents and asks the destination one question — do you
hold these bytes? — filtered by whether the member is provably reachable;
a member that cannot answer is not asked, and its intent stays open
rather than being resolved by silence.

The answer's meaning is one decision table, shared with the write path
when a member loses its answer mid-put: a digest that matches rolls the
write forward and commits it; a digest that does not proves those bytes
are not ours and the claim is released; a member that answers an error
leaves the row open for a later pass. Rolling forward is the same in both
directions: the copy already recorded means the record is finished; an
uncommitted landing gets committed or adopted; a condition failure means
another intent won, and this one is abandoned with its reservation
released.

What the pass never does: delete bytes. A move swaps the catalog reference
and leaves the old bytes where they are; a delete tombstones the catalog
and leaves the old copies where they are. A key no location row names and
no open intent claims is an **orphan** — counted and named, never touched.
Deciding about orphans is the CLI's (`mount --sweep` on the mount side;
`pool verify` reports them from the other side). The one destructive call
the pass makes is aborting a multipart upload the catalog owns and the
member has already forgotten, because that upload cannot be completed and
its parts are ours.

The same decision table is what a restore from the bucket replays onto a
rebuilt catalog. A mount writes one signed control record per committed
operation to the control member's reserved prefix, chain-keyed from that
member's sealed secret, and a snapshot on the configured interval and on a
clean close. `pool catalog restore` reads the newest snapshot, checks its
format, epoch and watermark against the verified records above it, rebuilds
a fresh file, and settles each replayed row as the recovery pass would: a
copy whose digest matches is adopted or committed, a digest that disagrees
or a missing copy is refused (never adopted), and a record whose MAC or
link fails stops the replay at its seq. A control member signed by the SDK
chain has no sealed secret, so no key exists and no records were written.

## Bringing a bucket in: the three attach modes

A pool assumes its members are empty, or hold nothing but the pool's own
keys. A member that already holds a bucket somebody else filled is taken
in one of three ways:

| mode | the member's existing objects | who owns paths | what it costs |
| --- | --- | --- | --- |
| `managed` | expected empty, or S3Drive's own keys. A foreign key **refuses the pass** (naming the count and examples) unless the operator asked to adopt it, which turns the pass into `import` | the catalog | nothing |
| `attach` | exposed as they are: catalog rows under `foreign/<member>/<original path>`, so nothing collides | the member (the pool mirrors) | nothing moves; an edit is written back to the same member, because a live object is never re-placed |
| `import` | adopted in place (the default: no byte moves) or copied into the pool layout (`--copy`: bytes move once) | the catalog | adopt: those keys must never be renamed by another client. copy: the network, once |

The rule above the table: **an existing catalog row is never
overwritten.** Every write a pass makes happens under a create-new
condition, so a key that appeared between the scan and the commit becomes
a recorded conflict instead of a lost object. When two members hold the
same logical path, one of three policies decides: the later member's tree
stays visible under `foreign/<member>/…` (the default), the later copy is
renamed (`name (2).txt`), or the loser goes to the mount's conflict area
while the catalog keeps the winner.

## The volume's index, and keys that are not entry ids

A pool mount is a managed mount: its tree lives in `mounts/<pool>/index.db`,
listings read the index, and each entry carries its own `object_key`. A file
written through the mount gets `<service prefix>/data/<entry id>` as its key,
which is what makes a rename metadata-only — the key does not follow the
name.

The catalog, however, knows objects by key, and an object that arrived by
`pool import`, an attached bucket, another host's mount or a restored
snapshot keeps the member's name (`photos/a.jpg`). It has no entry id. A pool
has no bucket-discovery walk to mint one, and no entry id can be derived so
that `<prefix>/data/<id>` equals a member path.

The answer is **adoption**: an index entry may be bound to an existing
catalog key instead of deriving one (`NamespaceStore::adopt_file`, managed
mode only; `s3drive-catalog::pool_index`). The entry stores the key verbatim
in `entries.object_key` — never a key under the service prefix — and every
read, write, delete and revalidate already resolves an entry through that
stored key, so no new path-to-key rule was needed in the fs layer. The
managed invariants are untouched: `create_file` still derives the id-shaped
key, a rename still rewrites names only (the adopted key is even more
stable), and a write to an adopted entry overwrites the same member key in
place.

Two ways a key becomes an entry:

- `pool import` binds every key it adopts into the pool's index as the pass
  commits it, and its report says how many of the keys the volume now lists —
  and why any of them did not (a path already bound to another file, a name
  Windows cannot represent, a key under the managed service prefix).
- `s3drive pool rebuild-index <pool>` walks the catalog's live rows in bounded
  keyset pages and adopts what the index does not know yet: imported,
  attached, restored or written from another host. It is local (no member is
  asked), idempotent (a second run adopts nothing), cancellable, and it never
  overwrites a path the index already holds for a different key — those are
  counted conflicts.

What it does not cover: a file written through the mount itself is keyed by
entry id and counted as the pool's own layout, so adopting foreign keys is
not a rebuild of a wiped managed tree; those entries come from the managed
tree records, not from this pass. And it is a verb of its own — a mount
runs none of it on the way up, and `mount --rebuild-index` still refuses a
pool — with each entry committed on its own, so an interrupt leaves what
landed in place and the next run takes the rest.

One more limit sits above the pass: a path is read back from a key by
`IndexPaths::path_of`, which parses id-shaped keys only, so an adopted key
answers "no path known" there — a directory rule never matches it and a
path-scoped replication rule falls back to the pool's default. A write over
an adopted object keeps that object's own copies and does not call placement.

## Editing a pool while it is mounted

A pool does not have to be unmounted to change its members or its policy. A
running mount re-reads the configuration document on the store's reload window
(2 seconds, checked by the next operation — no timer and no background thread),
and applies what changed without dropping the volume:

- **a member added** gets its bucket client built from its document entry and
  the member's key file; from then on placement sees it, the capacity budget
  includes it and the catalog's `members` table has its row;
- **a member removed** is accepted only while the catalog says it holds no
  copies and no work is in flight (an open journal row, a reservation, an
  unfinished upload). Refused, the whole reload is refused with the member
  named and nothing changes — drain it first;
- **limits, weights, placement, replication and capacity policy** take effect
  for the next decision; the live admission budget follows the new numbers at
  once;
- **an effective change moves the membership epoch exactly once**, in the same
  catalog transaction that syncs the member rows. The epoch is what a placement
  decision records (on its intent); a decision taken under an older epoch is
  stale and the write plans again under the new set.

The document reader lives in the CLI (`DocumentReloader`); the federation crate
owns the diff, the catalog sync and the swap. The store holds its member set,
pool description and chooser behind one pointer, so an operation that has
already started keeps the snapshot (and the member adapters) it began with.
A document that cannot replace the running pool — renamed pool, a changed
control member or reserved prefix, a member whose bucket/endpoint/prefix moves
while it still holds copies, a member with no usable keys, an unparsable file —
is refused and the running set keeps working.

Not covered by a reload: the capabilities the store advertises to the engine
are worked out once at mount, and a sealed key file that changes without the
document text changing is not re-read until the next mount.

## What this does not promise

State the limits where they exist, so nobody discovers them on their own
data:

- **A ranged read has no per-block digest.** The catalog holds a
  whole-object checksum; a slice is checked for length and for the copy's
  standing, not byte for byte. A copy with wrong content of the right
  length can therefore serve a range until the per-block digests of the
  deferred chunk work land; a whole-object read is checked and a lying
  copy is refused there.
- **A pool is one writer.** The pool takes one exclusive lock on its
  control member. Two machines mounting the same pool do not get
  optimistic-concurrency conflicts the way two native mounts would; they
  get "one of them is already mounted", which is the honest answer for a
  catalog-addressed namespace.
- **`Total` is a claim.** In `quota` mode it is the sum of what the
  members declare; in `virtual` mode it is the number the operator set;
  in `provider` mode it comes from a provider that publishes a per-bucket
  total. Nothing measures a provider's free space, because no provider in
  the survey exposes one on the data plane — so `Free` is the pool's
  budget, and a figure that does not exist prints as words, never as zero.
- **Egress is metered, not free.** A rebalance reads bytes from the
  source member and writes them to the destination; the throttle bounds
  how fast, and every run takes a byte and an operation budget. A pool
  with no budget set still spends the defaults — bytes moved on a
  rebalance are bytes a provider will bill for.
