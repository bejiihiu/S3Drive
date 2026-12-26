# Namespace core

S3 is not a filesystem. A bucket holds flat keys such as
`projects/game/src/main.rs`; directories are only shared key prefixes.
There are no native directories, no empty directories, and no atomic
rename. Windows, on the other hand, rejects names that S3 happily stores,
is case-insensitive by default while S3 keys are case-sensitive, and
imposes component and path length limits.

The `s3drive-namespace` crate is the layer that translates between the two
worlds predictably. Scope is deliberately narrow: **one bucket, one mount,
the core namespace**. Chunked pool storage is out of scope here — a pool
mount uses this same namespace layer over its catalog (see
[chunks.md](chunks.md)).

## Principles

1. **Never silently rename, truncate, or "fix" a name.** Every unusable
   name is a typed error (`ValidationError`, `MappingError`, `IndexError`)
   that carries the offending input. If a bucket contains `CON.txt`, the
   user gets an explicit error, not a surprise `CON_.txt`.
2. **Paths are not identity.** Entries have stable ids (`EntryId`,
   UUIDv7). Paths change on rename; ids — and in managed mode, object
   keys — do not.
3. **Deterministic, side-effect-free core.** Mutating operations take an
   explicit `now: SystemTime`. The in-memory index holds no locks and
   does no I/O; the persistent (SQLite) implementation must reproduce its
   semantics operation for operation.

## Windows name validation

`validate_segment` checks a single file/directory name; `LogicalPath`
checks whole volume-relative paths built from segments.

| Rule | Error |
| --- | --- |
| Empty segment (`a//b`, trailing separator) | `EmptySegment` |
| Segment `.` | `DotSegment` |
| Segment `..` (traversal) | `ParentTraversal` |
| Characters `< > : " \| ? *`, or `/`/`\` inside a segment | `InvalidCharacter` |
| Control characters U+0000–U+001F, U+007F | `ControlCharacter` |
| Trailing `.` or space | `TrailingCharacter` |
| Reserved device names (below) | `ReservedDeviceName` |
| Segment longer than 255 characters | `SegmentTooLong` |
| Path longer than 32 767 characters | `PathTooLong` |
| Absolute paths: `/a`, `\a`, `C:\a`, `C:a`, UNC `\\server\share` | `AbsolutePath` |
| Empty path where a file path is required | `EmptyPath` |

Reserved device names are `CON`, `PRN`, `AUX`, `NUL`, `COM1`–`COM9`,
`LPT1`–`LPT9`, ASCII-case-insensitively, **with any extension**: `CON.txt`
is reserved too (the check uses the stem before the first dot). `COM10`,
`COM0`, and `CONSOLE` are fine.

Length limits, and why:

- **255 characters per segment** — the NTFS component limit, counted in
  characters (not UTF-8 bytes).
- **32 767 characters per path** — the Win32 long-path ceiling. Note the
  legacy `MAX_PATH` (260) still applies to Win32 callers that are not
  long-path-aware; surfacing that constraint is the filesystem adapter's
  job. The namespace layer must not truncate deep trees to fit 260.
- **1 024 bytes per bucket key** — the S3 key limit, enforced during
  mapping (`KeyTooLong`), in addition to the character limits above.

Path parsing accepts both `/` and `\` separators (WinFsp may hand us
either) and is strict otherwise: no absolute paths, no empty segments, no
`.`/`..`. The empty string parses to the root path.

## Case policy

| Mode | Default policy | Rationale |
| --- | --- | --- |
| Managed | `Insensitive` | The Windows/NTFS default. The index enforces it. |
| Native | `Sensitive` | S3 keys are case-sensitive byte strings. |

`CasePolicy::Insensitive` compares by Unicode lowercase. This approximates
NTFS, which uses its own upcase table rather than full Unicode case
folding; ASCII and common scripts agree, exotic codepoints might not.

In insensitive mode the index rejects a sibling that differs only in case
(`File.txt` vs `file.txt`) with `CaseCollision`, in sensitive mode an exact
duplicate with `AlreadyExists`. Case-only renames of the *same* entry are
allowed in both modes.

Presenting a pre-existing native bucket through Windows can still expose
case-variant keys that a case-insensitive volume cannot represent.
`CasePolicy::collision_groups` is the bucket-scan tool for that: it groups
distinct spellings that collide under a policy so the filesystem layer can
report or refuse them explicitly instead of merging them silently.

## Native mode

Bucket key ↔ path is 1:1 under a configurable prefix:

```
path  projects/game/src/main.rs
key   workspace/projects/game/src/main.rs      (prefix "workspace/")
```

- The prefix is normalized (`""`, `"workspace"`, `"workspace/"` are all
  accepted; the stored form is `""` or ends in `/`). Prefix segments are
  validated like path segments; absolute or `..` prefixes are rejected.
- The prefix key itself maps to the root path. A key ending in `/` is a
  directory placeholder and maps to the directory path without the slash.
- Backslash inside a key is an invalid character, not a separator: S3
  keys only know `/`.
- Every segment of a bucket key must be a Windows-safe name. Keys that
  are not (device names, trailing dots, `?`, …) are typed errors.

Directories in native mode are pure prefixes. Renaming therefore changes
the object keys of the whole subtree, which the index reflects faithfully
(`object_key` follows the new path). That is the honest signal: the caller
owes S3 object copies, and a native directory rename is **not atomic** —
the same non-atomicity exists in every S3 client. Native mode exists for
transparent compatibility with existing buckets and other S3 tools; the
price is exactly this weaker rename story, and it is documented rather
than hidden.

## Managed mode

The index is authoritative; the bucket is its backing store.

- **File data objects are addressed by entry id**, at
  `.s3drive/data/<entry-id>`, never by path.
- Directory index records live at `.s3drive/directory-index/<entry-id>`.
- Empty directories are ordinary index entries with no children — the
  thing S3 alone cannot express.
- The service prefix is configurable (default `.s3drive`) and reserved:
  user paths whose leading segments collide with it (per case policy) are
  `ReservedServicePath` errors. The same name deeper in the tree
  (`a/.s3drive/…`) is a normal user directory.

Because object keys derive from ids, **renaming or moving a managed
directory touches index entries only** — no object copies, no
non-atomic multi-object move, no window where part of the tree sits under
the old key. A test pins this invariant byte-for-byte across a subtree.

The trade-off, as already noted in the concept doc: a managed bucket is
not transparent to arbitrary S3 clients. Data objects are opaque blobs
named by id; the tree exists where the index says it does. Managed mode
is for mounts created and owned by S3Drive.

Managed keys do not encode user paths, so `key_to_path` on a managed mapper
always fails: service keys resolve to entries by id
(`entry_id_from_service_key`), and non-service keys in a managed bucket
are foreign objects (`NotManagedKey`). Managed buckets are dedicated.

One exception exists for pools: a pool catalog knows files by key, and a
file that arrived by `pool import` or a catalog restore has no id-shaped
name. An index entry
can be *adopted* with an explicit key (`NamespaceStore::adopt_file`, managed
mode only): the key is stored verbatim in `entries.object_key`, never under
the service prefix, and every later read, write, rename and delete resolves
the entry through it. Creation and catalog restore are untouched — a file
created through a mount still gets `<prefix>/data/<id>`, and a managed rename
still rewrites names only. Rebuilding a pool's index from its catalog is a
separate pass (`s3drive-catalog::pool_index`, see
[chunks.md](chunks.md#importing-foreign-objects)).

## Discovery: a bucket that existed before the volume

A mount starts from an empty local index, and an index that guesses is worse
than a volume that starts empty. The consequence is that a bucket somebody
else filled looks like an empty drive — the promise of transparent
compatibility with existing buckets only holds once something walks that
bucket. That walk is `s3drive namespace rebuild [NAME]`, and
`mount --rebuild-index` runs the same pass before recovery and before the
drive letter exists (`s3drive-catalog`, `discovery` module).

How it reads the bucket:

- **one listing per directory prefix**, with `delimiter = "/"`: an object is a
  file, a common prefix is a directory. That is what makes directories exist
  without placeholder objects, and it keeps a pass to one request per
  directory plus one per thousand keys.
- **bounded concurrency.** Listings run in a small worker set (four in flight
  by default) and the main loop imports every page before it asks for the
  next, so the wire is busy while the sqlite connection still has exactly one
  writer and memory holds one page.
- **look up, then create.** Every name is checked against the index before it
  is written, which is what makes a second pass safe: it imports nothing,
  reports every name as already known, and leaves the tree exactly as it found
  it. A rebuild answers "what does the index not know yet", not "what changed
  since".
- **the listing is metadata.** A file is imported with its size, its etag and
  the bucket's `LastModified`, so the first conditional write already has the
  base revision to compare against and the volume shows the time the object
  was written, not the time it was imported.
- **nothing is renamed.** A key Windows cannot represent (`CON.txt`, a
  trailing space, a segment over 255 characters) is counted, named in the
  report and left in the bucket — the same rule as everywhere else in this
  layer.
- **it can be stopped.** Ctrl+C trips the mount token, the loop stops between
  pages, the import so far stays, the report says it was cut short and the
  command exits `4`.

Managed mounts import nothing from a key walk: their keys are ids, not paths.
The pass still walks the bucket and reports how many objects are the service's
own (`<prefix>/…`) and how many are foreign — the second number is what tells
an operator that a bucket claimed as dedicated is not.

## The catalog: the tree, in the bucket

Managed data objects are named by entry id, so the tree exists only where the
index says it does — and the index is a local file. The catalog closes that
hole (`s3drive-catalog`, `mirror` module):

| Object | Written when | Holds |
| --- | --- | --- |
| `<prefix>/catalog/entries/<entry-id>.json` | every namespace mutation: create, rename/move, a committed write; a purge removes it | one entry: id, parent id, name, kind, size, revision, the three times, and the path it had at that moment |
| `<prefix>/catalog/snapshot.json` | a clean unmount | every entry except the root, plus the format version and the service prefix it was written under |

Two properties are worth stating plainly:

- **the record is rewritten under the same key.** Ids do not change on rename,
  so a rename is one small `PutObject` over the same object, and a commit that
  lands a new size and etag writes the record on the same path the bytes took.
- **`path` in a record is informational.** Restoring rebuilds paths from
  `parent_id` + `name`, so renaming a directory does not have to rewrite every
  descendant's record. What the restore trusts is the tree, not the string.

**The price** is one extra small object write per namespace mutation. Create,
rename and commit already touch the store (except a directory create, which
used to be index-only), so the additional round trips are bounded and paid
where the change happens. A failed catalog write never fails the filesystem
operation — the namespace change already happened locally — but it is counted
by the mirror and printed at unmount, because a catalog that silently lags the
index is exactly what a restore cannot detect.

**Restoration** (`s3drive namespace restore [NAME]`) reads the snapshot, checks
it against the per-entry records (same ids, same service prefix, same format
version) and inserts the entries parents-first through `restore_entry`, which
keeps the id a record carries — the data objects are named by it — and checks
the same bindings a create does. It writes into an empty index only: a tree
that already exists is somebody's namespace, and merging two trees is not a
restore. When the snapshot and the records disagree the command fails with an
`Inconsistent` error naming the gap instead of restoring a tree that looks
complete.

## Metadata model

Each `EntryRecord` carries:

| Field | Meaning |
| --- | --- |
| `id` | Stable `EntryId` (UUIDv7); the root is the nil UUID. Never the path. |
| `parent_id` | Parent directory; `None` only for the root. |
| `name` | Single segment, case preserved as created; `""` only for the root. |
| `kind` | `File` or `Directory`. |
| `size` | Bytes; always 0 for directories. |
| `created_at` / `accessed_at` / `modified_at` | Windows-style timestamps. `modified_at` moves on rename/move/update/delete-marking; `created_at` never does. |
| `revision` | `{ etag, version_id }` — the last committed remote revision, for optimistic concurrency (`If-Match`). Etag quotes are stripped on construction so one canonical form is compared everywhere. |
| `object_key` | Bucket key per the active mapper (see modes above). |
| `state` | `Active` or `DeletePending` (below). |

The root entry exists from index construction with an empty name; it
cannot be renamed, moved, deleted, or purged.

## Index operations and delete-pending

`NamespaceIndex` offers `create_file` / `create_dir`, `get`,
`lookup_child`, `list_children` (sorted by comparison key),
`resolve_path` / `resolve_path_str`, `path_of`, `rename`, `move_to`,
`delete`, `cancel_delete`, `purge`, and `update_file` (size + revision
after a committed write). Moving a directory into itself or a descendant
is `CyclicMove`. Mid-path files are `NotDirectory`; resolution failures
name the first segment that did not resolve.

Deletion follows Windows' two-phase model, which maps directly onto
WinFsp (`set_delete` → mark, `cleanup` → purge):

1. `delete(id)` marks the entry `DeletePending`. Files always qualify;
   directories only when childless. The entry remains resolvable by id
   and path and still appears in listings, but it is frozen: no rename,
   no move, no revision update, no new children under a pending
   directory, and its name stays occupied (case-insensitively too).
2. `cancel_delete(id)` returns a pending entry to `Active`.
3. `purge(id)` — valid only from `DeletePending` — actually removes the
   entry, bottom-up for directories. Afterwards the name is reusable
   under a fresh id.

`InMemoryIndex` (BTreeMaps keyed by id and by per-parent comparison name)
is the full reference implementation of these semantics: correct
operations, deterministic ordering, no stubs. It has no interior
mutability (mutations take `&mut self`); a concurrent filesystem layer
wraps it in a lock, and the production SQLite-backed index must match
its behaviour exactly, including collision and delete-pending rules.

## Known limitations / follow-ups

- NTFS case folding is approximated with Unicode lowercase (see above).
- Native buckets containing Windows-unsafe keys or case-variant keys are
  rejected/grouped explicitly; an adapter-level policy (refuse mount vs
  read-only quarantine listing) remains to be chosen by the filesystem
  layer — the namespace core only guarantees nothing is mangled silently.
  `namespace rebuild` counts those keys and names a few in its report; it does
  not quarantine them, and a volume whose bucket holds them shows everything
  else.
- The `.s3drive/` layout reserves `data/`, `directory-index/` and `catalog/`
  sub-prefixes; journal/transaction objects from the concept doc will get
  their own sub-prefixes in the journal crate, which must call
  `check_user_path` semantics rather than inventing a second reservation
  rule.
- The catalog is written on every managed mutation, which is one extra small
  object write per create/rename/commit. A mount that creates thousands of
  files therefore makes thousands of extra requests; native mounts do not pay
  this at all, because their keys are their paths.
- Rebuild does not notice *changes* to entries it already holds: an object
  another client overwrote keeps its indexed size until the next open (with
  `revalidate_on_open`) or the next commit. Discovery answers "what is
  missing", not "what moved".
