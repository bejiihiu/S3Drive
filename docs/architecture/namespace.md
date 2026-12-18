# Namespace core

S3 is not a filesystem. A bucket holds flat keys such as
`projects/game/src/main.rs`; directories are only shared key prefixes.
There are no native directories, no empty directories, and no atomic
rename. Windows, on the other hand, rejects names that S3 happily stores,
is case-insensitive by default while S3 keys are case-sensitive, and
imposes component and path length limits.

The `s3drive-namespace` crate is the layer that translates between the two
worlds predictably. Scope is deliberately narrow: **one bucket, one mount,
the core namespace**. Chunked storage and multi-bucket federation are out
of scope here.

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
- The `.s3drive/` layout reserves `data/` and `directory-index/`
  sub-prefixes; journal/transaction objects from the concept doc will get
  their own sub-prefixes in the journal crate, which must call
  `check_user_path` semantics rather than inventing a second reservation
  rule.
