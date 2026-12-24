# Windows compatibility

What a mounted S3Drive volume supports, what it refuses, and how the
refusals look to an application. The implementation this describes is
`crates/s3drive-winfsp` over `s3drive-fs`; the adapter mechanics
(callback ownership, the async vtable, the bridge, deadlines,
cancellation) are in
[architecture/winfsp-adapter.md](architecture/winfsp-adapter.md), the
name rules in
[architecture/namespace.md](architecture/namespace.md).

Everything here is a statement about the WinFsp surface: it applies to
a `winfsp-host` build with WinFsp 2.2 installed.

## What is supported

### Content

| Operation | Behaviour |
| --- | --- |
| Read at an arbitrary offset | WinFsp passes the offset on every call; a read at or past EOF is zero bytes and `STATUS_SUCCESS`, a partial read reports what it read |
| Write at an arbitrary offset | extending past EOF is legal and leaves the gap as zeros; `write_to_eof` (append) resolves the offset against the file's current size |
| Truncate / extend | through the engine's staging, so the durability story (journal, dirty ranges) is the commit path's |
| Flush | the durability point: commits staged bytes; a conflict maps to a status the application can see |
| Memory-mapped I/O | works if read/write/write-back are correct — no extra code, listed as a live-mount test case |

### Names and namespace

| Operation | Behaviour |
| --- | --- |
| Rename / move (managed mounts) | an index move by id — the object key is id-shaped and does not change, no object copies, one SQLite transaction, atomic from the outside. Replace-on-existing follows the `MOVEFILE_REPLACE_EXISTING` table (file replaced, directory target refused) |
| Delete | two-phase, classic Windows: `set_delete` marks, `cleanup` on the last handle finishes. An entry keeps serving its open handles, refuses new ones (`STATUS_DELETE_PENDING`), and a crash-safe journal row exists before the mark |
| Create/open dispositions | the `NtCreateFile` dispositions are read straight: supersede, open, create, open-if, overwrite, overwrite-if |
| Case | names are stored exactly as typed (`case_preserved_names`, `unicode_on_disk`); lookups follow the mount mode — case-sensitive on native mounts, insensitive on managed |
| Empty directories | supported in managed mode (index entries, not key prefixes) |

### Metadata

| Operation | Behaviour |
| --- | --- |
| Timestamps | creation, access and write times are stored in the index; `set_basic_info` writes what the caller names and refuses nothing else silently. `change_time` has no separate storage and mirrors `modified_at`, which the index moves on rename, move, update and delete-marking |
| Security descriptor | one static self-relative descriptor with a DACL for the whole volume: `SYSTEM`, `BUILTIN\Administrators` (owner) and `Authenticated Users`. A writable mount grants `FILE_ALL_ACCESS`, a read-only mount `FILE_GENERIC_READ`. The descriptor is served by name and by handle, always reporting the full length |
| Volume info | derived from configuration, never a bucket query: total and free size are the configured `volume_size` claim (`free = total`), the label is the mount name truncated to 32 UTF-16 units, the serial is a hash of (bucket, prefix) so Explorer's cache survives a remount, the reported filesystem name is `S3DRIVE` |
| File info | sizes from the entry (with pending staged size overlaid), allocation size rounded to the 4 KiB allocation unit, `index_number` derived from the entry id (stable across renames), file info cached for one second. Directory listings are never cached — a stale listing hides a delete |

### Share modes

Share-mode conflict enforcement (`FILE_SHARE_READ/WRITE/DELETE`) is
done by the WinFsp file-system driver itself: the adapter's trait never
sees the share mask and cannot enforce it. Proven on a live mount — a
second open with `FileShare.None` fails with the familiar
"used by another process". The same division holds for oplocks and
byte-range locks (below).

## What is not supported, and how it fails

Every refusal here is a decision, not a limitation to apologize for:
a capability the volume does not declare is a call it is never asked to
refuse, and the ones it can still be asked answer loudly.

| Feature | Refusal |
| --- | --- |
| Rename on **native** mounts | `STATUS_NOT_SUPPORTED`. Keys follow the path there, so a move is a multi-object copy with a non-atomic window; refusing beats half-doing it. Rename in managed mode is fully supported |
| Alternate data streams / named streams | `named_streams(false)` in the volume parameters; `get_stream_info` still returns `STATUS_NOT_SUPPORTED` explicitly so the refusal is visible in a trace |
| Extended attributes | `extended_attributes(false)`; `ea_size` is always `0` |
| Reparse points | `reparse_points(false)`; the FileInfo `reparse_tag` is always `0` |
| Sparse, compressed, encrypted files, quotas, change journal, defrag, 8.3 short names | not in the volume parameters; the WinFsp driver itself does not support them and the refusals come from the driver |
| Byte-range locks and oplocks | no trait hook exists; WinFsp owns the enforcement, and its behaviour on this volume is unverified — treated as "the driver's business" rather than promised |
| POSIX unlink / POSIX rename | `supports_posix_unlink_rename(false)` — classic Windows delete-pending semantics instead, which is what the index models |
| Attribute changes beyond archive / directory / read-only | refused, not silently dropped: `STATUS_ACCESS_DENIED` |
| ACL writes (`set_security`) | `STATUS_ACCESS_DENIED` — the descriptor is the volume's, and an application that believes it changed an ACL would be lied to |
| Volume label change | refused — the label is mount configuration (`STATUS_ACCESS_DENIED` on a writable volume, `STATUS_MEDIA_WRITE_PROTECTED` on a read-only one) |
| Device control, WSL features | `device_control(false)`, `wsl_features(false)` |

Names the namespace rejects (`CON`, trailing dots or spaces, control
characters, `..` traversal, a second leading separator as a UNC path,
segments over 255 characters) fail with `STATUS_OBJECT_NAME_INVALID`
before anything is touched; the rules and their sources are in
[architecture/namespace.md](architecture/namespace.md).

## Known differences from NTFS

- **Case policy.** Case-insensitive mounts fold with Unicode lowercase,
  which approximates NTFS's own upcase table rather than matching it,
  and the index rejects a sibling that differs only in case. Native
  mode is byte-sensitive like S3 itself, so a pre-existing native
  bucket can expose case-variant keys a case-insensitive volume could
  not represent.
- **Path length.** The namespace enforces the Win32 long-path ceiling
  of 32 767 characters (segments at 255). The legacy `MAX_PATH` (260)
  still applies to Win32 callers that are not long-path-aware — that
  part is the caller's, not the volume's.
- **Managed buckets are opaque.** Object keys derive from entry ids
  under a reserved service prefix, so other S3 clients see the bucket
  but cannot reconstruct the tree; conversely, the mount refuses keys
  it does not own (`STATUS_ACCESS_DENIED`). A native mount is the
  transparent alternative and pays for it with prefix-shaped
  directories.
- **Free space is a claim.** The volume reports the configured
  `volume_size` for both total and free space; nothing scans the bucket
  to refine it, and a stable number beats an expensive truth.
- **One timestamp pair.** `last_write_time` and `change_time` are the
  same stored value; NTFS keeps them separate.
- **Hard links and reparse-based features** (mount points, symlinks)
  do not exist on this volume; `hard_links` is always `0`.
