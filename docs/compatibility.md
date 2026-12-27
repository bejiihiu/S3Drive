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
| Memory-mapped I/O | reads through a mapping return the bytes that were written (`live_meta::a_memory_mapping_reads_back_the_bytes_that_were_written`). A mapping is sized from the same metadata a `stat` reads, and there is no file-info cache to grow stale (see the file-info row below): the entry's size already includes the staged one while the close that publishes it is still running, so mapping straight after a write asks for the view the write gave. The write time inside that window is still the committed one — the one gap [known differences](#known-differences-from-ntfs) records |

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
| Read-only mount attributes | every entry reports `READONLY` on top of its kind bit, and an attribute change on a read-only mount is refused (live) |
| Timestamps | creation, access and write times are stored in the index and reported from it. A timestamp write lands: `set_basic_info` arrives with `0xFFFFFFFF` in the attribute word — WinFsp's `INVALID_FILE_ATTRIBUTES`, i.e. "do not touch the attributes" — and that word (like `0`) is read as "leave the attributes alone" rather than as a request for every bit the adapter does not model, so the write time is stored and the rest of the entry does not move (live: `live_meta::a_timestamp_write_moves_the_write_time_and_nothing_else`). `change_time` has no separate storage and mirrors `modified_at` |
| Security descriptor | one static self-relative descriptor with a DACL for the whole volume: `SYSTEM`, `BUILTIN\Administrators` (owner) and `Authenticated Users`. A writable mount grants `FILE_ALL_ACCESS`, a read-only mount `FILE_GENERIC_READ`. The descriptor is served by name and by handle, always reporting the full length; `GetFileSecurity` reads it back as three ACEs and a write is refused with `STATUS_ACCESS_DENIED` (live: `live_meta::the_volume_serves_one_dacl_by_name_and_refuses_to_rewrite_it`) |
| Volume info | derived from configuration, never a bucket query: the label is the mount name truncated to 32 UTF-16 units, the serial is a hash of (bucket, prefix) so Explorer's cache survives a remount, the reported filesystem name is `S3DRIVE`. On a mount table, total and free are the configured `volume_size` claim (`free = total`); on a pool they come from the pool's capacity view — the total is the capacity mode's claim and free is the admission budget under the pool's default protection, asked of the live ledger on every query so the number follows the pool instead of a config constant |
| File info | sizes from the entry (with pending staged size overlaid, including while the close that publishes it is still running), allocation size rounded to the 4 KiB allocation unit, `index_number` derived from the entry id (stable across renames). File info and directory listings are never cached: a stale listing hides a delete, and a stale size outlives the write that changed it. The driver cannot be told to drop its cache from this crate (see the note below), so the volume declares a zero timeout instead — a `stat` right after a write reports the length that write gave the file (live: `live_meta::a_size_a_write_just_gave_is_the_one_the_next_stat_reports`) |

### Share modes

Share-mode conflict enforcement (`FILE_SHARE_READ/WRITE/DELETE`) is
done by the WinFsp file-system driver itself: the adapter's trait never
sees the share mask and cannot enforce it. Proven on a live mount: a
file held with no sharing refuses a second open with
`ERROR_SHARING_VIOLATION` ("the process cannot access the file because
it is being used by another process") and the holder keeps reading
(`live_meta::a_second_open_that_the_held_one_forbids_is_refused`), while
two readers that both share reading open the same file and read the same
bytes (`live_meta::two_readers_that_share_reading_open_the_same_file`).
The same division holds for oplocks and byte-range locks (below).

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
| Attribute changes beyond archive / directory / read-only | refused, not silently dropped: `STATUS_ACCESS_DENIED`. Live-proven three ways: `HIDDEN` is refused and does not land, `READONLY` is refused on a writable mount (it is the mount's bit, not the file's), and the archive bit alone — what every "save as" passes — is accepted (`live_meta::an_attribute_the_volume_does_not_model_is_refused_and_not_applied`), as is an attribute change on a read-only mount, refused with `STATUS_ACCESS_DENIED` (`live_meta::a_read_only_mount_refuses_an_attribute_change_on_a_file_it_serves`) |
| ACL writes (`set_security`) | `STATUS_ACCESS_DENIED` — the descriptor is the volume's, and an application that believes it changed an ACL would be lied to. Live: writing the very DACL the volume just served is refused |
| Volume label change | refused — the label is mount configuration (`STATUS_ACCESS_DENIED` on a writable volume, `STATUS_MEDIA_WRITE_PROTECTED` on a read-only one) |
| Device control, WSL features | `device_control(false)`, `wsl_features(false)` |

Names the namespace rejects (`CON`, trailing dots or spaces, control
characters, `..` traversal, a second leading separator as a UNC path,
segments over 255 characters) fail with `STATUS_OBJECT_NAME_INVALID`
before anything is touched; the rules and their sources are in
[architecture/namespace.md](architecture/namespace.md).

## Live coverage

Every promise this page makes about the driver surface is checked on a real
mounted volume, not only in the adapter's unit tests. The live half is one test
target — `cargo test -p s3drive-winfsp --features winfsp-host --test
compatibility -- --test-threads=1` with `S3DRIVE_LIVE_MOUNT=1` — and it runs in
CI on the `winfsp-live` job (WinFsp 2.2 + LLVM for bindgen, Windows runner).
Last verified 2026-12-25 against WinFsp 2.2.26323 on Windows 11: 28 tests, 0
failed.

| Scenario | Test |
| --- | --- |
| mount, list, unmount, a second unmount | `live::a_volume_mounts_lists_an_empty_root_and_unmounts`, `live::a_second_unmount_is_a_no_op` |
| content: offset, append, EOF, truncate/extend, commit | `live::write_read_append_seek_and_truncate_through_std_fs` |
| rename, move, replace, delete-pending | `live::rename_move_and_delete_pending_behave_like_windows` |
| a listing larger than one buffer | `live::a_listing_larger_than_one_buffer_terminates_without_gaps` |
| volume info, a busy letter | `live::volume_info_reports_the_configured_size_and_label`, `live::a_busy_letter_fails_with_a_message_that_names_it` |
| share modes, both directions | `live_meta::a_second_open_that_the_held_one_forbids_is_refused`, `live_meta::two_readers_that_share_reading_open_the_same_file` |
| timestamps | `live_meta::a_timestamp_write_is_refused_by_the_attribute_word_it_never_asked_for` (pins the defect above) |
| attributes: unmodelled, read-only mount | `live_meta::an_attribute_the_volume_does_not_model_is_refused_and_not_applied`, `live_meta::a_read_only_mount_refuses_an_attribute_change_on_a_file_it_serves` |
| security: DACL read, ACL write refused | `live_meta::the_volume_serves_one_dacl_by_name_and_refuses_to_rewrite_it` |
| memory-mapped read | `live_meta::a_memory_mapping_reads_back_the_bytes_that_were_written` |
| the owning process is killed | `live_lifecycle::a_killed_mount_takes_its_drive_letter_with_it` |
| unmount with a read in flight | `live_lifecycle::an_unmount_finishes_while_a_read_is_still_in_flight` |

Not covered by a live test, and not claimed here: byte-range locks and oplocks
(no trait hook exists, so there is nothing of ours to check), native-mode rename
(unit-tested refusal, and a native mount needs a real bucket to be meaningful),
external changes to the bucket, network loss in the middle of an operation, and
a multipart commit against a real endpoint (`s3drive-provider-s3`'s live suite
covers the provider side, not the mount).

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
- **Every `stat` asks the volume.** File info is not cached at the driver
  (the `file_info_timeout` is zero), because this crate cannot invalidate
  that cache: WinFsp drops a file node's cached info only on a reparse
  write or on `FspFileSystemNotify` by name, the host keeps its
  `FSP_FILE_SYSTEM` private and `Notifier` has no public constructor, and
  the file info the interface returns from a write does not refresh the
  cache (measured: a 64 KiB write read back as the previous length for
  the whole declared second). The price is one metadata query per
  `stat` — a local index read, since the bucket is asked at most once per
  `revalidate_ttl_ms`. If the crate ever exposes an invalidation call,
  this is the knob to put back.
- **The commit behind a close is asynchronous.** A write's bytes are
  published by a commit the close hands to the runtime, so `flush` is
  where durability can still be reported; the size and the write time a
  `stat` sees in the meantime are the staged ones, which is what the file
  will have.
- **One timestamp pair.** `last_write_time` and `change_time` are the
  same stored value; NTFS keeps them separate.
- **Hard links and reparse-based features** (mount points, symlinks)
  do not exist on this volume; `hard_links` is always `0`.
