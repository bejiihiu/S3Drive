# WinFsp adapter

The crate that turns WinFsp callbacks into operations on the file engine:
mount lifecycle, volume parameters, NTSTATUS mapping, the dispatcher-to-runtime
bridge, per-handle state, and the Windows-visible semantics the engine
deliberately does not model.

Sources of truth for every API fact below: `docs/research/winfsp.md`
(crate `winfsp 0.13.3+winfsp-2.1`, runtime 2.2, trait-by-trait signatures) and
`docs/research/winfsp-spike.md` (a live mount on runtime 2.2 that proves the
bridge, the async vtable and the share-mode behaviour). Where this document
says "unverified", the research documents say the same and a test owed below
is what closes it.

## Purpose and scope

In scope:

- `crates/s3drive-winfsp`, the only crate in the workspace that depends on the
  `winfsp` bindings;
- building a host, mounting a drive letter, starting the dispatcher, unmounting
  and stopping without hanging;
- mapping the engine's typed errors onto NTSTATUS so an application sees a
  Windows error instead of a panic;
- the read/write/read-directory path through the async vtable, and the
  synchronous-callback path through the runtime;
- directory listings, file info, volume info, security-by-name, delete
  (mark then purge), rename, size and time changes.

Out of scope, on purpose:

- the engine's own semantics (staging, commit, journal, recovery) - those live
  in `s3drive-fs`. On a mount, recovery is driven by
  `s3drive_consistency::RecoveryManager`, and the engine's own `recover` runs
  right after it to finish the puts that pass handed back; both settle a
  `committed` operation the same way: release the staging copy, close the
  journal, leave the entry's revision alone;
- the Windows service lifecycle (`s3drive-service`) and the CLI (`s3drive-cli`);
- alternate data streams, extended attributes, reparse points, sparse,
  compressed and encrypted files, hard links, quotas and change notifications.
  The crate declares all of them unsupported rather than pretending;
- byte-range locks and oplocks: the trait exposes no hook, WinFsp owns them,
  and the research documents leave their enforcement unverified.

## Position in the crate graph

May depend on `s3drive-fs`, `s3drive-namespace` (entry types), `s3drive-config`
(mount configuration), `winfsp`, `windows` (NTSTATUS constants and security
descriptor helpers), `tokio`, `widestring`, `tracing`. Must not depend on
`s3drive-provider-s3`, `aws-sdk-s3` or `rusqlite`. Dependency direction stays
the one declared in `docs/architecture/workspace.md`: the adapter is the
outermost library crate and the filesystem model underneath it builds and tests
without WinFsp.

One deliberate consequence: the adapter owns no storage logic and no retry
budget. Every failure it can see is already typed by the engine; its job is to
translate, not to interpret.

## Workstream decomposition

Three streams inside the new crate, plus one prerequisite in the engine crate.
The split is by file, and it is conflict-free only because a skeleton lands
first — see the seam rule.

| Stream | Owns (files) | Never touches |
| --- | --- | --- |
| S: engine seam (`s3drive-fs`, separate worktree) | `crates/s3drive-fs/src/engine.rs`, `delete.rs`, `commit.rs`, `error.rs`, new `rename.rs` | anything under `crates/s3drive-winfsp/` |
| A: core-mount | `crates/s3drive-winfsp/Cargo.toml`, `build.rs`, `src/lib.rs`, `src/state.rs`, `src/context.rs`, `src/mount.rs`, `src/volume.rs`, `src/ntstatus.rs`, `tests/compatibility/mount.rs`, `tests/compatibility/harness.rs` | `src/names.rs`, `src/dir.rs`, `src/fileinfo.rs`, `src/security.rs`, `src/disposition.rs`, `src/rename.rs`, `src/bridge.rs`, `src/io.rs`, `src/admission.rs` |
| B: semantics | `src/names.rs`, `src/dir.rs`, `src/fileinfo.rs`, `src/security.rs`, `src/disposition.rs`, `src/rename.rs`, `tests/compatibility/namespace.rs` | the core-mount files, `src/bridge.rs`, `src/io.rs` |
| C: io-bridge | `src/bridge.rs`, `src/io.rs`, `src/admission.rs`, `tests/compatibility/io.rs` | the core-mount and semantics files |

### The seam rule (what makes parallelism real)

`FileSystemContext` and `AsyncFileSystemContext` can only be implemented once, in
one place. That is `src/context.rs`, and it is a shell: every method body is a
one-line forward to an inherent method of the same name (same parameters, same
return type) on the context struct or on one of its owned sub-objects —
`semantics`, `io`, `mount_state`. Which trait method forwards where is fixed in
the table below and is part of this plan, not of anyone's implementation
freedom.

After the skeleton commit:

- nobody edits `context.rs`, `state.rs` or `lib.rs`;
- the skeleton already declares every module and every forwarding target, so a
  stream only fills bodies in files it owns;
- if a stream needs a new field on the shared state it asks core-mount for one
  commit — one tiny edit, visible, ordered, instead of three agents fighting
  over the same struct.

### Trait method ownership

| Method(s) | Owner | Notes |
| --- | --- | --- |
| `get_security_by_name`, `open`, `create`, `get_file_info`, `read_directory`, `get_dir_info_by_name`, `set_basic_info`, `get_security`, `set_security`, `rename`, `set_delete`, `set_file_size`, `overwrite`, `cleanup`, `get_stream_info` | B | synchronous callbacks; every one that needs the engine hops through the bridge |
| `close`, `flush`, `read`, `write`, `read_async`, `write_async`, `read_directory_async`, `spawn_task` | C | `flush` and `close` are synchronous but their work is an engine call; `read`/`write` exist so the async defaults have a real body |
| `get_volume_info`, `set_volume_label`, `dispatcher_stopped`, host construction, `FileContext` type | A | no engine I/O beyond configuration |
| reparse-point, extended-attribute and `control` methods | nobody | left at the trait defaults and disabled in `VolumeParams`; `get_stream_info` returns `STATUS_NOT_SUPPORTED` explicitly so the refusal is visible in a trace |

## Adapter contract

### Required members

Only three methods are mandatory, plus the associated type:

- `type FileContext` — the per-open handle WinFsp passes back into every later
  callback;
- `get_security_by_name(file_name, security_descriptor, reparse_point_resolver)`
  — required even though we serve one static descriptor;
- `open(file_name, create_options, granted_access, file_info)`;
- `close(context)`.

`AsyncFileSystemContext` adds exactly one required method, `spawn_task`. That is
the whole async contract; `read_async`, `write_async` and
`read_directory_async` are provided and by default call the synchronous bodies,
which is why an adapter can "support" async I/O without ever being asynchronous.

`FileContext` must be `Sync` under the default `FineGuard` strategy, because
WinFsp calls any method on any thread. It carries: the entry id, the engine
`FileHandle`, the access mode, a per-handle cancellation token, and the flags
WinFsp attached at open time (delete-on-close being the one that matters).

### Provided methods whose default is wrong for us

These are the defaults that produce silently wrong behaviour if left alone. Each
one is a task in the streams below.

| Method | Default behaviour | What breaks |
| --- | --- | --- |
| `read_directory` | `STATUS_INVALID_DEVICE_REQUEST` | Explorer, `dir`, every enumeration: empty folder errors instead of listing |
| `get_file_info` | `STATUS_INVALID_DEVICE_REQUEST` | no sizes, no timestamps; Explorer shows nothing usable |
| `get_volume_info` | `STATUS_INVALID_DEVICE_REQUEST` | volume reports no size and no label |
| `read` / `write` | `STATUS_INVALID_DEVICE_REQUEST` | files cannot be read or written at all |
| `create` | `STATUS_INVALID_DEVICE_REQUEST` | no new files, no new folders |
| `overwrite` | `STATUS_INVALID_DEVICE_REQUEST` | `CreateFile` with `CREATE_ALWAYS`/`OPEN_ALWAYS`, every "save as", every atomic-save editor pattern |
| `set_file_size` | `STATUS_INVALID_DEVICE_REQUEST` | truncate/append; compilers, databases, log rotation |
| `set_basic_info` | `STATUS_INVALID_DEVICE_REQUEST` | `touch`, copy that preserves times, attribute changes |
| `set_delete` | `STATUS_INVALID_DEVICE_REQUEST` | Delete, Move to Recycle Bin, `del` |
| `cleanup` | no-op | even if `set_delete` succeeded, the entry is never purged |
| `flush` | no-op | nothing commits before close; buffered writers lose their durability point |
| `rename` | `STATUS_INVALID_DEVICE_REQUEST` | rename, move, "Save As" over an existing file, `mv` |
| `get_security` / `set_security` | `STATUS_INVALID_DEVICE_REQUEST` | Properties → Security, any ACL query; `icacls` |
| `get_dir_info_by_name` | `STATUS_INVALID_DEVICE_REQUEST` | single-name lookups fall back to a full directory scan or fail |
| `dispatcher_stopped` | no-op | the shutdown path never learns the dispatcher is gone |
| `get_stream_info` | `STATUS_INVALID_DEVICE_REQUEST` | harmless with `named_streams(false)`; we return `STATUS_NOT_SUPPORTED` to be explicit |

Two framework-level traps, both from the research documents, worth repeating
here because they are contract, not implementation detail:

- a panic in any callback reaches the application as `STATUS_NONCONTINUABLE_EXCEPTION`;
- `FspError::IO(ErrorKind)` panics when converted for an `ErrorKind` the crate
  does not know. Adapter code never wraps an arbitrary `io::Error`; every
  failure goes through the explicit NTSTATUS table below.

### FileInfo mapping

| `FileInfo` field | Source |
| --- | --- |
| `file_attributes` | `FILE_ATTRIBUTE_DIRECTORY` for directories, `FILE_ATTRIBUTE_ARCHIVE` for files, plus `FILE_ATTRIBUTE_READONLY` when the mount is read-only. Nothing else is modelled |
| `reparse_tag` | `0` (`reparse_points(false)`) |
| `file_size` | `EntryRecord.size`, which the engine already overlays with the pending staged size; directories `0` |
| `allocation_size` | `file_size` rounded up to the allocation unit (`sector_size * sectors_per_allocation_unit`), never below `file_size`; `0` for directories |
| `creation_time` | `EntryRecord.created_at` |
| `last_access_time` | `EntryRecord.accessed_at` |
| `last_write_time` | `EntryRecord.modified_at` |
| `change_time` | `EntryRecord.modified_at` (the index moves it on rename, move, update and delete-marking) |
| `index_number` | derived from `EntryId` (first eight bytes of the UUID as `u64`); stable across renames, distinct across entries |
| `hard_links` | `0` — the crate documents this field as unimplemented in WinFsp |
| `ea_size` | `0` (`extended_attributes(false)`) |

Timestamps cross the boundary as FILETIME: 100 ns ticks since 1601-01-01, i.e.
`unix_seconds + 11_644_473_600` scaled by 10^7. Milliseconds and below are
truncated, and the conversion is one function, tested both ways.

### VolumeInfo mapping

`VolumeInfo` is two `u64` fields and a label; nothing asks the bucket for its
size and the adapter must not either.

- `total_size` and `free_size` come from the mount configuration (`volume_size`
  field, added with this wave), finite by default, with
  `free_size = total_size - bytes the index accounts for`, or
  `free_size = total_size` if that sum becomes too expensive to maintain.
  Either way it is documented as a claim, not a measurement.
- The label is the mount name, truncated to the crate's 32-character limit, and
  is set through the same call.
- `set_volume_label` on a writable mount fails: the label is configuration, not
  a file. `STATUS_ACCESS_DENIED` on a writable volume and
  `STATUS_MEDIA_WRITE_PROTECTED` on a read-only one keep the error honest.

### NTSTATUS mapping

One module, one exhaustive `match`, no wildcard arm that hides a future engine
error. Every mapping is a row here or it does not compile.

| Engine / namespace error | NTSTATUS |
| --- | --- |
| `IndexError::NotFound` on the last segment | `STATUS_OBJECT_NAME_NOT_FOUND` |
| `IndexError::NotFound` on an intermediate segment | `STATUS_OBJECT_PATH_NOT_FOUND` |
| `EntryNotFound`, `ParentNotFound` | `STATUS_OBJECT_NAME_NOT_FOUND` |
| `AlreadyExists`, `CaseCollision` | `STATUS_OBJECT_NAME_COLLISION` |
| `DirectoryNotEmpty` | `STATUS_DIRECTORY_NOT_EMPTY` |
| `NotDirectory` (used as a parent) | `STATUS_NOT_A_DIRECTORY` |
| `FsError::NotAFile` | `STATUS_FILE_IS_A_DIRECTORY` |
| `FsError::NotADirectory` | `STATUS_NOT_A_DIRECTORY` |
| `ValidationError::InvalidCharacter`, `ControlCharacter`, `TrailingCharacter`, `ReservedDeviceName`, `EmptySegment`, `DotSegment`, `ParentTraversal`, `AbsolutePath`, `SegmentTooLong`, `PathTooLong` | `STATUS_OBJECT_NAME_INVALID` |
| `MappingError::KeyTooLong`, `EmptyKey`, `InvalidServiceKey` | `STATUS_OBJECT_NAME_INVALID` |
| `MappingError::ReservedServicePath`, `KeyOutsidePrefix`, `NotManagedKey`, `ServiceKey` | `STATUS_ACCESS_DENIED` |
| `CyclicMove` | `STATUS_INVALID_PARAMETER` |
| `CannotModifyRoot` | `STATUS_ACCESS_DENIED` |
| `InvalidState` on a delete-pending entry | `STATUS_DELETE_PENDING` |
| `FsError::HandleClosed` | `STATUS_INVALID_HANDLE` |
| `FsError::NotWritable` | `STATUS_ACCESS_DENIED` |
| `FsError::WriteOverflow` | `STATUS_INVALID_PARAMETER` |
| `FsError::Conflict` | `STATUS_FILE_LOCK_CONFLICT` |
| `FsError::ConditionalWritesUnavailable` | `STATUS_MEDIA_WRITE_PROTECTED` |
| `FsError::Cancelled` | `STATUS_CANCELLED` |
| adapter deadline expired | `STATUS_IO_TIMEOUT` |
| `StorageError` that is not a precondition failure | `STATUS_UNEXPECTED_NETWORK_ERROR` |
| `StorageError` throttling | `STATUS_INSUFFICIENT_RESOURCES` |
| `CacheError` | `STATUS_IO_DEVICE_ERROR` |
| `FsError::Io`/`Staging` with `ErrorKind::StorageFull` | `STATUS_DISK_FULL` |
| `FsError::Io`/`Staging` anything else | `STATUS_IO_DEVICE_ERROR` |
| `FsError::Unsupported`, `InvalidConfig` | `STATUS_NOT_SUPPORTED` |

Status codes are taken from the `windows` crate constants, never typed as hex.
A hand-typed constant on an EOF read once produced a negative `os error` in the
research prototype; that failure mode is cheap to prevent and expensive to
debug.

### VolumeParams decisions

| Parameter | Value | Why |
| --- | --- | --- |
| `sector_size`, `sectors_per_allocation_unit` | 512 and 8 | 4 KiB allocation unit, aligned with the cache block granularity; keeps `allocation_size` meaningful |
| `max_component_length` | 255 | the namespace's own segment limit; declaring a larger number would advertise names we refuse |
| `volume_serial_number` | hash of (bucket, prefix) | stable across mounts, distinct across volumes; Explorer caches by it |
| `volume_creation_time` | root entry's `created_at` | a real value instead of a magic constant |
| `irp_capacity` | 256 | bounded admission; within the crate's 100–1000 range |
| `irp_timeout` | 600000 | the maximum the crate accepts; a synchronous callback can legitimately spend seconds in the store |
| `file_info_timeout` | 0 | the driver cannot be told to drop a file node's cached info from this crate, and a stale size outlives the write that changed it; a `stat` therefore always asks the volume (a local index read) |
| `dir_info_timeout` | 0 | listings are never cached: a stale listing hides a delete |
| `volume_info_timeout`, `security_timeout` | large | both are static per mount |
| WinFsp cache manager (`u32::MAX`) | never | it exists to hide latency our staging already handles; leaving it off keeps the crash story simple |
| `post_cleanup_when_modified_only` | true | fewer cleanups; nothing to do on unmodified closes |
| `flush_and_purge_on_cleanup` | true | close the file as soon as the application is done, so commits and deletes land promptly |
| `post_disposition_only_when_necessary` | true | no cleanup storm during enumeration-heavy workloads |
| `case_sensitive_search` | true for native mounts, false for managed | matches the namespace policy in `docs/architecture/namespace.md`; the index enforces it either way |
| `case_preserved_names`, `unicode_on_disk` | true | names are stored as typed |
| `persistent_acls` | true | we serve one static descriptor and mean it |
| `pass_query_directory_pattern` | false | WinFsp filters by pattern itself; no second, subtly different matcher in our code |
| `pass_query_directory_filename` | true | single-name lookups then cost one index read instead of a full page walk |
| `directory_marker_as_next_offset` | false | the marker stays "last name returned", which survives renames better than a numeric offset |
| `read_only_volume` | false by default | write refusal comes from `ConditionalWritesUnavailable`, which is per operation and explains itself |
| `supports_posix_unlink_rename` | false | classic Windows delete-pending semantics, which is what the index models |
| `reparse_points`, `named_streams`, `extended_attributes`, `device_control`, `wsl_features` | false | not implemented; declaring them would invite calls we must then refuse |
| `fsext_control_code` | 0 | mandatory for a user-mode filesystem |
| `filesystem_name` | a constant | what `fsutil` and the registry show |

## Threads and cancellation

### Two paths, and the line between them

Only `read`, `write` and `read_directory` can be asynchronous. Everything else is
a synchronous callback running on a WinFsp dispatcher thread, and a dispatcher
thread that blocks for the duration of an S3 request is the price of that
contract.

So:

- the async path returns `STATUS_PENDING` immediately, the future runs on the
  adapter's own Tokio runtime, and the framework completes the IRP when the
  future resolves;
- the synchronous path parks the dispatcher thread on a reply channel while the
  work runs on the same runtime. This is event-driven waiting, not polling:
  nothing spins, and an idle volume costs zero CPU (confirmed on the live mount:
  CPU delta 0 over 3 s, with the driver blocking on `FSP_FSCTL_TRANSACT`).

The dispatcher thread count is explicit (`start_with_threads(n)`), never the
crate default: the default was not isolated in the research work, and an
unexplained 23-thread process in idle is not a number to ship blind.

### The bridge

Shape:

- a bounded `mpsc` queue of requests, capacity fixed at configuration time;
- one receiver task that takes a request and `tokio::spawn`s the work, so a slow
  request never blocks the queue behind it;
- a reply channel per request whose receiver is the dispatcher thread;
- a shutdown signal that closes the queue and trips the engine's cancellation
  token.

Three rules that keep this from deadlocking:

1. **No `block_on` anywhere.** The bridge is channels or nothing. The research
   documents show no reference implementation using `block_on` from a dispatcher
   thread and the crate's own documentation warns that running a task on the
   dispatching thread "may cause deadlocks".
2. **Never send a request from inside the runtime.** The synchronous side is
   only ever entered from a WinFsp callback. A task that blocks on a reply would
   occupy a runtime worker while waiting for work that needs a runtime worker —
   the classic self-starvation. In practice: the receive loop only ever calls
   the engine, never the bridge.
3. **Every hop carries a deadline.** The dispatcher thread waits with a timeout
   (a `std` channel with `recv_timeout`, not a Tokio `oneshot` with an
   untimed `blocking_recv`). On expiry the callback returns
   `STATUS_IO_TIMEOUT`; the task is left to finish and its reply is dropped.
   That is safe precisely because the synchronous callbacks own no kernel
   buffer beyond the call; the buffer-owning operations are the async ones,
   whose `IrpCompletion` already guarantees a single completion.

Deadline values are per operation class, from configuration, with a floor that
covers a legitimate multipart commit: metadata ops get the short budget, commit
and delete the long one. What must not happen is an unbounded wait — the
framework's shutdown drains in-flight tasks through a `Condvar` barrier, so one
immortal operation hangs `unmount` forever.

### Concurrency budget

- WinFsp's queue (`irp_capacity`) bounds what the driver may hand us;
- the adapter's own semaphore bounds how many operations may touch the store at
  once, sized from the global `max_concurrent_requests` configuration;
- the runtime's worker count is fixed and explicit.

There is no `tokio::spawn` per request without a permit. Backpressure is
returned to the caller as a status, never absorbed as memory growth.

One honest caveat: the engine calls SQLite synchronously inside async functions,
so a slow index operation occupies a runtime worker for its duration. The worker
count is therefore not "one" and not "number of cores at the moment": it is a
small fixed number with the semaphore in front of it, and a saturated runtime
turns into `STATUS_IO_TIMEOUT` at the deadline instead of an invisible hang.

### Cancellation, and what happens on close

- The engine's cancellation token is per mount and permanent: once cancelled it
  cannot be un-cancelled, so it is tripped only by shutdown or
  `dispatcher_stopped`, and a remount builds a new engine.
- `close(context)` cannot await and returns nothing. Dropping an engine
  `FileHandle` without calling close leaves staged bytes uncommitted and logs a
  warning, so the adapter must not do it: `close` hands the handle to the
  runtime, which calls `handle.close()` and ignores the result beyond a trace
  line. The `FileContext` holds the single owner of the handle so the release
  always reaches the engine exactly once. Two things happen on that close, and
  only for the handles that may do them: the close of the **last writer**
  publishes what it staged (even if readers still hold the file), and the close
  of the **last handle overall** finishes a delete that was already marked
  (`set_delete`). A read-only close commits nothing — it has no bytes of its own
  to publish — so a reader can never be handed the commit's conflict.
- `flush(context, file_info)` is the last chance to report a failure, and it is
  the durability point: it commits through the engine and maps a conflict to a
  status the application can see. A flush on a read-only handle has nothing to
  commit and succeeds. A commit that fails during `close` has no return channel;
  the staged bytes survive, the journal stays open, and `s3drive status` is
  where the user learns about it.
- Cancelling a kernel-side pending read (handle closed while the read hangs) has
  no trait hook and is unverified (B6). What we do instead: each handle owns a
  child token, `cleanup`/`close` trips it, and read futures select on it. Writes
  do not: an engine write is a multi-step local sequence (localise block, write,
  sync, register dirty ranges) and dropping it mid-flight could leave a dirty
  block whose bytes the application was told did not land. Writes therefore run
  to their deadline and report the result, even if the handle is gone.

## Windows semantics: given, and owed

| Behaviour | Who implements it | Status |
| --- | --- | --- |
| Share modes (`FILE_SHARE_READ/WRITE/DELETE`) | WinFsp FSD | proven on a live mount: a second open with `FileShare.None` fails with "used by another process"; the trait never sees the share mask, so we cannot and must not enforce it |
| Oplocks, byte-range locks | WinFsp | no trait hook; enforcement unverified, nothing for the adapter to do |
| 8.3 short names, sparse, compressed, encrypted, quotas, change journal, defrag | nobody | WinFsp does not support them; refusals come from the driver |
| Name parsing, separators, `..`, device names, length limits | adapter, via the namespace crate | `validate_segment`/`LogicalPath` already own the rules; the adapter only converts `U16CStr` and maps the typed errors |
| Case-insensitive lookup | declaration plus index policy | `case_sensitive_search` per mount mode; the index rejects case collisions, `set_normalized_name` tells the kernel the canonical spelling |
| Delete-pending | adapter plus engine | `set_delete` marks, `cleanup` with the delete flag finishes; the engine decides whether to purge now or at last close, because it is the only layer that knows the handle count |
| `FILE_DELETE_ON_CLOSE` | adapter | the flag arrives in `create_options`/`granted_access`, not as a `set_delete` call; the adapter records it and converts it to a delete at cleanup |
| Rename | adapter | managed mounts: an index move by id, no object copies, atomic; native mounts: refused in this wave (`STATUS_NOT_SUPPORTED`, documented) |
| Timestamps | adapter plus engine | read from the entry; a change is stored through a new engine call — the index today has no way to set times |
| Attributes | adapter | derived (directory/archive, plus read-only from mount configuration); a request to change them is refused rather than silently dropped |
| Security descriptors | adapter | one static descriptor for the whole volume, returned by name and by handle; ACL writes refused |
| Volume info and label | adapter | configuration, not a bucket query |
| Memory-mapped I/O | WinFsp | works if read/write/write-back are correct; no extra code, but it is a test case |
| Directory change notifications | nobody in this wave | the crate's only periodic mechanism is a threadpool timer, and an idle volume must stay at zero CPU; Explorer lags until it refreshes (B7) |
| POSIX unlink/rename | disabled | classic Windows semantics instead, matching the index |

## Ordering and dependencies

```
S (engine seam)  ──> B6 delete-pending, B7 size/time, B8 rename
A1 skeleton ──┬──> A2 volume, A3 mount, A4 ntstatus
              ├──> B1 names, B2 fileinfo, B3 open/create, B4 listing, B5 security
              └──> C1 bridge, C2 io, C3 flush/close, C4 admission
B4 + C2 ──> A5 live mount harness ──> B9/C5 compatibility cases
```

- A1 (skeleton) blocks both other streams: it creates the files they fill.
- S blocks only the three B tasks that need new engine calls; B1–B5 need nothing
  from S and start immediately.
- A3 (mount) needs C1's handle type, which the skeleton already declares; A3
  can develop against a bridge that answers only an empty directory.
- A5 (live harness) needs a listing and a read; it is the first integration
  proof and should land early rather than at the end.

Suggested atomic tasks, each one commit:

| # | Task | Files | Commit subject |
| --- | --- | --- | --- |
| S1 | mark and finish a delete | `s3drive-fs/src/{engine,delete,error}.rs` | `feat(fs): expose delete mark and finish` |
| S2 | set file times | `s3drive-fs/src/{engine,error}.rs`, metadata store call | `feat(fs): let the engine set file times` |
| S3 | index-only rename | `s3drive-fs/src/{rename,engine}.rs` | `feat(fs): add indexed rename and move` |
| S4 | store timeout | `s3drive-fs/src/{engine,io,commit}.rs` | `feat(fs): bound store calls with a timeout` |
| A1 | skeleton | `crates/s3drive-winfsp/**`, root `Cargo.toml` | `feat(winfsp): scaffold the adapter crate` |
| A2 | NTSTATUS table + tests | `src/ntstatus.rs` | `feat(winfsp): map errors to ntstatus` |
| A3 | volume params and info | `src/volume.rs` | `feat(winfsp): derive volume params from config` |
| A4 | host lifecycle | `src/mount.rs` | `feat(winfsp): mount and unmount the host` |
| A5 | live harness and smoke test | `tests/compatibility/{harness,mount}.rs` | `test(winfsp): live mount smoke test` |
| B1 | name translation | `src/names.rs` | `feat(winfsp): translate winfsp names to paths` |
| B2 | file info | `src/fileinfo.rs` | `feat(winfsp): map entries to file info` |
| B3 | open and create | `src/security.rs`, `src/dir.rs` helpers + forwarders | `feat(winfsp): serve open and create` |
| B4 | listings | `src/dir.rs` | `feat(winfsp): serve directory listings` |
| B5 | security descriptor | `src/security.rs` | `feat(winfsp): serve a static security descriptor` |
| B6 | delete-pending | `src/disposition.rs` | `feat(winfsp): honour set-delete and cleanup` |
| B7 | size and times | `src/disposition.rs`, `src/fileinfo.rs` | `feat(winfsp): apply size and time changes` |
| B8 | rename | `src/rename.rs` | `feat(winfsp): rename within the managed tree` |
| C1 | bridge | `src/bridge.rs` | `feat(winfsp): bridge sync calls to the runtime` |
| C2 | read and write | `src/io.rs` | `feat(winfsp): serve read and write asynchronously` |
| C3 | flush and close | `src/io.rs`, `src/bridge.rs` | `feat(winfsp): flush on cleanup and close` |
| C4 | admission control | `src/admission.rs` | `feat(winfsp): cap concurrent store operations` |
| C5 | bridge tests | `tests/compatibility/io.rs` | `test(winfsp): bridge deadline and shutdown` |

A note on B3 and B7: both add bodies to forwarding targets. To keep `context.rs`
untouched after A1, the skeleton gives every trait method its own inherent
target in a module the owning stream controls — `semantics::open`, not
`semantics::dispatch`. Then adding a body never edits the shared file.

## Test strategy

### Without mounting

These run on a Windows runner with no WinFsp runtime installed, because they
never call into the DLL:

- **NTSTATUS mapping**: every `FsError` and `IndexError` variant to its status,
  exhaustively. A new variant breaks the build, not production.
- **Name translation**: `U16CStr` with leading separators, `/` and `\` mixed,
  the empty root, trailing separators, `..`, and every validation error round
  trip. Pure functions, no I/O.
- **FileInfo**: entry to `FileInfo` for file, directory, delete-pending entry and
  a file with pending staged size; allocation rounding at 0, 1, 4095, 4096 and
  4097 bytes; FILETIME conversion both directions, including pre-1970 and
  post-2038 values.
- **VolumeInfo**: size policy for each configuration shape; label truncation at
  32 characters.
- **Directory buffer**: a fake listing driven through the real
  `DirInfo`/`append_to_buffer` path with a deliberately small buffer, checking
  that the marker resumes exactly after the last returned name, that `.`/`..`
  appear for non-root and not for root, and that iteration over N entries with a
  one-entry buffer terminates.
- **Bridge**: with a `current_thread` runtime in the test, a request that
  completes, one that exceeds its deadline (the caller gets the timeout status;
  the task still finishes), and shutdown with a request in flight (the caller
  gets the shutdown status, nothing hangs).
- **Error paths of the async vtable**: an adapter that returns an error from
  `read_async` completes the IRP once with that status.

### Only on a live mount

Requires WinFsp 2.2 installed and a free drive letter. Driven entirely through
`std::fs` and `Command`, never through our own API, so the test cannot agree
with a broken adapter by construction:

1. mount a temporary volume on a free drive, list an empty root, unmount;
2. create/read/write/append a file; read at non-zero offsets; write past EOF and
   read back the zero gap;
3. truncate shorter and longer, including inside a block boundary;
4. rename inside a directory, move across directories, rename onto an existing
   name with and without replace;
5. delete a file that is open: the open handle keeps reading, a second open gets
   a delete-pending refusal, the delete completes when the last handle closes;
6. delete an empty directory, refuse a non-empty one, then empty and retry;
7. share modes: two opens with incompatible sharing, second fails with the
   driver's error;
8. volume info: reported size and label match configuration;
9. times and attributes: set a write time and read it back; a refused attribute
   change surfaces as an error rather than being swallowed;
10. a listing larger than one buffer (a few thousand entries), enumerated twice,
    sorted, no duplicates, no gaps;
11. a file larger than the multipart threshold commits and reads back
    byte-identical;
12. write, close, reopen through a fresh handle and read — the commit landed;
13. `cleanup` of a read-only-volume mount refuses writes and creates;
14. unmount while a read is in flight completes (or times out) within the
    deadline instead of hanging;
15. kill the process while mounted: the drive letter disappears.

Flake control:

- one drive letter per test, chosen from the free set at test start, never a
  fixed `Z:`;
- one temporary staging directory per test, unique names for every fixture, so
  parallel tests cannot see each other;
- live tests run with `--test-threads=1` in CI, because drive letters are a
  process-global resource;
- no `sleep`-then-assert: waits are bounded polls on an observable state
  (file gone, listing changed) with a deadline and a message that says what was
  expected;
- no assertion on Explorer or on timings; latency budgets are measured in a
  separate, non-gating benchmark;
- every live test asserts the error *kind* it expects, since NTSTATUS to Win32
  translation is the driver's job and the exact message is localized.

CI: the recipe in `spikes/winfsp-bridge/ci/winfsp-spike.yml` is the proven
shape — MSVC target, MSVC dev shell for the linker and SDK, LLVM for bindgen,
WinFsp 2.2 from the package manager for the live jobs, unit tests in a job that
does not install the runtime. gnu targets build but load the DLL at process
start and are not a production path.

## Risks

| # | Risk | Why it bites | Mitigation |
| --- | --- | --- | --- |
| R1 | Version skew: crate built against 2.1 headers, runtime 2.2 | mounting on 2.2 is proven; the `system`-feature build against 2.2 headers is not, and the runtime-only MSI ships no headers | ship the default bundled build, pin the runtime to 2.2 in packaging and CI, treat any mismatch as a release blocker, keep the fallbacks below ready |
| R2 | Synchronous callbacks are the throughput ceiling | every metadata op parks a dispatcher thread for an S3 round trip; a throttled provider plus a small pool turns into an application-wide stall | explicit thread count, explicit `irp_capacity`, mandatory per-operation deadline, a semaphore in front of the store, and a latency measurement on the live harness before the wave is called done |
| R3 | No per-operation deadline in the engine | the engine owns one mount-wide token; dropping a write future mid-flight can leave a dirty block whose bytes the caller was told did not land | S4 adds an engine-side store timeout that cancels at a safe point inside the store call; the adapter deadlines are a backstop, not the mechanism |
| R4 | Delete-pending, times and rename are not in the engine | the adapter cannot implement Windows semantics that the layer below does not expose, and faking them in a hash map loses them on restart | S1–S3 land first; B6–B8 are blocked on them rather than reimplementing index logic next to the engine |
| R5 | A panic or an unknown `io::ErrorKind` becomes an application-visible failure | `STATUS_NONCONTINUABLE_EXCEPTION` on panic, and `FspError::IO` panics on kinds the crate does not know | no `unwrap`/`expect` on any callback path (workspace lints already warn), one exhaustive mapping function, and a debug-build assertion that every callback returns a status instead of unwinding |
| R6 | The crate is LGPL-3.0-only, the runtime GPLv3 with a FLOSS exception | binary distribution obligations attach the moment a build ships | already recorded in the README; the acceptance decision is the lead's, and it is a prerequisite for the packaging wave, not for the code |

## Alternatives if 2.1 against 2.2 fails in production

Ordered by cost, cheapest first:

1. **Pin the runtime to 2.1 in distribution.** The crate matches its headers by
   construction. No code change; the cost is shipping and installing an older
   WinFsp, and contradicting the 2.2 requirement in the README. This is the
   fallback that buys time while anything else is investigated.
2. **Build with the `system` feature against 2.2 headers.** Removes the skew
   entirely, but requires the Developer install option in packaging and CI, and
   makes the currently unverified half of B1 mandatory. The research work could
   not test it because the runtime MSI installs no headers; the CI recipe can,
   because the developer install is a documented MSI option.
3. **Wait for a crate release suffixed `+winfsp-2.2`,** or vendor a patched
   `winfsp-sys` build. Acceptable only as a short-lived bridge: it puts an
   unpublishable fork on the critical path.
4. **Switch wrappers.** `winfsp_wrs` exists (MIT, independent) but its API was
   never verified in this project, and the async trait plus the bridge design
   would be redone from zero. Last resort, not a plan.
5. **Own FFI over `winfsp-sys`.** Rejected in the research: the safe API already
   covers every operation a single volume needs, and a hand-written binding is a
   new class of bug for no capability.
