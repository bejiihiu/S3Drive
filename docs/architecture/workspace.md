# Workspace architecture

Cargo workspace for the core system: one bucket of file objects mounted as
a Windows drive, written through local staging, read back with ranged
requests. Chunk-based and multi-bucket federation layers are out of scope
for this architecture and get their own design if they are ever revived;
nothing here is shaped for them.

## Crates in this wave

| Crate | Responsibility | May depend on |
| --- | --- | --- |
| `s3drive-core` | Validated value types: `ObjectKey`, `FileId`, `Revision`/`Etag`, byte ranges, conditional reads/writes, checksums, multipart part types, object metadata and listing outcomes | `serde`, `thiserror`, `uuid` |
| `s3drive-utils` | The two utilities more than one crate needs: human byte-size parsing and the single centralized retry policy (exponential backoff, equal jitter, cap, cancellation-aware) | `tokio`, `tokio-util`, `rand`, `thiserror` |
| `s3drive-storage` | The `ObjectStore` trait and its request/outcome types: ranged get, conditional put, head, list page, delete, copy, and the multipart lifecycle (create / upload-part / complete / abort / list-parts). Every call carries a `CancellationToken`; byte-range, `if_match`/`if_none_match` and expected-checksum verification are expressed in the request types. No provider SDK types appear here | `s3drive-core`, `bytes`, `tokio-util`, `thiserror` |
| `s3drive-config` | TOML configuration: `[global]`, `[cache]`, `[mounts.<name>]` with `multipart` and `retry` sub-sections, validation, and `S3DRIVE_*` environment overrides. Secrets are never in the file by design | `s3drive-utils`, `serde`, `toml`, `thiserror` |
| `s3drive-telemetry` | One-shot `tracing` initialization at process start: synchronous `fmt` subscriber with an `EnvFilter` directive and optional JSON lines. The `non_blocking` writer is deliberately not used (background thread + unbounded queue versus zero idle cost) | `tracing-subscriber`, `thiserror` |

Dependency direction is strictly one-way, innermost first:
`core` <- `storage`, `utils` <- `config`, `telemetry` standalone. Nothing
depends on a provider SDK. When the S3 adapter lands it will be the only
crate that does, and it will implement `s3drive-storage::ObjectStore`
against `s3drive-core` types.

Conventions enforced across the workspace:

- Errors are `thiserror` enums in library crates; `anyhow` is reserved for
  the application boundary (the future binary's `main`). No `unwrap` or
  `expect` on production paths.
- No background threads, timers or polling loops in library crates. Work
  happens on caller tasks; retry sleeps sit on the tokio timer driver.
  Background scans (later waves) are debounced and pause between pages,
  never a tight loop.
- One retry budget per logical operation, owned by `s3drive-utils`.
  Provider SDK retry configuration underneath the adapter must be disabled
  so attempts cannot multiply across layers.
- Clippy runs with `-D warnings` (see `workspace.lints`); `unsafe_code` is
  warned in the workspace lints and therefore denied under that command.
- No god files or god modules: a module past roughly 500-600 lines is split by
  responsibility (types, I/O, policy, errors each get their own file), and a
  crate that grows a second responsibility becomes two crates.
- Each crate owns its internals. The public surface is the minimum neighbours
  need — contract traits, boundary types, error enums. Everything else is
  private or `pub(crate)`. Rewriting internals must not force a single edit in
  any other crate; if it does, the boundary is drawn wrong, and the fix is the
  boundary, not the neighbour.
- Neighbour types do not leak: an API exposes foreign types only when they are
  part of a declared contract (`s3drive-core`, `s3drive-storage`), never as a
  side effect of an implementation detail.

## Future crates (planned, not yet created)

These crates do not exist yet and are not stubbed. The list is the planned
shape so dependency direction stays obvious when they arrive:

| Crate (planned) | Responsibility |
| --- | --- |
| `s3drive-provider-s3` | The only crate allowed to depend on `aws-sdk-s3`; implements `ObjectStore`, classifies provider error codes (412/409 arrive untyped and must be mapped by code), disables SDK-internal retries, probes endpoint capabilities |
| `s3drive-metadata` | SQLite (WAL) local index via `rusqlite`, ordered migrations gated by `PRAGMA user_version`; content is never stored as BLOBs |
| `s3drive-journal` | Persistent transaction journal for staged writes (operation id, key, base revision, state machine) and crash recovery |
| `s3drive-namespace` | Windows path <-> object key mapping, native and managed modes, empty directories, case rules |
| `s3drive-cache` | L1 in-memory cache (byte-weighed, capped by config) and L2 disk cache backed by the metadata index; dirty staged data is never evicted |
| `s3drive-io` | Read/write engine: ranged reads with coalescing, staging-file writes, multipart controller with a bounded byte budget |
| `s3drive-consistency` | Revision checks, conflict surfacing (staging is kept, remote is never silently overwritten) |
| `s3drive-filesystem` | Filesystem model independent of any mount mechanism; must build and test without WinFsp |
| `s3drive-winfsp` | WinFsp adapter bridging dispatcher callbacks to `s3drive-filesystem`; the only crate depending on the `winfsp` bindings |
| `s3drive-service` | Windows service lifecycle on top of the filesystem host; SCM stop events map onto the root `CancellationToken` |
| `s3drive-cli` | Command surface (`mount`, `status`, `doctor`, cache inspect/clear, ...) shared by the binary's subcommands |

## Binary layout: one multi-call executable

Distribution is a single executable, `s3drive.exe`, shipped via GitHub
Releases. It is a multi-call binary: it behaves differently depending on
how it was invoked.

- **Subcommands** (the normal path): `s3drive install` (interactive wizard
  and unattended reconfigure/repair/uninstall), `s3drive mount`,
  `s3drive unmount`, `s3drive status`, `s3drive doctor`, completion
  generation, and the service entry point used by the Windows Service
  Control Manager.
- **`argv[0]` dispatch**: copies/links named `s3drive-service.exe`,
  `s3drive-installer.exe` or `s3drive-mount.exe` next to the main binary
  skip argument parsing and enter that role directly. This is what the
  installer registers with SCM: the service binary path points at
  `s3drive-service.exe`, which is the same file.

The planned `apps/` layout keeps the binary package separate from library
crates:

```
apps/
  s3drive/            # the single binary crate (package + [[bin]])
    src/
      main.rs         # argv0 dispatch, then clap subcommand routing
      installer.rs    # wizard / unattended install, repair, uninstall
      service.rs      # SCM entry, delegates to s3drive-service
      mount.rs        # foreground mount (debugging, fallback to logon task)
      cli.rs          # user commands, delegates to s3drive-cli
tests/
  compatibility/      # Win32 behaviour suite against a mounted volume
  providers/          # conformance probes per endpoint profile
packaging/
  windows/            # installer assets, service registration scripts
```

No binary crates exist yet; `apps/` appears together with the first real
binary wave so there is never an empty placeholder package to maintain.

## Configuration shape

The file this workspace parses (see `s3drive-config` tests for the full
example):

```toml
[global]
log_level = "info"
max_concurrent_requests = 64

[cache]
directory = "C:/ProgramData/S3Drive/cache"
max_size = "100GB"
metadata_cache_ttl_secs = 60

[mounts.production]
endpoint = "https://s3.example.com"
region = "auto"
bucket = "my-projects"
prefix = "workspace"
drive_letter = "S:"
namespace = "managed"
consistency = "optimistic"
cache_mode = "standard"

[mounts.production.multipart]
part_size = "32MiB"
max_concurrency = 8

[mounts.production.retry]
max_attempts = 5
initial_backoff_ms = 250
max_backoff_ms = 30000
```

Layering: built-in defaults, then the TOML file, then `S3DRIVE_*`
environment overrides, then CLI flags at the application layer. Credentials
are never read from this file; they come from the OS credential store
(session processes) or DPAPI-sealed blobs (the service account) at
startup.
