# S3Drive

S3Drive is an S3-backed virtual filesystem for Windows, written in Rust.
It presents one bucket of objects as a local drive letter: files are
written through a local staging area and committed to S3 as single
conditional puts or multipart uploads, then read back with ranged
requests through a two-layer cache.

**Status: in development.** The storage core is built and tested — the
S3 provider, the SQLite metadata index, the block cache and the
Windows-safe namespace layer — together with a file engine (staging,
conditional commits, crash recovery), a consistency layer and a CLI
whose config, cache, status, doctor and service commands work. The
WinFsp adapter exists in skeleton form; filling in the callback
semantics is the current work, and `s3drive mount` reports a dedicated
"engine not linked" status until it is done. Nothing mounts today; see
the [roadmap](#roadmap) for the planned order.

## Features (design targets)

The features below describe where the project is going. Items marked
*landed* have working, tested crates in this repository; the rest are
design goals from the architecture docs.

- One bucket mounted as a Windows drive via WinFsp 2.2 *(adapter in
  progress)*
- Write path through local staging: files below the multipart threshold
  commit as one conditional `PutObject`, larger files as multipart
  uploads with a bounded byte budget and bounded concurrency *(landed)*
- Optimistic concurrency: conditional writes (`If-Match` /
  `If-None-Match`) so one client never silently overwrites another
  client's newer version — conflicts are surfaced, not hidden *(landed)*
- Crash recovery: a persistent transaction journal and a recovery pass
  that finishes, resumes or rolls back whatever a crash left open;
  conflict copies are taken before any resolution decision *(landed)*
- Local index and cache on SQLite in WAL mode with ordered migrations
  *(landed)*
- Two-layer cache: in-memory byte-weighed L1, disk-backed L2 with
  BLAKE3 integrity verification; dirty staged data is never evicted
  *(landed)*
- Two namespace modes: **native** (1:1 key-to-path mapping for
  transparent compatibility with existing buckets and other S3 tools)
  and **managed** (index-authoritative layout that makes renames cheap
  and empty directories possible) *(landed)*
- Windows-honest namespace: reserved device names, trailing dots and
  spaces, case rules and path limits are validated explicitly — names
  are never silently renamed or truncated *(landed)*
- A single multi-call `s3drive.exe`: CLI subcommands, the Windows
  service entry point and the installer wizard are one binary *(CLI
  and service landed; installer planned)*
- Config file (`TOML`), `S3DRIVE_*` environment overrides and CLI
  flags, layered in that order; credentials never live in the config
  file — they come from the OS credential store or DPAPI-sealed blobs
  *(landed)*
- Quiet by design: one retry budget per operation, a bounded
  concurrency semaphore, debounced background scans instead of
  continuous polling, one shared HTTP client per endpoint *(landed in
  the core; enforced end-to-end once the adapter completes)*

## How it works

S3Drive runs a Tokio-based engine between WinFsp and an S3 endpoint.
WinFsp delivers Windows filesystem calls; the engine translates them
into object operations against one bucket:

- **Reads** resolve to ranged `GetObject` requests, served first from
  the in-memory cache, then the disk cache, then the bucket.
- **Writes** go to a staging file first. On commit, the file is pushed
  as a single conditional put or as a multipart upload, with the local
  revision recorded in the SQLite index.
- **Metadata** lives in the local index; the bucket holds file data and
  (in managed mode) directory index records. Deletes follow Windows'
  two-phase model, which maps directly onto WinFsp's
  `set_delete`/`cleanup` pair.

Detailed design lives in the documentation
([full index](docs/README.md)):

- [Workspace and crate layout](docs/architecture/workspace.md) — what
  each crate owns and the dependency direction
- [Namespace model](docs/architecture/namespace.md) — path-to-key
  mapping, case policy, managed vs native mode
- [WinFsp adapter design](docs/architecture/winfsp-adapter.md) —
  callbacks, NTSTATUS mapping, threads and cancellation
- [WinFsp bridge spike](docs/research/winfsp-spike.md) — the live-mount
  experiment that validated the bridge design
- [S3 provider research](docs/research/s3-provider.md) — conditional
  writes, multipart limits and provider differences

## License

S3Drive is licensed under the [GNU Affero General Public License
v3.0](LICENSE) (AGPL-3.0-only).

In practical terms: if you modify S3Drive and distribute the modified
version — or run a modified version as a network service — you must make
the source of your modifications available to the recipients or users
under the same license. Modifications you keep private and never
convey or serve over a network carry no sharing obligation. This is not
legal advice; the license text itself is the binding document.

One dependency affects binary distribution: S3Drive links against
[WinFsp](https://winfsp.dev/), which is GPLv3 with a FLOSS exception,
via the `winfsp` bindings crate, which is LGPL-3.0-only. AGPL-3.0 is
compatible with both terms, and distributing S3Drive binaries requires
complying with the LGPL for that dependency (in practice: allowing
users to relink against their own WinFsp build). Read the actual
license texts of all components before redistributing.

## Requirements

- Windows 10 or Windows 11 (x86_64)
- [WinFsp](https://winfsp.dev/) 2.2 — the runtime that provides the
  filesystem driver; S3Drive installs as a user-mode component on top
  of it

## Installation

Distributed as a single executable from
[GitHub Releases](https://github.com/bejiihiu/S3Drive/releases). The
release ships one `s3drive.exe`; an interactive wizard handles
installation, service registration and updates, and the binary
self-updates from releases.

No release has been published yet — this section describes the planned
distribution. Until the first release, see [Contributing](CONTRIBUTING.md)
for building from source.

## Quick start

```
s3drive config validate   # check the configuration document
s3drive doctor            # pre-flight: config, drive letters, endpoints
s3drive status            # config, service and cache on one screen
s3drive cache inspect     # what the disk cache holds right now
s3drive service install   # register the Windows service
```

These commands exist and are tested. The mount commands themselves —
`s3drive mount`, `s3drive unmount` — parse and validate their
arguments today but report "engine not linked" until the WinFsp
adapter is complete; `s3drive install` (the interactive wizard) is
still ahead. The exact flags are documented in
[docs/cli.md](docs/cli.md), and the configuration file format with an
annotated example lives in
[docs/architecture/workspace.md](docs/architecture/workspace.md#configuration-shape).

## Roadmap

1. **Core crates** (done): value types and contracts, the `ObjectStore`
   trait, retry policy, configuration, telemetry, the namespace index,
   the S3 provider adapter, the SQLite metadata index and journal,
   the two-layer cache, and the consistency layer (crash recovery,
   conflict resolution, orphan sweeps).
2. **Filesystem engine and WinFsp adapter** (in progress): the file
   engine with staging and conditional commits is built and tested; the
   WinFsp adapter exists as a skeleton with the NTSTATUS mapping and
   volume parameters done and the callback semantics being filled in.
   The bridge design is validated by a working spike.
3. **Application layer** (scaffolding): the CLI is real for config,
   cache, status, doctor and service commands; `mount`/`unmount` parse
   and validate everything and then report a distinct "engine not
   linked" exit code until the adapter is complete. The Windows service
   installs, starts and stops through the SCM.
4. **Installer and distribution**: the interactive wizard, service
   registration, self-update from GitHub Releases.
5. **Later**: chunk-based storage and multi-bucket federation are
   deliberately out of scope until the core ships.

## Contributing

Issues, bug reports and pull requests are welcome — see
[CONTRIBUTING.md](CONTRIBUTING.md) for how to build the workspace, what
CI expects (rustfmt, clippy, tests) and the commit style. Security
reports go through [SECURITY.md](SECURITY.md), never through public
issues.

