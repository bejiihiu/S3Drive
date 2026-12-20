# S3Drive

S3Drive is an S3-backed virtual filesystem for Windows, written in Rust.
It presents one bucket of objects as a local drive letter: files are
written through a local staging area and committed to S3 as single
conditional puts or multipart uploads, then read back with ranged
requests through a two-layer cache.

**Status: in development.** The storage core exists and is tested — the
S3 provider, the SQLite metadata index, the block cache and the
Windows-safe namespace layer are all in the workspace — but the
filesystem engine and the WinFsp adapter that would actually mount a
drive are still being built. Nothing mounts today; the first usable
build is expected when the adapter wave lands. See the
[roadmap](#roadmap) for the planned order.

## Features (design targets)

The features below describe where the project is going, not what works
today. Items marked *landed* have crates in this repository; the rest
are design goals from the architecture docs.

- One bucket mounted as a Windows drive via WinFsp 2.2 *(adapter in
  progress)*
- Write path through local staging: files below the multipart threshold
  commit as one `PutObject`, larger files as multipart uploads with a
  bounded byte budget and bounded concurrency
- Optimistic concurrency: conditional writes (`If-Match` /
  `If-None-Match`) so one client never silently overwrites another
  client's newer version — conflicts are surfaced, not hidden
- Local index and cache on SQLite in WAL mode, with a persistent
  journal for crash recovery *(journal crate planned)*
- Two-layer cache: in-memory byte-weighed L1, disk-backed L2; dirty
  staged data is never evicted
- Two namespace modes: **native** (1:1 key-to-path mapping for
  transparent compatibility with existing buckets and other S3 tools)
  and **managed** (index-authoritative layout that makes renames cheap
  and empty directories possible)
- Windows-honest namespace: reserved device names, trailing dots and
  spaces, case rules and path limits are validated explicitly — names
  are never silently renamed or truncated
- A single multi-call `s3drive.exe`: CLI subcommands, the Windows
  service entry point and the installer wizard are one binary
- Config file (`TOML`), `S3DRIVE_*` environment overrides and CLI
  flags, layered in that order; credentials never live in the config
  file — they come from the OS credential store or DPAPI-sealed blobs
- Quiet by design: one retry budget per operation, a bounded
  concurrency semaphore, debounced background scans instead of
  continuous polling, one shared HTTP client per endpoint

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

Detailed design lives in the documentation:

- [Workspace and crate layout](docs/architecture/workspace.md) — what
  each crate owns and the dependency direction
- [Namespace model](docs/architecture/namespace.md) — path-to-key
  mapping, case policy, managed vs native mode
- [WinFsp bridge research](docs/research/winfsp-spike.md) — how the
  adapter bridges dispatcher callbacks to Tokio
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
s3drive install     # interactive setup: bucket, drive letter, cache
s3drive mount       # bring a configured mount online
s3drive status      # what is mounted, what is pending
s3drive doctor      # environment and connectivity checks
```

The CLI is part of the binary wave and does not exist yet — these
commands are the planned surface. When they land,
[docs/getting-started.md](docs/getting-started.md) and
[docs/cli.md](docs/cli.md) will carry the real syntax and examples.

## Roadmap

1. **Core crates** (done): value types and contracts, the `ObjectStore`
   trait, retry policy, configuration, telemetry, the namespace index,
   the S3 provider adapter, the SQLite metadata index and journal, and
   the two-layer cache.
2. **Filesystem engine and WinFsp adapter** (in progress): the
   filesystem model, the read/write engine, the WinFsp bridge. The
   bridge design is validated by a working spike; the adapter builds on
   it.
3. **Application layer**: the single multi-call binary, the CLI, the
   Windows service lifecycle.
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

