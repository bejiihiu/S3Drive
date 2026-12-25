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
WinFsp adapter is complete enough to mount: a build with the
`winfsp-host` feature mounts a configured bucket as a drive letter, and
the mount lifecycle is exercised by live tests against a real volume.
A self-updater ships in the same binary. One `s3drive.exe` is the whole
product: the CLI, the service entry point, the setup wizard (`s3drive setup`)
and the updater (`s3drive update`), and no release has been published yet;
see the [roadmap](#roadmap) for the exact state.

## Features (design targets)

The features below describe where the project is going. Items marked
*landed* have working, tested crates in this repository; the rest are
design goals from the architecture docs.

- One bucket per drive letter via WinFsp 2.2, one process per mount:
  `s3drive mount <name>` in the foreground, or `s3drive mount --all` to bring
  every enabled mount up at once under one supervisor *(landed; needs the
  `winfsp-host` build feature and WinFsp 2.2 installed)*
- Write path through local staging: files at or below 8 MiB (the
  configurable threshold) commit as one conditional `PutObject` with a
  SHA-256 when the provider confirms checksums; larger files go up as a
  multipart upload whose parts run in parallel under the configured
  concurrency, with bounded memory *(landed)*
- Optimistic concurrency: conditional writes (`If-Match` /
  `If-None-Match`) so one client never silently overwrites another
  client's newer version — conflicts are surfaced, not hidden *(landed)*
- Crash recovery: a persistent transaction journal and a recovery pass
  that finishes, resumes or rolls back whatever a crash left open;
  conflict copies are taken before any resolution decision *(landed)*
- Local index and cache on SQLite in WAL mode with ordered migrations
  *(landed)*
- Two-layer cache: in-memory byte-weighed L1, disk-backed L2 with
  BLAKE3 integrity verification; blocks are 256 KiB by default
  (configurable, 64 KiB to 4 MiB) and a range is fetched from several
  blocks at once; dirty staged data is never evicted *(landed)*
- Two namespace modes: **native** (1:1 key-to-path mapping for
  transparent compatibility with existing buckets and other S3 tools)
  and **managed** (index-authoritative layout that makes renames cheap
  and empty directories possible) *(landed)*
- An existing bucket is indexed on demand: `s3drive namespace rebuild`
  (or `mount --rebuild-index`) walks the bucket and imports what the
  local index does not know yet, with the size, etag and time each object
  already has; a managed mount keeps a catalog of its tree in the bucket
  (`namespace restore` brings it back after a reinstall) *(landed)*
- Windows-honest namespace: reserved device names, trailing dots and
  spaces, case rules and path limits are validated explicitly — names
  are never silently renamed or truncated *(landed)*
- A single multi-call `s3drive.exe`: CLI subcommands, the Windows
  service entry point, the setup wizard and the updater are one binary,
  and a copy named `installer.exe` or `updater.exe` still enters its
  own role *(landed)*
- Config file (`TOML`), `S3DRIVE_*` environment overrides and CLI
  flags, layered in that order; credentials never live in the config
  file — they come from the OS credential store or DPAPI-sealed blobs
  *(landed)*
- Quiet by design: one retry budget per operation, a bounded
  concurrency semaphore, debounced background scans instead of
  continuous polling, one shared HTTP client per endpoint *(landed,
  including the mount path)*
- Self-update from GitHub Releases: check, verify, download, swap and
  roll back, as a separate `updater` binary *(landed; first live
  release run still ahead)*

## How it works

S3Drive runs a Tokio-based engine between WinFsp and an S3 endpoint.
WinFsp delivers Windows filesystem calls; the engine translates them
into object operations against one bucket:

- **Reads** resolve to ranged `GetObject` requests, served first from
  the in-memory cache, then the disk cache, then the bucket.
- **Writes** go to a staging file first. On commit, the file is pushed
  as a single conditional put or as a multipart upload, with the local
  revision recorded in the SQLite index.
- **Metadata** lives in the local index; the bucket holds the file data
  plus, in managed mode, a catalog of the tree
  (`<service prefix>/catalog/`) so a lost index can be rebuilt. Deletes
  follow Windows' two-phase model, which maps directly onto WinFsp's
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
self-updates from releases. Setup's default autostart is the logon task,
which is what puts the drive back when you sign in; the service mode
registers the SCM entry but mounts nothing yet, and the wizard says so
when you pick it.

No release has been published yet — this section describes the planned
distribution. Until the first release, see [Contributing](CONTRIBUTING.md)
for building from source.

## Quick start

```
s3drive setup             # wizard: bucket, letter, autostart, keys, endpoint check
s3drive probe --mount default --write   # measure the endpoint, record the profile
s3drive config validate   # check the configuration document
s3drive doctor            # pre-flight: config, drive letters, profile, endpoints
s3drive status            # config, service and cache on one screen
s3drive cache inspect     # what the disk cache holds right now
s3drive service install   # register the Windows service
s3drive service autostart status   # is the logon task in the scheduler?
```

The wizard measures the endpoint before it writes the configuration, so a
fresh install can save: `[mounts.<name>.capabilities]` is a measurement,
not an empty table. The wizard measures the read side only, so a fresh
install saves files up to 8 MiB and refuses larger ones until you run
`s3drive probe --mount <name> --write`, which also proves multipart,
conditional complete and checksums. If you configure the document by hand,
the same command fills the table in; until it does, the volume mounts
read-only and `s3drive doctor` says so.

These commands exist and are tested. The mount commands work too, in a
build compiled with `--features winfsp-host` (and WinFsp 2.2
installed): `s3drive mount` runs a volume in the foreground until
`s3drive unmount` or Ctrl+C takes it down, `s3drive mount --all` starts
one such process per enabled mount and supervises them, and
`s3drive mounts` says what is live. Without the feature the mount
commands exit with a distinct "engine not linked" code. The setup wizard
ships in the same executable (`s3drive setup`, and a copy named
`installer.exe` reaches it too). The exact flags are documented in
[docs/cli.md](docs/cli.md), the multi-volume design in
[docs/architecture/multi-mount.md](docs/architecture/multi-mount.md), and
the configuration file format with an annotated example lives in
[docs/architecture/workspace.md](docs/architecture/workspace.md#configuration-shape).

## Roadmap

1. **Core crates** (done): value types and contracts, the `ObjectStore`
   trait, retry policy, configuration, telemetry, the namespace index,
   the S3 provider adapter, the SQLite metadata index and journal,
   the two-layer cache, and the consistency layer (crash recovery,
   conflict resolution, orphan sweeps).
2. **Filesystem engine and WinFsp adapter** (done, with the mount path
   under live testing): the file engine with staging and conditional
   commits, and the adapter that mounts a configured bucket on a drive
   letter with real unmount semantics. The compatibility suite runs
   against a real WinFsp volume; live coverage of the full CLI surface
   with real credentials is the remaining gap.
3. **Application layer** (mostly done): the CLI is real for config,
   cache, status, doctor, service and mount/unmount. The Windows
   service installs, starts and stops through the SCM; the drive is
   brought back at sign-in by the logon task, which is what `s3drive
   setup` installs by default (`service install --autostart` adds it to a
   service install). The service itself mounts nothing yet.
4. **Installer and distribution**: the wizard, unattended install,
   repair, uninstall and the self-updater all run from the one shipped
   `s3drive.exe` (`s3drive setup`, `s3drive update`); what remains is
   publishing the first release and proving the update path on a real one.
5. **Later**: chunk-based storage and multi-bucket federation are
   deliberately out of scope until the core ships.

## Contributing

Issues, bug reports and pull requests are welcome — see
[CONTRIBUTING.md](CONTRIBUTING.md) for how to build the workspace, what
CI expects (rustfmt, clippy, tests) and the commit style. Security
reports go through [SECURITY.md](SECURITY.md), never through public
issues.

