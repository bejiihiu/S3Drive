# Getting started

This page describes how to set S3Drive up and what you can do with it
today. The short version: the storage core, the CLI and the mount path
are real. A build compiled with the `winfsp-host` feature mounts a
configured volume as a drive letter — a single bucket through a
`[mounts.<name>]` table, or a chunk-based pool through `[pool]`;
without that feature everything except mounting works (the
[README's status section](../README.md#status) says what is still
ahead).

## Prerequisites

- Windows 10 or Windows 11, x86_64.
- [WinFsp](https://winfsp.dev/) 2.x — needed for anything that touches
  the mount path at runtime (`winget install WinFsp.WinFsp` works).
  Developer headers are not needed; S3Drive uses the installed runtime.
  `s3drive setup` copies the WinFsp runtime DLL (`winfsp-x64.dll`) from
  `%ProgramFiles(x86)%\WinFsp\bin` (falling back to
  `%ProgramFiles%\WinFsp\bin` and PATH) into `%ProgramData%\S3Drive\bin\`
  next to `s3drive.exe`, so the installed volume works without adding
  WinFsp's `bin` folder to PATH. If no WinFsp runtime is found, setup stops
  with a named error that points at winfsp.dev instead of installing an exe
  that cannot start.
- An S3-compatible bucket you can create and delete objects in: AWS S3,
  Cloudflare R2, MinIO or another endpoint. Provider support varies —
  see the [provider notes](faq.md#which-s3-providers-are-supported) and
  the [provider research](research/s3-provider.md) for what is confirmed
  versus still unprobed.
- Credentials for that bucket: an access key pair. `s3drive setup` seals
  them into a DPAPI-encrypted file (`credentials.dpapi`); they never sit
  in the configuration file, and no OS credential store is used — see the
  [installer page](installer.md) for the details.

## First run

Build from source (below), then:

1. Set it up: `s3drive setup` asks for the bucket, the drive letter, the
   cache and the autostart, stores the keys with DPAPI, registers the
   logon task (the service mode starts at boot but mounts no drive yet) — and,
   before it writes the configuration, asks the endpoint what it supports, so
   the volume it installs can actually save. The wizard measures the read side,
   so a fresh install saves files up to 8 MiB out of the box; larger commits
   need `s3drive probe --mount <name> --write` once. If the check cannot run
   (no network, keys refused) the wizard says so and offers a read-only volume
   instead of one that fails at the first save.
2. Write or edit a configuration file by hand? The format — global
   settings, cache, per-mount sections with multipart and retry
   subsections — is documented with an annotated example in the
   [workspace architecture](architecture/workspace.md#configuration-shape).
   The `s3drive-config` crate validates it, including the
   `S3DRIVE_*` environment overrides.
3. Check it: `s3drive config validate` prints what it found and every
   problem; `s3drive doctor` additionally checks drive-letter
   availability, the provider profile and endpoint reachability.
4. Measure the provider: `s3drive probe --mount production --write`
   records what the endpoint honours (conditional writes, conditional
   deletes, multipart, checksums, addressing) in the document. That is
   the one answer a commit depends on; `s3drive doctor` warns while it
   is missing.
5. Inspect or trim the cache: `s3drive cache inspect` is read-only;
   `s3drive cache clear --yes` removes clean blocks and never touches
   dirty or pinned data.

## Mounting a drive

With WinFsp 2.x installed and a build that includes the `winfsp-host`
feature:

```
cargo build -p s3drive-cli --features winfsp-host
s3drive mount production
```

`mount` runs in the foreground: it opens the engine, brings the volume
up on the configured drive letter and tells you so. While it runs you
will see the bucket's files through the drive letter in Explorer and in
any program — new files are staged locally and committed to the bucket
conditionally, existing objects read back through the cache. Take the
drive down with `s3drive unmount production` from a second terminal
(or Ctrl+C in the mounting one); the letter goes away and the mount
drains whatever was still in flight. The full behaviour, exit codes
and failure modes are in the [CLI reference](cli.md#mounting-a-drive).

Without the `winfsp-host` feature the same command exits with code 3
and a hint to rebuild — nothing is broken, that build simply has no
mount host in it.

The setup wizard is part of the same executable: `s3drive setup` asks for the
bucket, the drive letter, the cache and the autostart, stores the keys with
DPAPI, checks the endpoint and registers the logon task — the default, and the
only mode that puts the drive back at sign-in; the service is the other choice,
and it mounts nothing yet. Doing it by hand is still possible — the
configuration file is TOML and the [installer page](installer.md) documents
every field — but it is the long way round.

## Bringing an existing bucket in

A bucket that already has objects in it — an S3 workflow that predates
S3Drive, another tool's uploads, last year's archive — is not visible through
the volume until something indexes it. The volume starts from an empty local
index on purpose: guessing what a bucket means is how a filesystem silently
renames somebody's files.

Native mounts map keys to paths, so indexing is a bucket walk away:

```
s3drive namespace rebuild production
s3drive mount production
```

or, in one command on the first mount:

```
s3drive mount production --rebuild-index
```

Managed mounts are index-authoritative: their object keys are ids, so a key
walk cannot rebuild their tree. They come back from the catalog in the bucket
(`s3drive namespace restore production`) — see
[consistency and recovery](architecture/consistency-and-recovery.md#recovery-after-a-reinstall).
The [namespace architecture](architecture/namespace.md#discovery-a-bucket-that-existed-before-the-volume)
page has the details: what each mode maps, how a walk reads a bucket, and what
the catalog holds.

Two things the pass will not do: it does not rewrite entries the index already
holds (an object another client overwrote is noticed at the next open, not by a
rebuild), and it does not run while the volume is mounted — two processes
writing one index is what `consistency = "exclusive"` exists to prevent.

## A pool over several buckets

When one bucket is not enough, a `[pool]` table mounts several buckets as
one drive letter and stores the files as immutable chunks across them —
copies or erasure-coded pieces where the protection says so, with
rebalancing, repair and garbage collection as explicit commands. The
wizard covers single-bucket mounts; a pool is written into the document
by hand or with `s3drive pool create`, which validates the protection
against the declared failure domains and creates the chunk catalog right
away. A pool built by an older release needs
`s3drive pool migrate` before this build can open it. The
[chunk storage page](architecture/chunks.md) is the design and the
[pool commands](cli.md#s3drive-pool) are the surface.

## When something goes wrong

`s3drive doctor` reports what it can see: the document, the drive letters, the
provider profile, whether the endpoint answers, and what each mount left on disk
after a crash. `s3drive doctor --bundle <dir>` writes the same findings into a
folder you can attach to a report — it works on a machine whose volume will not
mount and never contains a key. The recipe is in the
[FAQ](faq.md#how-do-i-send-a-report).

## Building from source

```
cargo build --workspace
cargo test --workspace
```

The MSRV is pinned in `rust-toolchain.toml`. Building the mount path
requires the MSVC target with Visual Studio Build Tools and
LLVM/libclang for bindgen; the workspace builds and tests without the
WinFsp bindings by default (the `winfsp-host` feature on
`s3drive-cli` and `s3drive-winfsp` pulls them in). The exact tooling
recipe that has been proven to build the bridge is in the
[WinFsp spike document](research/winfsp-spike.md).

## Where to go next

- [CLI reference](cli.md) — every command, its flags and exit codes.
- [FAQ](faq.md) — namespace modes, caching, consistency, sending a report.
- [CONTRIBUTING](../CONTRIBUTING.md) — development workflow.
