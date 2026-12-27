# Documentation index

This directory holds the project's design documentation. The
[README](../README.md) in the repository root is the entry point for
what S3Drive is; the documents here explain how the design works and
why it was chosen.

## Architecture

- [Workspace architecture](architecture/workspace.md) — the crate
  layout, dependency direction, configuration shape and the planned
  binary layout.
- [Namespace core](architecture/namespace.md) — Windows path ↔ S3 key
  mapping, name validation, case policy, native and managed modes, the
  bucket walk that indexes an existing bucket, and the catalog that keeps a
  managed tree recoverable.
- [WinFsp adapter](architecture/winfsp-adapter.md) — callback
  ownership, NTSTATUS mapping, volume parameters, threads, cancellation
  and the test strategy.
- [Storage and cache](architecture/storage-and-cache.md) — the
  `ObjectStore` contract, capabilities, error classification in the S3
  adapter, the single retry budget, and the two-layer block cache with
  its modes and eviction rules.
- [Consistency and recovery](architecture/consistency-and-recovery.md)
  — the transaction journal, the atomic commit, the two recovery paths,
  conflict resolution, orphan sweeps and the fault-injection evidence.
- [Multi-volume mounts](architecture/multi-mount.md) — why one process per
  mounted volume stays the invariant, how `mount --all` supervises them
  with a job object and one wait call, and what `unmount --all`, `mounts`
  and an update do with them.
- [Chunk-based pool storage](architecture/chunks.md) — several buckets as
  one volume: immutable chunks and manifest generations, the piece
  protocol, the schema-v3 catalog and the control plane on the control
  member, durability modes (`single`/`mirror-2`/`ec-4-2`), dedup, capacity
  as allocation, placement and rebalancing per piece, garbage collection,
  snapshots and restore, migrating a pre-chunk pool, and what the pool
  does not promise.
- [Windows compatibility](compatibility.md) — what a mounted volume
  supports, what it refuses and with which status, and the known
  differences from NTFS.

## Providers

- [Providers](providers.md) — per-provider configuration profiles
  (AWS S3, R2, B2, MinIO, Wasabi), what is confirmed about conditional
  writes, the limits that bite, the conformance probe and a
  pre-production checklist.

## Research

Research documents record what was verified, from which sources, and
what remains unconfirmed. They are inputs to later design work, not
user-facing guides.

- [WinFsp research](research/winfsp.md) — the WinFsp API surface,
  versions and the resource budget for the adapter.
- [WinFsp bridge spike](research/winfsp-spike.md) — a working prototype
  of the WinFsp ↔ Tokio bridge, with verbatim results and the list of
  what it did not cover.
- [S3 provider research](research/s3-provider.md) — `aws-sdk-s3`
  specifics: conditional writes, multipart limits, error taxonomy,
  resource-budget requirements, provider differences (AWS, R2, MinIO,
  B2) and the conformance probe required per provider.
- [Provider capability matrix](research/provider-matrix.md) —
  documented capabilities per provider (AWS, R2, B2, MinIO, Wasabi)
  with sources; what is not documented is treated as unsupported.
- [Crate selection](research/crates.md) - the dependency set with
  versions, MSRV and resource profile.
- [Auto-update research](research/auto-update.md) - the candidates for
  updating from GitHub Releases, the decision to keep a thin own module,
  and what remained unverified when it was written.

## Performance

- [Benchmarks](benchmarks.md) - what is measured on the hot paths, how to
  run and compare a run, how to read the output, and what the numbers
  deliberately leave out (network, WinFsp, real disks).

## Operations

- [Observability](observability.md) - the metric surface: every name and
  type, how to turn Prometheus rendering on, what it costs, and why
  nothing here leaves the machine.

## Guides

- [Getting started](getting-started.md) — prerequisites, first run and
  building from source.
- [Installer](installer.md) — the setup program: scenarios, questions,
  where everything lands, the unattended file format, repair and
  uninstall.
- [Installer screen preview](installer-preview.md) - every wizard
  screen, frame by frame, as the console draws it; the same frames with
  the console colours are in
  [installer-preview.html](installer-preview.html).
- [Auto-update](updater.md) - how a release is checked, verified and
  swapped in, the digest policy, elevation and rollback.
- [Releasing](release.md) - cutting a tag, what the workflow builds,
  the assets and their digests, and what to do when a run fails.
- [CLI reference](cli.md) — the command surface, flags and exit codes,
  with implementation status per command and the mount/unmount
  behaviour in a `winfsp-host` build.
- [Testing the provider](testing-providers.md) — running
  `crates/s3drive-provider-s3/tests/provider_it.rs` and the chunk
  engine's live suite (`tests/chunk_live.rs`) against a real
  S3-compatible endpoint: how to get one, the `S3DRIVE_IT_*` and
  `S3DRIVE_CHUNK_LIVE_*` variables, what a SKIP means, and what each
  scenario pins down.
- [FAQ](faq.md) — common questions about namespaces, caching,
  consistency and provider support.

## Reviews

- [Core audit](reviews/2026-12-21-core-audit.md) — findings,
  confirmations and decisions from the audit of the core waves.
- [Mount and updater audit](reviews/2026-12-22-mount-updater-audit.md) —
  the audit of the mount lifecycle and the auto-update path.
- [Security review](reviews/2026-12-22-security.md) — the security
  review of the codebase and what came out of it.
- [Pre-release audit](reviews/2026-12-24-pre-release-audit.md) — the
  findings from the audit ahead of the first release.
