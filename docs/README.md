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
  mapping, name validation, case policy, native and managed modes.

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
- [Crate selection](research/crates.md) — the dependency set with
  versions, MSRV and resource profile.

## Guides

- [Getting started](getting-started.md) — prerequisites and the first
  mount (planned surface; the mount itself is not built yet).
- [Installer](installer.md) — the setup program: scenarios, questions,
  where everything lands, the unattended file format, repair and
  uninstall.
- [Installer screen preview](installer-preview.md) — every wizard
  screen, frame by frame, as the console draws it; the same frames with
  the console colours are in
  [installer-preview.html](installer-preview.html).
- [CLI reference](cli.md) — command surface, with implementation
  status per command.
- [FAQ](faq.md) — common questions about namespaces, caching,
  consistency and provider support.
