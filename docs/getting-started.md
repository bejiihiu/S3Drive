# Getting started

This page describes how to set S3Drive up and where the project stands
today. The short version: the storage core and the CLI are real, the
WinFsp adapter that would actually mount a drive is still being
completed (see the [roadmap](../README.md#roadmap)), so you can build,
configure and check the environment — but not mount yet.

## Prerequisites

- Windows 10 or Windows 11, x86_64.
- [WinFsp](https://winfsp.dev/) 2.2 — needed for anything that touches
  the mount path at runtime (`winget install WinFsp.WinFsp` works).
  Developer headers are not needed; S3Drive uses the installed runtime.
- An S3-compatible bucket you can create and delete objects in: AWS S3,
  Cloudflare R2, MinIO or another endpoint. Provider support varies —
  see the [provider notes](faq.md#which-s3-providers-are-supported) and
  the [provider research](research/s3-provider.md) for what is confirmed
  versus still unprobed.
- Credentials for that bucket, kept in the OS credential store — never
  in the configuration file.

## First run

Build from source (below), then:

1. Write a configuration file. The format — global settings, cache,
   per-mount sections with multipart and retry subsections — is
   documented with an annotated example in the
   [workspace architecture](architecture/workspace.md#configuration-shape).
   The `s3drive-config` crate validates it, including the
   `S3DRIVE_*` environment overrides.
2. Check it: `s3drive config validate` prints what it found and every
   problem; `s3drive doctor` additionally checks drive-letter
   availability and endpoint reachability.
3. Inspect or trim the cache: `s3drive cache inspect` is read-only;
   `s3drive cache clear --yes` removes clean blocks and never touches
   dirty or pinned data.

The interactive installer wizard (`s3drive install`) does not exist
yet — until then, the configuration file is written by hand.

## Building from source

```
cargo build --workspace
cargo test --workspace
```

The MSRV is pinned in `rust-toolchain.toml`. Note that the WinFsp
adapter requires the MSVC target with Visual Studio Build Tools and
LLVM/libclang for bindgen; the adapter crate builds and tests without
the WinFsp bindings by default (the `winfsp-host` feature pulls them
in). The exact tooling recipe that has been proven to build the bridge
is in the [WinFsp spike document](research/winfsp-spike.md).

## Where to go next

- [CLI reference](cli.md) — every command, its flags and exit codes.
- [FAQ](faq.md) — namespace modes, caching, consistency.
- [CONTRIBUTING](../CONTRIBUTING.md) — development workflow.
