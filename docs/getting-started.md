# Getting started

This page describes the intended setup flow. S3Drive's filesystem
engine and WinFsp adapter are still in development (see the
[roadmap](../README.md#roadmap)), so none of the commands below exist
in a runnable build yet. The core crates — S3 storage provider,
metadata index, cache, namespace — are in the repository and covered by
the [architecture docs](README.md#architecture); what is missing is the
layer that turns them into a mounted drive.

## Prerequisites

- Windows 10 or Windows 11, x86_64.
- [WinFsp](https://winfsp.dev/) 2.2 — install the runtime MSI
  (`winget install WinFsp.WinFsp` works). Developer headers are not
  needed; S3Drive ships as a user-mode component and uses the installed
  runtime.
- An S3-compatible bucket you can create and delete objects in: AWS S3,
  Cloudflare R2, MinIO or another endpoint. Provider support varies —
  see the [provider notes](faq.md#which-s3-providers-are-supported) and
  the [provider research](research/s3-provider.md) for what is confirmed
  versus still unprobed.
- Credentials for that bucket, kept in the OS credential store — never
  in the configuration file.

## First mount (planned flow)

1. Install S3Drive from a release and run `s3drive install`. The wizard
   asks for the endpoint, bucket, prefix, drive letter and cache
   location, then writes a configuration file and stores credentials
   securely.
2. Start the mount with `s3drive mount`. The configured drive letter
   appears in Explorer.
3. Check health with `s3drive status` and `s3drive doctor`.

The full configuration format (global settings, cache, per-mount
multipart and retry sections) is already defined and validated by the
`s3drive-config` crate; an annotated example lives in the
[workspace architecture](architecture/workspace.md#configuration-shape).

## Building from source

Until the first release, the workspace builds with a standard Rust
toolchain:

```
cargo build --workspace
cargo test --workspace
```

The MSRV is pinned in `rust-toolchain.toml`. Note that WinFsp-related
crates require the MSVC target with Visual Studio Build Tools and
LLVM/libclang for bindgen — see the
[WinFsp spike document](research/winfsp-spike.md) for the exact tooling
recipe and what has been proven to build.

## Where to go next

- [CLI reference](cli.md) — the command surface and its status.
- [FAQ](faq.md) — namespace modes, caching, consistency.
- [CONTRIBUTING](../CONTRIBUTING.md) — development workflow.
