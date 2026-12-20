# Changelog

All notable changes to S3Drive are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Releases are cut from this file: on the tag, `[Unreleased]` becomes
`## [X.Y.Z] - YYYY-MM-DD` and a fresh `[Unreleased]` opens above it. The tag
and `[workspace.package] version` must agree, so the changelog entry, the
version bump and the tag ship together — see
[docs/release.md](docs/release.md).

## [Unreleased]

### Added

- Core value types and contracts (`s3drive-core`): object keys, file
  ids, revisions and etags, byte ranges, conditional read/write
  requests, checksums, multipart part types and listing outcomes.
- Storage contract (`s3drive-storage`): the `ObjectStore` trait over
  one bucket of file objects — ranged get, conditional put, head,
  list page, delete, copy and the multipart lifecycle, with
  cancellation on every call.
- Shared utilities (`s3drive-utils`): human byte-size parsing and the
  centralized retry policy (exponential backoff, equal jitter, cap,
  cancellation-aware).
- Configuration (`s3drive-config`): TOML configuration with global,
  cache and per-mount sections (multipart, retry, volume size),
  validation and `S3DRIVE_*` environment overrides; credentials are
  never stored in the file.
- Telemetry (`s3drive-telemetry`): one-shot `tracing` initialization
  with `EnvFilter` and optional JSON output.
- Namespace core (`s3drive-namespace`): Windows-safe path validation
  (reserved device names, trailing characters, case rules, length
  limits), native and managed key mapping, and the in-memory metadata
  index with two-phase delete semantics.
- S3 provider (`s3drive-provider-s3`): `ObjectStore` adapter over
  `aws-sdk-s3`, conditional writes, multipart including in-progress
  upload listing; MinIO integration is environment-gated.
- Metadata store (`s3drive-metadata`): SQLite (WAL) index with ordered
  migrations, a persistent transaction journal and a staging registry
  for crash recovery.
- Block cache (`s3drive-cache`): byte-bounded in-memory L1 and a
  BLAKE3-verified disk L2, with dirty/pinned protection — staged data
  is never evicted.
- Consistency layer (`s3drive-consistency`): crash recovery over the
  journal, revision-conflict resolution (the local copy is saved before
  any keep/discard decision) and orphan sweeps for staging and
  interrupted multipart uploads.
- File engine (`s3drive-fs`): Windows file semantics over the
  namespace index, block cache and object store — open handles with
  shared staging, conditional commits with journal + entry landed in
  one transaction, delete-pending, indexed rename and recovery.
- Windows service shell (`s3drive-service`): SCM control through
  `sc.exe`, the service runner with a stop token, and the logon-task
  autostart for interactive mounts; session-0 mount requests are
  refused, not faked.
- CLI (`s3drive-cli`): `config validate/show`, `cache inspect/clear`,
  `status`, `doctor`, full `service` surface, and `mount`/`unmount`
  that validate everything and report a distinct "engine not linked"
  exit code until the adapter completes.
- WinFsp adapter (`s3drive-winfsp`): the crate skeleton — the
  exhaustive NTSTATUS mapping, volume parameters derived from
  configuration, the callback-forwarding context and the bridge shape;
  callback semantics are being filled in.
- Documentation: workspace, namespace and WinFsp adapter architecture,
  WinFsp API research and a working WinFsp↔Tokio bridge spike, S3
  provider research plus a provider capability matrix, crate selection,
  a core audit, and user guides (getting started, CLI reference, FAQ).
- Project files: AGPL-3.0 license, README, issue and pull request
  templates, contribution guide, code of conduct, security policy,
  changelog and CI workflow.

### Notes

- The CLI is real for configuration, cache, status, doctor and service
  commands; mounting a drive through WinFsp is not yet functional —
  `mount`/`unmount` validate everything and then report a dedicated
  "engine not linked" exit code. See the README roadmap for what works
  and what is being built.
- The project is licensed under AGPL-3.0-only.
