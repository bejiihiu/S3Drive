# Changelog

All notable changes to S3Drive are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
  cache and per-mount sections (multipart, retry), validation and
  `S3DRIVE_*` environment overrides; credentials are never stored in
  the file.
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
- Consistency layer (`s3drive-consistency`): conflict handling, orphan
  cleanup and recovery for the write path.
- Filesystem engine (`s3drive-fs`): staging-based write engine and the
  filesystem model, independent of any mount mechanism.
- Windows service shell (`s3drive-service`): service lifecycle
  scaffolding on top of the filesystem host.
- CLI shell (`s3drive-cli`): command surface shared by the binary,
  including cache inspection commands.
- Documentation: workspace and namespace architecture, WinFsp API
  research and a working WinFsp↔Tokio bridge spike, S3 provider
  research (conditional writes, multipart limits, provider
  differences), crate selection, user guides (getting started, CLI
  reference, FAQ).
- Project files: AGPL-3.0 license, README, issue and pull request
  templates, contribution guide, code of conduct, security policy,
  changelog and CI workflow.

### Notes

- The filesystem engine and CLI shells are scaffolding in progress;
  mounting a drive through WinFsp is not yet functional. See the
  README roadmap for what works and what is being built.
- The project is licensed under AGPL-3.0-only.
