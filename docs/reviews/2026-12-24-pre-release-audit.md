# Pre-release audit - fault suite, L2 degradation, index rename, metrics, multi-call exe

Scope: `3411a0c..557cc57`, re-checked at `0a4646a` (four later commits: release
workflow and changelog). Verdict: **request-changes**. No blocker in the code;
two majors in the shipped documentation and one major in the pipeline.

## Findings

| # | Severity | Location | Problem |
| --- | --- | --- | --- |
| 1 | major | `docs/testing-providers.md` | Still says a zero-byte object cannot be read and "the test stays red until fixed". `c30ea5a` fixed it; `docs/providers.md` says the opposite. Two shipped pages contradict each other. |
| 2 | major | `CHANGELOG.md` (Notes) | Says the installer and updater are separate binaries not wired into `s3drive`, while the same file documents `s3drive setup` and the one-executable pipeline. |
| 3 | major | `.github/workflows/ci.yml` | No `--all-features` pass: the `metrics` feature of cache/fs/consistency/updater and `prometheus` in telemetry are never compiled by CI (~780 lines plus tests). |
| 4 | minor | `docs/observability.md`, `telemetry/metrics/prometheus.rs` | `Prometheus::install()` has no production caller; the shipped binary cannot produce a sample, yet the page shows a scrape target. |
| 5 | minor | `cache/src/engine.rs:426,451` | Degraded cache: `put_block`/`mark_dirty`/`pin` refuse typed, but `mark_clean`/`unpin` return `Ok(false)` ("not found" instead of "no disk layer"). |
| 6 | minor | `telemetry/src/metrics/names.rs` | `cache::WRITE_FAILURES` missing from `all_names()`, so the closed-contract tests do not cover the newest counter. |
| 7 | minor | `metadata/src/db/migrations.rs`, `db/schema.rs` | `MIGRATIONS[version]` with no assertion that `MIGRATIONS.len() == SCHEMA_VERSION`; a const drift panics at open. |
| 8 | minor | `docs/benchmarks.md` | Claims `cargo test --workspace` does not build benches; CI's `clippy --all-targets` does compile them. |
| 9 | nit | `cli/src/lib.rs` | Exit 2 means both "usage error" and "setup finished with failures". |
| 10 | nit | `cli/src/cli.rs` | `s3drive update --version` has no test, though `release.yml` smoke-tests it. |
| 11 | nit | `Cargo.toml` | `anyhow` is a workspace dependency no crate uses. |
| 12 | nit | `cache/src/engine.rs:383-420` | `put_block`/`mark_dirty`/`pin` have no production caller; staging keeps its own dirty registry. |
| 13 | nit | `fault-tests/src/support/mod.rs` (1106 lines) | One support module holds store, world, session, taxonomy and helpers. |
| 14 | nit | `bench/src/fake.rs` | A third in-memory store next to the fs test harness and the fault store. |

## Top risks before publication

1. Release notes and the provider testing guide deny a fix that shipped (#1, #2).
2. The feature the release advertises is never compiled by CI (#3).
3. Nothing in the shipped binary installs a metric recorder (#4).
4. `release.yml` has never run; a dry tag is the only proof.
5. A full disk is the most likely real-world failure and is never exercised
   (ENOSPC tests exist, gated, unrun).

## What holds

- The four fault fixes are red-first and correct: abort on any part failure
  without masking the original error, short 206 as a typed error that is not
  cached, `adopt` refusing a shortened staging file, future-stamped recovery.
- L2 degradation: reads never depend on the disk layer, the mount survives an
  unusable cache directory, durability paths refuse loudly.
- Managed rename is index-only in both indexes, pinned by a real
  `AFTER UPDATE ON entries` trigger over a 10k tree, with a native contrast test.
- Empty object: `Range` only for real spans, 416 never masked, size from
  `Content-Length`, truncated body is an error.
- Multi-call exe: pure `prog_of`, verbs gated on features, exit codes preserved.
- Standards: `thiserror` everywhere, no `anyhow` in `crates/`, no `unwrap` in new
  production paths, no new god files, metrics spawn no thread and arm no timer,
  fault tests barrier-driven, no internal scratch references or agent traces
  in the diff.

## Decisions taken in response

1. Fix both documentation pages; the changelog notes describe the shipped
   single-executable reality.
2. Add a CI job that compiles and tests the `metrics` and `prometheus` features.
3. Metrics stay a library surface for 0.1.0; `docs/observability.md` states that
   the shipped binary does not install a recorder yet.
4. Fix the closed-contract hole, the migration assertion, the degraded-mode
   answer for `mark_clean`/`unpin`, and add the missing `update --version` test.
