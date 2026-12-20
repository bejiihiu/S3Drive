# Core audit - waves 3 to 5

Scope: `git diff 131e405..dc575a0` (thirteen crates). Reviewed on 2026-12-21 against
the architecture documents in `docs/architecture/`.

Verdict at review time: **request-changes**. Five majors, six minors, six nits.
No data-destroying defects found; the central invariants (dirty/pinned never
evicted, revision guard, BLAKE3 integrity, conditional writes only when
`Confirmed`, atomic `commit_file`, WAL plus migrations, orphan sweep sparing
dirty data) held and were covered by tests.

## Findings

| # | Severity | Location | Problem |
| --- | --- | --- | --- |
| 1 | major | `crates/s3drive-cache/src/engine.rs:308-316` | The `inflight` mutex is held across `.await`; every `get_block` miss waits behind a network fetch of an unrelated key. Head-of-line stall. |
| 2 | major | `crates/s3drive-fs/src/recovery.rs:192,226`, `metadata/journal.rs:570-574`, `fs/engine.rs:143-148` | Journal state `committed` is not handled by `FileEngine::recover`: it advances `committed -> cleaned` and then fails `Unsupported`; staging stays dirty forever. `commit_file` and `advance_journal(Cleaned)` are separate transactions, so the window is real. |
| 3 | major | `crates/s3drive-provider-s3/src/store.rs:367` | `cr.end - cr.start + 1` on provider-supplied `Content-Range`: underflow panics in debug and wraps in release; `end` is not bounds-checked. Panic in a library on untrusted input. |
| 4 | major | `crates/s3drive-fs/src/engine.rs:260-281` | `open`/`open_entry` do not refuse delete-pending entries; a marked-for-delete file can be opened again. |
| 5 | major | `crates/s3drive-provider-s3/src/config.rs:31-34,224-228` | `CredentialsKind::DefaultChain` is documented as the SDK default chain, but `aws-config` is not a dependency, so no provider is installed and the first request fails with "no credentials". |
| 6 | major | `crates/s3drive-cache/src/engine.rs:223-239` | `fetch_retry` stacks a second retry budget on top of the store's budget; enabling it multiplies attempts instead of replacing them. |
| 7 | minor | `crates/s3drive-service/src/control.rs:192-193` | `service install` is not idempotent: a repeated `sc create` (1073 already exists) is reported as an error. |
| 8 | minor | `crates/s3drive-fs/src/engine.rs:453-458,551-561` | `flush_entry` inserts into `entries` via `open_entry` and leaks the entry when no handle is open; `open_entry` also holds the `entries` mutex across `adopt_staging` file I/O. |
| 9 | minor | `crates/s3drive-consistency/src/recovery.rs:43-46,239-250` | `StagedPolicy::Discard` on an `Uploading` operation abandons it without asking the store, so a landed `complete` leaves the bucket and the index diverged. |
| 10 | minor | `crates/s3drive-{fs,consistency,service,cli}/Cargo.toml` | `license.workspace = true` missing; `cargo package --dry-run` would fail. |
| 11 | minor | `crates/s3drive-cli/src/mount.rs:3-4`, `main.rs:33-34` | Module docs claim the engine crate has not landed; the real reason for `EngineNotLinked` is the missing WinFsp adapter. |
| 12 | minor | `crates/s3drive-cache/src/lib.rs:7` vs `config.rs:51-54` | Two incompatible descriptions of the byte budget ("hard" vs "best effort under protection"). |
| 13 | nit | `crates/s3drive-consistency/src/time.rs:114-123` | `days_from_civil` never returns `None` and does not reject impossible dates such as `2024-02-31`. |
| 14 | nit | `crates/s3drive-fs/src/io.rs:104-105` | `unwrap_or(0)` silently turns a conversion overflow into a wrong offset. |
| 15 | nit | `crates/s3drive-cli/src/lib.rs:130` | `unreachable!` in a production path; the CLI otherwise has no panics. |
| 16 | nit | `crates/s3drive-service/src/runner.rs:118-122` | The comment promises a grace period before reporting Stopped; no wait exists. |
| 17 | nit | commits `2f28aed`, `cfc3fc7`, `4793d0a`, `be372c3` | Subject lines exceed 50 characters. |
| 18 | nit | `docs/architecture/winfsp-adapter.md:84` | A sentence about internal process ("three agents fighting over the same struct") belongs nowhere in a shipped design doc. |

## What the review confirmed as clean

- `thiserror` in every library, no `anyhow` anywhere; no `unwrap`/`expect`/`todo!`/
  `unimplemented!` outside `#[cfg(test)]`.
- No background threads or timers in libraries; the only `sleep` is inside the
  retry helper, the only `spawn` is the service body and the prefetch semaphore.
- Secrets never in TOML, never in logs; TLS verification never disabled.
- Cache: dirty/pinned protection, lease-deferred eviction, single flight,
  revision in the key, BLAKE3 on read and in the sidecar, `clear_cache_dir_clean`
  spares protected data.
- Engine: `commit_file` writes journal and entry in one transaction; 412/409 map
  to `Conflict` without losing staging; multipart aborts on a failed complete;
  conditional writes only when `Confirmed` or explicitly opted in.
- Provider: classification by error code, one retry budget, SDK retries off,
  honest-unknown capabilities.
- Metadata: WAL, `user_version` migrations, `SchemaTooNew` instead of a panic.
- Consistency: conflict copies local bytes before reporting; orphan sweeps and
  scans spare dirty, pinned and journal-owned data.

## Decisions taken in response

1. `RecoveryManager` (consistency crate) is the recovery entry point used on
   mount; `FileEngine::recover` stays for the offline path and both must handle
   the `committed` state identically.
2. `CredentialsKind::DefaultChain` becomes real by adding `aws-config` and
   loading the default chain; the alternative (deleting the variant) loses
   IMDS/SSO users.
3. Refusing opens of delete-pending entries belongs to the engine, not the
   adapter.
4. `StagedPolicy::Discard` is forbidden for `Uploading` operations; the store
   must be asked first.

## Test gaps named by the review

Cross-key cache concurrency; journal in `committed` at recovery; `Content-Range`
with `end < start` and `end` past the object; delete-pending open refusal;
`DefaultChain` behaviour; idempotent `service install`; a multipart commit above
`MIN_PART_SIZE` on a fake store including the 409 abort path; eviction when
everything is dirty; `Discard` on `Uploading`; `open_read_only` against an old
schema; `RunMode`/`require_interactive` on unmount.
