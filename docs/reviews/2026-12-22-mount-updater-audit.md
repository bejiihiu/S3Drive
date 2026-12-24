# Mount lifecycle, auto-update and config audit - waves 6 and 7

Scope: `0a29456..39968f4` (19 commits: WinFsp mount lifecycle and live harness,
per-class deadlines / dispatcher threads / `max_concurrent_requests`, CLI
`mount`/`unmount`, the `winfsp-live` job, the `s3drive-updater` crate, and the
four god-file refactors). Working tree reviewed at `39968f4`, cross-checked
against `docs/architecture/winfsp-adapter.md`, `docs/research/auto-update.md`
and `docs/updater.md`.

Verdict: **request-changes**. One blocker, one critical, three majors, six
minors, eight nits.

What holds: the drain/stop ordering with a bounded budget, idempotent `unmount`,
fail-closed digest checked before anything moves, the
`stop -> replace -> start -> health -> rollback` order, `ReplaceFileW` retries
limited to the two antivirus codes, an elevation guard that is a real SCM open,
config range and monotonicity validation, and four god files split without
moving the public API.

## Findings

| # | Severity | Location | Problem |
| --- | --- | --- | --- |
| 1 | blocker | `crates/s3drive-service/src/autostart.rs:24` vs `crates/s3drive-cli/src/mount.rs:102-106` | The logon task launches `mount --all`, and `resolve_name` refuses `--all` unconditionally. The only unattended mount path cannot work. |
| 2 | critical | `crates/s3drive-updater/src/lib.rs:134-179`, `config.rs:120-140` | `apply` never records the installed version; the manifest still names the old one, so the same release is offered forever: download plus service outage on every trigger. |
| 3 | major | `crates/s3drive-winfsp/src/io.rs:122,150` | `read_async`/`write_async` take `Class::Io.deadline()` from hardcoded defaults; the configured `io_ms` never reaches the async data path. Two sources of truth. |
| 4 | major | `crates/s3drive-updater/src/health.rs:128-143` | `SystemProcessRunner::run` has no timeout and no kill: a hung `doctor` hangs `apply` after the swap, with no rollback. |
| 5 | major | `README.md:14-17,139-142`; `docs/cli.md:13,44,45,54,80`; `docs/installer.md:257-259` | Docs describe the mount feature as absent in one place and `--all` as working in another, while both are wrong. |
| 6 | minor | `crates/s3drive-updater/src/download.rs:37-41` | The update token is attached to the asset URL from release metadata, not only to `api.github.com`. |
| 7 | minor | `crates/s3drive-cli/src/stop.rs:47-59,105-120` | The named unmount event uses the default DACL and no ownership check; same-session spoofing possible. |
| 8 | minor | `crates/s3drive-winfsp/src/mount.rs:133-148` | `MountRequest::new` ignores `[global].max_concurrent_requests`; only the CLI path uses `AdapterLimits::from_config`. |
| 9 | minor | `crates/s3drive-winfsp/src/mount.rs:38` | `DEFAULT_DRAIN_BUDGET = 310 s` fixed, while the CLI uses `commit_ms + 60 s`; long commit deadlines drain short. |
| 10 | minor | `crates/s3drive-cli/src/mount.rs:29,80-93` | `UNMOUNT_WAIT = 30 s` is shorter than a legal drain; a second Ctrl+C is ignored while draining. |
| 11 | minor | `crates/s3drive-updater/src/http.rs:21-23`, `download.rs:85-103` | No whole-body timeout; `timeout_per_read` restarts per read, so a trickling server holds the updater for days. |
| 12 | nit | `crates/s3drive-updater/src/error.rs:104-105` | `UpdateError::ReplaceFailed` is never constructed. |
| 13 | nit | `crates/s3drive-cli/src/cli.rs:44-46,52-54` | `--all` exists in clap and always fails at runtime. |
| 14 | nit | `crates/s3drive-winfsp/src/io.rs:241-256`, `bridge.rs:185-197` | `read_directory_async` calls `submit` from a runtime worker, papered over with `block_in_place` (panics on current-thread runtime); public surface wider than needed. |
| 15 | nit | `crates/s3drive-winfsp/src/admission.rs:53-64` | `BridgeConfig::default()` derives worker threads from `available_parallelism()`, contradicting the module doc. |
| 16 | nit | `crates/s3drive-winfsp/src/bridge.rs:312-330,386-392` | A `submit` racing `shutdown` can wait out its deadline instead of returning `ShuttingDown`. |
| 17 | nit | `crates/s3drive-updater/src/config.rs:83-92`, `replace.rs:82-90` | Staging dir is not checked for reparse points; digest is not re-verified at replace time; `.prev` is never cleaned after success. |
| 18 | nit | `crates/s3drive-installer/src/manifest.rs:17-18` | The manifest's `version` means "installer that wrote this machine" but is used as the installed binary version. |

## Top five risks before release

1. Nothing mounts at logon (#1).
2. The update loop never terminates (#2).
3. A hung health check leaves no way back (#4).
4. `io_ms` is not the read/write deadline (#3).
5. The release documentation points the wrong way (#5).

## Test gaps

- No test that a configured deadline reaches `read_async`/`write_async`.
- No test that `[global].max_concurrent_requests` reaches the built bridge.
- No end-to-end two-process handshake test (`mount` then `unmount`).
- Live scenarios still missing: unmount with a read in flight, kill while
  mounted, share modes, attribute/time changes, a file above the multipart
  threshold, read-only refusal, deleting a non-empty directory.
- No staging ACL / reparse-point test; no byte-identity check at replace time.
- Updater: no "apply twice" test, no hanging-child test, no slow-body test.
- Manifest parsing is not table-aware.
- CI runs only the adapter's `compatibility` test with the feature; the CLI's
  live module never runs.

## What the audit confirmed as clean

- `thiserror` in libraries, `anyhow` only in the two binaries, no
  `unwrap`/`expect`/`panic!`/`todo!` outside tests in the new code.
- No background threads or timers; the bridge owns one runtime, mount/unmount
  block on events and a condvar, updater sleeps are bounded polls and retry
  backoff inside a foreground command.
- Shutdown order in `MountedVolume::unmount` matches the plan; `dispatcher_stopped`
  trips the same shutdown; unmount is idempotent and `Drop` delegates to it.
- Bridge: no `block_on` on the dispatcher path, bounded `mpsc` with `try_send`,
  per-class deadlines on the sync path, waiters released by `shutdown`.
- Updater: digest required and `sha256:`-only, exact asset match, size cap while
  streaming, digest compared before the rename, no service stop before a
  verified file exists, correct stop/start/health/rollback order, retries on 32
  and 1175 only, elevation proved by a real SCM open.
- Config: thread count and deadline ranges with monotonicity, unique drive
  letters, installer fills the new fields.
- Hygiene: no scratch-directory references, no agent identities, no secrets in
  the diff, DPAPI remains the only secret store, token only from the
  environment.
- Refactors keep public types and delegate cleanly; the only file above 600
  lines is the updater's `lib.rs`, 207 production lines against 447 test lines.

## Decisions taken in response

1. `mount --all` is removed from the CLI; the logon task names one mount, and
   multiple mounts run as multiple processes. The docs say so.
2. The updater owns the installed version in its own state file; it does not
   rewrite the installer manifest.
3. `apply` performs the swap itself; `docs/research/auto-update.md` is updated
   to describe the shipped flow.
4. In-flight unmount, kill-while-mounted, read-only refusal, non-empty directory
   delete and share modes are added to the live harness in this release; the
   multipart-threshold case lands with the provider conformance work.
