# Multi-volume mounts

How one machine runs several mounted buckets at once without turning the file
engine into a supervisor, without background timers, and without changing the
lifecycle a single volume already has.

## Decision

**One process per mounted volume stays the invariant. `s3drive mount --all`
becomes a thin launcher in the CLI that spawns `s3drive mount <name>` once per
configured mount, holds them in a Job Object, and blocks in a single
`WaitForMultipleObjects` until they are gone.**

Nothing in `s3drive-winfsp` or `s3drive-fs` changes. `MountedVolume` keeps being
the only thing that can take its volume down, the per-mount unmount event keeps
being the only stop channel, and the drain order stays as it is. The new code is
one module in `s3drive-cli` (`supervise/`, with `mod.rs` for the supervisor and
`system.rs` for the Windows spawn/job half) plus a `mounts` verb and an `--all`
fan-out for `unmount`.

Why this shape and not the others:

- the four places that start a mount unattended already say `mount --all`
  (`s3drive-service/src/autostart.rs`, `s3drive-installer/src/install.rs`,
  `repair.rs`, and the wizard frame in `docs/installer-preview.md`). Making
  `--all` mean "launch them all" fixes all of them at once;
- a failure stays inside one volume: a killed, hung or crashed volume is one
  process, exactly as today;
- the budget holds: the supervisor owns no runtime, no timer and no poll loop. It
  creates children, assigns them to a job, and parks in one wait call.

## What the code does today

> **Status:** this table is the state the design was written against and is
> kept as a record. The design has landed — see the CHANGELOG entries for
> multi-volume mounts. `docs/cli.md` describes the surface as it is now.

| Fact | Where |
| --- | --- |
| `mount --all` exists in the clap tree and is refused at runtime | `s3drive-cli/src/cli.rs`, `src/mount.rs` |
| The logon task, the installer and repair all launch `mount --all` | `s3drive-service/src/autostart.rs`, `s3drive-installer/src/{install,repair}.rs` |
| Consequence: the installed logon task cannot mount anything | the two rows above |
| The service body mounts nothing; it waits for the SCM stop token | `s3drive-cli/src/main.rs` |
| A mount is refused outside an interactive session | `s3drive-service/src/session.rs`, `src/mount.rs` |
| One named event per mount, session-local: `Local\s3drive-unmount-<name>` | `s3drive-cli/src/stop.rs` |
| `CreateEventW` ignores `ERROR_ALREADY_EXISTS`, so a second process would silently share one event object | `s3drive-cli/src/stop.rs` |
| Each volume builds its own adapter runtime (2-4 workers) | `s3drive-winfsp/src/state.rs`, `src/admission.rs` |
| Shutdown order: mount point away, bridge tripped, drain bounded, engine token, dispatcher stop | `crates/s3drive-winfsp/src/mount.rs` |
| `dispatcher_stopped(normally=false)` trips the bridge but does not end the process | `crates/s3drive-winfsp/src/mount.rs` vs `s3drive-cli/src/mount.rs` |
| Per volume: `mounts/<name>/index.db` + staging, cache at `cache/<name>` with `[cache].max_size` as its budget | `s3drive-cli/src/engine.rs` |
| L1 RAM is `clamp(max_size/10, 64 MiB, 256 MiB)` per volume | `s3drive-cli/src/engine.rs` |
| `[global].max_concurrent_requests` is applied per volume | `s3drive-cli/src/engine.rs`, `s3drive-winfsp/src/state.rs` |
| The updater stops the SCM service and then `ReplaceFileW`; a running image breaks the swap | `s3drive-updater/src/apply.rs`, `src/replace.rs` |

## The three candidates

### (a) One process, N `FileSystemHost` values

Technically possible, but per-volume lifecycle would move into `mount.rs` (the
fragile file), a partial start-up and a wait-any-of-N loop would add new state,
fault isolation gets worse (one process image, one abort for every volume), and
the saving is small: dispatcher pools, bridge runtimes, SQLite and L1 live in the
volume, not in the process.

### (b) Supervisor process, N children - recommended

`mount --all` spawns one `s3drive mount <name>` per configured mount, assigns
them to a Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, prints one line
per mount, and then blocks in a single `WaitForMultipleObjects`. `unmount --all`
fans out over the per-mount events as before.

Cost: one extra process per session (one thread parked in a wait call, no
runtime, no timers). Benefit: the unit of failure is unchanged, no core file
moves, and the unattended entry points need no change.

### (c) One scheduled task per mount, no supervisor

Best isolation, but moves state into the scheduler that the scheduler cannot keep
in sync: the document is machine-wide while tasks are per user, so adding or
renaming a mount leaves stale tasks. The right fallback only if a long-lived
supervisor is ruled out.

### Comparison

| Criterion | (a) one process | (b) supervisor | (c) task per mount |
| --- | --- | --- | --- |
| New code | ~250 lines inside `mount.rs` | ~200 lines in `supervise/` | ~150 across CLI, service, installer |
| Fault isolation | one fault can take all | one volume = one process | one volume = one process |
| Drain / unmount | one process drains N volumes | unchanged per volume, fan-out | unchanged per volume |
| Threads | 14/volume shared CLI runtime | 14/volume + 1 parked thread | 14/volume |
| Diagnostics | one PID for N volumes | N PIDs, parent visible | task instances |
| Config drift | none | none | tasks per user must be regenerated |
| WinFsp limits | no documented cap | 63 mounts per wait call | none |

## CLI surface

| Command | Behaviour |
| --- | --- |
| `s3drive mount` | one mount; the only configured one may omit the name (unchanged) |
| `s3drive mount NAME` | that volume, foreground (unchanged) |
| `s3drive mount --all` | launcher: one child per enabled configured mount; with exactly one, mounts in this process |
| `s3drive unmount NAME` | trips that volume's event (unchanged) |
| `s3drive unmount --all` | trips every configured mount's event, one line per mount |
| `s3drive mounts` | what is live in this session: name, letter, `up` / `not mounted` / `broken` |
| `s3drive status` | gains a per-mount `up`/`not mounted`/`broken` marker |

One quirk of the printed order worth knowing before scripting it: the metrics
endpoint is bound before the settling passes run, but the line that announces it
is printed after `mounted … on S:`, so a run reads `settling …`, `mounted …`,
`serving metrics on …`. The bind failing is still a mount error, which is why it
happens first.

Rules the implementation keeps:

- Named events stay per mount. `--all` is a fan-out over names, never a new
  global event; the session-local `Local\` prefix stays.
- `StopSignal::create` refuses a name whose event already exists.
- `mount --all` is idempotent: a mount whose event is already listening is
  reported as `already up` and no child is spawned.
- Children are spawned with the resolved document path
  (`--config <abs> mount <name>`).
- Exit codes: `0` every mount came up and every child ended with `0`; `4` the run
  finished but some mounts did not reach their target; `1` nothing configured or
  nothing could be started.

## Logon task, the service and updates

**Logon task: one task, unchanged.** `S3Drive-Mount` keeps name, `ONLOGON`,
`HIGHEST` and the `mount --all` command line. The supervisor stays alive for the
whole session, which also keeps the children alive through the job object.

**The service stays a session-0 placeholder.** It cannot mount and must not try.

**Updates.** `ReplaceFileW` fails while any process runs the installed image, so
an apply takes mounts down first:

1. `apply` runs `<binary> unmount --all` before stopping the service, bounded by
   `stop_timeout_secs`;
2. a non-zero result is reported, not retried: "a drive is still mounted; close
   the S3Drive drives and re-run the update";
3. after a successful swap the updater best-effort runs
   `schtasks /Run /TN S3Drive-Mount` when the task exists.

Known limit, documented rather than papered over: unmount events are
session-local, so an apply in session 1 cannot stop a mount in session 2; the swap
then fails and rolls back with a message that says why.

## Resource budget per volume

| Resource | Per volume | Note |
| --- | --- | --- |
| WinFsp dispatcher threads | `dispatcher_threads` (default 8, max 64) | explicit |
| Adapter runtime workers | 2-4 | `BridgeConfig::default` clamps to cores |
| CLI runtime workers | 2 | one runtime per mount process |
| Supervisor | 1 thread, 0 runtimes | parked in `WaitForMultipleObjects` |
| SQLite | one index + WAL per mount | own page cache |
| L2 disk | `cache/<name>`, capped at `[cache].max_size` per volume | N volumes -> up to N x max_size |
| L1 RAM | `clamp(max_size/10, 64 MiB, 256 MiB)` capacity per volume | capacity, not residency |
| In-flight S3 requests | `[global].max_concurrent_requests` per volume | one provider sees N x the cap |

Idle CPU is the thing to prove, not assume: the driver blocks in
`FSP_FSCTL_TRANSACT`, the supervisor blocks in `WaitForMultipleObjects`, and
nothing in this design adds a timer.

## Implementation plan

Six commits, serial (three touch `mount.rs`, `lib.rs`, `cli.rs`).

### 1. `feat(cli): unmount --all over configured mounts`

`resolve_targets(config, name, all) -> Vec<String>`; `unmount_in` iterates the
targets with one output line per mount. Partial success is `4`, nothing mounted
anywhere is `1`.

### 2. `feat(cli): list live mounts in this session`

`Command::Mounts` printing `name  letter  up|not mounted`; a listening name whose
letter is gone prints as `broken`. `status` adds the same marker.

### 3. `feat(cli): --all spawns a process per mount`

`supervise.rs` with a `Spawner`/`Child` trait pair for testability, the Windows
implementation, Job Object, bounded start-up check (30 s, 100 ms step), then one
`WaitForMultipleObjects`. `stop.rs` refuses an existing event. CI runs a live
multi-mount test in the `winfsp-live` job. Refuse more than 63 targets.

### 4. `fix(winfsp): a dead dispatcher ends the mount`

`dispatcher_stopped` trips the bridge but the process waits on the unmount event
forever, so a dead volume looks alive. Expose a cancellation token, select on it
in `wait_for_stop`, report `StopReason::Failed`, exit `1`.

### 5. `feat(updater): unmount everything before the swap`

`unmount --all` before `service.stop()`, typed `UpdateError::MountInUse` on a
failure, best-effort task restart after a healthy swap; docs updated.

### 6. `docs: multi-volume mounts`

This document, `docs/README.md`, `docs/cli.md` (replace "one volume at a time"),
`docs/installer.md`, `docs/installer-preview.md` (the frame becomes true),
`docs/faq.md`, `CHANGELOG.md`, `README.md`.

## Verification

Green means: `cargo test --workspace`, `cargo clippy --workspace --all-targets -D
warnings`, `cargo fmt --check`, plus `cargo test -p s3drive-cli --features
winfsp-host` and the `winfsp-live` job with `SDRIVE_LIVE_MOUNT=1` equivalent.

By hand on a machine with WinFsp 2.2 and two free letters: mount --all -> two
letters, two children, one supervisor; `mounts` from a second console shows both;
`unmount --all` brings both down and the supervisor exits 0; a second `mount
--all` reports `already up`; killing one child leaves the other usable; killing
the supervisor takes both letters; logon task reproduces the same; an update with
one mount up takes it down, swaps, and asks the task to restart; idle 60 s shows a
zero CPU delta for children and supervisor.

## Risks

| # | Risk | Mitigation |
| --- | --- | --- |
| R1 | A child outlives its supervisor and holds a letter | Job Object with `KILL_ON_JOB_CLOSE`; the supervisor is resident |
| R2 | The start-up check grows into a periodic poll | 30 s budget, 100 ms step, start-up only |
| R3 | Two processes share one event | `StopSignal::create` refuses an existing name; `--all` skips listening names |
| R4 | Disk and RAM budgets multiply silently | Documented per-volume semantics; aggregate line in `status` |
| R5 | An update with another session's mount live fails after the service stopped | `unmount --all` first, typed error, rollback; documented limitation |
| R6 | The start-up report is invisible for a scheduled task | `mounts` and `status` are the durable surface; file logging is a separate wave |
| R7 | A supervisor killed hard takes its children with it, so an `exclusive` mount never reaches its release and leaves the lock object behind | The lock's TTL and the stale takeover in [consistency and recovery](consistency-and-recovery.md#exclusive-mode-one-writer-by-a-lock-object): the next mount takes it over and names the dead holder |

**What not to do**

- Do not mount from the service or add a "service mounts for users" path.
- Do not put the supervisor into `s3drive-fs` or `s3drive-winfsp`.
- Do not add a global named event, and do not widen the event to `Global\`.
- Do not write runtime state under `%ProgramData%`.
- Do not capture child stdout through pipes just to prefix lines.
- Do not add restart-on-exit, backoff or health checks to the supervisor.
- Do not merge per-mount caches into one directory.

## Decisions taken

1. `--all` means every configured mount, and the config gains an `enabled` flag
   (default `true`); a disabled mount is skipped by `--all` and still mountable by
   name.
2. `[cache].max_size` stays a per-mount budget; `status` shows the aggregate.
3. `[global].max_concurrent_requests` stays per mount; the multiplication is
   documented, a machine-wide cap is a separate feature.
4. An update with a live mount in another session fails honestly and rolls back;
   no rename-the-image workaround in 0.1.
5. No extra verbosity flag on `mount --all`; `mounts` covers the question.
