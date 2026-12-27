# CLI reference

S3Drive ships as a single executable, `s3drive`. The same binary
contains the user commands and the Windows service entry point: the
service control manager starts it with `s3drive service run`, and the
same file serves the interactive commands.

## Implementation status

| Area | Status |
| --- | --- |
| Config, cache, status, doctor, service commands | implemented and tested |
| `mount` / `unmount` | implemented. Real mounting needs a build with the `winfsp-host` feature and WinFsp 2.2 installed; a build without the feature ends the command with the "engine not linked" exit code (3) and a hint to rebuild |
| Interactive installer wizard | `s3drive setup` runs the wizard from the `s3drive-installer` crate (install, reconfigure, repair, uninstall, unattended install). It is hidden from `s3drive --help` because setup is the thing a new user runs, and a copy of the exe named `installer.exe` reaches the same code |
| Updating | `s3drive update check` / `s3drive update apply` from the `s3drive-updater` crate: exit 10 when a newer release exists |
| Metrics | `s3drive metrics` prints this process's Prometheus scrape text; `--serve ADDR` exposes it as `/metrics`; `s3drive mount --metrics-listen ADDR` serves a live volume's counters from inside the mounting process. All need a build with the `metrics` feature - see [Reading metrics](#reading-metrics) |
| Pool commands | `s3drive pool …` implemented and tested on the chunk storage model: the pool document, the chunk catalog, and the verbs that move pieces between members - see [`s3drive pool`](#s3drive-pool) |

Exit codes are part of the contract, because scripts and scheduled tasks
branch on them:

| Code | Meaning |
| --- | --- |
| `0` | success |
| `1` | plain failure: configuration, I/O, a refused operation, `doctor` findings, a probe that never reached the endpoint |
| `2` | the command line did not parse (clap prints its own usage error) |
| `3` | "engine not linked" — the mount needs a build with `winfsp-host`; only reachable in a build without it |
| `4` | the command ran to the end, but part of what it was asked for did not reach its target: `setup` steps that failed, a `mount --all` run where some mount did not come up, an `unmount --all` where a letter held on, `cache pin` that matched no cached block, `cache prefetch` with failed or cancelled blocks |
| `5` | `s3drive probe` ran and the endpoint is not proven to write (`conditional_writes` did not come back confirmed) |
| `10` | `s3drive update check` found a newer release |
| `20` | a `pool` verb refused the pool document itself: it would not load, or a key in it is wrong — the message names the key |
| `21` | a `pool` verb needed a member and the member did not answer |
| `22` | a `pool` verb was refused for capacity: the pool would over-account, or cannot state a total at all |
| `23` | `pool member remove` / `drain` / `detach` refused: the member still holds pieces, so dropping it would drop the only record of where those bytes are |
| `24` | `pool catalog restore` refused: the snapshot document and the journal it is checked against disagree — the control records in the bucket failed a MAC, an epoch or a digest check, or a piece object a live generation references disagrees with the catalog (missing on its member, wrong size, wrong etag) |
| `25` | integrity: a manifest does not match the digest the catalog recorded, or a piece/EC check failed — what `pool verify`, `pool repair` and `pool migrate` report as unreadable rather than paper over |
| `26` | a chunk-model refusal: a protection the declared failure domains cannot support, a control member without usable sealed credentials, a v2 catalog that needs `pool migrate` first, `pool gc` while the pool is mounted, or another precondition of the chunk verbs |

`2` and `4` are deliberately different: a wrapper can tell "you typed it wrong"
from "it ran and something failed". `setup` uses `0` for "everything done" and
`4` for a run that finished with failed steps; it never answers `2` itself.
`metrics` follows the same rule: `0` whether it printed the scrape, served
until interrupted, or said that this build has no metric surface at all; `1`
when `--serve` was refused or the port would not bind. `5` is its own code
for the same reason `3` is: "the probe ran and this endpoint cannot guard a
write" is neither a successful run nor a broken one, and a script that sets up
a read-only archive bucket branches on exactly that number.

The pool block (`20`-`26`) extends the same idea one level down. A script
driving a pool has to tell "the document is wrong" from "an endpoint is
down" from "the pool is out of room" from "the bytes disagree with their
digests" without parsing prose, and `1` cannot say all four. The numbers
start at `20` so they cannot be confused with the
single-digit codes above, nothing else in the CLI reuses them, and a pool
refusal that is not one of the seven is still a plain `1`.

## Commands

```
s3drive [--config PATH] <command>
```

`--config` is global and overrides the machine-wide default
configuration path (under `%ProgramData%`; the `S3DRIVE_*` environment
overrides apply on top of the document, never instead of it).

| Command | Purpose | Notes |
| --- | --- | --- |
| `s3drive config validate` | Check the configuration document and print a summary | reports what is wrong and where |
| `s3drive config show` | Print the effective configuration, with `S3DRIVE_*` overrides applied | the document as the service would see it |
| `s3drive cache inspect` | Report what the on-disk block cache holds: entries, total bytes, how much of it is dirty or pinned | read-only |
| `s3drive cache clear [--dir PATH]` | Remove clean cache blocks | requires explicit `--yes`; dirty and pinned data is never touched |
| `s3drive cache pin <path> [--mount NAME]` | Keep a path's cached blocks: eviction stops at them | works on the block directory, so the volume does not have to be mounted; see [Pinning and prefetching](#pinning-and-prefetching) |
| `s3drive cache unpin <path> [--mount NAME]` | Hand a path's pinned blocks back to eviction | the bytes become reclaimable in the same call |
| `s3drive cache prefetch <path> [--mount NAME]` | Fetch a path's blocks into the cache before something reads them | needs the bucket and an unmounted volume; Ctrl+C stops it and keeps what was fetched |
| `s3drive conflicts list [NAME] [--json]` | The writes that found somebody else's version: id, file, both copies, size, age | read-only, opens no engine; only parked records are open — see [Resolving conflicts](#resolving-conflicts) |
| `s3drive conflicts resolve <NAME> <ID> --keep local\|remote` | Keep one side of a conflict and settle the file | needs the bucket and an unmounted volume; `local` re-uploads the copy under the revision the bucket reports, `remote` adopts it; the copies stay in the area |
| `s3drive status [NAME] [--json]` | Config, service, cache and the state each volume left on disk: journal, staging, conflicts, cache shard, recovery - and the pool's chunk numbers when the document has one | read-only, opens no engine; `--json` is a stable schema (`schema: 2`, see [Status and the engine state](#status-and-the-engine-state)); an invalid document exits 1 |
| `s3drive doctor [--bundle DIR]` | Pre-flight: version, config, free drive letters, the provider profile, endpoint reachability (TCP connect, 3-second timeout), and five engine-state checks | one PASS/WARN/FAIL line per probe; exit 1 only when something failed, warnings do not fail a run; a mount nobody probed is a WARN with `s3drive probe --mount X --write` in the line; `--bundle` also writes a support folder — see [Sending a report](faq.md#how-do-i-send-a-report) |
| `s3drive probe [--mount NAME] [--write]` | Measure what this endpoint supports and print the `[capabilities]` profile | read-side checks a scratch object under the mount's prefix; `--write` also measures the write side — including whether a delete honours `If-Match` — and records the profile in the document (backup, atomic rename, diff) — see [Provider capabilities and keys](#provider-capabilities-and-keys); exit 5 when the endpoint is not proven to write |
| `s3drive metrics [--serve ADDR [--allow-remote]]` | Print this process's metric surface, or serve it as `/metrics` | needs a build with the `metrics` feature; prints "not enabled in this build" and exits 0 without it; `--serve` is loopback only unless `--allow-remote` — see [Reading metrics](#reading-metrics) |
| `s3drive service install [--start auto\|demand] [--autostart]` | Register the Windows service with the SCM | `--autostart` also installs the logon task that mounts drives for interactive users; `s3drive setup` installs the logon task by default, because the service itself mounts nothing yet |
| `s3drive service uninstall` | Remove the service registration | |
| `s3drive service start` / `s3drive service stop` | Start or stop the service through the SCM | |
| `s3drive service status` | Query the service state | |
| `s3drive service autostart enable\|disable\|status` | Control the per-user logon task | the logon task is the only mode that can mount a drive letter; session 0 has none |
| `s3drive mount [NAME] [--all] [--readonly] [--sweep] [--no-recover] [--rebuild-index] [--metrics-listen ADDR [--allow-remote]]` | Bring a configured volume online: a mount table, or the pool | `mount NAME` is a foreground process that owns the volume until it stops, and settles what an earlier crash left behind before the volume appears (see [Mounting a drive](#mounting-a-drive)); `--readonly` is a pool flag (see [Mounting the pool](#mounting-the-pool)); `mount --all` is a launcher that runs one such process per enabled volume and supervises them (see [Several volumes at once](#several-volumes-at-once)); `--rebuild-index` imports what the index does not know yet before recovery (see [Indexing a bucket that already has files](#indexing-a-bucket-that-already-has-files)); `--metrics-listen` serves the live volume's `/metrics` from this process (see [Reading metrics](#reading-metrics)); needs the `winfsp-host` feature |
| `s3drive unmount [NAME] [--all]` | Take a mounted drive down | signals the mounting process and waits for the letter to disappear; `--all` does that for every configured mount, one line each; same feature requirement as `mount` |
| `s3drive namespace rebuild [NAME] [--json]` | Walk the bucket and import what the index does not know yet | works without a mounted volume (it opens the index file directly); progress every 25 pages, Ctrl+C stops the walk and keeps what was imported (exit `4`); `--json` prints one document for a script — see [Indexing a bucket that already has files](#indexing-a-bucket-that-already-has-files) |
| `s3drive namespace restore [NAME]` | Rebuild a managed tree from the catalog in the bucket | the recovery path when the local index is gone; writes into an empty index only and refuses a snapshot that disagrees with the per-entry records — see [Recovery after a reinstall](architecture/consistency-and-recovery.md#recovery-after-a-reinstall) |
| `s3drive mounts` | What is mounted in this session: name, letter, `up` / `not mounted` / `broken`, and one line per configured mount | read-only, asks the per-mount stop event and the drive letter; no thread, no timer |
| `s3drive pool <verb>` | The pool document and the chunk catalog: one volume over one or more buckets, stored as immutable chunks | document edits, read-only reports, and the verbs that move and repair pieces - see [`s3drive pool`](#s3drive-pool) |
| `s3drive service run` | The SCM entry point | not a user command; the SCM invokes it |

## Status and the engine state

`status` answers three questions on one screen: is this machine set up, is the
service running, and what did the mount engine leave unfinished. The first two
and the cache line have always been there; the `engine` block is new and is
read **without opening an engine** — the index is opened read-only (WAL, so a
running writer is not blocked), the staging registry rows are checked against
the files they point at, the conflict area is listed, and the block cache
directory is scanned with the same code `cache inspect` uses. No thread, no
timer, no network.

```console
s3drive status
```

```text
config:   C:\ProgramData\S3Drive\config.toml (1 mounts)
          production: https://s3.example.com -> S: (up)
service:  running
cache:    C:\ProgramData\S3Drive\cache (12 blocks, 48.0 KiB)
engine:   production
          index:     C:\ProgramData\S3Drive\mounts\production\index.db (128 entries)
          journal:   2 open, 1 staged, 1 uploading, oldest 15m
          staging:   1 dirty file, 4.0 KiB, 1 pinned, oldest 15m
          conflicts: no open conflicts, 2 decided
          cache:     disk layer ok (12 blocks, 48.0 KiB), 1 dirty, 1 pinned
          recovery:  no recovery pass recorded
```

What each line means:

| Line | Where it comes from |
| --- | --- |
| `index` | `mounts/<name>/index.db`. `not created yet` means this mount has never run; `unreadable: …` means the file is there and the reader refused it |
| `journal` | operations not yet `cleaned`, by state, with the age of the oldest one |
| `staging` | registered dirty and pinned files, and their bytes. `corrupt` is the condition the engine refuses as `StagingCorrupt`: a registered file that is gone, or shorter than the registry recorded |
| `conflicts` | `mounts/<name>/conflicts`, the area the consistency layer parks rejected writes in. Only `parked` records are open |
| `cache` | the mount's shard of the block cache. `degraded (…)` means the block directory cannot be read and the engine would run from L1 and the network only |
| `recovery` | what previous recovery passes left in the journal: their retry stamp. A pass that finished leaves nothing behind, so a clean machine reads `no recovery pass recorded` |

Two things this screen deliberately cannot tell you. The cache's
`write_failures` counter lives in the process that owns the engine, so a
one-shot probe reports it as `null` rather than inventing a zero. And recovery
reports are not persisted: a pass that recovered three operations and failed on
none leaves the same trace as a pass that had nothing to do, because both end
with a clean journal. The outcomes of the last pass are in the log.

`S3DRIVE_CACHE_DIRECTORY` and the `[cache] directory` from the document decide
which cache root is inspected, in that order.

### JSON

`s3drive status --json` prints the same report as one document. The schema is
stable and versioned: fields may be added, `schema` changes only when an
existing field changes meaning.

```console
s3drive status production --json
```

```json
{
  "schema": 2,
  "config": {
    "path": "C:\\ProgramData\\S3Drive\\config.toml",
    "state": "ok",
    "problem": null,
    "mounts": [
      {
        "name": "production",
        "endpoint": "https://s3.example.com",
        "bucket": "b",
        "drive_letter": "S:"
      }
    ]
  },
  "service": { "state": "running", "problem": null },
  "cache": {
    "root": "C:\\ProgramData\\S3Drive\\cache",
    "present": true,
    "entries": 12,
    "total_bytes": 49152,
    "problem": null
  },
  "engine": [
    {
      "mount": "production",
      "index": {
        "path": "C:\\ProgramData\\S3Drive\\mounts\\production\\index.db",
        "present": true,
        "entries": 128,
        "problem": null
      },
      "journal": {
        "open": 2,
        "pending": 0,
        "staged": 1,
        "uploading": 1,
        "committed": 0,
        "newest_age_seconds": 12,
        "oldest_age_seconds": 900,
        "problem": null
      },
      "staging": {
        "dirty_files": 1,
        "dirty_bytes": 4096,
        "pinned_files": 1,
        "pinned_bytes": 4096,
        "oldest_dirty_age_seconds": 900,
        "corrupt": 0,
        "corrupt_examples": [],
        "problem": null
      },
      "conflicts": {
        "area": "C:\\ProgramData\\S3Drive\\mounts\\production\\conflicts",
        "open": 0,
        "total": 2,
        "corrupt": 0,
        "oldest_open_age_seconds": null,
        "problem": null
      },
      "cache": {
        "root": "C:\\ProgramData\\S3Drive\\cache\\production",
        "present": true,
        "l2_available": true,
        "entries": 12,
        "total_bytes": 49152,
        "dirty_entries": 1,
        "pinned_entries": 1,
        "malformed_entries": 0,
        "orphan_data_files": 0,
        "write_failures": null,
        "problem": null
      },
      "recovery": {
        "retried": 0,
        "max_retries": 0,
        "newest_retry_age_seconds": null
      }
    }
  ],
  "pool": null
}
```

`pool` is `null` when the document has no `[pool]` table, or the same
report `s3drive pool status --json` prints (schema 3 inside it) when it
does and the name asked for is the pool's. That report carries, beside
the four capacity numbers: the chunk usage — logical, unique, stored data
and parity, physical — the file/chunk/piece/generation counts, open
transactions and piece intents (with the stale counts and the oldest
age), GC candidates with an estimate and the age of the oldest, the
allocation numbers under the default protection, the declared failure
domains, the `[pool.chunks.rules]` table, and one line per member with
its health, lifecycle and numbers. It also carries the pool's overall
`state` (`healthy`, `degraded`, `not measured`) and the `reasons`: a
member whose health is not `healthy`, or open work left untouched for
longer than the recovery window. A catalog that cannot be read (schema
v2, corrupt) is reported as a `problem` on the block and the command
still exits 0 — `status` reports, `doctor` is the check that fails.

Conventions that hold across the document:

- `state` is one of `ok`, `missing` (the document is not created yet),
  `not_installed`, `stopped`, `start_pending`, `stop_pending`, `paused`,
  `other`.
- `problem` is `null` when the section was read, and the reason when it was
  not. A section with a `problem` keeps whatever it could read (`present`,
  `entries`) and leaves the rest at zero.
- Ages are **seconds**, never timestamps: `null` means the section had nothing
  to age (no open operation, no dirty file), not "unknown time".
- `engine` holds one entry per mount, sorted by name; `status NAME` narrows it
  to the one entry.

### Doctor

`doctor` runs the same probes as pass/warn/fail lines and adds five engine
checks per mount:

| Check | PASS | WARN | FAIL |
| --- | --- | --- | --- |
| `journal (<name>)` | no open operations | operations still open, with states and the oldest age | the index or the journal cannot be read |
| `staging age (<name>)` | nothing staged, or staged recently | dirty files nobody has touched for 24 hours | — |
| `staging integrity (<name>)` | every registered file matches its row | — | a registered file lost bytes or is gone |
| `block cache (<name>)` | blocks readable | the block directory is unusable (L1 + network), or malformed/orphaned blocks | — |
| `conflicts (<name>)` | no open conflicts | records waiting for a decision | the conflict area cannot be read |

Exit codes: `0` when nothing failed — a WARN is a machine working correctly
with something worth knowing — and `1` when at least one check failed, with the
same findings already printed. The summary line counts both:
`9 checks, 1 failed, 0 warnings`.

Two of the mount checks read the capability profile rather than files on
disk. A mount nobody probed is a WARN that names
`s3drive probe --mount <name> --write`, and a mount whose profile
confirms conditional writes but leaves `conditional_delete` unanswered
warns too — commits are guarded, but garbage collection and piece moves
defer their deletes until the axis is measured or stated.

When the document has a `[pool]` table, eleven pool checks run after the
mount checks. They read what is on this machine — the document, the pool
catalog and the control member's sealed key file; the one check that has
to reach a bucket (the legacy journal probe) lists one page with a
three-second budget and reports "not checked" when it cannot ask:

| Check | PASS | WARN | FAIL |
| --- | --- | --- | --- |
| `pool catalog (<name>)` | the catalog is schema v3, with its file/chunk/piece counts | — | the catalog is v1 or v2 (the line names `s3drive pool migrate <name>`), newer than this build, unreadable, or missing where one was expected |
| `pool registry (<name>)` | every member of the document has a catalog row | a member the catalog does not know yet (the next mount syncs it), or a catalog row the document dropped (it keeps counting in Used until it is drained and detached) | — |
| `pool control key (<name>)` | the control member's sealed credentials decrypt, so the chain key can be derived | — | no usable sealed credentials, or the control member signs with the SDK chain (`use_installer_credentials = false`) — the line says how to seal them |
| `pool control writes (<name>)` | the control member states `conditional_writes = "confirmed"` | — | anything else: the control plane writes heads and journal records with `If-Match`, and the pool refuses to mount without it |
| `pool conditional delete (<name>)` | every member states `conditional_delete = "confirmed"` | members whose answer is not confirmed: garbage collection, piece moves and `import --remove-source` defer deletes on them; the line carries the `pool member probe … --write` / `member update --conditional-delete confirmed` recipe | — |
| `pool domains (<name>)` | the declared failure domains cover the default protection and every rule | a shortfall (the load-time refusal names the same thing) | — |
| `pool journal (<name>)` | no open chunk transactions or piece intents | open work, with the stale count and the oldest age | — |
| `pool gc (<name>)` | no GC candidates | a configured `gc_grace_hours` of 0 (a sweep would delete a chunk the moment it becomes unreachable — the line names the key and the remedy), or candidates, with the estimate and whether the oldest is inside or past the grace | — |
| `pool ledger (<name>)` | every member's `indexed_used` is the sum of its piece bytes | — | a member whose ledger disagrees with its piece rows: a write path that forgot its hook, not a rounding difference |
| `pool refs (<name>)` | every live generation agrees with its refs, every ref with its chunk row | — | a local disagreement (the line points at `pool verify`) |
| `pool legacy journal (<name>)` | no old `.s3drive/journal/` records in the control member's bucket | some are still there (harmless — the chunk control plane ignores them) | — |

### The support bundle

`doctor --bundle DIR` writes everything above into a folder, for the case where
the machine cannot explain itself over the phone:

```console
s3drive doctor --bundle C:\Users\me\Desktop\s3drive-report
```

| File | What it holds |
| --- | --- |
| `version.txt` | the build, its target and the features compiled in |
| `config.toml` | the document as this build reads it: the parsed config re-printed, so it is the effective one. Lines that name a key are dropped — see below |
| `config.error.txt` / `config.missing.txt` | instead of `config.toml`: why it did not load (the parser's excerpt is left out; it quotes the line it choked on), or that there is no document at all |
| `status.json` | the `status --json` document: config, service, cache, per-mount engine state |
| `doctor.txt` | the report above, endpoint checks included |
| `mounts.txt` | one line per configured mount and its presence |
| `logs.txt` | this build logs to the Windows event log, never to a file, so the file says that instead of pretending to be empty |
| `metrics.txt` | the metric surface of this process, or the sentence saying the build has no `metrics` feature |
| `install-manifest.toml` / `install-manifest.txt` | what setup put on the machine, or that setup never ran here |
| `pool.json` | the pool's diagnosis on an allowlist of fields, when the document has a `[pool]` table: the pool summary and its state, the catalog's identity (path, schema, epoch, seq), the chunk usage and allocation numbers, the capacity block, one line per member with its health and numbers, the declared domains, the rules and the `[pool.chunks]` knobs. No endpoint, bucket, prefix, object key or sealed value has a field to land in; a document without a pool gets a file that says so |
| `bundle.json` | the list of the files above (`schema: 2`, tool, version, names and sizes). It does not list itself |

The folder is a directory, not an archive: Windows has no `tar`, and zipping is
the recipient's one click. What it never contains: S3 keys, the DPAPI file or
its contents. Keys live in `credentials.dpapi` and are never part of the
document; anything that came from a hand-edited file is passed through a
line filter that drops every line naming a key (`access_key`, `secret_*`,
`password`, `*_key`, …). Attaching the folder to a ticket is safe by
construction, and the `config.toml` it carries is the document that was in
effect, not a screenshot.

The bundle needs no bucket, no mounted volume and no working config: a document
that does not parse becomes a finding, and only a filesystem that refuses the
directory fails the command. The exit code is the report's: `0` clean, `1` with
a failed check — and the folder is written either way, because the run that
needs it most is the failing one.

## Resolving conflicts

A commit that finds somebody else's version is never a silent overwrite. With
the default `on_conflict = "manual"` the volume parks the write, copies the
local bytes into `%ProgramData%\S3Drive\mounts\<name>\conflicts`, and hands the
application `STATUS_FILE_LOCK_CONFLICT`. `status` and `doctor` report the count;
`conflicts list` shows the details:

```console
s3drive conflicts list
```

```text
1 open conflict in C:\ProgramData\S3Drive\mounts\production\conflicts
  0193ab7e-4f2c-7c31-9a55-6a0b2f7c1d40
    file:    .s3drive/data/0193ab7e-4f2c-7c31-9a55-6a0b2f7c1d40
    yours:   C:\ProgramData\S3Drive\mounts\production\conflicts\0193ab7e-...local (48.0 KiB)
    theirs:  revision 5f2c9d... in the bucket
    opened:  2h 5m ago

decide with: s3drive conflicts resolve <NAME> <ID> --keep local|remote
```

`--keep local` uploads the `.local` copy over the object, guarded by the revision
the bucket reports now, and lands that revision in the index. `--keep remote`
adopts what the bucket holds and releases the staging copy. In both cases the
`.local` copy stays in the area, and `--keep local` first writes a `.remote` copy
of the version it replaces — a decision never deletes the losing version. The
record is closed last: if the upload or the adoption fails, the conflict is still
listed.

Resolving needs an unmounted volume: the command opens the mount's engine for one
operation and changes the index, which a live mount holds in memory. Unmount,
resolve, mount again.

`on_conflict = "local"` and `on_conflict = "remote"` make the same decision
without a person, and a record still shows up in `status` when an automatic
policy could not see the bucket's side and stopped instead of guessing.

## Pinning and prefetching

Two cache features are about a *file*, not about a block: keeping it and
fetching it. Both work from a logical path inside a mount, and both resolve
that path through the mount's own index — a path the index has never seen
answers "not in this mount's index yet" instead of doing nothing quietly. Mount
a volume once (or list the directory) so the path is known.

```console
s3drive cache pin photos/2024
s3drive cache pin docs/report.pdf --mount work
s3drive cache unpin photos/2024
s3drive cache prefetch photos/2024
```

A path may name a file or a directory; a directory means every file under it.
Pinning marks the blocks the cache *already holds* for those files, so eviction
never takes them (dirty blocks are left alone — staged bytes are protected by
their own flag). It does not download anything: pair it with `prefetch` when
the bytes are not cached yet.

Prefetch is the downloading half. It opens the same store, block size and
budgets a mount would use and fetches the blocks the cache is missing, under the
cache's own prefetch semaphore (4 in flight by default). Already-cached blocks
are counted, not refetched. Ctrl+C stops the run and keeps whatever was fetched.
Run it while the volume is **not** mounted: it opens the cache directory the
same way a mount does.

Neither verb needs a mounted volume, and neither is required for correctness —
the cache is an optimisation and every block on disk is re-downloadable.

| Outcome | Exit code |
| --- | --- |
| the command ran and did what was asked | `0` |
| `pin` matched no cached block (nothing is kept, so the goal was not reached), or `prefetch` had blocks fail or was cancelled | `4` |
| the mount name, the path or the index is wrong; the cache directory refuses the write | `1` |

Unpinning something that was not pinned is a success: there is nothing to undo.
That is why only `pin` treats "matched nothing" as unfinished.

### `pins` in the document

A path that should *always* be local goes in the configuration, and the mount
applies it on the way up:

```toml
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "my-projects"
namespace = "native"
pins = ["photos/2024", "docs/report.pdf"]
```

Paths are relative to the mount root and use `/`. At mount, each pinned file is
warmed (missing blocks fetched) and then pinned, before the volume letter
exists, so the first read is a local one. The mount prints what it kept:

```text
pins: 1 file in production, 6 blocks (1.5 MiB) kept in the cache
```

Warming is bounded by `cache.max_size`: a pinned file that would push pinned
data past that budget is skipped with a line naming it and the budget, rather
than leaving the cache permanently over its limit. `s3drive status` shows the
result — `2 pinned (4.0 KiB)` in the mount's cache line — so the cost is
visible without opening an engine.

## Mounting a drive

`s3drive mount` runs in the foreground: it opens the engine, mounts the
volume, prints one line saying so, and then waits. The volume lives in
this process, so when it goes, it goes cleanly — mount point away,
admitted work drained, engine stopped.

Prerequisites:

- a build with the feature: `cargo build -p s3drive-cli --features
  winfsp-host`. The feature pulls in the WinFsp bindings and needs
  `libclang` at build time; the plain `cargo build --workspace` keeps
  working without it.
- [WinFsp](https://winfsp.dev/) 2.2 installed on the machine. A missing
  runtime is a named mount error, not a mystery status code.
- an interactive session — see [Service and sessions](#service-and-sessions).

```console
s3drive mount production
settling the work an earlier run left behind in production (Ctrl+C gives up)
recovery: 4 recovered, 0 failed, 1 skipped
orphans: 2 files (8.0 KiB) (dry run; pass `s3drive mount --sweep` to remove them)
interrupted writes: 2 examined, 1 resumed, 0 rolled back, 1 cleaned, 0 conflicts, 0 failed
mounted production on S: (8 dispatcher threads, 64 concurrent operations)
  waiting for `s3drive unmount production` or Ctrl+C
```

### What a mount settles first

A crash leaves journal operations open and staging files with nobody's
name on them. A volume that came up on top of that would show sizes older
than the bytes on disk, so `s3drive mount` clears the wreckage before the
drive letter exists, in this order:

1. for a pool, its own journal first: the chunk recovery pass settles the
   piece intents and chunk transactions an earlier process left behind,
   and `--sweep` also clears stale chunk spool directories and uploads
   nothing can resume. This pass never deletes a member's bytes; the
   full matrix is on
   [the chunk storage page](architecture/chunks.md#recovery-what-a-crash-settles);
2. the consistency pass settles the fs journal by policy — staged bytes are
   resumed (and pinned) or discarded, a `committed` operation releases its
   local copy, a multipart upload past its grace is aborted;
3. the orphan sweep counts what nothing claims — staging files no
   operation references, and uploads no operation owns;
4. the engine's own scan finishes the puts the first pass handed back, so
   the size Windows shows is the size that was written.

The mount prints one line per pass (see the sample above: the lines
after `settling` are exactly those steps — or a warning when recovery is
off).

| flag | what it changes |
| --- | --- |
| (none) | settle the journal, count the leftovers, finish the interrupted writes |
| `--sweep` | the same, and remove what the orphan sweep finds: staging files nothing references and multipart uploads nobody owns that are past their grace. Nothing that is still owed (dirty) or in use (pinned) is touched — the sweep re-reads the registry immediately before every delete |
| `--no-recover` | mount on top of whatever is there, for diagnostics. Sizes can be older than the bytes on disk and staging keeps growing; the mount prints a warning saying so. Combines with nothing: `--no-recover --sweep` is a usage error |
| `--rebuild-index` | walk the bucket and import what the index does not know yet, before the recovery passes and before the drive letter exists. Explicit by design: a large bucket makes a mount slow, and a pass that fails is a mount error (mount without the flag to start from the index as it is). Refused with `--all` — one pass belongs to one volume. On a pool the walk imports nothing (a pool's keys are the catalog's, not path-shaped): the pool's own pass is `s3drive pool rebuild-index`. See [Indexing a bucket that already has files](#indexing-a-bucket-that-already-has-files) |
| `--metrics-listen ADDR` | serve this volume's live `/metrics` from the mounting process (needs a `metrics` build; loopback unless `--allow-remote`). Refused together with `--all`, whatever the mount count: a supervised run spawns children and none of them owns the endpoint; see [Reading metrics](#reading-metrics) |

The bucket is optional throughout: everything except aborting remote
uploads is local work, so a mount whose endpoint is unreachable still
settles the journal, counts what is on this disk, and comes up. When the
bucket does not answer, the orphan line says the upload half was not
checked rather than failing the mount.

One volume at a time per process: `mount <name>` never mounts a second
volume, because the volume owns its letter, its dispatcher and its grant
to the driver. With a single configured mount the name may be omitted. An
endpoint that cannot be reached is deliberately not a mount failure: the
volume comes up, and the first read surfaces the connection problem as a
Windows error the application understands. What does stop the mount: a
drive letter somebody else already holds, the missing WinFsp runtime, a
dispatcher that will not start, or — for `consistency = "exclusive"` — a
namespace another exclusive mount holds (see
[consistency and recovery](architecture/consistency-and-recovery.md#exclusive-mode-one-writer-by-a-lock-object)).
An exclusive mount also needs the bucket to answer at start, because its
lock is a conditional create.

`unmount` works between processes. The mounting process listens on a
session-local named event; `s3drive unmount` sets it and waits up to 30
seconds for the letter to disappear. If the letter is still in use after
that — an operation may still be finishing — the command says so and can
be run again. Unmounting a name nobody mounted reports "nothing is
mounted" rather than pretending the drive came down. On the way down the
mount drains admitted work (bounded by the commit deadline plus a
minute); if work was still inside the store, it finishes on its own and
the unmount output says so. Ctrl+C takes the same clean path down.

A mount whose WinFsp dispatcher dies on its own — the driver was unloaded,
or the volume failed — releases its letter and exits `1` instead of
sitting there looking alive. That is what `mounts` reports as `broken` in
the seconds before the process is gone.

## Indexing a bucket that already has files

A mount starts from an empty local index. That is the honest default, but it
means a bucket somebody else filled — an existing S3 workflow, another tool,
last year's uploads — looks like an empty drive. Nothing guesses on your
behalf: the index is built by an explicit pass.

```console
s3drive namespace rebuild production
  1000 objects on 1 page, 987 files and 13 directories so far
  1043 objects on 2 pages, 1030 files and 13 directories so far
  ...
production: indexed 41207 objects on 44 pages: 40986 files and 221 directories added, 0 already known
```

Native mounts get the tree: paths from keys, sizes and etags from the listing,
the bucket's `LastModified` as the file time. A key Windows cannot represent is
counted (and a few are named) rather than renamed. A managed mount gets a
report and no entries — its keys are ids, not paths, and `namespace restore`
is how its tree comes back:

```console
s3drive namespace rebuild production
production: indexed 41207 objects on 44 pages: 0 files and 0 directories added, 0 already known; 40986 service objects skipped, 221 foreign objects left alone
```

Rules the verb keeps:

- **idempotent.** Every name is looked up before it is created; a second run
  imports nothing and says so (`… already known`). Running it again after an
  interrupted pass is the expected way to finish one.
- **stoppable.** Ctrl+C stops the walk between pages, keeps what was already
  imported, and exits `4` — the same "ran, did not reach the target" code the
  rest of the CLI uses.
- **it does not mount.** The index file is opened directly, so the pass works
  on a machine where the volume cannot be mounted right now. Do not run it
  against a volume that is up: two processes writing one index is exactly what
  the lock in `consistency = "exclusive"` exists to prevent.
- **it does not rewrite what it knows.** A file another client overwrote keeps
  its indexed size until the next open (with `revalidate_on_open`) or the next
  commit. A rebuild answers "what is missing", not "what moved".

The same pass, run as part of a mount — useful on the first mount of an
existing bucket, when you would rather not run two commands:

```console
s3drive mount production --rebuild-index
walking the bucket behind production to import what the index does not know yet (Ctrl+C stops the walk; the import so far stays)
  1000 objects on 1 page, 987 files and 13 directories so far
production: indexed 41207 objects on 44 pages: 40986 files and 221 directories added, 0 already known
mounted production on S: (8 dispatcher threads, 64 concurrent operations)
```

Here the walk happens first, then the recovery passes, then the letter. A walk
that fails fails the mount (with the reason and a hint to mount without the
flag), because a volume that silently skips the indexing you asked for is
worse than one that did not start. `--rebuild-index` and `--all` are refused
together: one pass belongs to one volume.

`--json` prints the report as one document, for a script:

```console
s3drive namespace rebuild production --json
{
  "mount": "production",
  "mode": "native",
  "pages": 44,
  "objects": 41207,
  "files": 40986,
  "dirs": 221,
  "already_known": 0,
  "service": 0,
  "foreign": 0,
  "unsafe_names": 0,
  "unsafe_examples": [],
  "cancelled": false
}
```

## Several volumes at once

`s3drive mount --all` is a launcher, not a second kind of mount. It starts
one `s3drive mount <name>` process per **enabled** configured mount, holds
them all in one job object, and blocks in a single wait call until they are
gone. Nothing about a single volume changes: same process per volume, same
stop event, same drain order.

```console
> s3drive mount --all
alpha on S: starting (pid 8124)
beta on T: starting (pid 8308)
alpha: up
beta: up
supervising 2 mounts; `s3drive unmount --all` or Ctrl+C takes them down
```

Rules it keeps:

- **one process per volume.** A killed, hung or crashed volume is one
  process, exactly as with `mount <name>`;
- **one job object.** `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`: if the
  supervisor dies — a crash, Task Manager, a logoff that never delivers
  Ctrl+C — its mounts go with it and no drive letter is left behind;
- **a bounded start check.** For at most 30 seconds, every 100 ms, it asks
  whether each mount's stop event exists and whether its child is still
  alive. That is the only poll in the design; after it, the supervisor is
  one thread in one `WaitForMultipleObjects`, costing nothing while the
  volumes are up;
- **idempotent.** A mount that is already listening is reported as
  `already up` and no second process is started for it — two processes
  would share one stop event and fight over one letter;
- **with exactly one enabled mount** it mounts in this process, so a
  single-volume install behaves exactly as before (`--metrics-listen` stays
  refused with `--all` even then — see the mount flags table above).

Exit codes:

| Code | Meaning |
| --- | --- |
| `0` | every enabled mount came up and every child ended with `0` |
| `4` | the run finished, but some mount did not reach its target |
| `1` | nothing could be started, or no mount is enabled |
| `3` | this build has no `winfsp-host` feature; a supervised child exits with it, and the supervisor reports the run as incomplete (`4`) |

`unmount --all` sets every configured mount's event — enabled or not, since
a disabled mount may have been started by name — and prints one line per
mount. `4` means at least one drive did not let go of its letter; `1` means
nothing was mounted anywhere in this session.

`enabled` in `[mounts.<name>]` decides what `--all` starts and nothing
else: `s3drive mount <name>` mounts a disabled mount, and `unmount --all`
still takes it down.

### What `mounts` tells you

```console
> s3drive mounts
alpha   S:  up
beta    T:  not mounted
gamma   U:  broken
```

`up` is the stop event and the drive letter both being there. `not mounted`
is nobody listening in this session. `broken` is a listening process whose
letter is gone — a volume whose dispatcher died, or one still coming down.
The same marker is on the `status` screen, next to each configured mount.

The honest limits: the events are session-local (`Local\`), so a second
user's mounts are invisible here — exactly as their drive letters are; and
`--all` covers at most 63 mounts, the number of handles one wait call
takes.

## s3drive pool

One document holds at most one **pool**: a drive letter over one or more
S3-compatible buckets, storing every file as immutable chunks placed
across the members. How that works inside is the
[chunk storage page](architecture/chunks.md); this section is the command
surface. Nothing here needs a mounted volume — the catalog is opened the
way a mount opens it, and the member set comes from the document.

```
s3drive pool create <name> <id> --provider <kind> --endpoint <url> --bucket <b> [flags]
s3drive pool migrate <name> [--dry-run] [--max-bytes B] [--resume]
s3drive pool status [NAME] [--json] [--verbose]
s3drive pool members [NAME] [--json]
s3drive pool capacity [NAME] [--refresh] [--json]
s3drive pool analytics [NAME] [--days N] [--json]
s3drive pool member add <pool> <id> --provider ... --endpoint ... --bucket ... [--write-config]
s3drive pool member update <pool> <id> [flags]
s3drive pool member remove <pool> <id>
s3drive pool member probe <pool> [ID] [--write]
s3drive pool member drain <pool> <id> [--max-bytes B] [--max-moves N] [--max-bandwidth R] [--max-concurrency N] [--dry-run]
s3drive pool member detach <pool> <id>
s3drive pool rebalance <name> [--dry-run] [--resume] [--max-bytes B] [--max-moves N] [--max-bandwidth R] [--max-concurrency N]
s3drive pool repair <name> [--dry-run] [--chunk ID] [--max-bytes B] [--max-moves N] [--max-bandwidth R] [--max-concurrency N] [--json]
s3drive pool verify <name> [--deep] [--sample N] [--chunk ID] [--member ID] [--json]
s3drive pool gc <name> [--dry-run] [--grace HOURS] [--max-bytes B] [--json]
s3drive pool snapshot create <pool> [--name NAME] [--file KEY ...]
s3drive pool snapshot list <pool> [--json]
s3drive pool snapshot show <pool> <id|name> [--json]
s3drive pool snapshot delete <pool> <id|name>
s3drive pool head <name?> <KEY> [--json]
s3drive pool manifest <name?> <KEY> [--generation N] [--json]
s3drive pool catalog snapshot <name> [--out PATH]
s3drive pool catalog restore <name> [--from-bucket] [--into PATH] [--dry-run] [--force]
s3drive pool import <pool> <member> [--prefix P] [--remove-source] [--dry-run] [--json]
s3drive pool rebuild-index <name>
```

There is no `pool chunks` subtree: the storage is the pool, so its verbs
live directly here.

The verbs fall into four kinds, and the difference is the one that
matters for a script or a careful operator:

- **editing the document** — `create`, `member add|update|remove` and
  `member probe`. These change the `[pool]` table of the configuration
  file and nothing else. A running mount re-reads the file on its reload
  window (2 seconds) and applies the edit without a remount: a new member
  starts taking pieces, changed limits and rules apply to the next
  decision, and a removed member the catalog still holds pieces for is
  refused by the running store (drain it first). If no mount is running,
  the edit simply waits for the next `mount`.
- **reading** — `status`, `members`, `capacity`, `analytics`, `head`,
  `manifest`, `snapshot list/show`, `catalog snapshot`. These open the
  catalog read-side and print what it holds. They touch no bucket, and
  one of them still writes to the catalog: before `analytics` reads, it
  takes the pool's daily sample and prunes the history window (its row
  below says exactly what).
- **moving and fixing bytes** — `rebalance`, `repair`, `member drain`,
  `import`, and `catalog restore` (which reads the control plane from
  the bucket). These are the verbs that spend network and time; every
  one of them takes a byte budget (`--max-bytes`, human sizes: `50GiB`)
  and most take an operation budget (`--max-moves`); a run stops when a
  budget is spent and the next run continues.
- **converting** — `migrate` turns a pre-chunk (v2) pool into the chunk
  catalog; it is its own subsection below.

Exit codes `20`-`26` are the pool's own (see the table at the top of this
page); a refusal that is none of them is a plain `1`.

`--max-bandwidth RATE` accepts `50MB/s`, `50MiB/s`, `50MB` (per second)
or bytes per second (decimal MB is 10^6, MiB is 2^20); a value it cannot
read is a usage error (exit 2), the same as any other malformed argument.

### Editing the document

Every document verb validates first and writes last: the flags are parsed
into the document's own types, the whole table is validated (a refusal
names the key), the file is copied to `<config>.bak`, and the new text
lands by rename — so a crash cannot leave half a document. The edit is
confined to the `[pool]` region; comments and ordering around it survive.

`pool create <name> <id>` writes the whole table with its first member
and creates the fresh v3 chunk catalog right away. The chunk
policy travels with it: `--chunk-size` (one of `4MiB`, `8MiB`, `16MiB`,
`32MiB`, `64MiB` — 16 MiB by default), `--protection`
(`single`/`mirror-2`/`ec-4-2`) and `--dedup` (`off`/`pool`). A protection
the declared failure domains cannot support is refused at `20`, with the
count it needs named. `--control-member` pins which member holds the
control area; by default it is the first member.

The remaining members arrive with `pool member add`, which is a dry run
until `--write-config` is given: it validates, prints what it would
write, and touches nothing. Keys are never command-line arguments — set
`S3DRIVE_MEMBER_ACCESS_KEY` and `S3DRIVE_MEMBER_SECRET_KEY` and `member
add` seals them into the member's own DPAPI file at `--write-config` time.

| Verb | What it writes |
| --- | --- |
| `pool create` | the `[pool]` table (with `[pool.chunks]` when non-default) and its first member |
| `pool member add --write-config` | one `[[pool.members]]` table, plus the member's sealed key file when keys were given |
| `pool member update` | only the member fields whose flags were given — including the member's failure domain and its `--conditional-delete` answer |
| `pool member remove <pool> <id>` | the member's table — refused with exit `23` while the catalog says the member still holds pieces, because the document row is the only record of where those bytes are; drain and detach it first |
| `pool member probe <pool> [ID] [--write]` | measures the member's endpoint (or every member's), records `[pool.members.capabilities]`, and writes the observed health into the catalog; without `--write` the read side only (a write-side pass spends megabytes in a bucket nobody asked to fill), with it the same write checks `s3drive probe --write` runs on a mount, including conditional delete; a member that does not answer exits `21` and keeps the capabilities it had |

Two capability axes are operator statements, not probe results, and they
are stated on the member:

- `--conditional-writes` — what the endpoint does with `If-Match` /
  `If-None-Match` on a put. Pieces and the control plane are conditional
  writes, so a member that has not confirmed them holds copies but takes
  no new ones, and a control member without the confirmation refuses to
  mount at all. `pool member probe` measures it.
- `--conditional-delete` — what the endpoint does with `If-Match` on a
  delete. GC and the mover delete pieces under the etag the catalog
  recorded; a member whose answer is not `confirmed` simply has its
  pieces deferred rather than deleted unconditionally. `pool member
  probe --write` measures the axis; without `--write` the probe leaves
  the member's stated answer untouched, so a deliberate opt-in survives
  a read-only re-probe.

### Migrating a pre-chunk pool

A pool created before chunks stored whole objects and kept a v2 catalog.
This build refuses to open it and says so; the conversion is explicit:

```console
s3drive pool migrate <name> [--dry-run] [--max-bytes B] [--resume]
```

Preconditions, each refused with the remedy named (exit `26`): no live
mount holding the pool lock, a document the new configuration accepts
(`[pool.replication]` and `mode = "attach"` are removed keys — edit them
first, exit `20`), the control member's sealed credentials present, and a
catalog at v2 (a v1 file needs a v2 backup made with the 0.1.0 build
first). The run reads every live object once, re-cuts it into chunks
under the pool's protection, verifies, deletes the old copies, and
renames the catalog — the whole story, the crash windows and the
rollback, is on [the chunk storage page](architecture/chunks.md#migrating-a-v2-pool).
Exit codes: `0` when the conversion completed or stopped on its
`--max-bytes` budget, `25` when any file failed, `20`/`26` for the
refusals above. `--dry-run` prints the objects, the bytes to read and
write and the estimated pieces, and touches nothing.

### Reading the pool

`s3drive pool status` is the pool's screen: the chunk usage (logical,
unique, stored data and parity, physical), the file/chunk/piece/generation
counts, open transactions and piece intents with their stale counts, GC
candidates, the allocation numbers under the default protection, the
declared failure domains, the `[pool.chunks.rules]` table, and member
health and numbers (`--verbose` adds a line per member). `s3drive status`
prints the same pool block next to the mounts, with the pool's overall
state (`healthy`, `degraded`, `not measured`) and the reasons. Three
rules hold on both screens, and they are the reason the output looks the
way it does:

- a number that does not exist prints as words, never as a zero — "not
  stated", "not measured", "no catalog yet" are answers, and `0 B` is
  a measurement nobody took;
- the used side is the larger of the pool's ledger and the provider's
  figure, and the line says which of the two it was;
- `status` reports, it does not decide: a pool whose capacity arithmetic
  refuses is printed with the refusal on the capacity line and the command
  exits `0`. `pool capacity` is the command that exits `22`.

`--json` prints the report on one versioned schema (`schema: 3`; the
mount-side `status --json` is `schema: 2` and carries this report as its
`pool` block).

| Verb | Reads | Writes |
| --- | --- | --- |
| `pool status` | the document and the catalog | nothing |
| `pool members` | the member set as the document and the catalog each have it | nothing |
| `pool capacity` | the four numbers per member and for the pool, plus the allocation numbers; `--refresh` re-reads the *stored* provider figures — this build has no provider usage API wired in, so nothing is fetched, and the age of each figure says how old it is | nothing |
| `pool analytics` | usage history (`--days`, 30 by default) and the modelled cost of the prices stated in `[pool.members.cost]`; a member with no stated price contributes no number, never a zero | today's sample — per member, the figures a day is kept for (piece puts/gets/deletes, bytes, logical sample, files) — and nothing else; rows older than the 90-day retention window are pruned on the way in. Nothing runs on a timer: a mount samples nothing and prunes nothing, so history only exists where this command is run |
| `pool head <name?> <KEY>` | the head record of one logical file: file reference, generation, manifest key and digest, head etag, state | nothing; `--json` for a script |
| `pool manifest <name?> <KEY> [--generation N]` | the decoded manifest of the current (or the named) generation: the chunk table with sizes, digests and encodings; a manifest whose bytes do not match the catalog's recorded digest is an integrity refusal (`25`) | nothing |
| `pool catalog snapshot <name>` | the whole catalog | one local snapshot envelope (default `snapshot-<seq>.json` next to the catalog) |

`s3drive pool head` and `pool manifest` take `<name> <KEY>` or just
`<KEY>` when the document holds one pool.

### Snapshots

`s3drive pool snapshot create <pool>` pins the current generation of
every live file (or of the files named with `--file KEY`, repeatable)
into a snapshot, optionally named with `--name`. A pin protects its
chunks from garbage collection exactly like a live generation does.
`snapshot list`, `snapshot show <id|name>` and `snapshot delete <id|name>`
manage them; deleting a snapshot does not free anything by itself — the
chunks become GC candidates and are swept after the grace period by the
next `pool gc`.

### Moving and fixing pieces

| Verb | What it does | Writes |
| --- | --- | --- |
| `pool rebalance <name>` | plans moves that even the members' piece bytes out, prints the plan with a reason for every piece it leaves alone, and runs it under the throttle. Every move reads the source piece, verifies its checksum, writes it `CreateNew` at a destination the placement chooses with the chunk's other failure domains excluded, verifies, swaps the piece row, and only then deletes the source. Manifests, heads and revisions do not move, so a mounted volume notices nothing | catalog piece rows and member objects; `--resume` finishes the moves an earlier run left open in the journal instead of planning anew |
| `pool repair <name>` | puts missing pieces back: a mirror copy from a verified sibling on a different domain, an EC shard reconstructed from any four verified shards and placed on a domain no surviving shard holds. Fewer than four readable shards is reported as an integrity failure (exit `25`). `--chunk ID` narrows the run to one chunk | the missing piece, and its catalog row |
| `pool member drain <pool> <id>` | moves every piece off a member so it can be detached; the member's lifecycle moves to `draining` and stops at `verifying` — the plan, the moves and the verification happen here, the good-bye does not | catalog rows, member objects, and the member's lifecycle state |
| `pool member detach <pool> <id>` | lets an emptied, verified member go — refused with exit `23` while any piece row remains | the member's lifecycle state in the catalog |
| `pool gc <name>` | marks unreachable chunks (always) and sweeps them after the grace (unless `--dry-run`). The sweep takes the pool's exclusive lock, so a mounted pool refuses with exit `26`; a run under `--grace HOURS` overrides the configured grace for that run, `--max-bytes` bounds it. The same run sweeps orphaned manifests and heads on the control member | GC candidates, member objects, and the orphaned control records it confirms gone |

`--dry-run` means the same thing on every verb that has it: the plan is
computed and printed, and nothing is written — no catalog row, no member
object, no journal row, no document edit.

`s3drive pool verify <name>` asks the members what they really hold and
compares the answers with the catalog: manifests against their recorded
digests, refs against chunk rows, pieces against their checksums, the
ledger against the piece bytes. It writes nothing. Two knobs decide how
much a pass may claim:

- **scope** — `--sample N` is a spot check over a fixed-drawn sample; the
  default walks everything the catalog knows. `--chunk ID` and
  `--member ID` narrow the run further;
- **depth** — the default compares what the members report; `--deep`
  reads every chunk and shard whole, verifies its digest and, for EC,
  exercises the reconstruction. That is the only depth that speaks about
  content, and it is what an operator should run before trusting a
  repair report.

Findings are integrity failures (exit `25`) when the catalog's recorded
digest and the bytes disagree — the one answer that cannot be papered
over — and plain report lines when a member simply did not answer.

### Importing and rebuilding the index

| Verb | What it does |
| --- | --- |
| `pool import <pool> <member>` | ingests the member's foreign whole objects into chunked pool files: list (skipping the pool's own prefixes, and as a second guard behind the load-time refusal, keys under another member's prefix on the same bucket), read, verify, cut into chunks, commit as `foreign/<member>/<original key>`. The source is kept unless `--remove-source` deletes it under its etag after the commit. Two members holding the same path both ingest under their own prefix; the later adoption into the mount index is first-wins and never overwrites. Idempotent: a key that already has a chunk file is skipped |
| `pool rebuild-index <name>` | adopts the catalog's live files into the mount's index and refreshes their sizes and revisions. Local (no member is asked), idempotent, and it never replaces a path the index already binds to a different key — those are reported as conflicts. It writes only the volume's index |

After a migration or a restore, `pool rebuild-index` is the step that
makes the converted files visible at their paths.

### Restoring the catalog from the control plane

`s3drive pool catalog restore <name>` rebuilds a catalog file from what
the control member holds: the newest signed snapshot envelope, then the
MAC-chained journal records above its watermark, verified under the
chain key derived from the control member's sealed secret. The
snapshot's format, epoch and seq are checked against those records
before anything is written, so a record that contradicts the snapshot
refuses with exit `24`; a chain that fails stops at its seq. The restore
cross-checks manifests, refs and pieces against the members before it
writes — the last step HEADs every piece object of a live generation or
pinned snapshot on its member, so a piece whose bytes are gone, the
wrong size or under a different etag is a refusal (exit `24`), and a
member that cannot answer is a plain failure (exit `1`), never a
silent pass. A fresh file is built — an existing catalog needs `--force`,
which keeps the old one as `catalog.db.bak`. `--dry-run` runs every
check, HEAD pass included, and writes nothing.

The restore source is the bucket, always: `--from-bucket` says it out
loud for a script, and `--from PATH` is refused (exit `26`) — a local
snapshot envelope is a backup document, not a restore source, because
the chunk restore replays the signed records the envelope cannot carry.

After a restore on a new machine, the order is `pool catalog restore`,
then `s3drive namespace restore <mount>` for the mount's tree, then
`s3drive pool rebuild-index`.

### Mounting the pool

The pool is a volume like a mount table is: `s3drive mount <pool-name>`
mounts it as a drive letter (the letter comes from `[pool].drive_letter`),
`s3drive unmount <pool-name>` takes it down, and `mount --all` starts the
pool alongside the mounts when its `enabled` flag is true. Resolution is
mounts first, then the pool: a name that is a mount table is a mount, and
a name that is the pool is the pool.

What is different from a mount table:

- the volume is always managed (catalog-addressed) and its consistency is
  `exclusive` by default; `--readonly` asks for a read-only pool volume
  for this process and is refused on a mount table (a mount states its own
  `consistency`). A read-only pool takes no lock, settles nothing and is
  refused while the catalog holds unfinished work — settling it is a write,
  and a read-only volume would show sizes no bytes back up;
- `--sweep` is refused together with `--readonly` (removing leftovers is a
  write); on a writable pool it extends the startup passes to the chunk
  spool and the stale chunk uploads;
- the numbers Windows sees come from the pool's capacity view — the total
  is the claim the document's capacity mode states, free is the pool's
  admission budget under the default protection — not from a
  `volume_size` key, which a pool does not have;
- anything the pool refuses on the way up — a v2 catalog that needs
  `pool migrate`, a control member without sealed credentials or without
  confirmed conditional writes, a protection the declared domains cannot
  support, an unreadable catalog — ends the mount with exit `4`, the same
  "ran and did not reach its target" code the rest of the CLI uses;
- the recovery order is the pool's journal first, then the filesystem's
  (see [What a mount settles first](#what-a-mount-settles-first)).
## Reading metrics

`metrics` prints this process's Prometheus scrape text and exits; nothing
is left running and nothing is polled afterwards:

```console
> s3drive metrics
# TYPE s3drive_cli_scrapes_total counter
s3drive_cli_scrapes_total 1
```

A freshly started process has one sample — the payload it just handed
out. That single series is not decoration: it tells a scrape that reaches
the endpoint (and finds it alive) from one that reaches a registry with
nothing in it yet.

To put the surface on a socket, ask for it explicitly:

```console
> s3drive metrics --serve 127.0.0.1:9099
serving metrics on http://127.0.0.1:9099/metrics (Ctrl+C to stop)
```

```console
> curl -s http://127.0.0.1:9099/metrics
# TYPE s3drive_cli_scrapes_total counter
s3drive_cli_scrapes_total 1
```

`GET /metrics` is the only path served: 200 with
`text/plain; version=0.0.4; charset=utf-8`, and 404 for anything else.
Ctrl+C stops the endpoint and the command exits 0.

Loopback is the default and the only address accepted: `--serve
0.0.0.0:9099` is refused with exit 1 unless `--allow-remote` says the
exposure is intended. There is no authentication behind the flag — an
endpoint exposed on a real interface answers anyone who can reach the
port — and the payload names counters, never paths, keys or credentials.

Both forms need a build with the `metrics` feature — the released executable is
built with it (and with `winfsp-host`), so an installed copy answers out of the
box; this is the flag for a build from source:

```console
cargo build -p s3drive-cli --features metrics
```

Without it the verb still parses and answers — "metrics are not enabled in
this build" — and exits 0, so a script probing the surface does not read a
build choice as a failure.

One thing to keep in mind: metrics live in a process, not on disk. `mount`
installs the recorder before it opens the engine, and can serve it from the
same process:

```console
> s3drive mount production --metrics-listen 127.0.0.1:9101
...
mounted production on S: (4 dispatcher threads, 32 concurrent operations)
serving metrics on http://127.0.0.1:9101/metrics
  waiting for `s3drive unmount production` or Ctrl+C
```

That endpoint is the live volume's counters - read/write bytes and rates,
cache hits and misses, commits and their latency, in-flight operations, the
upload queue - answered by the mounting process itself. It has the same rules
as `--serve`: `/metrics` only, loopback unless `--allow-remote`, refused (with
exit 1) on a non-loopback address without the flag, and stopped by the same
`unmount` or Ctrl+C that ends the mount. It is the one background thread in a
mounting process and only exists when the flag is given. `mount --all` runs
one process per volume, so the flag is refused together with `--all`
unconditionally - before anything starts - whatever the mount count. See
[observability](observability.md#watching-a-mounted-volume) for the catalogue
and the thread/shutdown story.

## Provider capabilities and keys

A volume that mounts is not yet a volume that can write. Commits carry a
write condition (`If-Match` on a known revision, `If-None-Match` on a
create), and the adapter only sends one when the endpoint was confirmed
to honour it — a condition a provider silently ignores is a silent
overwrite of somebody else's object, which is exactly what it was meant
to prevent. Until the endpoint is confirmed, the first save fails with
`the provider never confirmed them`.

So each mount states what its provider honours:

```toml
[mounts.production]
endpoint = "https://s3.eu-central-1.amazonaws.com"
bucket = "my-projects"
drive_letter = "S:"
namespace = "native"

[mounts.production.capabilities]
# confirmed = probed and honoured, unavailable = probed and ignored,
# unknown (the default) = nobody checked
conditional_writes = "confirmed"    # If-Match / If-None-Match on put, delete, copy
conditional_complete = "confirmed"  # the same on CompleteMultipartUpload
conditional_delete = "confirmed"    # If-Match on DeleteObject (measured only with --write)
multipart = "confirmed"             # without it a non-empty file cannot commit
checksums = ["sha256"]              # algorithms the endpoint accepts
addressing = "auto"                 # auto (virtual-hosted) or path (MinIO-style)
```

That table is a measurement, not a guess, and `s3drive probe` is what
takes the measurement:

```console
> s3drive probe --mount production              # print the profile, write nothing
probe: production -> https://s3.eu-central-1.amazonaws.com bucket "my-projects" prefix ""
ok   head bucket: path-style and virtual-hosted both answer
ok   conditional create: 412 PreconditionFailed
ok   range get: bytes=8-23 returned 16 bytes
skip checksum round-trip: needs --write: it uploads and deletes the scratch object
skip multipart: needs --write: it uploads two 5 MiB parts and deletes them
skip conditional complete: needs --write: a multipart upload is the only way to ask
skip conditional delete: needs --write: it deletes the scratch object under an If-Match condition

[mounts.production.capabilities]
addressing = "auto"
checksums = []
conditional_complete = "unknown"
conditional_writes = "confirmed"
multipart = "unknown"

conditional writes are confirmed: the volume can save files.
```

`--write` is the other half: it also measures the write side (a SHA256
round-trip, a two-part 5 MiB-per-part multipart upload — about 10 MiB
written and deleted again — and a delete of the scratch object under
`If-Match`) **and** puts the measured table into the document: the
previous file is copied to `<config>.bak` first, the edit touches only
`[mounts.<name>.capabilities]` (comments and ordering survive), and the
new text lands by rename so a crash cannot leave half a document. The
diff is printed.

```console
> s3drive probe --mount production --write
ok   head bucket: path-style and virtual-hosted both answer
ok   conditional create: 412 PreconditionFailed
ok   range get: bytes=8-23 returned 16 bytes
ok   checksum round-trip: SHA256 accepted on write and verified on read
ok   multipart: two 5 MiB parts uploaded
no   conditional complete: the endpoint completed over an existing key, so the condition was ignored
ok   conditional delete: a wrong etag was refused with 412 and the fresh etag deleted the scratch object
...
wrote C:\ProgramData\S3Drive\config.toml (the previous file is config.toml.bak)
 drive_letter = "S:"
 
+[mounts.production.capabilities]
+addressing = "auto"
+checksums = ["sha256"]
+conditional_complete = "unavailable"
+conditional_delete = "confirmed"
+conditional_writes = "confirmed"
+multipart = "confirmed"
+
 [mounts.production.multipart]
```

The probe writes one object under `<prefix>/.s3drive/probe/<uuid>` and a
two-part upload when `--write` is given, and deletes both again. It never
touches anything else in the bucket.

Exit codes: `0` when `conditional_writes` came back confirmed, `5` when
the probe ran and the endpoint is not proven to write (an endpoint that
ignores the headers answers `unavailable`, which is an answer, not a
failure — but the volume will refuse to save, so a script has to be able
to tell). An endpoint that never answered — wrong keys, no network — is
exit `1` and nothing is recorded.

`conditional_complete` left at `unknown` follows `conditional_writes`, so
a profile that only answers the put question keeps working.
`conditional_delete` behaves the same way, and the probe's summary says
so when writes came back confirmed but the delete answer did not: the
line names `--write` for a fresh measurement, or
`conditional_delete = "confirmed"` for an operator's statement. A mount
whose document states nothing about the three write capabilities prints
a note before it starts serving, and every commit refuses until the
profile or the escape hatch below says otherwise. `s3drive doctor` says
the same thing as a WARN, with the command that settles it.

`unconditional_commits = true` is the documented escape hatch: it commits
without a condition and accepts the provider's last-writer-wins
behaviour. It is off by default and it is not a fallback — nothing turns
it on for you.

Keys come from the file `s3drive setup` wrote, by default
`%ProgramData%\S3Drive\credentials.dpapi`:

```toml
use_installer_credentials = true                              # the default
credentials_file = "D:\\s3drive\\credentials.dpapi"          # if not the default path
```

A mount reads that file and signs with those keys. A *missing* file is a
named error, never a quiet fall back to the SDK's default chain: signing
as a different identity than the machine was set up with is a data-loss
bug, not a convenience. Set `use_installer_credentials = false` to sign
with the SDK chain instead (environment variables, shared config/SSO, web
identity, ECS, IMDS) — that is the hand-configured and dev-machine path.

`S3DRIVE_CAP_CONDITIONAL_WRITES`, `S3DRIVE_CAP_CONDITIONAL_COMPLETE`,
`S3DRIVE_CAP_MULTIPART`, `S3DRIVE_CAP_CHECKSUMS` (comma-separated),
`S3DRIVE_CAP_ADDRESSING`, `S3DRIVE_UNCONDITIONAL_COMMITS`,
`S3DRIVE_USE_INSTALLER_CREDENTIALS` and `S3DRIVE_CREDENTIALS_FILE`
override these for *every* mount of the document, which is what a script
patching one broken install wants.

## Service and sessions

Drive letters live in a user's session; the service runs in session 0
and cannot show one. Mount requests coming from the service session
are therefore refused loudly rather than faked. The intended production
shape is the service managing the background lifecycle while a logon
task runs the mount command in the user's session with the user's
credentials.

## Configuration layering

Effective settings resolve in this order, later winning:

1. Built-in defaults
2. The TOML configuration file (shape documented in the
   [workspace architecture](architecture/workspace.md#configuration-shape))
3. `S3DRIVE_*` environment variables
4. Command-line flags

Credentials are never read from the configuration file; they come from
the DPAPI file `s3drive setup` wrote (see
[Provider capabilities and keys](#provider-capabilities-and-keys)), and
a mount only falls back to the SDK's own credential chain when its
`use_installer_credentials` says so.

## Planned (not implemented)

- Shell completion generation.
- A scheduled update check: today `s3drive update check` runs on an explicit
  event, never on a timer.
- A scrape endpoint inside the service process. The mounting process already
  serves its volume's counters (`--metrics-listen`, see
  [Reading metrics](#reading-metrics)); the service body runs no volumes and
  exposes nothing today.
