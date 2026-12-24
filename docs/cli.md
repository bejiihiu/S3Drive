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

Exit codes are part of the contract: 0 success, 1 plain failure
(configuration, I/O, doctor findings), 3 "engine not linked" — only
reachable in a build compiled without the WinFsp host, so a wrapper
script can tell "not supported in this build" apart from "the mount
broke".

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
| `s3drive cache inspect` | Report what the on-disk block cache holds: entries, total bytes | read-only |
| `s3drive cache clear [--dir PATH]` | Remove clean cache blocks | requires explicit `--yes`; dirty and pinned data is never touched |
| `s3drive status [NAME] [--json]` | Config, service, cache and the state each mount left on disk: journal, staging, conflicts, cache shard, recovery | read-only, opens no engine; `--json` is a stable schema (`schema: 1`, see [Status and the engine state](#status-and-the-engine-state)); an invalid document exits 1 |
| `s3drive doctor` | Pre-flight: version, config, free drive letters, endpoint reachability (TCP connect, 3-second timeout), and five engine-state checks | one PASS/WARN/FAIL line per probe; exit 1 only when something failed, warnings do not fail a run |
| `s3drive service install [--start auto\|demand] [--autostart]` | Register the Windows service with the SCM | `--autostart` also installs the logon task that mounts drives for interactive users |
| `s3drive service uninstall` | Remove the service registration | |
| `s3drive service start` / `s3drive service stop` | Start or stop the service through the SCM | |
| `s3drive service status` | Query the service state | |
| `s3drive service autostart enable\|disable\|status` | Control the per-user logon task | the logon task is the only mode that can mount a drive letter; session 0 has none |
| `s3drive mount [NAME] [--all]` | Bring a configured mount online | a foreground process that owns the volume until it stops; needs the `winfsp-host` feature, see [Mounting a drive](#mounting-a-drive) |
| `s3drive unmount [NAME] [--all]` | Take a mounted drive down | signals the mounting process and waits for the letter to disappear; same feature requirement as `mount` |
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
          production: https://s3.example.com -> S:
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
  "schema": 1,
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
  ]
}
```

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
mounted production on S: (8 dispatcher threads, 64 concurrent operations)
  waiting for `s3drive unmount production` or Ctrl+C
```

One volume at a time: `--all` is refused — pass the mount name instead.
With a single configured mount the name may be omitted. An endpoint that
cannot be reached is deliberately not a mount failure: the volume comes
up, and the first read surfaces the connection problem as a Windows
error the application understands. What does stop the mount: a drive
letter somebody else already holds, the missing WinFsp runtime, or a
dispatcher that will not start.

`unmount` works between processes. The mounting process listens on a
session-local named event; `s3drive unmount` sets it and waits up to 30
seconds for the letter to disappear. If the letter is still in use after
that — an operation may still be finishing — the command says so and can
be run again. Unmounting a name nobody mounted reports "nothing is
mounted" rather than pretending the drive came down. On the way down the
mount drains admitted work (bounded by the commit deadline plus a
minute); if work was still inside the store, it finishes on its own and
the unmount output says so. Ctrl+C takes the same clean path down.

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
the OS credential store (session processes) or DPAPI-sealed blobs (the
service account) at startup.

## Planned (not implemented)

- Shell completion generation.
- A scheduled update check: today `s3drive update check` runs on an explicit
  event, never on a timer.
