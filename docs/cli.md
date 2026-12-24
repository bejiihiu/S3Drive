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
| Metrics | `s3drive metrics` prints this process's Prometheus scrape text; `--serve ADDR` exposes it as `/metrics`. Both need a build with the `metrics` feature — see [Reading metrics](#reading-metrics) |

Exit codes are part of the contract, because scripts and scheduled tasks
branch on them:

| Code | Meaning |
| --- | --- |
| `0` | success |
| `1` | plain failure: configuration, I/O, a refused operation, `doctor` findings |
| `2` | the command line did not parse (clap prints its own usage error) |
| `3` | "engine not linked" — the mount needs a build with `winfsp-host`; only reachable in a build without it |
| `4` | `s3drive setup` ran and finished, but some steps did not reach their target (the report lines above say which) |
| `10` | `s3drive update check` found a newer release |

`2` and `4` are deliberately different: a wrapper can tell "you typed it wrong"
from "it ran and something failed". `setup` uses `0` for "everything done" and
`4` for a run that finished with failed steps; it never answers `2` itself.
`metrics` follows the same rule: `0` whether it printed the scrape, served
until interrupted, or said that this build has no metric surface at all; `1`
when `--serve` was refused or the port would not bind.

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
| `s3drive status` | One screen: configuration, mounts, service state, cache usage | probes that fail are printed as unknown, not fatal |
| `s3drive doctor` | Pre-flight checks: version, config, free drive letters, endpoint reachability | exit 1 if any check fails; endpoint check is a TCP reachability probe with a 3-second timeout |
| `s3drive metrics [--serve ADDR [--allow-remote]]` | Print this process's metric surface, or serve it as `/metrics` | needs a build with the `metrics` feature; prints "not enabled in this build" and exits 0 without it; `--serve` is loopback only unless `--allow-remote` — see [Reading metrics](#reading-metrics) |
| `s3drive service install [--start auto\|demand] [--autostart]` | Register the Windows service with the SCM | `--autostart` also installs the logon task that mounts drives for interactive users |
| `s3drive service uninstall` | Remove the service registration | |
| `s3drive service start` / `s3drive service stop` | Start or stop the service through the SCM | |
| `s3drive service status` | Query the service state | |
| `s3drive service autostart enable\|disable\|status` | Control the per-user logon task | the logon task is the only mode that can mount a drive letter; session 0 has none |
| `s3drive mount [NAME] [--all]` | Bring a configured mount online | a foreground process that owns the volume until it stops; needs the `winfsp-host` feature, see [Mounting a drive](#mounting-a-drive) |
| `s3drive unmount [NAME] [--all]` | Take a mounted drive down | signals the mounting process and waits for the letter to disappear; same feature requirement as `mount` |
| `s3drive service run` | The SCM entry point | not a user command; the SCM invokes it |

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

Both forms need a build with the `metrics` feature:

```console
cargo build -p s3drive-cli --features metrics
```

Without it the verb still parses and answers — "metrics are not enabled in
this build" — and exits 0, so a script probing the surface does not read a
build choice as a failure.

One thing to keep in mind: metrics live in a process, not on disk. `mount`
installs the recorder before it opens the engine, but it serves nothing, so
what `metrics --serve` answers is *that* process's registry. Scraping a
running mount needs an endpoint inside the mounting process, which this
build does not have — see
[observability](observability.md#turning-it-on) for where the pieces sit.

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
- A scrape endpoint inside the mounting process (and inside the service), so a
  running volume's counters can be pulled without a second process. Today the
  endpoint belongs to `s3drive metrics --serve`.
