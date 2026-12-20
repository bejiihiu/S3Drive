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
| Interactive installer wizard | the `s3drive-installer` crate (wizard, unattended install, repair, uninstall) is built and tested as a separate `installer` binary; it is not wired into the `s3drive` command surface yet |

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
| `s3drive status` | One screen: configuration, mounts, service state, cache usage | probes that fail are printed as unknown, not fatal |
| `s3drive doctor` | Pre-flight checks: version, config, free drive letters, endpoint reachability | exit 1 if any check fails; endpoint check is a TCP reachability probe with a 3-second timeout |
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

- The wizard as an `s3drive install` subcommand — the installer logic
  exists in the separate `installer` binary, the main command surface
  does not host it yet.
- Shell completion generation.
- `argv[0]` dispatch (`s3drive-service.exe` and friends entering their
  role directly), as described in the
  [binary layout](architecture/workspace.md#binary-layout-one-multi-call-executable).
