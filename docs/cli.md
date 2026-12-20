# CLI reference

S3Drive ships as a single executable, `s3drive`. The same binary
contains the user commands and the Windows service entry point: the
service control manager starts it with `s3drive service run`, and the
same file serves the interactive commands.

## Implementation status

| Area | Status |
| --- | --- |
| Config, cache, status, doctor, service commands | implemented and tested |
| `mount` / `unmount` | argument parsing, config resolution and session checks are real; the commands end with a distinct "engine not linked" exit code (3) until the WinFsp adapter is complete |
| Interactive installer wizard | designed, not started |

Exit codes are part of the contract: 0 success, 1 plain failure
(configuration, I/O, doctor findings), 3 "engine not linked" — so a
wrapper script can tell "not supported in this build" apart from "the
mount broke".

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
| `s3drive mount [NAME] [--all]` | Bring a configured mount online | currently ends in "engine not linked" (exit 3) after full validation |
| `s3drive unmount [NAME] [--all]` | Take a mount down | same status as `mount` |
| `s3drive service run` | The SCM entry point | not a user command; the SCM invokes it |

## Service and sessions

Drive letters live in a user's session; the service runs in session 0
and cannot show one. Mount requests coming from the service session
are therefore refused loudly rather than faked. The intended production
shape is the service managing the background lifecycle while a logon
task runs `s3drive mount --all` in the user's session with the user's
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

- `s3drive install` — the interactive first-run wizard with unattended
  reconfigure, repair and uninstall.
- Shell completion generation.
- `argv[0]` dispatch (`s3drive-service.exe` and friends entering their
  role directly), as described in the
  [binary layout](architecture/workspace.md#binary-layout-one-multi-call-executable).

When the adapter completes, this page gains the real `mount` behaviour
and examples.
