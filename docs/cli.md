# CLI reference

S3Drive ships as a single multi-call executable, `s3drive.exe`. The
same binary contains the user commands, the installer wizard and the
Windows service entry point; copies named `s3drive-service.exe` and
friends dispatch straight into their role without argument parsing
(see [workspace architecture](architecture/workspace.md#binary-layout-one-multi-call-executable)).

**Status:** the CLI is part of the binary wave and is not implemented
yet. The table below is the designed surface, from the architecture
docs; commands are marked accordingly. When a command lands, this page
gains its real syntax, flags and examples.

## Commands

| Command | Purpose | Status |
| --- | --- | --- |
| `s3drive install` | Interactive first-run wizard: endpoint, bucket, prefix, drive letter, cache location; also unattended reconfigure, repair and uninstall | designed |
| `s3drive mount` | Bring a configured mount online (foreground mode for debugging and as a logon-task fallback) | designed |
| `s3drive unmount` | Take a mount down cleanly | designed |
| `s3drive status` | Show configured mounts and their state | designed |
| `s3drive doctor` | Environment checks: WinFsp presence and version, bucket reachability, credential store, cache writability | designed |
| `s3drive cache inspect` | Show cache usage: disk usage vs budget, pinned/dirty blocks | designed |
| `s3drive cache clear` | Drop evictable cache contents | designed |
| `s3drive completion` | Generate shell completions | designed |
| *(service entry)* | Invoked by the Windows Service Control Manager via `s3drive-service.exe`; not a user command | designed |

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
