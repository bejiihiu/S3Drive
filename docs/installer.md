# Installer

S3Drive ships as one program, `installer.exe`, that turns a clean Windows
machine into a bucket mounted on a drive letter that comes back after every
reboot — and can take it all down again. It is a console program: run it, and
a full-screen wizard draws in the cmd window.

```
installer
```

No arguments means the menu: install, change the configuration, repair,
uninstall, install from a file, or quit. Every other mode is a subcommand or a
flag for scripted use.

The screens themselves — every question, the summary, the reports — are in
[Installer screen preview](installer-preview.md), captured from the program's
own render; the coloured version is
[installer-preview.html](installer-preview.html).

## What setup does

Installing puts four things on the machine and then one autostart entry:

| Where | What |
| --- | --- |
| `%ProgramData%\S3Drive\bin\s3drive.exe` | the installed binary, what the service and the logon task run |
| `%ProgramData%\S3Drive\config.toml` | the configuration the service reads, same format as the `s3drive` CLI |
| `%ProgramData%\S3Drive\credentials.dpapi` | the S3 keys, DPAPI-encrypted, never inside the TOML |
| `%ProgramData%\S3Drive\install-manifest.toml` | what setup put here, so repair and uninstall do not guess |
| service `S3Drive` or task `S3Drive-Mount` | who brings the mount back after a reboot |

`--data-dir <path>` puts the same tree somewhere else, which is useful for a
portable test. Everything below uses `%ProgramData%\S3Drive`.

## Scenarios

### Install

Asks for every answer with a screen per question, shows the whole result one
last time, and only then touches the machine. Between that confirmation and the
report the screen says what setup is doing; the work itself is a single pass,
so there is no per-step progress to show.

- The binary is copied through a staging file and renamed into place, so an
  interrupted copy never leaves a half binary.
- The existing configuration is prefilled into the questions; what you see on
  the confirmation screen is exactly what gets written.
- Installing over an existing install reaches the desired state instead of
  duplicating it: a second run finds the service registered and leaves it
  alone, and never creates a second task, config or key file.

### Change the configuration (reconfigure)

Same questions, starting from what is installed, and the keys are offered with
the stored secret kept unless you type a new one. Reconfigure is also where the
autostart mode is switched: moving from service to logon task removes the SCM
registration, and moving the other way removes the logon task, so one bucket
never gets mounted twice.

### Repair

Checks what setup left behind and puts back the mechanical parts:

| Check | If it fails |
| --- | --- |
| the installed binary is there | copied again from the installer |
| the config parses | reported — run reconfigure, setup will not invent answers |
| the keys decrypt for this account | reported — run reconfigure |
| the service is registered and running (service mode) | registered and started |
| the logon task exists (logon task mode) | created again |

Repair never rewrites the configuration or the keys: those are a person's
answers, and guessing them would be worse than saying what is wrong. It needs a
manifest, i.e. a machine that was installed by setup.

### Uninstall

Stops the service, removes the SCM registration, deletes the logon task,
removes the key file, and then asks about the two things that cost something to
recreate — the configuration and the cache. The installed binary cannot delete
itself while it runs; when that happens the report says which file to delete
once the window closes.

A cache folder is only removed when it sits inside the install directory. A
cache pointed at `D:\` is not setup's to delete.

### Unattended

```powershell
installer --unattended C:\setup\s3drive-unattended.toml
```

Nothing is asked. The file is read, validated and installed; a typo is an
error, not a default.

## Autostart: service or logon task

**Service** (`S3Drive`, `start= auto`) starts with Windows, before anyone logs
in, and runs as LocalSystem. Registering it needs an elevated console: without
one, setup says so and offers the logon task instead.

**Logon task** (`S3Drive-Mount`) is a Task Scheduler entry with an on-logon
trigger that runs `s3drive.exe mount --all` in the user's own session, which is
the only session where a drive letter exists. It needs no elevation on most
machines — but some machines restrict on-logon tasks, and an elevated task
always needs an administrator to create it. When the scheduler refuses, setup
says so and names the fix.

Use the service when the machine is a shared server; use the logon task on a
laptop where one person mounts their own bucket.

## The questions

| Field | Default | Notes |
| --- | --- | --- |
| Endpoint | — | `https://…`, no trailing slash. R2: `https://<account>.r2.cloudflarestorage.com` |
| Region | `auto` | `auto` for R2; a region name for AWS |
| Bucket | — | a plain bucket name, no slashes |
| Prefix | bucket root | key prefix inside the bucket; leading `/` is dropped, `..` is refused |
| Drive letter | `S:` | one letter, upper-cased |
| Namespace | `managed` | `managed` keeps S3Drive metadata in the bucket, `native` shows keys as they are |
| Cache folder | `%ProgramData%\S3Drive\cache` | must be a full path |
| Cache size | `10GiB` | `10GB` (decimal) and `10GiB` (binary) both work |
| Cache mode | `standard` | `minimal`, `standard`, `aggressive`, `offline` |
| Part size | `32MiB` | 5 MiB to 5 GiB |
| Uploads at once | `8` | 1 to 64 |
| Retry attempts | `5` | 1 to 20, per logical operation |
| Autostart | `service` when elevated, `logon-task` otherwise | see above |
| Telemetry | `info` | `off`, `error`, `warn`, `info`, `debug` — the service log level |

Answers are validated before the next question: an endpoint that is not a URL,
a bucket with a slash, a drive letter that is not one letter, a cache folder
that is not absolute — each of those re-asks the same question with the reason
on screen. What setup cannot check without touching the machine (the drive
letter being free, the endpoint answering) is left to `s3drive doctor` after
install.

## Where the keys live

The keys are the one thing that must not sit in the TOML document, because that
document is printed by `s3drive config show`, edited by hand and copied around.
So setup writes them to `credentials.dpapi`:

- encrypted with DPAPI, so the blob is useless on another machine;
- in service mode the blob is machine-scoped (LocalSystem is the reader), in
  logon-task mode it is user-scoped;
- the file ACL is cut down to `SYSTEM`, `Administrators` and, in logon-task
  mode, the user who installed it — nothing is inherited.

Consequences worth knowing:

- copying `credentials.dpapi` to another machine does not work, by design;
- an install made by one account cannot be read by another in logon-task mode
  — rerun `installer reconfigure` as the account that will use it;
- setup never prints a secret. The confirmation screen shows the access key as
  `AKIA…`; the secret is typed with echo off.

## Unattended file format

```toml
# the profile; the only required keys are endpoint, bucket and [credentials]
mount = "default"
endpoint = "https://account.r2.cloudflarestorage.com"
region = "auto"
bucket = "my-bucket"
prefix = "workspace"
drive_letter = "S:"
namespace = "managed"
autostart = "service"          # or "logon-task"
telemetry = "info"

[cache]
directory = 'C:\ProgramData\S3Drive\cache'
max_size = "100GiB"
mode = "standard"

[transfer]
part_size = "32MiB"
concurrency = 8
retry_attempts = 5

[credentials]
file = "keys.toml"             # relative to this file
```

Unknown keys are refused: `endpiont = …` is an error, not a silently ignored
line, because the file is usually written once and shipped.
The credentials section takes either a file or the two keys inline:

```toml
[credentials]
access_key = "AKIA…"
secret_key = "…"
```

A file wins when both are given. Both end up DPAPI-encrypted in
`credentials.dpapi`; neither ever reaches `config.toml`. `keys.toml` holds
exactly `access_key` and `secret_key` and, when it travels with the unattended
file, should be delivered the same way the unattended file is (and deleted
after the install).

## Command line

```
installer [install|reconfigure|repair|uninstall]
          [--unattended <path>] [--yes] [--data-dir <path>] [--exe <path>]
```

| Flag | Effect |
| --- | --- |
| (no subcommand) | the full-screen menu |
| `--unattended <path>` | install from a file, asking nothing; only valid with `install` |
| `--yes` | skip the final confirmation, keep the questions |
| `--data-dir <path>` | install root instead of `%ProgramData%\S3Drive` |
| `--exe <path>` | binary to install; default is the `s3drive.exe` next to the installer |

Exit codes: `0` — everything done; `1` — setup refused, or a step failed;
`2` — the run finished but some steps failed (see the report lines).

## Non-interactive sessions

When stdin or stdout is redirected, or `--yes` is passed, the wizard does not
draw screens: it asks the same questions as numbered lines and validates the
same way. That is what makes a support call possible over a remote shell, and it
is the mode the unattended path uses underneath.

## Troubleshooting

**"installing the background service needs an elevated console"** — run the
installer from an elevated prompt (right-click → Run as administrator), or pick
the logon task.

**"the Task Scheduler refused the logon task"** — this machine restricts
on-logon tasks for a standard user, or the task would run elevated. Rerun as
administrator.

**"DPAPI could not decrypt the keys"** — the blob was written by another account
or on another machine. Rerun `installer reconfigure` as the account that runs
the mount and retype the keys.

**"already holds a working configuration"** — `install` will not overwrite a
configuration it did not get confirmation for; use `installer reconfigure`.

**The drive does not appear after signing in** — check `s3drive doctor` first
(config, drive letter, endpoint), then `s3drive service status` or
`schtasks /Query /TN S3Drive-Mount`.

## Not in this version

- **Auto-update.** Updating means running a newer installer; the manifest
  records the version setup wrote, and repair points at a stale one.
- **A single multi-call exe.** Today the release ships `installer.exe` next to
  `s3drive.exe` and the installer copies the latter. Both binaries already
  dispatch on their arguments, so folding them into one file is a packaging
  change, not a redesign.
- **Mounting.** The installer prepares everything the mount needs; the mount
  itself is still the engine's job (`s3drive mount` answers
  `EngineNotLinked` until the WinFsp adapter is wired up).
