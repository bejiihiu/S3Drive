# Installer

S3Drive ships as one program, `s3drive.exe`, that turns a clean Windows
machine into a bucket mounted on a drive letter that comes back after every
reboot — and can take it all down again. One file does everything: the setup
wizard, the service, the mount and the update. The program decides what to be
from the first word on the command line, and from its own file name.

```
s3drive setup
```

No arguments means the menu: install, change the configuration, repair,
uninstall, install from a file, or quit. Every other mode is a subcommand or a
flag for scripted use.

| You typed | It does |
| --- | --- |
| `s3drive setup` | the setup program: the menu or one scenario |
| `s3drive` | the day-to-day CLI: config, cache, status, doctor, service, mount |
| `s3drive update check\|apply` | ask GitHub for a newer release and install it |

A copy of the same file named `installer.exe` or `updater.exe` behaves like the
old per-program binaries, so shortcuts, scheduled tasks and scripts written
before the merge keep working. That is a compatibility path, not the way to
install: download `s3drive.exe` and run `s3drive setup`.

The screens themselves — every question, the summary, the reports — are in
[Installer screen preview](installer-preview.md), captured from the program's
own render; the coloured version is
[installer-preview.html](installer-preview.html).

## What setup does

Installing puts five files on the machine and then the autostart entry the
plan asks for:

| Where | What |
| --- | --- |
| `%ProgramData%\S3Drive\bin\s3drive.exe` | the installed binary — the only exe; the service and the logon task run it |
| `%ProgramData%\S3Drive\bin\winfsp-x64.dll` | the WinFsp runtime DLL copied from the installed WinFsp 2.x, so the binary starts without WinFsp's `bin` on PATH |
| `%ProgramData%\S3Drive\config.toml` | the configuration the service reads, same format as the `s3drive` CLI |
| `%ProgramData%\S3Drive\credentials.dpapi` | the S3 keys, DPAPI-encrypted, never inside the TOML |
| `%ProgramData%\S3Drive\install-manifest.toml` | what setup put here, so repair and uninstall do not guess |
| task `S3Drive-Mount` (default), service `S3Drive`, or nothing | the logon task brings the mount back at sign-in; the service is registered but mounts nothing yet — see [Autostart](#autostart-what-actually-mounts) |

Whatever file setup runs from — `s3drive.exe` in Downloads, a copy named
`installer.exe`, the installed binary itself — the exe that lands in `bin\` is
always `s3drive.exe`, and the only other file there is `winfsp-x64.dll`, the
WinFsp runtime DLL the mount host imports. The DLL is looked up in
`%ProgramFiles(x86)%\WinFsp\bin`, then `%ProgramFiles%\WinFsp\bin`, then PATH;
if there is none, install, repair and reconfigure fail at that step with a
named error telling you to install WinFsp 2.x from winfsp.dev. The `s3drive.exe`
name is what the SCM registration, the logon task and the manifest all point at, so
upgrade, repair and update agree about which file is the program. A machine
installed by an older release also has `bin\installer.exe` and
`bin\updater.exe`; setup and uninstall remove those leftovers, because one exe
is the whole program now.

`--data-dir <path>` puts the same tree somewhere else, which is useful for a
portable test. Everything below uses `%ProgramData%\S3Drive`.

## Scenarios

### Install

Asks for every answer with a screen per question, shows the whole result one
last time, and only then touches the machine. Between that confirmation and the
report the screen says what setup is doing; the work itself is a single pass,
so there is no per-step progress to show.

- The binary and the WinFsp runtime DLL are copied through staging files and
  renamed into place, so an interrupted copy never leaves half a file. A
  machine with no WinFsp runtime stops at that step with a named error.
- The existing configuration is prefilled into the questions; what you see on
  the confirmation screen is exactly what gets written.
- Installing over an existing install reaches the desired state instead of
  duplicating it: a second run finds the logon task in the scheduler and leaves
  it alone, and never creates a second task, config or key file.

#### The endpoint check

Before the configuration is written, setup asks the endpoint what it supports:
`HeadBucket` in both addressing styles, a conditional create on a scratch key
under the mount's prefix, and a ranged read. The scratch object is deleted
again. This is the same measurement `s3drive probe` runs ([CLI
reference](cli.md#provider-capabilities-and-keys)), and it is what makes the
installed volume able to save: `[mounts.<name>.capabilities]` is no longer
written empty.

The wizard measures the **read** side only - it does not upload ten megabytes
into the operator's bucket during setup. So a fresh install saves files up to
the single-put threshold (8 MiB by default) immediately, and refuses a larger
commit with a typed error until you run `s3drive probe --mount <name> --write`,
which adds the multipart, conditional-complete, conditional-delete and checksum
probes and records what it saw. `s3drive doctor` reports an unproven multipart
profile as a warning.

There are three outcomes, and the screen always says which one happened:

| Outcome | What setup does |
| --- | --- |
| the endpoint answered | the measured profile goes into the document; the confirmation screen shows `Provider  conditional writes confirmed (measured), conditional delete unknown` |
| the endpoint said no (it ignores the condition headers) | the profile records `unavailable`, which is an answer: the volume mounts read-only and does not pretend otherwise |
| the check could not run — no network, keys refused, a permission error | a screen names the reason and asks: continue with a read-only volume, or stop and fix the endpoint. Nothing is invented for the endpoint |

The read-side check cannot say anything about conditional deletes — a
guarded delete removes its scratch object, so the question is not asked
during setup. When the endpoint confirmed conditional writes but the
delete answer is still unknown, the endpoint-check screen carries a note
rather than a refusal: the install proceeds, and releasing an exclusive
lock (or garbage collection on a pool member) is refused until
`s3drive probe --mount <name> --write` measures the delete condition or
`conditional_delete = "confirmed"` states it.

The check is read-side only; a two-part upload during somebody's install
would spend 10 MiB of their bucket unasked. Run `s3drive probe --mount
<name> --write` once the machine is up to measure multipart and the checksum
round-trip as well.

### Change the configuration (reconfigure)

Same questions, starting from what is installed, and the keys are offered with
the stored secret kept unless you type a new one. Reconfigure is also where the
autostart mode is switched: moving from service to logon task removes the SCM
registration, moving the other way removes the logon task, and moving to `none`
removes both, so one bucket never gets mounted twice and nothing is left behind
that claims to mount.

### Repair

Checks what setup left behind and puts back the mechanical parts:

| Check | If it fails |
| --- | --- |
| the installed binary is there | copied again from the installer |
| `bin\winfsp-x64.dll` matches the installed WinFsp runtime | copied again from WinFsp; with no runtime found the step fails and names winfsp.dev |
| the config parses | reported — run reconfigure, setup will not invent answers |
| the keys decrypt for this account | reported — run reconfigure |
| the logon task exists (logon task mode) | created again; the report says the task mounts at sign-in |
| the service is registered and running (service mode) | registered and started — and the report warns that it mounts no drive |
| nothing is registered (no autostart) | nothing to restore; the report says to mount by hand |

Repair never rewrites the configuration or the keys: those are a person's
answers, and guessing them would be worse than saying what is wrong. It needs a
manifest, i.e. a machine that was installed by setup.

### Uninstall

Stops the service, removes the SCM registration if there is one, deletes the
logon task if there is one, removes the key file, and then asks about the two
things that cost something to recreate — the configuration and the cache. The
installed binary cannot delete itself while it runs; when that happens the
report says which file to delete once the window closes. The copy of
`winfsp-x64.dll` setup placed in `bin\` goes with them; WinFsp itself is left
installed, because it is not ours to remove.

A cache folder is only removed when it sits inside the install directory. A
cache pointed at `D:\` is not setup's to delete.

### Unattended

```powershell
s3drive setup --unattended C:\setup\s3drive-unattended.toml
```

Nothing is asked. The file is read, validated and installed; a typo is an
error, not a default.

Add `--dry-run` to read the file, validate it and print the plan — the summary
screen, the binary path and the WinFsp runtime DLL it would copy — without
creating, writing or registering anything. That is the shape a fleet pipeline
uses to check a file before it runs it:

```powershell
s3drive setup --unattended C:\setup\s3drive-unattended.toml --dry-run
```

A dry run needs the file: it has nobody to answer the questions, so
`--dry-run` without `--unattended` is refused.

## Autostart: what actually mounts

Setup registers one autostart entry. The three modes differ in what they put on
the machine, and in whether a drive appears at all:

| Mode | What setup registers | After a reboot |
| --- | --- | --- |
| `logon-task` (default) | task `S3Drive-Mount`, on-logon trigger, runs `s3drive.exe mount --all` in your session | the drive, once you sign in |
| `service` | service `S3Drive`, `start= auto`, runs as LocalSystem | the service runs, **no drive**: a drive letter belongs to a session, and a service has none |
| `none` | nothing | nothing until you run `s3drive mount --all` yourself |

**Logon task** (`S3Drive-Mount`) is a Task Scheduler entry with an on-logon
trigger that runs `s3drive.exe mount --all` in the user's own session, which is
the only session where a drive letter exists. `--all` mounts every enabled
`[mounts.<name>]` in that one session: one process per volume, a supervisor
holding them together, and one task to keep in sync with the document — add or
rename a mount and the next logon picks it up. It needs no elevation on most
machines — but some machines restrict on-logon tasks, and when the scheduler
refuses, setup says so and names the fix. An elevated caller gets the task
with the highest run level; a non-elevated caller gets a plain per-user task
(the scheduler refuses `/RL HIGHEST` from a standard user, and a logon trigger
runs in that user's own session without it).

After creating the task, setup also asks the scheduler to run it right away, so
the drive is there after the install instead of after the next sign-in. A
machine that will not start an elevated task from an unelevated console shows
that step as `skip` with the reason, and the sign-in trigger still does the job.

**Service** (`S3Drive`, `start= auto`) starts with Windows, before anyone logs
in, and runs as LocalSystem. Registering it needs an elevated console: without
one, setup says so and offers the logon task instead. Its body does not mount
anything yet — mounting into the sessions of logged-on users is the work the
service is kept for — so choosing it means "no drive after a reboot": the
summary warns before the machine is touched and the report repeats it after.
Use it when you want the SCM entry in place; use the logon task if you want the
drive.

**None** registers nothing: the keys, the config and the binary are installed,
and `s3drive mount --all` brings the drive up whenever you want it.

Switching between the three is `s3drive setup reconfigure`: it removes what the
old mode left (the service registration, the logon task, or both) before
installing the new one, so one bucket is never mounted twice. On the command
line, `s3drive service install --autostart` registers the service *and* the
logon task, for a machine that wants both entries.

## The questions

| Field | Default | Notes |
| --- | --- | --- |
| Endpoint | — | `https://…`, no trailing slash. R2: `https://<account>.r2.cloudflarestorage.com` |
| Region | `auto` | `auto` for R2; a region name for AWS |
| Bucket | — | a plain bucket name, no slashes |
| Prefix | `s3drive` | key prefix inside the bucket; managed needs a named prefix and refuses the bucket root, native accepts empty (shown and typed as `(bucket root)`); a leading `/`, spaces, control characters and `..` are refused |
| Drive letter | `S:` | one letter, upper-cased |
| Namespace | `managed` | `managed` keeps S3Drive metadata in the bucket and makes the bucket dedicated to this mount (one writer), `native` shows keys as they are and allows several writers |
| Cache folder | `%ProgramData%\S3Drive\cache` | must be a full path |
| Cache size | `10GiB` | `10GB` (decimal) and `10GiB` (binary) both work |
| Cache mode | `standard` | `minimal`, `standard`, `aggressive`, `offline` |
| Part size | `128MiB` | 5 MiB to 5 GiB; must be able to fill the 1 TiB volume the wizard writes (`part_size × 10000`, so at least ~105 MiB) |
| Uploads at once | `2` | 1 to 64 |
| Retry attempts | `5` | 1 to 20, per logical operation |
| Autostart | `logon-task` | `logon-task`, `service` or `none`; see [Autostart](#autostart-what-actually-mounts) |
| Telemetry | `info` | `off`, `error`, `warn`, `info`, `debug` — the service log level |

Answers are validated before the next question: an endpoint that is not a URL,
a bucket with a slash, a drive letter that is not one letter, a cache folder
that is not absolute — each of those re-asks the same question with the reason
on screen. A part size is checked against the volume the install writes: setup
always writes a 1 TiB volume, providers take 10 000 parts per upload, so a cut
below ~105 MiB cannot fill it and is re-asked with the size that would work.
What setup cannot check without touching the machine (the drive letter being
free, the endpoint answering) is left to `s3drive doctor` after install.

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
  — rerun `s3drive setup reconfigure` as the account that will use it;
- setup never prints a secret. The confirmation screen shows the access key as
  `AKIA…`; the secret is typed with echo off.

The mount path reads exactly this file: `s3drive mount` opens
`%ProgramData%\S3Drive\credentials.dpapi` (or the path a mount names as
`credentials_file`) and signs with those keys, so a mounted volume runs as
the identity the machine was set up with. Both sides go through
`s3drive-credentials`, so there is one blob format and one DPAPI call
between writing and reading. A mount whose key file is missing stops with a
named error instead of falling back to the SDK's credential chain; set
`use_installer_credentials = false` in that mount to sign with the chain
(environment, shared config/SSO) instead. See
[Provider capabilities and keys](cli.md#provider-capabilities-and-keys).

## Unattended file format

```toml
# the profile; the only required keys are endpoint, bucket and [credentials]
mount = "default"
endpoint = "https://account.r2.cloudflarestorage.com"
region = "auto"
bucket = "my-bucket"
prefix = "workspace"
drive_letter = "S:"
namespace = "managed"          # or "native"
# who may write this bucket. Absent means "whatever the namespace implies":
# managed -> exclusive (one writer, held by a lock), native -> optimistic.
# managed + optimistic is refused: the managed keys are entry ids from this
# mount's index, so two writers would not collide, they would drift apart.
# consistency = "exclusive"
autostart = "logon-task"        # or "service", "none"
telemetry = "info"

# measure the endpoint during the install and record what it answers. Off by
# default: an imaging job that reaches the network on its own is a surprise.
# With `namespace = "managed"` this is how the install gets the lock the one
# writer needs; a failing check is a failed step in the report (exit 4) and the
# install still stands, read-only.
probe = true

# ...or state the profile instead (never both): the same table the document
# carries, so a fleet that already knows can hand it over.
# [capabilities]
# conditional_writes = "confirmed"
# conditional_delete = "confirmed"
# multipart = "confirmed"
# checksums = ["sha256"]
# addressing = "path"

[cache]
directory = 'C:\ProgramData\S3Drive\cache'
max_size = "100GiB"
mode = "standard"

[transfer]
part_size = "128MiB"
concurrency = 2
retry_attempts = 5

[credentials]
file = "keys.toml"             # relative to this file
```

`probe = true` and a `[capabilities]` table together are refused: one of them
fills the table, and a file that says both would have its stated answer
overwritten by whatever the endpoint replied.

The writers mode and the profile are one decision. A managed mount is addressed
by entry ids from its own index, so it takes one writer and that writer takes a
lock, and the lock is a conditional create: `namespace = "managed"` with
`consistency = "exclusive"` (the default for managed) needs
`conditional_writes = "confirmed"` — from `probe = true`, or from the table
above. A file that asks for managed, states no profile and does not measure one
is refused, naming the field, because the only document it could write is one
the mount would reject. When the check runs and does not confirm writes, setup
writes the mount **read-only** instead: the volume mounts, keeps its layout and
refuses every save until `s3drive probe --mount <name> --write` records a
profile. That is a deliberate shape (a read-only archive, a bucket somebody only
reads) — a document-level choice, so `consistency = "readonly"` says it out
loud when that is the intent.

`namespace = "native"` has no such trade: its keys are the paths, so it keeps
`consistency = "optimistic"` and several machines may write, each commit guarded
by its write condition. The valid combinations are in
[consistency and recovery](architecture/consistency-and-recovery.md#managed-namespaces-are-single-writer-and-the-config-says-so).

Unknown keys are refused: `endpiont = …` is an error, not a silently ignored
line, because the file is usually written once and shipped.
`autostart` is optional and defaults to `logon-task`, the mode that brings the
drive back; `service` registers and starts the SCM entry without mounting
anything, `none` registers nothing at all. A value that is none of the three is
an error naming the field, not a fallback.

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
s3drive setup [install|reconfigure|repair|uninstall]
              [--unattended <path>] [--dry-run] [--yes]
              [--data-dir <path>] [--exe <path>]
```

| Flag | Effect |
| --- | --- |
| (no subcommand) | the full-screen menu |
| `--unattended <path>` | install from a file, asking nothing; only valid with `install` |
| `--dry-run` | read and validate the unattended file, print the plan, touch nothing |
| `--yes` | skip the final confirmation, keep the questions |
| `--data-dir <path>` | install root instead of `%ProgramData%\S3Drive` |
| `--exe <path>` | binary to install; default is the `s3drive.exe` next to setup, else the file setup is running from |

Exit codes:

| Code | Meaning |
| --- | --- |
| `0` | everything done |
| `1` | setup refused, or a step failed in a way that stopped the run |
| `2` | the command line did not parse |
| `4` | the run finished but some steps failed (see the report lines) |

`4` rather than `2` on purpose: `2` is clap's answer to a command line it could
not parse, and a script has to be able to tell a typo from a partly failed
install. The other codes are in the [CLI reference](cli.md#implementation-status).

The same grammar answers to `installer.exe`: a copy of `s3drive.exe` under that
name inserts `setup` in front of whatever follows, so
`installer.exe repair` and `s3drive setup repair` are the same run.

## Updating

```powershell
s3drive update check          # exit 10 means a newer release is out
s3drive update apply --dry-run
s3drive update apply
```

It asks GitHub for the newest release, verifies the published digest, stops the
service, swaps `bin\s3drive.exe`, starts the service again and proves the new
build answers `doctor`; a build that fails comes back out and the previous one
is put back. Applying needs an elevated console. The full contract — the config
file, the exit codes, what is verified — is in [Auto-update](updater.md).

A copy named `updater.exe` answers to `updater check` / `updater apply` the
same way.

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
on-logon tasks for a standard user. The binary, configuration and keys are
installed but the task is missing; run `s3drive setup install` from an
administrator console to finish the install (or `s3drive setup repair` after
elevating).

**"DPAPI could not decrypt the keys"** — the blob was written by another account
or on another machine. Rerun `s3drive setup reconfigure` as the account that runs
the mount and retype the keys.

**"already holds a working configuration"** — `install` will not overwrite a
configuration it did not get confirmation for; use `s3drive setup reconfigure`.

**The drive does not appear after signing in** — check `s3drive doctor` first
(config, drive letter, endpoint), then `s3drive service status` or
`schtasks /Query /TN S3Drive-Mount`.

**The drive is gone after a reboot** — an install that picked the service
registers something that starts, not something that mounts: run
`s3drive setup reconfigure` and pick the logon task, or run `s3drive mount --all`
after signing in. An install that picked "none" has no autostart by design.
`s3drive service autostart status` says whether the logon task is in the
scheduler.

## Not in this version

- **Nothing scheduled.** There is no timer anywhere: `s3drive update check` runs
  when a person, a task or the service asks for it (`0` current, `10` newer
  release), and nothing checks on its own.
- **Mounting.** The installer prepares everything the mount needs; the mount
  itself is still the engine's job (`s3drive mount` answers
  `EngineNotLinked` until the WinFsp adapter is wired up).
