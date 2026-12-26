# Installer screen preview

Every frame below was drawn by the installer itself: the wizard was run against a
scripted console, the answers a person would give were typed in, and each screen
was kept as the console received it. Nothing here is redrawn by hand, and the
best way to see the real thing is still to run `installer`.

To regenerate after a wording change:

```powershell
$env:S3DRIVE_PREVIEW_WRITE=1; cargo test -p s3drive-installer --lib preview
```

Two things the text cannot show: the console is cleared between screens (so you
never see the previous frame underneath), and the highlighted row is reverse
video. In the frames it is the line that starts with `>`. The same page with the
colours is in [installer-preview.html](installer-preview.html).

## The menu

### As it opens — the bar sits on Quit, so a stray Enter changes nothing

```text
S3Drive Setup 0.1.0

What should setup do?

    1. Install S3Drive -- set up a bucket, a drive letter and autostart
    2. Change the configuration -- new endpoint, bucket, letter, cache or autostart mode
    3. Repair the installation -- check what is installed and restore what went missing
    4. Uninstall S3Drive -- stop the mount and take the autostart away
    5. Install from an unattended file -- read every answer from a TOML file
  > 6. Quit -- leave without touching anything

  arrow keys or the number, then Enter
  up/down moves, Enter picks, q quits
```

### Down: the bar moves to Install

```text
S3Drive Setup 0.1.0

What should setup do?

  > 1. Install S3Drive -- set up a bucket, a drive letter and autostart
    2. Change the configuration -- new endpoint, bucket, letter, cache or autostart mode
    3. Repair the installation -- check what is installed and restore what went missing
    4. Uninstall S3Drive -- stop the mount and take the autostart away
    5. Install from an unattended file -- read every answer from a TOML file
    6. Quit -- leave without touching anything

  arrow keys or the number, then Enter
  up/down moves, Enter picks, q quits
```

### A key that is not a choice

```text
S3Drive Setup 0.1.0

What should setup do?

  > 1. Install S3Drive -- set up a bucket, a drive letter and autostart
    2. Change the configuration -- new endpoint, bucket, letter, cache or autostart mode
    3. Repair the installation -- check what is installed and restore what went missing
    4. Uninstall S3Drive -- stop the mount and take the autostart away
    5. Install from an unattended file -- read every answer from a TOML file
    6. Quit -- leave without touching anything
  
  there is no choice 7

  arrow keys or the number, then Enter
  up/down moves, Enter picks, q quits
```

## Install

### Install 1/14 — Endpoint

```text
S3Drive Setup 0.1.0

Install  1/14

  > Endpoint         
    Region           auto
    Bucket           
    Prefix           s3drive
    Drive letter     S:
    Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  

  Endpoint: https://account.r2.cloudflarestorage.com -- for R2, from the bucket page
  type the value, or q to go back
```

### Install 1/14 — Endpoint refused: “s3.example.com” is not a URL

```text
S3Drive Setup 0.1.0

Install  1/14

  > Endpoint         
    Region           auto
    Bucket           
    Prefix           s3drive
    Drive letter     S:
    Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  

  invalid endpoint: must start with https:// or http://
  Endpoint: https://account.r2.cloudflarestorage.com -- for R2, from the bucket page
  type the value, or q to go back
```

### Install 2/14 — Region

```text
S3Drive Setup 0.1.0

Install  2/14

    Endpoint         https://account.r2.cloudflarestorage.com
  > Region           auto
    Bucket           
    Prefix           s3drive
    Drive letter     S:
    Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  
  Region: auto

  Region: auto for R2, a region name for AWS, anything the provider calls it
  Enter keeps the value shown, or q to go back
```

### Install 3/14 — Bucket

```text
S3Drive Setup 0.1.0

Install  3/14

    Endpoint         https://account.r2.cloudflarestorage.com
    Region           auto
  > Bucket           
    Prefix           s3drive
    Drive letter     S:
    Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  

  Bucket: the bucket name as the provider shows it
  type the value, or q to go back
```

### Install 4/14 — Prefix

```text
S3Drive Setup 0.1.0

Install  4/14

    Endpoint         https://account.r2.cloudflarestorage.com
    Region           auto
    Bucket           my-bucket
  > Prefix           s3drive
    Drive letter     S:
    Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  
  Prefix: s3drive

  Prefix: key prefix inside the bucket; managed needs a name, native may be empty (bucket root)
  Enter keeps the value shown, or q to go back
```

### Install 5/14 — Drive letter

```text
S3Drive Setup 0.1.0

Install  5/14

    Endpoint         https://account.r2.cloudflarestorage.com
    Region           auto
    Bucket           my-bucket
    Prefix           workspace
  > Drive letter     S:
    Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  
  Drive letter: S:

  Drive letter: one letter; setup checks it is free before installing
  Enter keeps the value shown, or q to go back
```

### Install 6/14 — Namespace, one of two

```text
S3Drive Setup 0.1.0

Install  6/14

    Endpoint         https://account.r2.cloudflarestorage.com
    Region           auto
    Bucket           my-bucket
    Prefix           workspace
    Drive letter     S:
  > Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  
    1. native
  > 2. managed

  Namespace: managed keeps S3Drive metadata in the bucket (one writer per bucket), native shows keys as they are (several writers allowed)
  up/down moves, Enter picks, q quits
```

### Install 7/14 — Cache folder

```text
S3Drive Setup 0.1.0

Install  7/14

    Endpoint         https://account.r2.cloudflarestorage.com
    Region           auto
    Bucket           my-bucket
    Prefix           workspace
    Drive letter     S:
    Namespace        managed (exclusive)
  > Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  
  Cache folder: C:\ProgramData\S3Drive\cache

  Cache folder: a full path on a local disk with room for the cache
  Enter keeps the value shown, or q to go back
```

### Install 8/14 — Cache size

```text
S3Drive Setup 0.1.0

Install  8/14

    Endpoint         https://account.r2.cloudflarestorage.com
    Region           auto
    Bucket           my-bucket
    Prefix           workspace
    Drive letter     S:
    Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
  > Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  
  Cache size: 10 GiB

  Cache size: for example 10GiB or 50GB
  Enter keeps the value shown, or q to go back
```

### Install 9/14 — Cache mode, one of four

```text
S3Drive Setup 0.1.0

Install  9/14

    Endpoint         https://account.r2.cloudflarestorage.com
    Region           auto
    Bucket           my-bucket
    Prefix           workspace
    Drive letter     S:
    Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
  > Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  
    1. minimal
  > 2. standard
    3. aggressive
    4. offline

  Cache mode: how much of the bucket stays on disk
  up/down moves, Enter picks, q quits
```

### Install 10/14 — Part size

```text
S3Drive Setup 0.1.0

Install  10/14

    Endpoint         https://account.r2.cloudflarestorage.com
    Region           auto
    Bucket           my-bucket
    Prefix           workspace
    Drive letter     S:
    Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
  > Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  
  Part size: 128 MiB

  Part size: multipart part size, 5MiB to 5GiB
  Enter keeps the value shown, or q to go back
```

### Install 11/14 — Uploads at once

```text
S3Drive Setup 0.1.0

Install  11/14

    Endpoint         https://account.r2.cloudflarestorage.com
    Region           auto
    Bucket           my-bucket
    Prefix           workspace
    Drive letter     S:
    Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
  > Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  
  Uploads at once: 2

  Uploads at once: parallel uploads; 8 is a good default
  Enter keeps the value shown, or q to go back
```

### Install 12/14 — Retry attempts

```text
S3Drive Setup 0.1.0

Install  12/14

    Endpoint         https://account.r2.cloudflarestorage.com
    Region           auto
    Bucket           my-bucket
    Prefix           workspace
    Drive letter     S:
    Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
  > Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  
  Retry attempts: 5

  Retry attempts: tries per request before the operation fails
  Enter keeps the value shown, or q to go back
```

### Install 13/14 — Autostart: what brings the drive back

```text
S3Drive Setup 0.1.0

Install  13/14

    Endpoint         https://account.r2.cloudflarestorage.com
    Region           auto
    Bucket           my-bucket
    Prefix           workspace
    Drive letter     S:
    Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
  > Autostart        logon-task
    Telemetry        info
  
  > 1. logon task (mounts the drive when you sign in)
    2. service (starts at boot, needs an administrator; mounts no drive yet)
    3. none (you start the mount yourself)

  Autostart: only the logon task brings the drive back after a reboot
  up/down moves, Enter picks, q quits
```

### Install 14/14 — Telemetry

```text
S3Drive Setup 0.1.0

Install  14/14

    Endpoint         https://account.r2.cloudflarestorage.com
    Region           auto
    Bucket           my-bucket
    Prefix           workspace
    Drive letter     S:
    Namespace        managed (exclusive)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
  > Telemetry        info
  
    1. off
    2. error
    3. warn
  > 4. info
    5. debug

  Telemetry: how much goes into the log
  up/down moves, Enter picks, q quits
```

### Credentials — the access key

```text
S3Drive Setup 0.1.0

S3 credentials

  The keys are stored encrypted next to the config, never inside it.
  Stored at: C:\ProgramData\S3Drive\credentials.dpapi
  

  the access key id from the provider's token page
  type the value, or q to go back
```

### Credentials — the secret, typed with echo off

```text
S3Drive Setup 0.1.0

S3 credentials

  The keys are stored encrypted next to the config, never inside it.
  Stored at: C:\ProgramData\S3Drive\credentials.dpapi
  

  the secret is not echoed while you type it
  Enter keeps the stored secret
  type the value, or q to go back
```

### Checking the endpoint — the probe runs before the document is written

```text
S3Drive Setup 0.1.0

Checking the endpoint

  reaching the bucket and asking whether it is there
  a conditional create on a scratch key, then a ranged read
  the scratch object is deleted again

  this runs on its own; the result follows
```

### The endpoint was not checked — this build carries no probe, so the choice is a read-only volume or a stop

```text
S3Drive Setup 0.1.0

The endpoint was not checked

  The endpoint was not checked: this program carries no endpoint probe; run `s3drive probe --mount <name> --write` afterwards to record what the bucket supports
  
  Without a profile the volume mounts and refuses to write.
  
  > 1. Continue: the volume will be read-only until it is probed
    2. Stop: fix the endpoint first

  the install still works; only saving is refused
  up/down moves, Enter picks, q quits
```

### Ready to go — the summary, and the one question before the machine is touched

```text
S3Drive Setup 0.1.0

Ready to go

  Endpoint       https://account.r2.cloudflarestorage.com
  Region         auto
  Bucket         my-bucket
  Prefix         workspace
  Drive letter   S:
  Mount name     default
  Namespace      managed
  Writers        readonly
  Cache          C:\ProgramData\S3Drive\cache (10 GiB max, standard)
  Uploads        128 MiB parts, 2 at a time
  Retries        5
  Autostart      logon task: the drive mounts when you sign in
  Telemetry      info
  Provider       not measured yet: a read-only volume unless the check passes
  Access key     AKIA…
  
  > 1. No, go back
    2. Yes, do it

  the detailed summary is above
  up/down moves, Enter picks, q quits
```

### Ready to go — the bar moved to “Yes, do it”

```text
S3Drive Setup 0.1.0

Ready to go

  Endpoint       https://account.r2.cloudflarestorage.com
  Region         auto
  Bucket         my-bucket
  Prefix         workspace
  Drive letter   S:
  Mount name     default
  Namespace      managed
  Writers        readonly
  Cache          C:\ProgramData\S3Drive\cache (10 GiB max, standard)
  Uploads        128 MiB parts, 2 at a time
  Retries        5
  Autostart      logon task: the drive mounts when you sign in
  Telemetry      info
  Provider       not measured yet: a read-only volume unless the check passes
  Access key     AKIA…
  
    1. No, go back
  > 2. Yes, do it

  the detailed summary is above
  up/down moves, Enter picks, q quits
```

### Installing — the work itself

```text
S3Drive Setup 0.1.0

Installing

  copying the binary and the WinFsp runtime, writing the configuration
  storing the keys and registering the autostart
  starting the mount

  this runs on its own; the result follows
```

### Installed — the report, one line per step

```text
S3Drive Setup 0.1.0

Installed

  ok   data directory C:\ProgramData\S3Drive was already there; SYSTEM and Administrators only and the user who mounts can read or write it (C:\ProgramData\S3Drive, C:\ProgramData\S3Drive\bin, C:\ProgramData\S3Drive\credentials)
  ok   binary       installed at C:\ProgramData\S3Drive\bin\s3drive.exe
  ok   winfsp runtime C:\ProgramData\S3Drive\bin\winfsp-x64.dll (copied from the installed WinFsp runtime)
  ok   config       C:\ProgramData\S3Drive\config.toml
  ok   credentials  encrypted with DPAPI at C:\ProgramData\S3Drive\credentials.dpapi
  ok   manifest     C:\ProgramData\S3Drive\install-manifest.toml
  ok   logon task   S3Drive-Mount runs `mount --all` at sign-in
  ok   mount        started through the logon task

  press Enter to close
```

## Repair

### What repair is doing

```text
S3Drive Setup 0.1.0

Repairing

  checking the binary, the WinFsp runtime, the configuration and the keys
  putting back the autostart if it went missing

  this runs on its own; the result follows
```

### The report with a step that failed, and two that were put back

```text
S3Drive Setup 0.1.0

Repair

  fix  binary       was missing, restored at C:\ProgramData\S3Drive\bin\s3drive.exe
  ok   winfsp runtime C:\ProgramData\S3Drive\bin\winfsp-x64.dll
  FAIL config       invalid TOML configuration: TOML parse error at line 1, column 6
  |
1 | this is not a configuration
  |      ^
key with no value, expected `=`
; run `s3drive setup reconfigure` to write it again
  ok   credentials  decrypt with this account
  fix  logon task   S3Drive-Mount was missing, created again

  some steps failed; the details above are what the service reports
  press Enter to close
```

## Change the configuration

### The same questions, prefilled from what is installed

```text
S3Drive Setup 0.1.0

Change the configuration  1/14

  > Endpoint         https://account.r2.cloudflarestorage.com
    Region           auto
    Bucket           my-bucket
    Prefix           s3drive
    Drive letter     S:
    Namespace        managed (readonly)
    Cache folder     C:\ProgramData\S3Drive\cache
    Cache size       10 GiB
    Cache mode       standard
    Part size        128 MiB
    Uploads at once  2
    Retry attempts   5
    Autostart        logon-task
    Telemetry        info
  
  Endpoint: https://account.r2.cloudflarestorage.com

  Endpoint: https://account.r2.cloudflarestorage.com -- for R2, from the bucket page
  Enter keeps the value shown, or q to go back
```

### Backing out changes nothing

```text
S3Drive Setup 0.1.0

Cancelled

  Nothing was changed.
```

## Uninstall

### Keep the configuration file? — the bar on “No”

```text
S3Drive Setup 0.1.0

Keep the configuration file?

  > 1. No
    2. Yes

  up/down moves, Enter picks, q quits
```

### Keep the configuration file? — the bar moved to “Yes”

```text
S3Drive Setup 0.1.0

Keep the configuration file?

    1. No
  > 2. Yes

  up/down moves, Enter picks, q quits
```

### Keep the cached blocks on disk? — the bar on “Yes”

```text
S3Drive Setup 0.1.0

Keep the cached blocks on disk?

    1. No
  > 2. Yes

  up/down moves, Enter picks, q quits
```

### What will be removed, and the confirmation

```text
S3Drive Setup 0.1.0

Uninstall

  Configuration: kept
  Cache: kept
  Service and logon task: removed if present
  Stored keys: removed
  
  > 1. No, go back
    2. Yes, do it

  the detailed summary is above
  up/down moves, Enter picks, q quits
```

### The confirmation with the bar on “Yes, do it”

```text
S3Drive Setup 0.1.0

Uninstall

  Configuration: kept
  Cache: kept
  Service and logon task: removed if present
  Stored keys: removed
  
    1. No, go back
  > 2. Yes, do it

  the detailed summary is above
  up/down moves, Enter picks, q quits
```

### Uninstalling — the work itself

```text
S3Drive Setup 0.1.0

Uninstalling

  stopping the mount
  removing the autostart and the stored keys

  this runs on its own; the result follows
```

### Uninstalled — the report

```text
S3Drive Setup 0.1.0

Uninstalled

  skip service      not registered
  ok   logon task   S3Drive-Mount removed
  ok   credentials  removed
  skip config       kept at C:\ProgramData\S3Drive\config.toml
  skip cache        kept
  ok   manifest     removed
  ok   binary       removed
  ok   winfsp runtime removed the copy from bin

  press Enter to close
```
