# Auto-update

S3Drive updates itself from GitHub Releases. The updater is a separate
program, `updater.exe`, next to `installer.exe` in the release; it asks
GitHub what the newest release is, and — when that release is newer than
the version the installer recorded — downloads the published binary,
verifies it, swaps it in, restarts the service and proves the new build
still works. If it does not, the previous binary comes back automatically.

The installer still owns installation: configuration, credentials, SCM
registration, repair. The updater only replaces the executable of a
machine that is already installed.

## Who runs it

Nothing here is a timer. A check happens on an explicit event: the
service or a scheduled task runs `updater check`, which exits `10` when a
newer release exists, and the caller then runs `updater apply` from an
elevated context. That keeps an idle machine idle.

```
updater check [--config <path>]
updater apply [--config <path>] [--dry-run]
```

| Exit | Meaning |
| --- | --- |
| `0` | current, or the apply finished |
| `1` | refused or failed; the message on stderr says which step |
| `2` | the command line did not parse |
| `10` | `check` found a newer release |

`--dry-run` prints what `apply` would do and touches nothing: no
download, no SCM call, no file.

Applying needs elevation, because it stops and starts a service and
writes under `%ProgramData%\S3Drive`. The updater checks this before it
downloads anything by opening the service for start/stop; access denied
becomes a message that says to run it as administrator.

## What the cycle does

1. **Check.** `GET /repos/{owner}/{repo}/releases/latest` with a
   `User-Agent`, `Accept: application/vnd.github+json` and
   `X-GitHub-Api-Version`. `draft` and `prerelease` releases are refused,
   the version comes from `tag_name` (the `v` is optional) through
   `semver`, and it is compared as a version, not as a string. The
   current version is read from `install-manifest.toml`, which is what
   the installer wrote.
2. **Pick the asset, fail closed.** Exactly one asset with the configured
   name (`s3drive.exe`). Its `digest` must be present and must be
   `sha256:` followed by 64 hex characters. A missing digest is a
   refusal, not a warning.
3. **Download to staging.** The file is streamed into `.staging` next to
   the target binary — same volume, so the final step is a rename —
   hashed while it travels, and written as `<name>.part` until the digest
   matches. The API's `size` is the upper bound; a response longer than
   that is stopped mid-transfer.
4. **Stop the service**, wait until the SCM reports `SERVICE_STOPPED`
   (a stop that does not settle within the timeout is a failure, and the
   update does not proceed).
5. **Replace atomically.** `ReplaceFileW(target, staged, target.prev,
   REPLACEFILE_WRITE_THROUGH)`: one call swaps the file, leaves the old
   binary as `s3drive.exe.prev`, and carries the target's ACLs over. The
   call is retried a few times on `ERROR_UNABLE_TO_REMOVE_REPLACED` and
   `ERROR_SHARING_VIOLATION`, which is what a virus scanner holding the
   file looks like.
6. **Start, then prove it.** After `SERVICE_RUNNING`, the new binary must
   pass `s3drive doctor` (exit `0`) and print the expected version on
   `--version`. Both are checked, because a doctor pass alone would not
   catch the wrong file landing.
7. **Roll back on any failure after the swap.** Stop, put
   `s3drive.exe.prev` back with the same atomic call, start again. The
   caller gets a `RolledBack` error naming the failed check; if the
   rollback itself fails, the error says the installation needs
   `installer repair`.

A digest mismatch, a missing asset, a rate limit or a failed health
check never leaves a half-updated machine: the swap is atomic and the
backup is what the rollback uses.

## Configuration

Defaults describe a normal machine-wide install, so `updater check`
works with no file at all. `--config` points at a JSON document:

```json
{
  "owner": "bejiihiu",
  "repo": "S3Drive",
  "asset": "s3drive.exe",
  "binary": "C:/ProgramData/S3Drive/bin/s3drive.exe",
  "manifest": "C:/ProgramData/S3Drive/install-manifest.toml",
  "staging_dir": null,
  "service": "S3Drive",
  "max_download_bytes": 268435456,
  "stop_timeout_secs": 30
}
```

Every key is optional and unknown keys are refused, so a typo cannot
silently point the updater at the wrong binary. `staging_dir: null` means
`.staging` next to the binary.

## Environment

| Variable | Use |
| --- | --- |
| `S3DRIVE_UPDATE_TOKEN` | optional GitHub token, sent as `Authorization: Bearer …`. Only from the environment — never from the config file, never logged. |
| `PROGRAMDATA` | root of the default install paths; tests and portable installs point it elsewhere. |

The anonymous GitHub API allows 60 requests an hour per address. That is
enough for a daily check, not for a fleet behind one NAT: set the token
there. A `403` is reported as rate-limited — never as "up to date".

## Digest policy

The digest proves the file is the one GitHub served. It does not prove
who built it: GitHub recomputes the digest when an asset is replaced.
Authenticity needs build provenance (`gh attestation verify`) or signed
releases, which is a separate piece of work. Until then, the trust
anchor is the repository itself.

Fail closed means exactly this: no digest, a non-sha256 digest, a size of
zero, a size above `max_download_bytes`, or bytes that do not hash to the
published digest all stop the update with a typed error. The machine
stays on the build it has.

## How a release must be published

- Publish bare executables as separate assets: `s3drive.exe` and
  `installer.exe`, one digest each. No archive, no unpacking.
- Upload through the API (`gh release upload`, or the release workflow),
  so GitHub populates `digest`. Files dragged into the web UI
  historically carry `digest: null`, and the updater refuses those.
- Tag with a semantic version: `v1.2.3` or `1.2.3`.
- Mark test builds as prereleases; they are not offered to installed
  machines.

## Limits worth knowing

- The health check runs `doctor`, which probes the endpoint. A machine
  whose endpoint is unreachable will roll a good update back — by
  design, since an unverifiable build is not an update.
- `apply` drives the SCM service. A logon-task install has no service to
  stop; run the installer there instead.
- Default TLS roots are the bundled webpki set. Behind a corporate proxy
  that re-signs traffic, the crate needs the `platform-verifier` feature
  and a note in this document.
- The updater does not run itself after a reboot; whatever triggers it
  (service event, scheduled task, the installer) stays the trigger.
