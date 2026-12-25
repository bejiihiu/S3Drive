# Auto-update

S3Drive updates itself from GitHub Releases. The updater is part of the same
program: `s3drive update check` asks GitHub what the newest release is, and —
when that release is newer than the version it last applied — `s3drive update
apply` downloads the published binary, verifies it, swaps it in, restarts the
service and proves the new build still works. If it does not, the previous
binary comes back automatically.

A build of `s3drive-updater` on its own still answers to `updater check` and
`updater apply`; the two are the same code with the same exit codes.

The installer still owns installation: configuration, credentials, SCM
registration, repair. The updater only replaces the executable of a
machine that is already installed, and it keeps its own record of which
version that is (`update-state.json`) — it never writes the installer's
manifest.

## Who runs it

Nothing here is a timer. A check happens on an explicit event: the
service or a scheduled task runs `updater check`, which exits `10` when a
newer release exists, and the caller then runs `updater apply` from an
elevated context. That keeps an idle machine idle.

```
s3drive update check [--config <path>]
s3drive update apply [--config <path>] [--dry-run]
```

A copy of the exe named `updater.exe` takes the same two verbs without the
`update` word: `updater check`, `updater apply --dry-run`.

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
   current version is read from the updater's own
   `update-state.json`; `install-manifest.toml` is the fallback for a
   machine the updater has never applied anything to.
2. **Pick the asset, fail closed.** Exactly one asset with the configured
   name (`s3drive.exe`). Its `digest` must be present and must be
   `sha256:` followed by 64 hex characters. A missing digest is a
   refusal, not a warning.
3. **Download to staging.** The file is streamed into `.staging` next to
   the target binary — same volume, so the final step is a rename —
   hashed while it travels, and written as `<name>.part` until the digest
   matches. The API's `size` is the upper bound; a response longer than
   that is stopped mid-transfer. Two more bounds apply: the staging
   directory must be a plain directory (a link or junction there is
   refused, so the download cannot be redirected), and the transfer has a
   wall-clock budget — this size at a modest throughput plus slack, capped
   by `download_timeout_secs` — because a byte-per-second server would
   stay under any byte limit forever.
4. **Take the mounts down.** A mounted volume is a process running the very
   image the swap replaces, so `<binary> unmount --all` runs before the
   service is touched, bounded by `stop_timeout_secs`. Two answers count as
   success: `0` (every mount that was up came down) and `1` (nothing was
   mounted in this session, which is the normal answer on a machine where
   nobody is signed in). Anything else — `4`, the "a mount did not let go"
   code, or a binary that will not start — is reported as a `MountInUse`
   error and nothing is swapped: a drive the user has open is a decision
   only the user can make. The staged file is thrown away and the message
   says to close the S3Drive drives and re-run.
5. **Stop the service**, wait until the SCM reports `SERVICE_STOPPED`
   (a stop that does not settle within the timeout is a failure, and the
   update does not proceed).
6. **Replace atomically.** `ReplaceFileW(target, staged, target.prev,
   REPLACEFILE_WRITE_THROUGH)`: one call swaps the file, leaves the old
   binary as `s3drive.exe.prev`, and carries the target's ACLs over. The
   staged file is re-hashed immediately before the call — anything that
   rewrote it in staging after the download aborts the update here, with
   the service started again. The call is retried a few times on
   `ERROR_UNABLE_TO_REMOVE_REPLACED` and `ERROR_SHARING_VIOLATION`, which
   is what a virus scanner holding the file looks like.
7. **Start, then prove it.** After `SERVICE_RUNNING`, the new binary must
   pass `s3drive doctor` (exit `0`) and print the expected version on
   `--version`. Both are checked, because a doctor pass alone would not
   catch the wrong file landing. Each child runs under
   `health_timeout_secs` and is killed when it overruns, so a hung
   `doctor` is a failed check rather than a stuck apply.
8. **Record, then clean up.** Only after both checks pass does the
   updater write `update-state.json`: the version now on disk, the time,
   the release tag and the digest. Then it removes `s3drive.exe.prev` —
   the old binary is only needed until the new one is proven.
9. **Ask the logon task to mount again.** `schtasks /Run /TN
   S3Drive-Mount`, only when `/Query` says the task exists. Best effort:
   the swap already happened, and a scheduler that refuses turns into a
   warning in the log, never into a failed update. Signing out and back in
   reproduces the same result.
10. **Roll back on any failure after the swap.** Stop, put
    `s3drive.exe.prev` back with the same atomic call, start again. The
    caller gets a `RolledBack` error naming the failed check; if the
    rollback itself fails, the error says the installation needs
    attention: run `s3drive setup repair`, then start the service again.

A digest mismatch, a missing asset, a rate limit or a failed health
check never leaves a half-updated machine: the swap is atomic and the
backup is what the rollback uses. Applying a plan that is not newer than
what is installed is refused before anything is downloaded, so running
`apply` twice costs nothing the second time.

**One limit, stated rather than papered over:** the unmount events are
session-local (`Local\s3drive-unmount-<name>`), so an apply running in
session 1 cannot take down a mount in session 2. `ReplaceFileW` then fails
on the running image, the update rolls back, and the error says why. The
fix is to sign that other session out, close its drives, or run the update
from there.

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
  "state": "C:/ProgramData/S3Drive/update-state.json",
  "staging_dir": null,
  "service": "S3Drive",
  "max_download_bytes": 268435456,
  "download_timeout_secs": 900,
  "stop_timeout_secs": 30,
  "health_timeout_secs": 120
}
```

Every key is optional and unknown keys are refused, so a typo cannot
silently point the updater at the wrong binary. `staging_dir: null` means
`.staging` next to the binary.

- `manifest` is the installer's file and is only read when there is no
  state file yet. `state` is where the updater records what it applied.
  Deleting the state file makes the next check compare against the
  manifest again, which re-offers the release the machine already runs.
- `download_timeout_secs` caps the per-asset budget; `max_download_bytes`
  caps the size; the deadline itself is derived from the asset's size.
- `health_timeout_secs` bounds `doctor` and `--version`; overrunning it
  kills the child and rolls back.

## State file

`%ProgramData%\S3Drive\update-state.json`, written by `apply` and read by
`check`:

```json
{
  "installed_version": "1.2.3",
  "updated_at": "2026-12-20T14:31:35Z",
  "source_release": "v1.2.3",
  "digest": "sha256:…"
}
```

It is written after the health check, atomically (temp file then rename),
and parsed strictly: a damaged file stops the check with a message naming
it instead of falling back to the manifest, because that fallback would
re-offer a release already installed.

## Environment

| Variable | Use |
| --- | --- |
| `S3DRIVE_UPDATE_TOKEN` | optional GitHub token, sent as `Authorization: Bearer …` — only to `api.github.com`. Only from the environment — never from the config file, never logged. |
| `PROGRAMDATA` | root of the default install paths; tests and portable installs point it elsewhere. |

The token authenticates the release check. It is not sent with the asset
download: that request goes to a release-asset host, where the token would
prove nothing (the digest is the trust anchor) and would only widen where the
credential travels.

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

- Publish one bare executable as an asset: `s3drive.exe`, with a digest. No
  archive, no unpacking. It is the whole product — setup, the CLI, the service
  and the updater — so there is nothing else to publish.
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
- `doctor` probes the network, so it is the slowest step of an apply; the
  child is killed at `health_timeout_secs` rather than waited on forever.
- `apply` drives the SCM service. A logon-task install has no service to
  stop; run `s3drive setup install` on that machine instead.
- Default TLS roots are the bundled webpki set. Behind a corporate proxy
  that re-signs traffic, the crate needs the `platform-verifier` feature
  and a note in this document.
- The updater does not run itself after a reboot; whatever triggers it
  (service event, scheduled task, the installer) stays the trigger.
