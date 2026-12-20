# Auto-update from GitHub Releases

Checked 2026-12-20 against crates.io, docs.rs, GitHub REST docs and a live
release JSON. Decision below; the reasoning is the part that matters.

## Context

- Release ships bare executables: `s3drive.exe` plus `installer.exe` next to it.
- File replacement already belongs to the installer (`docs/installer.md`).
- Already in the tree: `hyper`, `rustls`, `aws-lc-rs`, `semver 1.0.28`,
  `sha2 0.11.3`, `serde_json`, `tokio`, `windows 0.101`, `windows-service 0.8.1`.
- Idle cost budget: no periodic timers; a check runs on an explicit event.

## Candidates

| Candidate | Version (date) | License | What it gives | Verdict |
| --- | --- | --- | --- | --- |
| `self_update` | 1.4.0 (2026-12-12) | MIT | GitHub backend, semver compare, download, per-asset digest, unpack, `self-replace` | not as the only layer |
| `self-replace` | 1.5.1 (2026-10-26) | Apache-2.0 | replaces the running exe only | only if the update runs from inside the service |
| `update-informer` | 1.4.0 (2026-11-16) | MIT | "is there a newer version" only | no: half the task |
| `tough` | 0.24.1 (2026-12-08) | MIT OR Apache-2.0 | full TUF client | overkill |
| `tuf` | 0.3.0-beta14 | MIT/Apache-2.0 | TUF | reject: beta, no stable release since 2017 |
| `semver` | 1.0.28 | MIT/Apache-2.0 | comparison | already in tree |
| `sha2` | 0.11.3 | MIT/Apache-2.0 | SHA-256 | already in tree |
| `ureq` | 3.6.0 (2026-12-05) | MIT OR Apache-2.0 | blocking HTTPS client with rustls | take as transport |

## Decision: an own thin module, installation stays in the installer

Reasons, with numbers:

1. The valuable part of `self_update` is unused: three things are needed (list
   releases, pick an asset, verify a digest). Unpacking, `self_replace`,
   GitLab/Gitea/S3 backends and restart are not, yet `self-replace` and
   `tempfile` are hard dependencies.
2. Fail-closed on a missing digest is not guaranteed by design: the crate
   verifies "whenever the selected asset carries one". Getting fail-closed needs
   a two-pass workaround; here it is one `ok_or`.
3. The crate API moved seven minor versions in four months and the
   `bin_install_path` path was patched in 0.43.1 mid-stream.
4. Rollback and SCM restart are ours either way.
5. Four new crates instead of eight, and no second TLS stack: `ureq` uses the
   same `rustls` + `aws-lc-rs` already pulled by the S3 SDK.

## What the module does (`s3drive-updater`)

1. **Check.** `GET /repos/<owner>/<repo>/releases/latest` with
   `User-Agent`, `Accept: application/vnd.github+json`,
   `X-GitHub-Api-Version: 2026-03-10`. Optional bearer token from the
   environment, never from config. Skip `draft` and `prerelease`. Version from
   `tag_name` via `semver::Version`, compared as versions, not strings. The
   current version comes from the installer manifest on disk, not from
   `CARGO_PKG_VERSION`.
2. **Pick the asset, fail closed.** Exact asset name; `digest` must be present,
   `sha256:` prefixed, 32 bytes. No digest means `Err`, a WARN, and the service
   stays on the old build.
3. **Download to staging.** `browser_download_url`, streamed into
   `%ProgramFiles%\S3Drive\.staging` (same volume as the target, so the final
   step is a rename), hashing while reading, size from the API used as an upper
   bound, digest compared before anything is moved.
4. **Atomic replace with backup.** `ReplaceFileW(dest, src, backup,
   REPLACEFILE_WRITE_THROUGH)`: atomic swap, immediate `.prev` backup, target
   ACLs preserved. Only after SCM reports `SERVICE_STOPPED`; retry a few times
   for antivirus handles.
5. **Restart and health check.** Start the service, wait for `RUNNING`, run the
   `doctor` check and confirm the version. Failure means
   `ReplaceFileW(dest, backup, none)`, start again, log and mark `Failed`.
6. **Who calls whom.** The service runs `updater --check` on an event (never a
   timer); a found update hands off to `installer install --unattended`, which
   stops the service, replaces files and starts it. The installer's own
   `repair` performs the same steps without the SCM stop.

## Release artifact policy

Publish bare `s3drive.exe` and `installer.exe` as separate assets with their own
digests. No archive, no unpacking, one digest per file. Upload through the API
(`gh` or Actions) so `digest` is populated; assets uploaded by hand in the web
UI historically carry `digest: null`.

## Dependencies

```toml
ureq   = { version = "3.6.0", default-features = false, features = ["rustls"] }
semver = "1.0.28"
sha2   = "0.11.3"
serde  = { version = "1.0.230", features = ["derive"] }
serde_json = "1.0.157"
thiserror = "2.0.21"
tracing = "0.1.45"

[target.'cfg(windows)'.dependencies]
windows = { version = "0.101.0", features = ["Win32_Foundation", "Win32_Storage_FileSystem"] }
windows-service = "0.8.1"
```

No `blake3` (GitHub serves sha256), no `reqwest` (blocking is a feature for a
short-lived process). TLS roots: default `webpki-roots`; behind a corporate
proxy use the `platform-verifier` feature and say so in the docs.

## Digest semantics in 2026

- Per-asset `digest` exists in the API schema (`sha256:<hex>`, required but
  nullable) and appears in release and asset endpoints.
- It is often `null` on historical assets; uploads through the API carry it.
- Digest proves integrity, not authenticity: GitHub recomputes it if an asset is
  replaced. For authenticity, verify build provenance (`gh attestation verify`)
  or sign releases; that is a separate task.
- Missing or non-sha256 digest means the update is refused.

## Risks

- Unauthenticated GitHub API is 60 requests/hour per IP; a daily check with
  jitter fits, shared NAT does not. Support `S3DRIVE_UPDATE_TOKEN` and treat 403
  as an error, not "up to date".
- Keep `rustls`/`aws-lc-rs` versions aligned with the S3 SDK; check
  `cargo tree -d` after adding.
- `ReplaceFileW` fails while the target file is open; wait for `SERVICE_STOPPED`
  and retry on antivirus handles.
- Updating from the service needs elevation for the installer; decide explicitly
  whether the service only notifies and installation happens from an elevated
  context.
- Backups are useless without a health check; a "successful" update that leaves
  a broken binary must roll back automatically.

## Not verified

- Building `ureq 3.6.0` with `windows 0.101` on the `windows-gnu` toolchain.
- `rustls-platform-verifier` behaviour under LocalSystem.
- `self_update` 1.4.0 built for real; the "move instead of self-replace" claim
  comes from the maintainer reply in issue #163.
