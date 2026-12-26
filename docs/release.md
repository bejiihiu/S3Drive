# Releasing S3Drive

A release is a git tag. Pushing `v<version>` starts the
[release workflow](../.github/workflows/release.yml), which builds the
executable on a Windows runner and publishes it — through the GitHub API, so
every asset carries a sha256 digest — as a GitHub Release. The updater
([docs/updater.md](updater.md)) reads exactly that release: no digest, no
update.

## Cutting a release

1. **Write the changelog.** Move everything under `[Unreleased]` in
   `CHANGELOG.md` into a new `## [X.Y.Z] - YYYY-MM-DD` section and open a
   fresh empty `[Unreleased]` above it.
2. **Bump the version.** One line, `[workspace.package] version` in the root
   `Cargo.toml`; every crate inherits it. `Cargo.lock` usually needs no edit
   because the versions move together.
3. **Commit** both together (`chore(release): vX.Y.Z` or a normal
   `feat`/`fix` commit plus the bump).
4. **Tag and push the tag:**
   ```
   git tag -a vX.Y.Z -m "vX.Y.Z"
   git push origin main vX.Y.Z
   ```
   The tag push is what releases.
5. **Watch the run.** Actions → Release. It fails before uploading anything
   if the tag and the version disagree.

A pre-release (`v1.2.3-rc.1`) is a normal tag: the workflow marks the GitHub
Release as a pre-release, and the updater never offers a pre-release to an
installed machine. Use it for test builds of what may become the next
version.

## What the workflow does

- Runs on `windows-latest` with the Rust version pinned in
  `rust-toolchain.toml`. The host toolchain is msvc: the same rustc, but with
  the linker and the delay-load behaviour the WinFsp bindings need. See
  "Known limits" for why that matters.
- Installs LLVM (`libclang` for bindgen), the Visual C++ environment and the
  WinFsp 2.2 runtime, the same recipe the live-mount CI job uses.
- Builds one package with the mount engine and the metric surface linked in:
  ```
  cargo build --release -p s3drive-cli --features s3drive-cli/winfsp-host,s3drive-cli/metrics
  ```
  The default features of `s3drive-cli` are `setup` and `update`, so this one
  build contains the CLI, the setup wizard and the updater. `winfsp-host` is
  what makes `s3drive mount` mount; `metrics` is what makes `s3drive metrics`
  and `mount --metrics-listen` answer instead of reporting "not enabled in this
  build" (see [observability](observability.md#turning-it-on)). Neither feature
  is a default, so this command line is the only place the shipped combination
  is decided — and the `winfsp-metrics` CI job builds exactly it, for the same
  reason. Nothing else is built for a release.
- Smokes the executable before it can become an asset: `--version` has to print
  the tag's version, `setup --help` has to show the wizard,
  `update --version` has to answer, and `metrics` has to print at least one
  `s3drive_*` sample. The two hidden verbs only parse when their feature was
  compiled in, and `metrics` only prints a scrape when that feature was, so
  those runs are the check that separates a multi-call, mountable, observable
  release from a mount-only CLI.
- Writes `SHA256SUMS.txt` (`sha256sum` format: hash, two spaces, file name).
- Creates the release with `gh release create --generate-notes`, uploading the
  executable and the sums file.
- Reads the release back through the API and fails the run unless every asset
  carries a `sha256:<hex>` digest equal to the bytes this run produced, with the
  sums file describing the same executable.

## Assets

| Asset | What it is |
| --- | --- |
| `s3drive.exe` | the whole product: setup (`s3drive setup`), the CLI, the service entry point and the update (`s3drive update`) |
| `SHA256SUMS.txt` | the digests, for people who verify by hand |

One file, one digest, no archive: the user downloads `s3drive.exe`, runs
`s3drive setup`, and the updater later replaces that same asset name. Unpacking
would put a second format between the published digest and the file on disk.

What that one file answers to:

| Command | Surface |
| --- | --- |
| `s3drive` (no verb) | config, cache, status, doctor, service, mount |
| `s3drive metrics` | the process metric surface, printed or served on request |
| `s3drive setup` | the installer wizard: install, reconfigure, repair, uninstall, unattended |
| `s3drive service run` | the entry point the service control manager starts |
| `s3drive update check\|apply` | the updater |

Nothing else is built for a release. `s3drive-installer` and `s3drive-updater`
still produce `installer.exe` and `updater.exe` as crate binaries — handy when
reproducing a bug from a single surface — but neither is an asset. A copy of the
published exe renamed to `installer.exe` or `updater.exe` still behaves like
that binary used to (see [the installer](installer.md#command-line)), so
shortcuts and scheduled tasks written before the merge keep working.

The asset name is not cosmetic: `s3drive-updater` looks for an asset called
exactly `s3drive.exe` and refuses a release that does not carry one with a
digest.

## Checking a download by hand

```
s3drive.exe --version         # the tag's version
s3drive.exe setup --help      # the wizard's own options
s3drive.exe update --version  # the updater, same version
s3drive.exe metrics           # a scrape, not "not enabled in this build"
```

The first line alone would also pass on a mount-only build. The next two only
work when `setup` and `update` were compiled in, and the last one only prints
`# TYPE s3drive_*` lines when `metrics` was, so if any of them answers with a
usage error or with "not enabled in this build" the file is not the full
release. `SHA256SUMS.txt` from the same release carries the digest: check it
with `sha256sum -c SHA256SUMS.txt`, or
`(Get-FileHash .\s3drive.exe -Algorithm SHA256).Hash` on Windows.

## Why the digest depends on the API

`gh release create` / `gh release upload` upload through the REST API
(`POST /repos/{owner}/{repo}/releases/{id}/assets`), which computes the asset
digest on GitHub's side. A file dragged into the release page in the web UI
historically arrives with `digest: null`, and the updater refuses an asset
without a digest by design. So: never attach a build by hand, and never
"repair" a release by re-uploading through the browser.

The digest also proves only that the file is the one GitHub served — GitHub
recomputes it if an asset is replaced. Authenticity needs signing or build
provenance (`gh attestation verify`), which this pipeline does not do yet.

## When the run fails

- **"Tag says X but the workspace is at Y"** — the bump and the tag disagree.
  Fix the version in `Cargo.toml`, commit, move the tag
  (`git tag -f vX.Y.Z`, `git push --force origin vX.Y.Z`) and push again.
  Nothing was published, because the check runs before the build.
- **The build fails** — nothing was published. Fix on `main`, then re-run the
  workflow on the tag (Actions → Release → "Run workflow", with the tag
  selected in "Use workflow from"). A re-run builds the tag's commit, so the
  fix has to be a new tag if the code itself changed.
- **The upload or the digest check fails** — a release may exist with some of
  its assets. Delete it and run again:
  ```
  gh release delete vX.Y.Z --yes
  ```
  Add `--cleanup-tag` only if the tag itself is wrong; deleting a tag that
  machines may already have seen is worse than deleting the release.
- **A wrong build is already published** — publish the fix as the next
  version. Replacing an asset on a published release changes its digest
  under everyone who already downloaded it.

## Checking an update by hand

```
s3drive update check          # exit 10 means a newer release is out
s3drive update apply --dry-run
gh release view vX.Y.Z --json assets --jq '.assets[] | "\(.name) \(.digest)"'
```

`gh release view` should show a `sha256:` digest for every asset, and those
digests should match `SHA256SUMS.txt`. `sha256sum -c SHA256SUMS.txt` verifies
a download where `sha256sum` exists.

## Known limits

- **WinFsp at runtime.** Mounting needs WinFsp 2.x installed on the machine:
  the runtime includes the driver, its service and `winfsp-x64.dll`. The
  release asset alone is not enough for a mount — `s3drive.exe` imports
  `winfsp-x64.dll` at load time and the DLL ships with WinFsp, not in the
  download. On a machine that ran `s3drive setup` with WinFsp installed, the
  installer copies the DLL next to `bin\s3drive.exe` (looked up in
  `%ProgramFiles(x86)%\WinFsp\bin`, `%ProgramFiles%\WinFsp\bin`, then PATH),
  so the volume starts without WinFsp's `bin` on PATH. On a machine with no
  WinFsp runtime, setup stops at that step with a named error pointing at
  winfsp.dev; install WinFsp 2.x first. Without the installer, either put
  WinFsp's `bin` on PATH or copy `winfsp-x64.dll` beside the exe. The release
  is built for msvc so the driver is delay-loaded: the CLI starts on a machine
  without WinFsp and only a mount call fails. (The gnu toolchain pinned for
  local builds cannot delay-load — a gnu build hard-imports
  `winfsp-x64.dll`, so it needs the DLL beside the exe or WinFsp's `bin` on
  PATH before it will start at all. That is the reason the workflow installs
  the msvc host of the same pinned version.)
- **Signing.** The binary is unsigned: expect SmartScreen warnings until
  code signing is set up. Signing also changes the file, so it has to happen
  before the checksums are written, not after.
- **Only Windows x64.** There is no other target; the product is a Windows
  filesystem driver host.
- **The first release is not special-cased.** `0.1.0` publishes like any
  other version; `--generate-notes` falls back to the full history when there
  is no previous tag.
