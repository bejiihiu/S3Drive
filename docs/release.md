# Releasing S3Drive

A release is a git tag. Pushing `v<version>` starts the
[release workflow](../.github/workflows/release.yml), which builds the
executables on a Windows runner and publishes them — through the GitHub API,
so every asset carries a sha256 digest — as a GitHub Release. The updater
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
- Builds the shipped binary with the mount engine linked in:
  ```
  cargo build --release -p s3drive-cli --features s3drive-cli/winfsp-host
  ```
  (the default features of `s3drive-cli` bring setup and update along, so that
  one build contains the CLI, the setup wizard and the updater).
- Runs the executable with `--version` and checks that it prints the tag's
  version. A binary that cannot start never becomes an asset.
- Writes `SHA256SUMS.txt` (`sha256sum` format: hash, two spaces, file name).
- Creates the release with `gh release create --generate-notes`, uploading the
  executable and the sums file.
- Reads the release back through the API and fails the run unless every asset
  has a `sha256:<hex>` digest that matches `SHA256SUMS.txt`.

## Assets

| Asset | What it is |
| --- | --- |
| `s3drive.exe` | the whole product: setup (`s3drive setup`), the CLI, the service entry point and the update (`s3drive update`) |
| `SHA256SUMS.txt` | the digests, for people who verify by hand |

One file, one digest, no archive: the user downloads `s3drive.exe`, runs
`s3drive setup`, and the updater later replaces that same asset name. Unpacking
would put a second format between the published digest and the file on disk.

`s3drive-installer` and `s3drive-updater` still build their own `installer.exe`
and `updater.exe`; those are useful for CI and for reproducing a bug from a
single surface, and they are not release assets. The published exe answers to
those names anyway when a copy is renamed (see
[the installer](installer.md#command-line)), so nothing that used to work on a
user's machine stops working.

The asset name is not cosmetic: `s3drive-updater` looks for an asset called
exactly `s3drive.exe` and refuses a release that does not carry one with a
digest.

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

- **WinFsp at runtime.** Mounting needs WinFsp 2.2 — already a prerequisite of
  the product ([getting started](getting-started.md)), but nothing checks it
  yet: the installer neither installs nor verifies the driver. The release is
  built for msvc so the driver is delay-loaded: the CLI starts on a machine
  without WinFsp and only a mount call fails. (The gnu toolchain pinned for
  local builds cannot delay-load — a gnu build of `s3drive.exe` would not
  start at all without the driver. That is the reason the workflow installs
  the msvc host of the same pinned version.)
- **Signing.** The binaries are unsigned: expect SmartScreen warnings until
  code signing is set up. Signing also changes the file, so it has to happen
  before the checksums are written, not after.
- **Only Windows x64.** There is no other target; the product is a Windows
  filesystem driver host.
- **The first release is not special-cased.** `0.1.0` publishes like any
  other version; `--generate-notes` falls back to the full history when there
  is no previous tag.
