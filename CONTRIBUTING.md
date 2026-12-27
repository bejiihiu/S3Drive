# Contributing

Thanks for your interest in S3Drive. This document covers how to set up
a development environment, what CI expects, and the conventions the
project follows.

## License of contributions

Contributions are accepted under the project's license,
[AGPL-3.0-only](LICENSE), with no additional agreements to sign: by
submitting a pull request you agree that your contribution is licensed
under the same terms as the project (inbound = outbound). There is no
DCO or CLA.

## Prerequisites

- Windows 10 or 11 (the project targets Windows exclusively).
- A Rust toolchain at the version pinned in `rust-toolchain.toml`
  (`rustup` will pick it up automatically).
- Visual Studio Build Tools with the C++ workload (MSVC linker and
  Windows SDK) — required for the MSVC target.
- LLVM with `libclang`, for bindgen when building WinFsp-related
  crates.
- [WinFsp](https://winfsp.dev/) 2.2 installed, for anything that
  touches the filesystem adapter at runtime.

The exact tooling recipe that has been proven to build the WinFsp
bridge is documented in the
[WinFsp spike notes](docs/research/winfsp-spike.md).

## Building and testing

```
cargo build --workspace
cargo test --workspace
```

Some integration tests require a local S3 endpoint and are gated behind
environment variables; they skip silently when the endpoint is not
configured, so an unconfigured run is still green. The provider suite
reads `S3DRIVE_IT_*` (see
[testing providers](docs/testing-providers.md)), and the chunk engine's
live contract reads `S3DRIVE_CHUNK_LIVE_*`.

## CI expectations

Every pull request runs:

1. `cargo fmt --check` — formatting is not negotiable.
2. `cargo clippy --workspace --all-targets -- -D warnings` — clippy
   warnings block the build. The workspace lints also warn on
   `unwrap`/`expect` and `unsafe_code`.
3. `cargo test --workspace` on Windows.

Beyond those three, CI also runs the supply-chain gate (`cargo deny
check`), a hygiene grep against references outside the repository, the
feature builds with metrics, a smoke pass over the bench targets, the
provider contract suite against a pinned SeaweedFS and the live WinFsp
mount tests. None of them need extra setup from you.

Run the same three commands locally before pushing.

## Code conventions

- Errors in library crates are `thiserror` enums; `anyhow` is reserved
  for the application boundary. No `unwrap`/`expect` on production
  paths.
- No background threads, timers or polling loops in library crates —
  work happens on caller tasks, and background scans are debounced and
  bounded. The reasoning is in the
  [workspace architecture](docs/architecture/workspace.md).
- One retry budget per logical operation, owned centrally; never let
  an SDK's internal retries stack on top, and never add a second loop
  above it (a cache fetch is single-shot -- the store it calls owns the
  budget).
- Documentation comments on public items of library crates.

## Commit style

Conventional Commits, subject line 50 characters or fewer:

```
feat(cache): evict only clean blocks
fix(provider): map 412 to conflict, not retry
docs: expand cli reference
```

Types in use: `feat`, `fix`, `docs`, `refactor`, `test`, `chore`,
`build`, `ci`. One logical change per commit; do not mix unrelated
edits.

## Pull requests

- Keep PRs focused; a PR that fixes three unrelated things is harder
  to review than three PRs.
- Fill in the PR template, including how you tested the change.
- If the PR changes design decisions, update the relevant document in
  `docs/` in the same PR.

## Releasing

A release is a tag, not a branch. Bump `[workspace.package] version` in the
root `Cargo.toml`, move the `[Unreleased]` section of `CHANGELOG.md` into the
new version, commit, then tag `vX.Y.Z` and push the tag. The release workflow
builds the executables and publishes them with a digest each; the steps, the
assets and the recovery path for a failed run are in
[docs/release.md](docs/release.md).

## Reporting bugs and security issues

Bugs go through the bug report issue template. Security issues go
through private vulnerability reporting as described in
[SECURITY.md](SECURITY.md) — never in a public issue.
