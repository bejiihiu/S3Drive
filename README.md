# S3Drive

S3Drive is a disk in Windows — say, `S:` — that is really your S3 bucket.
Explorer, your IDE, OBS and games see an ordinary local drive; whatever you
save there ends up in cloud storage. One program sets it up, and after you
sign in the drive appears by itself.

A day with it looks like this: you open a project folder in your IDE straight
from `S:\`, OBS writes a screen recording onto the same drive, and you cut and
watch the video from that drive too — without copying anything to your local
disk first.

## What you get

- A drive letter in Explorer backed by your bucket. Files you save land in
  cloud storage; files you open are read back on demand.
- Several buckets at the same time, each as its own drive letter.
- One drive over several buckets instead: a pool spreads its files across
  a few S3-compatible buckets as immutable chunks — with plain copies or
  erasure-coded pieces where its protection says so — and mounts as a
  single letter, exactly like a one-bucket drive does. Because files are
  stored in chunks, editing a large file re-sends only the part that
  changed; moving data between buckets later happens piece by piece, in
  the background of an explicit command, without touching the files you
  see.
- The drive comes back by itself after you sign in.
- Writing large files works, after one check: a fresh install saves files up
  to 8 MiB as they are, and `s3drive probe --mount <name> --write` measures
  once that your provider accepts multipart uploads — after that, large files
  go up in the background in pieces, and an interrupted upload is finished or
  discarded on the next start, never left half-written.
- Reads by ranges: a large video opens and starts playing without being
  downloaded whole first.
- A local cache with a size limit you set. What you recently read or written
  stays on your disk and opens fast; the cache never grows past its limit.
- Recovery after crashes, lost connections and reboots — the drive picks up
  where it stopped.
- Changes made by other people or programs in the same bucket are noticed
  when you open a file, and you work from the current version instead of
  silently overwriting theirs. If you and someone else save the same file at
  once, your changes are kept and shown for resolution instead of being
  thrown away.
- A command-line tool for status and diagnostics: what is mounted, what the
  cache holds, and what is wrong when something is. When something needs a
  second pair of eyes, one command writes the findings into a folder you can
  send.
- A setup wizard that asks for the bucket, the access keys, the drive letter,
  the cache size and autostart — and checks what your provider actually
  supports before it installs anything.
- Two ways a drive can map onto a bucket: one that keeps the bucket readable
  by any other S3 tool — index it once with the rebuild command — and one
  owned entirely by S3Drive, which supports real empty folders and renaming
  whole folders in one step, but is meant for a single writer. Both are one
  choice in the wizard.
- A drive that can be brought back: an existing bucket is indexed once with one
  command, and the mode S3Drive owns keeps a catalog of its folders in the
  bucket itself, so a drive can be restored instead of rebuilt by hand.
- Automatic updates from GitHub Releases.
- Metrics on demand, if you want to see what the drive is doing.
- Speaks S3: verified end-to-end against SeaweedFS in CI, and the built-in
  probe measures each of your endpoints before install — AWS S3, Cloudflare
  R2, Backblaze B2, MinIO and Wasabi are described in the
  [provider notes](docs/providers.md).

## What it is for

Working directories with code, large media (screen recordings written straight
to the drive, video editing and playback off it), games — Minecraft and
similar titles run from the drive — and archives you want reachable like a
normal disk. One honest line: speed depends on your connection, and this is
not a replacement for a local NVMe drive.

## Why not just use an S3 client or a sync folder?

A sync folder copies files in the background and leaves you managing the
copies; S3Drive behaves like a drive with a letter, so existing programs work
on it without knowing anything about cloud storage. A local cache keeps
repeated reads fast without downloading everything. And if someone else
changes a file in the bucket, you get the change instead of a merge you did
not ask for.

## Proven so far

- Mounting a bucket as a drive letter and working with it day to day —
  creating, editing, renaming and deleting files through Explorer and
  ordinary applications.
- Recording video onto a mounted drive and watching video straight from it.
- Running games from the drive; Minecraft is the scenario it gets exercised
  with.
- Coming back after a reboot: the drive appears at sign-in and interrupted
  work resumes cleanly.
- Several buckets mounted at the same time from one machine.
- Installing with the wizard and updating from releases.

## Install

Download one file, `s3drive.exe`, from the
[GitHub Releases](https://github.com/bejiihiu/S3Drive/releases) page and run
it. The wizard asks for the bucket, the keys, the drive letter, the cache size
and whether the drive should come back at sign-in, then checks the provider
and registers the task that brings the drive up when you log in. It needs the
WinFsp runtime on the machine — the getting started guide covers that. Updates
also come from releases, and the program can check for and apply them itself.

## Documentation

- [Getting started](docs/getting-started.md) — prerequisites and first steps.
- [CLI reference](docs/cli.md) — every command, flag and exit code.
- [Providers](docs/providers.md) — notes per provider: what to configure and
  what each one actually honours.
- [Windows compatibility](docs/compatibility.md) — what a mounted volume
  supports and what it refuses.
- [FAQ](docs/faq.md) — common questions.
- [Installer](docs/installer.md) — the wizard, what lands where, repair and
  uninstall.
- [Auto-update](docs/updater.md) — how an update is checked, verified and
  rolled back.
- [Observability](docs/observability.md) — metrics.
- [Architecture](docs/architecture/workspace.md) — how it works inside, with
  the rest of the design docs in the [documentation index](docs/README.md).

## Status

In active development. The first release is 0.1.0. What is not there yet,
briefly: not every NTFS-style feature is present (no alternate data streams
and a few similar niceties), a bucket that already has files must be indexed
once before a drive can show it, and the Windows service currently registers
without mounting anything — the drive comes back through the logon task. An
endpoint capability that has not been measured stays off until the probe or
the wizard confirms it. And a pool created by an older release stores whole
objects; this build opens it only after one offline conversion command
(`s3drive pool migrate`), which keeps the old catalog as a backup file.

## License

S3Drive is licensed under the [GNU Affero General Public License
v3.0](LICENSE) (AGPL-3.0-only). In short: if you distribute a modified
version, or run a modified version as a network service, you must share your
changes under the same license. This is not legal advice; the license text is
the binding document.

One dependency affects binary distribution: S3Drive mounts drives through
[WinFsp](https://winfsp.dev/), which is GPLv3 with a FLOSS exception, and
talks to it through a LGPL-3.0-only bindings library. AGPL-3.0 is compatible
with both; redistributing binaries means complying with the LGPL terms for
that dependency. Read the actual license texts before redistributing.

Contributing and security reports are covered by
[CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).
