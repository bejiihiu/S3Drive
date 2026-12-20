# Security Policy

## Supported versions

S3Drive is in development; no release line exists yet. Security fixes
apply to the current `main` branch and, once releases begin, to the
most recent release.

## Reporting a vulnerability

Please report security issues privately — do not open a public issue.

Preferred channel: **GitHub private vulnerability reporting** on this
repository (Security tab → Report a vulnerability). If that is
unavailable for any reason, contact the maintainer through GitHub
directly and mark the message as a security report.

Please include:

- A description of the issue and its impact.
- Steps or a proof of concept to reproduce it.
- The commit, build or component (mount, provider, cache, CLI,
  installer) affected.
- Any mitigation you have identified.

You can expect an acknowledgement within a few days and progress
updates as the issue is triaged. We will credit reporters in the
security advisory on request; say so explicitly if you prefer to stay
anonymous.

## What belongs here

- Vulnerabilities in S3Drive itself: credential handling, the local
  cache and metadata stores, the staging directory, service
  registration, the installer and updater, and the filesystem
  behavior exposed through WinFsp.
- Anything that could lead to data loss, data corruption or exposure
  of user data across a bucket boundary.

## What does not belong here

- Problems in upstream components (WinFsp itself, the AWS SDK,
  providers) — report those to the respective projects, though you are
  welcome to open a public issue here first so the project can track
  and work around them.
- Misconfiguration of your own S3 bucket or IAM policy.

## Handling secrets

Never post credentials, tokens, session keys or endpoint URLs with
embedded credentials — in issues, pull requests or reports. If you
believe a secret was committed to this repository, report it
immediately through the private channel above.

## Disclosure policy

We coordinate disclosure: once a fix is prepared, the reporter is
notified, a patched release (or commit) is published, and a GitHub
security advisory describes the issue with credit to the reporter.
