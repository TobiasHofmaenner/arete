# Security policy

## Reporting a vulnerability

Please report vulnerabilities privately:
[open a draft advisory](https://github.com/TobiasHofmaenner/arete/security/advisories/new)
("Report a vulnerability" on the "Security and quality" tab). Do not describe the
vulnerability in a public issue. If GitHub does not offer you that form, open an
issue that only asks for a private contact, without any details.

A report is most useful with the version, the relevant part of the
`BackupRepository` and the steps to reproduce. Remove credentials and bucket
names. A way to make arete report a broken backup as healthy counts as a
security problem too.

## Supported versions

Fixes are released as a new version. Only the latest release is supported.

## Verifying a release

Images and the chart are signed, see
[Verify a release](README.md#verify-a-release).

## Known vulnerabilities in dependencies

- `govulncheck` runs on every change and every week. It fails if the manager can
  reach a known vulnerability in a Go module or in the standard library.
- Every image is scanned with `grype` before it is published, and the images of
  the latest release every week. A finding of severity High or Critical fails the
  scan if a fix exists.
- The `wal-g` binary is an exception to that rule. arete takes it unchanged from
  the image of `cnpg-plugin-wal-g`, so that a repository is validated by the same
  program that writes it. Fixes for it arrive with a new plugin release.
- The `restic` image is the one that the restic project publishes. arete does not
  build it and does not scan it.
