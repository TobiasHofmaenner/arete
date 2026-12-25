# Changelog

Notable changes for people who install and operate arete. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). Before 1.0.0, a minor version may
contain breaking changes. They are listed under "Changed" or "Removed".

To release, rename "Unreleased" to the new version with its date, add a new
empty "Unreleased" section and update the links at the end. The release
workflow refuses a tag without a section here and uses the section as the text
of the GitHub release.

## [Unreleased]

## [0.6.0] - 2026-12-25

The same code as 0.6.0-rc.2. The changes are listed against 0.5.38. There is no
0.6.0-rc.1: it was not completed, its images exist without a chart.

### Added

- Images and the chart are signed with cosign and carry a build provenance
  attestation. Images also contain an SBOM. The README describes how to verify
  them.
- `manager --version`, and the version in the first log line of the manager.
- Releases appear on GitHub with their changelog entry.
- Security policy (`SECURITY.md`) and this changelog.
- `status.observedInventory.observedAt` and `status.observedLocation`: when the
  inventory was taken, and which repository the status describes.
- Metric `arete_inventory_timestamp_seconds` and alert `AreteInventoryOutdated`.
- Chart value `validationJobs.maxConcurrent` (`--max-concurrent-validations`):
  how many validation Jobs may run in the cluster at the same time, 4 by
  default, from 1 to 64. The repository whose last validation Job ended longest
  ago goes first, and within a repository the level that has been due longest. A
  Job whose validator has not started after ten minutes gives its slot back. Jobs
  that somebody else creates with a copied owner reference do not use up the limit.
- Chart value `validationJobs.resources` (`--validation-job-resources`): requests
  and limits of the validator containers, by default 100m CPU and 256Mi memory
  requested and 2Gi memory as the limit.
- Metric `arete_validation_waiting_since_timestamp_seconds` and alert
  `AreteValidationWaiting`: a validation is due and has not started, since when
  and why.
- `status.verifiedLastSuccessfulValidationAt`,
  `verifiedLastSuccessfulSampledRetrievalAt` and
  `verifiedLastSuccessfulFullRetrievalAt`: when each level last proved the
  repository good. The existing `verifiedLast*` fields hold the last run,
  whatever its outcome.
- `status.fullRetrievalStartedAt`: when the full retrieval was started whose
  result has not been read yet.
- `status.lastUnreachableAt`: when a probe last could not read from the store.
- `status.locationChangedAt`: when the spec last began to point at another
  repository.
- Kubernetes Events when health or a validation level changes, and when the
  location changes.
- Metric `arete_validation_valid_until_timestamp_seconds`: when the last good
  result of a level expires.
- Alert `AreteValidationWithoutResult` (critical): a level has been `Unknown` for
  two hours.
- Condition `BackupComplete` (wal-g): every file of the newest base backup exists,
  and the WAL is archived without a gap from its start to the newest segment. It
  is part of `ValidationHealthy` and `Healthy`, so a repository that was green
  can turn red after the upgrade. Until its first check it is `Unknown`, and
  `Healthy` with it. The message names what is missing. Databases with WAL
  segments of another size than 16 MB need `WALG_PG_WAL_SIZE` in
  `spec.s3.extraEnv`. When a former primary archives on after a failover, the
  names may not show where the new timeline begins, or nothing of the new timeline
  may arrive at all. The condition is then `Unknown` with the reason
  `TimelineStartUnknown`. The check runs once per `metadataValidationInterval`
  and for every new base backup, and is repeated earlier, with a growing pause,
  while its result is not a plain "complete". `status.lastCompletenessCheckAt`
  says when it last ran, and a good result expires also across restarts.
- Alert `AreteBackupIncomplete` (critical) for that condition.
- `status.observedNewestWALSegment` and metric
  `arete_newest_wal_segment_age_seconds`: the last archived WAL segment. Its age
  influences no condition, because an idle database archives nothing.
- `arete_validation_runs_total` counts runs that never started or were stopped
  before they gave an answer as `result="incomplete"`. They were counted as
  `failure`.
- `status.observedBackupLocation` of a `BackupRepository`: the location in which
  arete last knew of a finished backup, also after that backup is gone. A
  `BackupRepositoryConditional` keeps a copy in a field of the same name.
- Alert `AreteNotRunning` (critical): the metrics of arete's controllers have been
  missing, or have kept disappearing, for 20 minutes. The other alerts fall
  silent 15 minutes after arete stops, and those that were firing resolve. It
  also fires when Prometheus does not scrape arete, or drops the metric
  `controller_runtime_max_concurrent_reconciles` and all of `arete_*`.
- ClusterRoles `backuprepositoryconditional-admin-role`, `-editor-role` and
  `-viewer-role`, to be bound to people who work with this kind. arete does not
  use them. Whoever may create a `BackupRepositoryConditional` can let arete
  create objects of the kinds in the chart value
  `backupRepositoryConditional.childResourceTargets`.

### Changed

- The wal-g validator image contains wal-g 3.0.8 (was 3.0.5), the version that
  cnpg-plugin-wal-g 0.3.2 uses. It reads repositories written by older versions.
  On a versioned bucket this version lists object versions. Credentials that may
  read the bucket's versioning setting therefore also need
  `s3:ListBucketVersions`. Without that permission validation fails with an
  access error. `S3_ENABLE_VERSIONING: disabled` in `spec.s3.extraEnv` restores
  the previous listing.
- The wal-g validator image is based on Ubuntu 24.04 (was 22.04) and runs as a
  non-root user by default.
- The default restic validator image is `restic/restic:0.20.0` (was 0.18.1). It
  reads repositories written by older versions. A sampled retrieval of an
  initialised repository without any data now passes instead of failing.
  `BackupCurrent` still reports such a repository as `RepositoryEmpty`.
- Images are published for version tags only. Commits on the main branch no
  longer publish `main` and `sha-` tags.
- The `latest` tag no longer moves to prereleases.
- A published version is never overwritten. An image or a chart gets its version
  tag last, after it has been signed and the signature has been checked. This
  also holds when a release that failed halfway is repeated.
- One repository is listed in full at a time. Those that are due wait in line
  without occupying a worker, and the listings are spread over
  `metadataValidationInterval`. A restart lists only what is due. After the
  upgrade every repository is listed once more, one after the other. Until its
  first listing, a repository with `expectedSizeBudget` shows
  `SizeWithinBudget` and `Healthy` as `Unknown`.
- Only a change of format, endpoint, bucket or prefix triggers a new inventory,
  not every change of the spec. The numbers of the old location are removed at
  once, also from the metrics.
- A sampled retrieval of a wal-g repository draws its sample from the same
  listing that renews the inventory. If the listing fails, it waits up to an
  hour before the next attempt. If the Job cannot be created, the sample is kept
  for up to an hour instead of listing the repository on every probe.
- A validator that never started, was killed for its memory use, or was stopped at
  the deadline of its Job, gives no answer (for example `ValidatorImagePullFailed`,
  `ValidatorOutOfMemory` or `ValidationDeadlineExceeded`). All were reported as
  `False`, as if the repository were damaged. A run without an answer leaves the
  last result as it is, with a note in the message: a problem that was found before
  stays `False`, and a good result stays `True` until it expires. Without a result
  the condition is `Unknown`.
- A full retrieval (E4) writes to a volume that Kubernetes creates for the run
  and deletes with the pod. The claim that earlier versions kept for each
  repository is removed. `fullRetrievalStorageClass` must provision volumes
  dynamically.
- Validator pods have a read-only root file system with an `emptyDir` at `/tmp`,
  and no service account token.
- A good validation result expires when no newer one arrives within the interval
  of its level, the probe interval, two hours in the queue and the deadline of
  the Job. The condition, and with it `Healthy`, becomes `Unknown` with the
  reason `ValidationOverdue`. A scheduled full retrieval whose last run was not
  successful gets one more day, in which it is repeated once. A full retrieval
  without an interval does not expire.
- A validation that cannot start is a run without an answer too, and its condition
  names the cause: the Job was refused, or its pod did not start within ten
  minutes. A refused Job was only logged.
- The alert `AreteValidationStopped` fires when the last good result of any level
  has expired, and is critical. It only watched E2 for a success within 24 hours,
  and was silent when there had been none since the last restart.
- `prometheus.rules.enable: true` installs the alerts without
  `prometheus.enable`, as the comment in `values.yaml` always said. An installation
  with `prometheus.enable: false` had no alerts and now gets them, which needs
  the CRD `PrometheusRule` in the cluster.
- The alerts about repositories bridge up to 15 minutes without metrics. Every
  restart of the manager used to start their waiting time again, so with a restart
  every hour some of them never fired. The alerts of a deleted `BackupRepository`
  last for 15 minutes. The labels `pod`, `instance` and `node` are gone from these
  alerts; adjust silences and routes that use them.
- `AreteMetadataValidationFailing` and `AreteSampledRetrievalFailing` fire after an
  hour instead of 30 minutes, so that a repeat can correct a short fault first.
  `AreteFullRetrievalFailing` fires at once instead of after 30 minutes and says
  how to repeat the run.
- `False` on `MetadataValid`, `SampledIntegrityValid` and
  `FullRetrievalCompleted` always means that the validator ran to its end and
  failed, and that arete could read from the store at every probe during the run.
  wal-g and restic use the same exit code for a damaged repository and for an
  error on the way to it. If restic could not lock the repository (exit code 11),
  the run gives no answer (`RepositoryLocked`). If a probe since its start could
  not read from the store (`S3Unreachable`), or the pod of the failed Job is gone
  (`ValidationResultLost`), arete cannot say whether the repository is the reason:
  a good result stays until it expires, and the run is repeated soon. A full
  retrieval without an interval is not repeated, so its condition becomes
  `Unknown`. All of these were reported as `False`.
- A validation that did not end with a good result is repeated after ten minutes (a
  full retrieval with an interval: after a day) instead of after a whole
  interval, also when it was started by hand. The pause doubles while there is no
  good result, up to the interval. A full retrieval without
  `fullRetrievalInterval` is never repeated.
- A full retrieval that fails because its volume is full gives no answer
  (`ValidatorVolumeFull`). It was reported as `False`.
- In a full retrieval, wal-g gives up on a file it cannot extract about seven
  minutes after the first attempt, whatever `WALG_DOWNLOAD_FILE_RETRIES` in
  `spec.s3.extraEnv` says. With its default it goes on for more than an hour, and
  the deadline of the Job would hide that the backup is damaged.
- No validation Job is started while the probe cannot reach the store. The run
  waits with the reason `S3Unreachable`.
- When the spec points at another repository, the results of the old one are
  dropped and validation starts again. The upgrade keeps the results, unless the
  spec was changed while no controller was running.
- A `BackupRepositoryConditional` that has not decided yet waits while a result
  that was good has expired or cannot be renewed, with the reason
  `RepositoryUnproven`. It chose `whenDegraded` before. It also waits while the
  newest wal-g base backup has not been checked for completeness, and until the
  status of the `BackupRepository` describes the location and the generation of
  its current spec. A repository that was not probed yet counted as degraded, and
  one whose location had changed was judged by the old location.
- A `BackupRepositoryConditional` applies `whenEmpty` only if the repository was
  found empty after the object was created. If the last probe was before that,
  it waits for the next one, which takes up to one `probeInterval`.
- A `BackupRepositoryConditional` refuses `whenEmpty`, with the reason
  `RepositoryNotNew`, if the repository is empty but held data before: arete knew
  of a finished backup there earlier, or the bucket still has versions or delete
  markers of deleted objects. To start from scratch, point the
  `BackupRepository` at an unused prefix. The second check needs the permission
  `s3:ListBucketVersions`. Without it `whenEmpty` is applied as before, and the
  message of `Decided` says that deleted backups were not looked for.
- A store that stops answering is reported within one probe. A listing or a
  download ends when nothing arrives for two minutes, and small requests end after
  30 seconds in all. Every reconcile has a time limit.
- A backup that the store dates more than five minutes ahead is ignored if there
  is another one, and the message of `BackupCurrent` names it. If there is no
  other, `BackupCurrent` is `Unknown` with the reason `BackupTimeInFuture`. It was
  `True` until that date, however old the last backup was.
- Folder objects, which some clients create (zero bytes, and a key that ends with
  `/`), no longer count as content. A prefix that holds nothing else is empty. A
  folder named `snapshots/` passed for a restic snapshot.
- The messages of the API server and the field descriptions give the limits of
  intervals in hours and say that there is no unit for days. The limits are the
  same.
- The label of the wal-g validator image that holds the version of wal-g is
  `io.arete.walg-version`.

### Removed

- The ClusterRoles `conditionalconfig-admin-role`, `-editor-role` and
  `-viewer-role`. They granted rights on `conditionalconfigs`, a kind that
  `BackupRepositoryConditional` replaced in 0.5.16. An upgrade deletes them. A
  binding of your own that names one of them stays and grants nothing from then
  on. Bind the new role in its place. The CRD
  `conditionalconfigs.arete.arete.io`, which 0.5.15 or older has left in a
  cluster, can be deleted.
- The placeholder icon of the chart.

### Fixed

- A `BackupRepositoryConditional` could apply `whenEmpty`, and so initialise an
  empty database, although backups existed: when the status of the
  `BackupRepository` was out of date because the store or the credentials were
  not available, or described the location before a change of the spec. It now
  needs a current status of the location in the spec, asks the store again right
  before it applies the manifest, and otherwise waits with the reason
  `RepositoryUnproven`.
- A `BackupRepositoryConditional` keeps its decision when its `BackupRepository`
  is deleted and created again. Before, it applied `whenDegraded` until the new
  object was probed for the first time.
- A `BackupRepositoryConditional` that is being deleted no longer applies its
  manifest again while Kubernetes deletes the object it created.
- A listing that was cut off between two pages counted as complete, with a
  number of objects that was too small, down to zero. For restic, the time of the
  last backup could be too old or missing for the same reason.
- A store that stopped in the middle of a wal-g sentinel, or a validator log that
  never ended, blocked a worker without a limit. The repository kept its last
  status meanwhile, and a few of them could stop all probes.
- The finish time in a wal-g sentinel comes from the clock of the database host. If
  that was ahead, `BackupCurrent` stayed `True` however old the backup was. The time
  of the upload counts now if it is earlier.
- An inventory of zero objects is checked again on every probe, so a repository
  that has received data no longer counts as empty until the next inventory.
- A sampled retrieval (E3) of a wal-g repository accepted any file that was not
  empty, also one that was cut off by a failed decryption. It now compares
  length, position and timeline in the header of each segment with its name.
- The sample of E3 could contain upload metadata (`<segment>.json`) in place of a
  WAL segment, and wal-g downloaded the segments behind each sample as well.
- A validator pod that is evicted or drained is replaced within the deadline of
  the Job. It used to fail the Job and report the repository as invalid.
- A finished validation is counted once in `arete_validation_runs_total`. It was
  counted twice when the next reconcile still saw the status from before.
- A sampled retrieval (E3) of a wal-g repository no longer rejects it because
  retention deleted a sampled WAL segment that no base backup needs. The run gives
  no answer (`SampledSegmentDeleted`) and the next one draws a new sample.
- The result of a full retrieval started with `arete.io/force-e4` could vanish: if
  the controller did not run during the ten minutes in which Kubernetes keeps the
  finished Job, the condition was removed and `Healthy` was `True`, even if the
  backup had been rejected. The condition is now `Unknown` with the reason
  `ValidationResultLost`, unless `fullRetrievalInterval` has the run repeated. The
  annotation is removed only after the started run was recorded in the status.
- A second `arete.io/force-e4` within a minute was removed without starting
  anything.
- The message of a rejected full retrieval quoted arete's own statistics. It now
  quotes the last line of the validator.
- The documentation of `fullRetrievalPVCSize` claimed that the size of the
  largest object is enough, and named limits that do not exist. wal-g restores
  the whole database to the volume.
- A result dated in the future, because a clock in the cluster was ahead, counts
  from the time it is read. The next validation was only due an interval after that
  date.
- A missing credentials Secret now also reaches `arete_condition_state`. The
  metric kept its last value.
- The alert `AreteE4ThroughputRegressed` could not fire with the default settings
  of Prometheus: it reads a median that is recorded once per hour, and Prometheus
  looks back only five minutes. The median also started again with every new pod
  of the manager.
- The API server refused the `BackupRepository` example in the README, because
  `7d` is not a duration, and both samples in `config/samples`.
- The README announced a Grafana dashboard that does not exist, and referred to
  design documents that are not public.

### Security

- Values of Secrets and other credentials are removed from validator output and
  messages of the API server before these reach conditions, events or logs.
- The manager's role is reduced to the requests it makes. It can no longer
  create or delete arete's own custom resources or delete Jobs, and leader
  election no longer has access to ConfigMaps.
- The manager keeps Jobs in memory only if they carry arete's label, and of
  Secrets and ConfigMaps only the name and namespace. It used to hold every Job,
  Pod, ConfigMap and Secret of the cluster, including the content.
- Built with Go 1.27.5, which fixes five vulnerabilities in the standard library
  that arete can reach: GO-2026-7037, GO-2026-7039, GO-2026-7049, GO-2026-7051
  and GO-2026-7052.
- Built with `github.com/klauspost/compress` 1.20.2, which fixes CVE-2026-116591.
  arete does not reach the affected code.

## [0.5.38] - 2026-11-25

### Changed

- The full inventory of a repository (object count and total size) is taken on
  the first probe after a start or a change of the spec, then once per
  `metadataValidationInterval`, and one hour after a failure. Before, every
  probe listed the whole repository.
- The inventory may take up to ten minutes (was two).

## [0.5.37] - 2026-11-24

### Fixed

- After a restart, every repository is probed. Before, a few repositories with
  frequent validation Jobs could keep the others from being probed, which then
  kept their last status.

## [0.5.36] - 2026-11-24

### Added

- Alert `AreteBackupRepositoryStateUnknown` for a state that stays unknown.
- Conditions carry `observedGeneration`.

### Changed

- The manager logs JSON lines. `--zap-devel` brings back the readable format.
- Leader election tolerates an API server that answers slowly for up to 45
  seconds.
- Metric series disappear when a repository is deleted or no longer has a backup.

### Fixed

- A backup lookup that fails is no longer recorded as an empty repository.
  `BackupCurrent` becomes `Unknown` and the last known backup stays in the status.
- A full retrieval (E4) that finds damaged data is recorded as failed. Before, it
  was recorded as successful.
- Each validation runs once per interval. Before, it ran twice.
- Only one validation Job per repository runs at a time, so levels no longer
  compete for the repository lock.
- `sampledRetrievalInterval` without `sampledRetrievalObjects`, and a scheduled
  E4 without storage class and size, are rejected by the API server.
- The chart's CRD contains `autoCleanStaleLocks`, which was missing.
- A force annotation with a date in the future is ignored.

### Security

- Values from the spec can no longer put a secret into a plain environment
  variable, replace variables that arete sets, or run commands in the validator.
- Validation Jobs count only if the `BackupRepository` controls them. Labels alone
  are not enough.
- Built with Go 1.26.11 and current dependencies, which fixes eleven reachable
  vulnerabilities.

## [0.5.35] - 2026-06-27

### Fixed

- `AreteValidationStopped` no longer fires for about a day after the manager
  restarts.

## [0.5.34] - 2026-06-26

### Added

- `autoCleanStaleLocks` for restic repositories: removes locks older than 30
  minutes before a validation. The chart's CRD contains the field since 0.5.36.

## [0.5.33] - 2026-06-26

### Added

- `arete.io/force-revalidate` and `arete.io/force-e4` accept Unix time in seconds.

### Fixed

- A force annotation that cannot be parsed is reported in the log. Before, it was
  ignored without a message.

## [0.5.32] - 2026-05-17

### Fixed

- The amount of data read by a full retrieval of a restic repository is measured
  at the network interface.

## [0.5.31] - 2026-05-17

No changes for users.

## [0.5.30] - 2026-05-17

### Fixed

- An on-demand full retrieval sets the `FullRetrievalCompleted` condition, is
  recorded as started by hand, and reads the repository once instead of twice.

## [0.5.29] - 2026-05-17

### Fixed

- The result of a finished full retrieval is always recorded.

## [0.5.28] - 2026-05-17

### Added

- `arete.io/force-e4` starts a full retrieval on demand.

## [0.5.27] - 2026-05-17

### Changed

- restic validations wait up to 15 minutes for a lock (was one minute).

Older releases are described by the
[commit history](https://github.com/TobiasHofmaenner/arete/commits/v0.5.26).

[Unreleased]: https://github.com/TobiasHofmaenner/arete/compare/v0.6.0...HEAD
[0.6.0]: https://github.com/TobiasHofmaenner/arete/compare/v0.5.38...v0.6.0
[0.5.38]: https://github.com/TobiasHofmaenner/arete/compare/v0.5.37...v0.5.38
[0.5.37]: https://github.com/TobiasHofmaenner/arete/compare/v0.5.36...v0.5.37
[0.5.36]: https://github.com/TobiasHofmaenner/arete/compare/v0.5.35...v0.5.36
[0.5.35]: https://github.com/TobiasHofmaenner/arete/compare/v0.5.34...v0.5.35
[0.5.34]: https://github.com/TobiasHofmaenner/arete/compare/v0.5.33...v0.5.34
[0.5.33]: https://github.com/TobiasHofmaenner/arete/compare/v0.5.32...v0.5.33
[0.5.32]: https://github.com/TobiasHofmaenner/arete/compare/v0.5.31...v0.5.32
[0.5.31]: https://github.com/TobiasHofmaenner/arete/compare/v0.5.30...v0.5.31
[0.5.30]: https://github.com/TobiasHofmaenner/arete/compare/v0.5.29...v0.5.30
[0.5.29]: https://github.com/TobiasHofmaenner/arete/compare/v0.5.28...v0.5.29
[0.5.28]: https://github.com/TobiasHofmaenner/arete/compare/v0.5.27...v0.5.28
[0.5.27]: https://github.com/TobiasHofmaenner/arete/compare/v0.5.26...v0.5.27
