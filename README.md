# arete

> Kubernetes operator for S3 backup repository validation.

Greek ἀρετή — *excellence at fulfilling one's purpose*. A backup's *arete* is its restorability.

---

## Status

Alpha, but functionally complete. As of v0.5.x:

- E1–E4 validation for wal-g and restic repositories
- `BackupRepository` (core) and `BackupRepositoryConditional` (the consumer-side decision driver) CRDs both live
- Prometheus metrics, and PrometheusRule alerts in the chart
- One validator container image per format: `arete-validator-walg` (built here) and the upstream `restic/restic` image

Format coverage today: **wal-g**, **restic**. Others (e.g. `barman-cloud`) can be added by following the same pattern (an image + per-format job command builder) without touching core controller logic.

## What it does

For each `BackupRepository` you declare, arete validates the repository at four depth levels (E1–E4). Each level has its own cadence and its own status condition; higher levels are more thorough and more expensive.

| Level | What | Cost | Default |
|---|---|---|---|
| **E1** | Existence: bucket+prefix reachable, sentinel files present, recent backup within `maxBackupLag`. Separately, an inventory of the repository (object count + total bytes + oldest/newest) | Probe: trivial (a few small LISTs). Inventory: one LIST request per 1000 objects, see [Full listings](#full-listings) | Always on (`probeInterval`; inventory: `metadataValidationInterval`) |
| **E2** | Metadata validation: the format's own validator accepts the repository (`wal-g backup-list`, `restic check`). For wal-g also completeness: every file of the newest base backup exists, and the WAL behind it has no gap ([details](#what-the-wal-g-checks-prove)) | Low (small reads) | Always on (`metadataValidationInterval`) |
| **E3** | Sampled retrieval — random subset of objects fully downloaded, decrypted, and verified. **Bounded by fixed object count, not percent**, so cost stays scale-invariant | Bandwidth: bounded by `sampledRetrievalObjects` | Opt-in (`sampledRetrievalInterval`) |
| **E4** | Full retrieval: full restore-grade read written to a volume of a StorageClass you choose, throughput measured. Doubles as RTO performance baseline | Bandwidth: the whole repository (restic), or the newest base backup without WAL (wal-g) | Opt-in (`fullRetrievalInterval`) |

Beyond per-level validation, arete:

- **Provides a unified inventory and health overview** of every backup repository in the cluster — `kubectl get br` shows status of E2/E3/E4 explicitly per repo
- **Exposes Prometheus metrics**: `arete_validation_runs_total`, `arete_validation_duration_seconds`, `arete_e4_throughput_bytes_per_sec`, `arete_backup_age_seconds`, `arete_newest_wal_segment_age_seconds`, `arete_inventory_objects`, `arete_inventory_bytes`, `arete_inventory_timestamp_seconds`, `arete_condition_state`, `arete_validation_waiting_since_timestamp_seconds`, `arete_validation_valid_until_timestamp_seconds`
- **Ships a PrometheusRule** with alerts for unhealthy BRs, stale backups, validations that fail, expire or cannot run, E4 throughput regression, and for arete itself not running
- **Emits Kubernetes Events** when the state of a repository changes
- **Optionally drives downstream resources** via `BackupRepositoryConditional` — pick one of several manifests based on observed BR state (e.g., a Postgres cluster bootstraps via recovery vs initdb depending on whether backups exist)

### Full listings

Listing every object of a repository is the heaviest request arete makes. It is needed for the inventory and, for wal-g, to draw the random sample of E3. To keep the load on the store small:

- **One repository at a time.** A repository that is due while another is being listed does its normal probe, waits in line without occupying a worker, and is listed as soon as its turn comes. The order is first come, first served.
- **Spread over the interval.** Each repository is listed once per `metadataValidationInterval`, at a point in the interval that is derived from its name.
- **Kept across restarts.** `status.observedInventory.observedAt` records when it was taken, `status.observedLocation` (format, endpoint, bucket and prefix) which repository it describes. After a restart only repositories that are due are listed. When the spec points to another repository, the old numbers are removed at once.
- **One listing for both purposes.** A listing made for E3 also renews the inventory. An E3 that is due at another time than the inventory, for example the repeat of one without a good result, needs a listing of its own. If the E3 Job cannot be created, its sample is kept for up to an hour.

A listing is aborted when the store sends nothing for two minutes, or after ten minutes in all, and repeated an hour later. The previous inventory stays, and `arete_inventory_timestamp_seconds` shows its age.

An empty repository is recognised with a single request on every probe and does not wait in line. Folder objects, which some clients create (zero bytes, and a key that ends with `/`), are not content: arete does not count them, and a prefix that holds nothing else is empty.

The [completeness check](#what-the-wal-g-checks-prove) of a wal-g repository lists all WAL behind the newest base backup, which can be a large part of the repository. It takes part in the same line. While it waits, `BackupComplete` keeps its last result until that expires like any other (see [Expiry](#what-a-validation-condition-says)).

### Status field provenance

Every status field is prefixed by what arete actually knows:

- `claimed*` — what the producer self-reports (read from sentinel files, never independently verified)
- `observed*` — what arete measured directly via S3 API (object counts, byte totals, last-modified)
- `verified*` — what arete proved by running a validator (E2 metadata parse, E3 sample fetch, E4 full retrieval)

So consumers can tell what's authoritative vs. what's just claimed.

For each validation level there are two times: when the last Job ended, whatever became of it (also if its validator never started), and when a run last proved the repository good.

| Level | Last attempt | Last proven good |
|---|---|---|
| E2 | `verifiedLastValidationAt` | `verifiedLastSuccessfulValidationAt` |
| E3 | `verifiedLastSampledRetrievalAt` | `verifiedLastSuccessfulSampledRetrievalAt` |
| E4 | `lastFullRetrieval.completedAt` | `verifiedLastSuccessfulFullRetrievalAt` |

`fullRetrievalStartedAt` is set while an E4 runs, until its result was read.

### What a validation condition says

`MetadataValid`, `SampledIntegrityValid` and `FullRetrievalCompleted` have three values, and each means one thing:

- **True**: a validator proved the repository good, and that proof has not expired. Later runs that gave no answer are noted in the message (since when, and why the last one did not) and do not renew the proof.
- **False**: a validator ran to its end and failed, and arete could read from the store at every probe during the run. This stays until a later run accepts the repository. Later runs that gave no answer are noted in the message; they do not replace the verdict.
- **Unknown**: arete has no current answer. `Healthy` is Unknown as well unless something else is False. The reason says why, and the message says when the repository was last proven good.

| Reason (Unknown) | Meaning |
|---|---|
| `ValidationOverdue` | The last good result expired, no newer run finished |
| `LocationChanged` | The spec points at another repository, which was not validated yet |
| `ValidationJobRefused` | The API server did not accept the Job (quota, admission, missing namespace) |
| `ValidationSetupFailed` | arete could not prepare the Job, for example because the spec lacks a setting |
| `ValidatorImageMissing`, `FormatNotImplemented` | arete has no validator for this format |
| `ValidatorPodMissing` | The Job exists but has no pod (quota, admission, missing service account) |
| `ValidatorPodUnschedulable`, `ValidatorImagePullFailed`, `ValidatorConfigError`, `ValidatorVolumeUnavailable`, `ValidatorPodNotStarted` | The pod exists but the validator did not start |
| `ValidationDeadlineExceeded`, `ValidatorOutOfMemory`, `ValidationInterrupted` | The validator was stopped before it could answer |
| `ValidatorVolumeFull` | The volume of a full retrieval was full when the validator failed: raise `fullRetrievalPVCSize` |
| `RepositoryLocked` | restic gave up because another process held a lock on the repository (exit code 11) |
| `S3Unreachable` | The validator failed, and a probe since the start of the run could not reach the store or read from it either |
| `SampledSegmentDeleted` | Retention deleted a WAL segment after E3 had chosen it, and no base backup needs it |
| `ValidationResultLost` | A validation Job failed and its pod is gone, or the Job of a full retrieval was gone before arete read the result |
| `ValidationPending` | A new run is in progress after an attempt without an answer |

The reasons from `ValidationJobRefused` to `ValidationResultLost` can also be the reason in the note.

**Runs without a good result.** What such a run changes depends on what it can mean:

| What happened | A good result that has not expired |
|---|---|
| The run did not finish or never started: Job refused, image or volume missing, deadline, eviction, out of memory, volume full, repository locked | Stays, with the note |
| The validator failed, or may have failed, and arete cannot say whether the repository is the reason (`S3Unreachable`, `ValidationResultLost`) | Stays, with the note, and the run is repeated. A full retrieval without `fullRetrievalInterval` is not repeated, so its condition becomes Unknown at once |
| The validator failed, and arete could read from the store at every probe since the start of the run | False |

wal-g and restic end with the same exit code for a damaged repository and for an error on the way to it, for example a store that stopped answering or credentials without the necessary permission. arete does not guess from the text of the error which of them it was, so a short fault that only the validator met is reported as `False` as well, until the repetition. Two failures it can explain: the volume of a full retrieval was full (the validator reports `no space left on device`), and retention deleted a sampled WAL segment before it was fetched. For the latter arete looks at the store itself: a missing segment that a base backup still needs is a rejection. If the store does not answer that question within five minutes, the failure counts as a rejection and the message says so. The message quotes the last line the validator printed.

**Repeats.** Every Job that ended without a good result is repeated before the interval is over, also one whose validator never started and one that was started by hand: E2 and E3 after ten minutes, a scheduled E4 after a day. That corrects a `False` with a passing cause and confirms a real one. The pause is as long as the level has gone without a good result, so it doubles from run to run, up to the interval. Without `fullRetrievalInterval` a full retrieval is never repeated by itself.

A pod gets ten minutes to start before arete reports that it does not, so a short wait for a node or an image does not show. The same applies to a pod that replaces an evicted one.

A run that is due and waits for its turn (see [Validation Jobs](#validation-jobs)) changes nothing until the last result expires.

**Expiry.** A good result expires when no newer one has replaced it after the level's interval, plus one `probeInterval`, two hours of waiting for its turn, and the deadline of the Job (30 minutes, one hour for E4). With `metadataValidationInterval: 6h` and `probeInterval: 10m` that is 8 h 40 min after the last success. A scheduled E4 whose last run was not successful gets one more day, because it is repeated only after a day. If the repetition gives no answer either, the result expires. The message then also says what the due run waits for. Without `fullRetrievalInterval`, a full retrieval is started by hand only and its result does not expire. The same goes for the last result when you remove `fullRetrievalInterval` from the spec: if the last scheduled run gave no answer, start one by hand.

**Location.** Results belong to the repository they were obtained from: format, endpoint, bucket and prefix. When one of these changes, arete drops the results of the old location, ignores validations of it that are still running, and validates the new one. `status.observedLocation` names the location the status describes.

Messages from Kubernetes and from the validators are shortened, and values from the referenced Secrets are removed, before they are written to conditions, events or logs.

### Events

Events are emitted on changes, not on every reconcile. `BackupRepository` is cluster-scoped, so they are in the namespace `default`; `kubectl describe br` shows them.

| Reason | When |
|---|---|
| `Healthy`, `Unhealthy`, `HealthUnknown` | `Healthy` changed to True, False or Unknown |
| `ValidationFailed` | A validator rejected the repository (once per run), or the newest base backup was found to be incomplete (once) |
| `ValidationWithoutResult` | A run could not start or gave no answer, or the last good result of a level expired |
| `LocationChanged` | The spec points at another repository |

### Which backup counts as the newest

`BackupCurrent`, and `BackupComplete` for wal-g, look at the backup that the store received last. A backup dated more than five minutes in the future, because a clock was wrong, would hide every later one until that date. It is ignored as long as there is another backup, and the message of `BackupCurrent` names it. If there is no other, `BackupCurrent` is `Unknown` with the reason `BackupTimeInFuture`. Delete such a wal-g backup once a newer one exists: `wal-g backup-fetch LATEST`, which E4 runs as well, still selects it.

### What the wal-g checks prove

| Condition | True means | It does not prove |
|---|---|---|
| `MetadataValid` | `wal-g backup-list` reaches the repository with the configured credentials | anything about a single backup: the command only lists names |
| `BackupComplete` | Every file of the newest base backup exists (metadata, all tar parts, and the same for the backups a delta backup builds on), and the WAL is archived without a gap from the start of that backup to the newest segment, across timeline switches | that the files can be decrypted, that older base backups are complete, or, in the case described below, that WAL after a failover is complete |
| `SampledIntegrityValid` | The sampled WAL segments can be downloaded, decrypted and decompressed, have their full length, and carry the timeline and position of their name in their header | anything about segments that were not sampled, or the checksums of the records inside |
| `FullRetrievalCompleted` | `wal-g backup-fetch` restored the newest base backup and exited 0 | that all tar parts existed (wal-g does not notice a missing one; `BackupComplete` does) or that PostgreSQL starts on the result |

`BackupComplete` is `False` with the reason `BackupFilesMissing` or `WALSegmentsMissing`, and the message names the missing part or the missing range. PostgreSQL ends a recovery to the latest state at the first gap without an error, so a gap silently costs everything after it. A new base backup repairs both cases.

Normal activity is not reported as a fault. A base backup that is still running has no sentinel yet and is ignored. A segment that is missing while later ones exist counts as an upload in progress for one hour. The same hour applies to the last WAL segment of a base backup that has just finished; until it arrives, the backup before it is checked instead (or the condition is `Unknown` with the reason `WALNotYetArchived` if there is no complete one). A result other than `True` counts only if the backup is still the newest one afterwards, so retention cannot cause an alarm. Only the newest base backup is checked.

**When it is checked.** Once per `metadataValidationInterval`, and as soon as a new base backup has finished or a new timeline begins. As long as the result is not a plain "complete", the check is repeated on the next probe, and then after a pause that doubles up to the interval, because it lists all WAL behind the backup each time. If the archive has not reached the end of the backup yet, each new segment is looked at with the next probe. After a repair by hand, [`arete.io/force-revalidate`](#areteioforce-revalidate) repeats the check without a pause. `status.lastCompletenessCheckAt` says when it last ran.

**After a failover.** A former primary can go on archiving after a standby was promoted. Its segments then lie next to those of the new timeline, but a restore does not read them. Where the new timeline begins is recorded in its history file, which can be encrypted, so arete concludes it from the names. If the promotion left a `.partial` file, or the old timeline ends where the new one begins, the names show it and a failover changes nothing. Otherwise segments that are missing at the beginning of the new timeline would go unnoticed, and the condition is `Unknown` with the reason `TimelineStartUnknown` until the next base backup. One case cannot be recognised: segments are missing there, no `.partial` file was archived, and the former primary happened to end exactly where the first archived segment of the new timeline begins.

The reason is the same if nothing of the new timeline is archived and the former primary still archives an hour after the promotion. A restore to the latest state follows the new timeline and does not read what the former primary writes. This lasts until the new primary archives. If no database uses the new timeline, for example because a test restore archived into the same repository, delete its history file. A former primary that stops within the hour is not noticed: a new primary whose archiver does not work then looks like an idle database, and only the age of the newest segment shows it (see below).

If the database uses WAL segments of another size than 16 MB, set `WALG_PG_WAL_SIZE` in `spec.s3.extraEnv` to the value the producer uses.

`status.observedNewestWALSegment` and `arete_newest_wal_segment_age_seconds` show the last archived WAL segment. Everything written after it is lost if the database is lost now. The age has no influence on any condition and no alert in the chart: a database nobody writes to archives nothing for days and loses nothing. Compare it with the write activity of the database before alerting on it.

### Validator strategy: always latest, pinned per arete release

arete uses **one validator container image per format**, pinned to one version of each tool per arete release. For wal-g that is the binary of the current `cnpg-plugin-wal-g` release, the program that writes the repositories. There is no per-version catalog; there is no per-tenant override. This is intentional: it makes arete double as a **forward-compatibility canary**: if a future arete release bumps the validator and validation starts failing against existing repos, you learn about the upcoming incompatibility *before* upgrading your production producer.

### Strict contract

If arete is running, your backups are in one of three states:
1. Safe.
2. arete is loudly screaming they aren't.
3. arete itself is not running. This has to be noticed from outside: the chart's alert `AreteNotRunning` fires when arete's metrics are missing (see [Observability](#observability)).

There is no fourth state. No `ignoreErrors`, no `skipMetadataValidation`, no `pause`/`suspend`, no soft-fail tier on `Healthy`. If you don't want guarding, delete the CR.

## Scope

In scope:
- S3 / S3-compatible backup repositories (MinIO, AWS S3, Ceph RGW, R2, B2, etc.)
- Format-aware validation for `wal-g` and `restic` today (`barman-cloud` and others extensible)
- E1–E4 monitoring with Prometheus metrics and alerts
- Conditional materialization of downstream resources via `BackupRepositoryConditional`

Out of scope:
- Backup creation (delegated to existing tools — cnpg-plugin-wal-g, VolSync, etc.)
- Backup restoration (delegated to existing tools)
- Retention enforcement (delegated to S3 lifecycle rules / object lock)
- DR drill orchestration (delegated to workflow engines)
- Non-S3 storage backends

## CRDs

### `BackupRepository` (cluster-scoped)

The core CR. Represents one S3 prefix, monitored at all enabled levels.

```yaml
apiVersion: arete.arete.io/v1alpha1
kind: BackupRepository
metadata:
  name: my-postgres-backups
spec:
  s3:
    endpoint: https://s3.example.com
    region: us-east-1
    bucket: backups
    prefix: my-app/postgres/16
    credentialsSecret:
      name: my-s3-creds
      namespace: my-app
      keyMapping:                       # remap canonical names → actual Secret keys
        AWS_ACCESS_KEY_ID: ACCESS_KEY_ID
        AWS_SECRET_ACCESS_KEY: ACCESS_SECRET_KEY
    additionalSecrets:                  # extra credential sources (e.g. encryption keys)
      - name: my-walg-encryption
        namespace: my-app
        keyMapping:
          WALG_LIBSODIUM_KEY: libsodiumKey
    extraEnv:                           # non-secret format config (passed to validator)
      WALG_COMPRESSION_METHOD: brotli
      WALG_LIBSODIUM_KEY_TRANSFORM: hex
  format: walg                          # walg | restic

  # Per-level cadence (presence enables that level). Units are h, m and s;
  # there is no unit for days.
  probeInterval: 5m                     # E1 (required)
  metadataValidationInterval: 6h        # E2 (required)
  sampledRetrievalInterval: 6h          # E3 (optional)
  sampledRetrievalObjects: 10           # E3 sample size, scale-invariant
  fullRetrievalInterval: 168h           # E4 (optional), every 7 days; downloads the whole backup
  fullRetrievalStorageClass: standard   # E4 PVC class (required iff E4 enabled)
  fullRetrievalPVCSize: 100Gi           # E4 PVC size (required iff E4 enabled); wal-g restores the whole database to it

  # SLO knobs
  maxBackupLag: 25h
  expectedSizeBudget: 100Gi             # optional → SizeWithinBudget condition
```

Status surfaces conditions (`Reachable`, `BucketSecurityValid`, `BackupCurrent`, `MetadataValid`, `BackupComplete` (wal-g), `SampledIntegrityValid`, `FullRetrievalCompleted`, `SizeWithinBudget`, plus rollups `ProbeHealthy`, `ValidationHealthy`, `Healthy`) and structured fields under `claimedLatestBackup`, `observedInventory`, `lastFullRetrieval`, etc.

`kubectl get br` default columns:

```
NAME   FORMAT  HEALTH  PROBE  REACHABLE  CURRENT  LAST BACKUP  BACKUP SIZE  LAST PROBED
       E2  E3  E4  LAST VALIDATED  AGE
```

A blank cell in `E2`/`E3`/`E4` means that layer isn't enabled for this BR — different from `False` (enabled and failing).

### `BackupRepositoryConditional` (namespace-scoped)

Materializes one of several variant manifests based on the live state of a referenced `BackupRepository`. Each variant is a complete K8s manifest stored in a same-namespace ConfigMap or Secret. arete reads the chosen variant, parses, server-side-applies it with the BRC as `ownerReference`, and tracks state.

```yaml
apiVersion: arete.arete.io/v1alpha1
kind: BackupRepositoryConditional
metadata:
  name: my-postgres-bootstrap
  namespace: my-app
spec:
  repositoryRef:
    name: my-postgres-backups
  whenHealthy:
    manifestRef:
      configMap:
        name: my-postgres-recovery
        key: cluster.yaml
  whenEmpty:
    manifestRef:
      configMap:
        name: my-postgres-init
        key: cluster.yaml
  # whenDegraded omitted → refuse to materialize anything in uncertain states
```

The status then says what was decided and applied, next to the conditions `BackupRepositoryFound`, `ManifestSourceFound`, `ManifestParsed`, `ChildApplied` and `Decided`:

```yaml
status:
  observedRepositoryState: healthy        # healthy | empty | degraded
  decided: whenHealthy                    # which slot was applied
  appliedRef:
    apiVersion: postgresql.cnpg.io/v1
    kind: Cluster
    name: my-postgres
    namespace: my-app
```

State derivation:
- **`empty`**: the repository is new and holds nothing, see [When a repository counts as empty](#when-a-repository-counts-as-empty)
- **`healthy`**: BR's `Healthy` rollup condition is True
- **`degraded`**: anything else (broken, in-flight, never-validated)

arete makes no first decision, and `Decided` is False with reason `RepositoryUnproven`, as long as

- the status of the `BackupRepository` does not describe the location and the generation of its current spec, for example because it was not probed yet. If this does not end with a probe, the CRDs in the cluster are older than arete,
- the repository was proven good but that result expired, could not be renewed, or belongs to another location, the result of a run was lost, or `BackupComplete` is Unknown after `MetadataValid` was proven.

A decision made earlier stays as it is.

Stickiness comes for free from the *target system's* immutability rules — e.g., cnpg's `bootstrap.*` field is immutable after Cluster creation, so a state flip after first materialization can't silently flip the bootstrap mode. Surfaced as `ChildApplied=False reason=ImmutableFieldRejected`.

A `BackupRepository` may have zero, one, or many BRCs pointing at it. Repos without any consumer still get continuous validation.

#### When a repository counts as empty

Initialising an empty database although backups exist cannot be undone, so `whenEmpty` needs more than a status that shows no backup and no objects. Each time before the manifest is applied, all of this has to hold:

1. **The status is a current proof.** It describes the location in the current spec (`observedLocation`, `observedGeneration`), the last probe reached the store, and the inventory of zero objects is younger than three `probeInterval`s and not older than the `BackupRepositoryConditional` (unless a wrong clock dated that in the future).
2. **The repository held no backup before**, as far as arete ever knew. `status.observedBackupLocation` of the `BackupRepository` records the location in which arete last knew of one: a backup was listed or claimed there, or a sampled or full retrieval succeeded. It stays when the backup is gone. The `BackupRepositoryConditional` keeps a copy, because the `BackupRepository` can be created again.
3. **The store confirms it.** arete lists the prefix again, and then the object versions under it. In a versioned bucket, older versions and delete markers show that something was deleted.
4. **Neither object has changed** since, according to the API server.

Otherwise nothing is applied, an object applied earlier is left alone, and the message of `Decided` names the cause:

| Reason | Meaning |
|---|---|
| `RepositoryUnproven` | One of the points is open: the repository was not probed yet, the store did not answer, or it holds objects that arete has not read yet. arete tries again after every probe |
| `RepositoryNotNew` | The repository is empty but held data before. Restore its content, or point the `BackupRepository` at an unused prefix to start from scratch |

If a decision was made earlier, `RepositoryUnproven` does not take it back: `Decided` stays True, and the message says that the decision is preserved.

A new repository needs no help. It is initialised after its first probe, or after the second if the first one ran before the `BackupRepositoryConditional` existed.

Listing object versions needs the permission `s3:ListBucketVersions` on the bucket. If the credentials lack it, or the store does not support the request, arete cannot tell a wiped prefix from an unused one, unless it saw a backup there itself. It then applies `whenEmpty` and says in the message of `Decided` that it did not check for deleted backups, because it would otherwise block every new repository there. Initialising does not remove deleted backups from a versioned bucket; they stay until a lifecycle rule expires them. Grant the permission to have them noticed in time.

### Authoring variants with Kustomize

Variants are typically authored as standalone YAML files (with full IDE / CRD schema validation) and wrapped into ConfigMaps via Kustomize:

```yaml
# kustomization.yaml
configMapGenerator:
  - name: my-postgres-recovery
    files:
      - cluster.yaml=cluster-recovery.yaml
  - name: my-postgres-init
    files:
      - cluster.yaml=cluster-init.yaml
generatorOptions:
  disableNameSuffixHash: true            # stable name for the BRC reference
```

The BRC reads `data.cluster.yaml` from the rendered CM and applies it.

## Observability

Every reconcile cycle publishes:

| Metric | Type | Purpose |
|---|---|---|
| `arete_validation_runs_total{br,format,level,result}` | Counter | Runs per layer and outcome: `success`, `failure` (rejected), `incomplete` (stopped before an answer, or never started) |
| `arete_validation_duration_seconds{br,format,level}` | Histogram | Job-latency trending |
| `arete_e4_throughput_bytes_per_sec{br,format}` | Gauge | RTO baseline |
| `arete_e4_bytes_transferred{br,format}` | Gauge | Last full-retrieval volume |
| `arete_backup_age_seconds{br,format}` | Gauge | Freshness alert input |
| `arete_newest_wal_segment_age_seconds{br,format}` | Gauge | Possible data loss (wal-g only); high values are normal for an idle database |
| `arete_inventory_objects{br,format}` | Gauge | Repo growth tracking |
| `arete_inventory_bytes{br,format}` | Gauge | Repo size tracking |
| `arete_inventory_timestamp_seconds{br,format}` | Gauge | When the inventory was taken (Unix time); 0 if there is none. `time() - x` is its age |
| `arete_condition_state{br,format,condition}` | Gauge | 1 / 0 / -1 per condition (universal alert input) |
| `arete_validation_waiting_since_timestamp_seconds{br,format,level,reason}` | Gauge | Since when a due validation has been waiting to start, and why. Absent when none waits |
| `arete_validation_valid_until_timestamp_seconds{br,format,level}` | Gauge | When the last good result of a level expires; absent without one, and for an E4 without interval |

The Helm chart includes:
- `ServiceMonitor` (gated by `prometheus.enable`)
- `PrometheusRule` with alerts covering arete itself, Health rollup (False and Unknown), Reachable, BackupCurrent, BackupComplete, per-layer failures, validations without a result, expired results, validations that wait too long, outdated inventory, throughput regression (gated by `prometheus.rules.enable`). It does not need the `ServiceMonitor`: with `prometheus.enable: false` you scrape arete in your own way

All metrics come from the running manager. The alerts about repositories bridge up to 15 minutes without them, so a restart does not start an alert again, however often it happens. In return, the alerts of a deleted `BackupRepository` last for 15 minutes. When the manager is gone for longer, they fall silent, and one that was firing resolves. `AreteNotRunning` covers this case: it fires when the metrics of arete's controllers have been missing, or have kept disappearing within minutes, for 20 minutes. That includes a manager that never runs for long, and a Prometheus that does not scrape arete or is not allowed to. An installation without any `BackupRepository` does not raise it. With one Prometheus for several clusters it only fires when arete is gone in all of them.

A rejected E2 or E3 alerts after an hour, which leaves time for the first repeat to correct a short fault that only the validator met. A rejected E4 alerts at once, because it is repeated after a day at the earliest. The alert says how to repeat it by hand.

## Validation Jobs

E2 to E4 run as Kubernetes Jobs in the namespace of the credentials Secret, owned by the `BackupRepository`.

**How many run at once.** At most one per repository, and at most `validationJobs.maxConcurrent` in the cluster (default 4, from 1 to 64). What counts is how many existing repositories have a Job running, so Jobs that somebody else creates with a copied owner reference cannot use up the limit. The number is read from the API server before each start, so the limit also holds after a restart of the controller. A Job whose validator has not started after ten minutes gives its slot back. If the validator starts after all, it runs in addition to the limit.

When all slots are taken, a repository with a pending force annotation goes first, then the one whose last validation Job ended longest ago, at any level. A repository whose validation keeps failing therefore moves back in the queue after each run. A run that hangs keeps its slot until its deadline: 30 minutes, or one hour for E4. Within a repository, the level that has been due longest goes first, so a level with a short interval does not keep the others from running. After an installation, when everything is due at once, the waiting repositories get their first E2 one after the other, then their first E3, then their first E4. If the first runs of a level take more than two hours together, for example because many full retrievals are due at once, `AreteValidationWithoutResult` fires for the repositories that still wait. Enable that level in steps, or raise the limit.

**How high to set it.** For each repository and level, divide the usual run time by the interval, and add up the results: that is the number of slots in use on average. Keep it well below the limit, because runs do not spread evenly and some last until their deadline. For example, 60 repositories with an E2 of two minutes every six hours and an E3 of ten minutes every day use 60 × (2/360 + 10/1440) = 0.75 slots. When `AreteValidationWaiting` fires with `LimitReached` for many repositories, raise the limit or make the intervals longer.

While a due validation has not started, `arete_validation_waiting_since_timestamp_seconds` says since when and why:

| Reason | Meaning |
|---|---|
| `LimitReached` | All slots are in use, the free ones belong to repositories that go first, or the running Jobs could not be counted |
| `RepositoryBusy` | Another validation of the same repository runs or comes first |
| `ListingPending` | A sampled retrieval of a wal-g repository needs a [full listing](#full-listings), and other repositories are listed first or the last attempt failed |
| `StartFailed` | The Job could not be created. The message of the level's condition says why |
| `CredentialsUnavailable` | The credentials Secret is missing or incomplete |
| `S3Unreachable` | The probe could not reach the store, so a validator could not either |

The alert `AreteValidationWaiting` fires when a run has waited for its turn for two and a half hours (the first three reasons). The last result is still valid then and expires soon after. `StartFailed` is reported by `AreteValidationWithoutResult` once the last result has expired, `CredentialsUnavailable` and `S3Unreachable` by `AreteRepositoryUnreachable`.

**Resources.** `validationJobs.resources` applies to every validator container. The default requests 100m CPU and 256Mi memory and limits memory to 2Gi. There is no CPU limit, because it would only prolong a validation. restic holds the index of the whole repository in memory, about 0.4 KiB per blob, so 2Gi covers more than four million blobs.

**Runs without an answer.** A validator that never starts, is killed for its memory use, stopped at the deadline of its Job (30 minutes, one hour for E4), runs out of space on its volume (E4), or cannot lock the repository has not judged it. The last good result stays until it expires; without one the condition is `Unknown`, see [What a validation condition says](#what-a-validation-condition-says). A pod that is evicted or drained is replaced within the deadline and does not count as a failure.

In a full retrieval, wal-g downloads a file that it could not extract again and gives up about seven minutes after the first attempt. Only then is a damaged file reported. If retrieval and repetitions together need more than an hour, the result is `ValidationDeadlineExceeded` instead.

**Full retrieval volume.** Each E4 run gets a new volume of `fullRetrievalStorageClass`, and Kubernetes deletes it with the Job's pod: ten minutes after the run at the latest, at once when the deadline is reached, and when the `BackupRepository` is deleted. Use a class that provisions dynamically and has the reclaim policy `Delete`. With `Retain`, every run leaves a released volume behind.

arete does not limit `fullRetrievalPVCSize`. For wal-g the volume must hold the restored database: at least the uncompressed size of its data directory, plus room for growth. `status.claimedLatestBackup.uncompressedSizeBytes` is a first estimate if the newest base backup is a full one and not a delta backup. For restic the volume holds only a cache with the index, the snapshots and the directory metadata, because file contents are read but not stored.

**Pod security.** The pods meet the `restricted` Pod Security Standard. They also have a read-only root file system (`/tmp` is an `emptyDir`) and no service account token.

## Permissions

The controller's ClusterRole is generated from the code and holds only what the code uses. It can create Jobs, but not change or delete them, and it cannot create or delete its own custom resources. It may patch a `BackupRepository`, which it does only to remove the `arete.io/force-e4` annotation. Reading Secrets is needed for the credentials. Their content is read when needed and not cached: the controller keeps only their namespace and name in memory. It emits Events, and it reads those of a validation Job and its pod, because some reasons why a validator does not start appear nowhere else.

In the store, the credentials need permission to list the prefix and to read its objects. `s3:ListBucketVersions` is recommended for repositories that drive a `BackupRepositoryConditional`, see [When a repository counts as empty](#when-a-repository-counts-as-empty).

`BackupRepositoryConditional` applies manifests of any kind, which needs additional rights. The chart adds one cluster-wide rule per entry in `backupRepositoryConditional.childResourceTargets`. Anyone who may create a `BackupRepositoryConditional` and a ConfigMap in a namespace can have the controller create objects of these kinds in that namespace, so list only the kinds you use.

The chart also installs the ClusterRoles `backuprepository-*-role` and `backuprepositoryconditional-*-role` (admin, editor and viewer) to bind to people. arete does not use them itself.

## Operator escape hatches

### `arete.io/force-revalidate`

Annotate a `BackupRepository` with an RFC3339 timestamp to validate it once without waiting for the intervals:

```bash
kubectl annotate br my-repo arete.io/force-revalidate=$(date -u +%Y-%m-%dT%H:%M:%SZ) --overwrite
```

This makes E2 due, and E3 if it is enabled, whatever their interval says. They run one after the other, E2 first, and go first in the queue for [validation Jobs](#validation-jobs). They still wait for a free slot, for another validation of the same repository, and for a store that can be reached; an E3 of a wal-g repository may also wait for a [full listing](#full-listings). For wal-g the [completeness check](#what-the-wal-g-checks-prove) is repeated as well, on the next probe or when its turn comes.

When all Jobs have finished, the value is recorded in `status.lastForceRevalidatedAt`, so the same annotation starts nothing again. A run that ended without a result counts as well and is [repeated](#what-a-validation-condition-says) soon. Use it after a change that arete cannot notice by itself, for example a repair of the repository.

A Job that is running when you annotate counts too, although it may have read the repository before your change. Set the annotation when no validation Job of the repository is running, or set it again after that Job has ended.

### `arete.io/force-e4`

Annotate a `BackupRepository` to trigger a one-shot E4 (full retrieval) Job, bypassing the `fullRetrievalInterval` schedule entirely:

```bash
kubectl annotate br my-repo arete.io/force-e4=$(date -u +%Y-%m-%dT%H:%M:%SZ) --overwrite
```

The spec must have `fullRetrievalStorageClass` and `fullRetrievalPVCSize` set (the annotation triggers the run but the controller still needs to know where and how big to provision the volume). If either is missing, `FullRetrievalCompleted` says so (`ValidationSetupFailed`: Unknown, or a note if there is an earlier result) and the annotation stays pending until the spec is fixed. `fullRetrievalInterval` does NOT need to be set. A full retrieval downloads the whole backup, so leave the interval unset in defaults that apply to many repositories, and use this annotation for single runs.

Once the Job exists and `status.fullRetrievalStartedAt` is written, arete removes the annotation. Annotate again to trigger a fresh run. An annotation that stays, for example because a scheduled E4 was already running, is honored by the next result: its value is then in `status.lastForcedE4At` and starts nothing.

Kubernetes deletes a finished Job after ten minutes. If arete did not read the result in that time, the run counts as one that may have failed (`ValidationResultLost`). Without `fullRetrievalInterval`, `FullRetrievalCompleted` becomes Unknown and stays so until you start another run.

### Transient credentials tolerance

If the `credentialsSecret` referenced by a `BackupRepository` briefly disappears (for example while its namespace is deleted and recreated) the controller does *not* immediately flip the BR to unhealthy. It tolerates a 60-second gap, requeueing every 30s. Beyond that window, `Reachable` flips to `False` (with reason `CredentialsUnavailable`) but `MetadataValid` / `SampledIntegrityValid` / `FullRetrievalCompleted` keep their last result until it expires, and `BackupComplete` keeps its last result: a credentials gap is an *observability* problem, not evidence the repo data has rotted. Once credentials return and validation runs, conditions refresh through the normal path.

The `BackupRepositoryConditional` controller cooperates with this: when a BR's `Healthy` rollup is `Unknown`, or absent because the BR has just been created again (vs definitively `False`), and the BRC has a prior successful decision, the BRC preserves that decision rather than flipping to `whenDegraded` — preventing the recovery path from being torn down by the very disturbance it's recovering from.

## Design rationale

- **S3 only.** One interface to the store means that the checks arete makes itself (reachability, age, inventory, completeness) work the same way for every format.
- **Two CRDs.** `BackupRepository` only observes, and `BackupRepositoryConditional` acts on what was observed. A repository can be validated without anything depending on it, and only users of the second kind have to grant arete the right to create other objects.
- **Four levels of validation.** Each level proves more and costs more than the one before. E1 and E2 read little and are mandatory. E3 and E4 read backup data, up to all of it, so each repository has to ask for them. E4 can also run only when it is started by hand.
- **The validator is the program that restores.** arete runs `wal-g` and `restic` themselves instead of parsing the formats on its own. Otherwise arete could accept a repository that the tool cannot read.
- **Current validator versions, the same for every repository.** A repository that a newer tool can no longer read shows up in arete before the producer is upgraded. With a version per repository, a problem could be hidden by staying on the old one.
- **Strict contract.** A setting that ignores errors or pauses validation gets forgotten, and from then on a broken repository looks guarded. An object that is deleted makes no such promise.
- **Restore or initialise is decided from the repository.** What a database has to do on its first start depends on whether a backup exists at that moment. A manifest that states it has to be edited in an emergency, and with the wrong choice an empty database starts although there is a backup.
- **Variants are referenced, not embedded.** A manifest in a file of its own can be checked against its schema by an editor or in CI. Kustomize puts it into a ConfigMap.

## Install

Helm chart published as an OCI artifact:

```yaml
apiVersion: source.toolkit.fluxcd.io/v1
kind: OCIRepository
metadata:
  name: arete
  namespace: flux-system
spec:
  interval: 5m
  url: oci://ghcr.io/tobiashofmaenner/charts/arete
  ref:
    tag: 0.6.0           # see CHANGELOG.md for the latest version
  # Accept only charts that arete's release workflow signed. Works for versions
  # from 0.6.0 on and needs Flux 2.8 or newer.
  # verify:
  #   provider: cosign
  #   matchOIDCIdentity:
  #     - issuer: ^https://token\.actions\.githubusercontent\.com$
  #       subject: ^https://github\.com/TobiasHofmaenner/arete/\.github/workflows/release\.yaml@refs/tags/v

---
apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata:
  name: arete
  namespace: arete-system
spec:
  chartRef:
    kind: OCIRepository
    name: arete
    namespace: flux-system
  values:
    prometheus:
      enable: true
      rules:
        enable: true
    backupRepositoryConditional:
      childResourceTargets:                # GVKs the BRC controller may write
        - apiGroups: ["postgresql.cnpg.io"]
          resources: ["clusters"]
```

Add additional `childResourceTargets` if your BRCs materialize other GVKs.

Every change is tested on the oldest Kubernetes minor version that upstream still supports and on the newest one that [kind](https://kind.sigs.k8s.io/) provides (currently 1.35 and 1.37).

### Verify a release

Versions after 0.5.38 are signed without a long-lived key: the signature proves that the release workflow of this repository built the artifact from a version tag. The same commands work for `arete`, `arete-validator-walg` and `charts/arete`.

With [cosign](https://github.com/sigstore/cosign) 3:

```bash
cosign verify ghcr.io/tobiashofmaenner/arete:<version> \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity https://github.com/TobiasHofmaenner/arete/.github/workflows/release.yaml@refs/tags/v<version>
```

The build provenance (source commit, workflow and run), with the GitHub CLI:

```bash
gh attestation verify oci://ghcr.io/tobiashofmaenner/arete:<version> --repo TobiasHofmaenner/arete
```

The software bill of materials of an image (SPDX):

```bash
docker buildx imagetools inspect ghcr.io/tobiashofmaenner/arete:<version> --format '{{ json .SBOM.SPDX }}'
```

Published versions are not overwritten. To pin one exactly, use its digest.

## License

[Apache 2.0](LICENSE).
