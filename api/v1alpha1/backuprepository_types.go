/*
Copyright 2026 Tobias Hofmaenner.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// ----- enums -----

// BackupFormat is the on-disk layout of the repository.
// +kubebuilder:validation:Enum=walg;restic;barman
type BackupFormat string

const (
	BackupFormatWalg   BackupFormat = "walg"
	BackupFormatRestic BackupFormat = "restic"
	BackupFormatBarman BackupFormat = "barman"
)

// TriggerSource records how a Job-spawned validation cycle was initiated.
// +kubebuilder:validation:Enum=scheduled;manual
type TriggerSource string

const (
	TriggerSourceScheduled TriggerSource = "scheduled"
	TriggerSourceManual    TriggerSource = "manual"
)

// ----- spec sub-types -----

// S3Source describes where the repository lives plus declared expectations
// about the bucket's security posture (verified by E1's BucketSecurityValid
// sub-condition).
type S3Source struct {
	// endpoint is the S3 API URL. HTTPS is mandatory (strict contract — no
	// field exists to override). Examples:
	//   https://s3.eu-central-1.amazonaws.com
	//   https://minio.example.internal
	// +kubebuilder:validation:Pattern=`^https://.+`
	// +required
	Endpoint string `json:"endpoint"`

	// region is the S3 region.
	// +kubebuilder:validation:MinLength=1
	// +required
	Region string `json:"region"`

	// bucket is the S3 bucket name.
	// +kubebuilder:validation:MinLength=3
	// +kubebuilder:validation:MaxLength=63
	// +required
	Bucket string `json:"bucket"`

	// prefix is the key prefix that scopes this repository within the bucket.
	// Must NOT start or end with "/".
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^[^/].*[^/]$|^[^/]$`
	// +required
	Prefix string `json:"prefix"`

	// credentialsSecret references the primary Secret with at least
	// AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY (use keyMapping if your
	// Secret stores them under different names). Cluster-scoped CR
	// requires namespace.
	// +required
	CredentialsSecret SecretReference `json:"credentialsSecret"`

	// additionalSecrets supplies extra credential env vars sourced from
	// further Secrets — useful when format-specific encryption keys live
	// separately from the AWS auth Secret (e.g. cnpg-plugin-wal-g keeps the
	// encryption key in a Secret of its own). Each entry follows
	// the same SecretReference shape with optional keyMapping. Canonical
	// names already supplied by credentialsSecret take precedence.
	// +optional
	AdditionalSecrets []SecretReference `json:"additionalSecrets,omitempty"`

	// extraEnv is a verbatim map of name → value env vars passed to
	// validator Job containers. Use for non-secret configuration the
	// validator binary needs that the producer also sets — e.g.
	// WALG_COMPRESSION_METHOD=lzo when cnpg-plugin-wal-g writes lzo-
	// compressed segments.
	//
	// Variables that would make the validator run a command, load code, or
	// take its repository location or password from somewhere other than
	// this spec are rejected. Names arete sets itself (the repository
	// location, region, endpoint and the credentials) cannot be overridden
	// here: arete's value wins.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	// +kubebuilder:validation:XValidation:rule="self.all(k, !(k in ['PATH', 'LD_PRELOAD', 'LD_LIBRARY_PATH', 'RESTIC_PASSWORD_COMMAND', 'RESTIC_PASSWORD_FILE', 'RESTIC_REPOSITORY_FILE', 'WALG_FILE_PREFIX', 'WALG_GS_PREFIX', 'WALG_AZ_PREFIX', 'WALG_SSH_PREFIX']))",message="extraEnv must not set PATH, LD_PRELOAD, LD_LIBRARY_PATH, RESTIC_PASSWORD_COMMAND, RESTIC_PASSWORD_FILE, RESTIC_REPOSITORY_FILE or a WALG_*_PREFIX for another storage"
	ExtraEnv map[string]string `json:"extraEnv,omitempty"`

	// requireObjectLock asserts that the bucket must have S3 Object Lock
	// configured. When true, BucketSecurityValid is False if the backend
	// does not report Object Lock as enabled. Opt-in.
	// +optional
	RequireObjectLock bool `json:"requireObjectLock,omitempty"`

	// requireBucketEncryption asserts that the bucket must have server-side
	// encryption (SSE-S3 or SSE-KMS) enabled. When true, BucketSecurityValid
	// is False if the backend does not report bucket encryption configured.
	// Opt-in.
	// +optional
	RequireBucketEncryption bool `json:"requireBucketEncryption,omitempty"`
}

// SecretReference is a namespaced reference to a Secret, with optional
// key remapping for Secrets whose key names don't match arete's canonical
// AWS_* / RESTIC_PASSWORD / WALG_LIBSODIUM_KEY conventions. Lets a tenant
// point arete at the producer's existing Secret (e.g. one with the keys
// ACCESS_KEY_ID / ACCESS_SECRET_KEY) without copying.
type SecretReference struct {
	// +kubebuilder:validation:MinLength=1
	// +required
	Name string `json:"name"`

	// +kubebuilder:validation:MinLength=1
	// +required
	Namespace string `json:"namespace"`

	// keyMapping renames Secret data keys for arete's use. The MAP KEY is
	// the canonical name arete (and the validator binary) expects;
	// the MAP VALUE is the actual key in the Secret.
	//
	// Example: the Secret has the keys ACCESS_KEY_ID and ACCESS_SECRET_KEY:
	//   keyMapping:
	//     AWS_ACCESS_KEY_ID: ACCESS_KEY_ID
	//     AWS_SECRET_ACCESS_KEY: ACCESS_SECRET_KEY
	//
	// Canonical names not present in keyMapping use identity (key must
	// be the canonical name in the Secret). Unknown canonical names are
	// silently passed through with optional=true on the Job env var, so
	// missing optional creds (e.g. AWS_SESSION_TOKEN) don't fail the Job.
	// +optional
	KeyMapping map[string]string `json:"keyMapping,omitempty"`
}

// ----- spec -----

// BackupRepositorySpec defines the desired state of BackupRepository.
//
// All baseline fields (probe + metadata validation intervals, format,
// credentials, max backup lag) are required by design. arete enforces a
// strict contract: a repository it guards is either proven good or reported
// as not proven, and no setting makes it look guarded when it is not. E3
// (sampled retrieval) and E4 (full retrieval) are opt-in by interval
// presence: setting the interval enables the level. There are no opt-out /
// pause / suspend / skip fields.
//
// +kubebuilder:validation:XValidation:rule="!has(self.sampledRetrievalInterval) || has(self.sampledRetrievalObjects)",message="sampledRetrievalObjects is required when sampledRetrievalInterval is set"
// +kubebuilder:validation:XValidation:rule="!has(self.fullRetrievalInterval) || (has(self.fullRetrievalStorageClass) && has(self.fullRetrievalPVCSize))",message="fullRetrievalStorageClass and fullRetrievalPVCSize are required when fullRetrievalInterval is set"
type BackupRepositorySpec struct {
	// s3 is the location of the repository plus declared bucket security
	// expectations.
	// +required
	S3 S3Source `json:"s3"`

	// format is the on-disk layout of the repository. Required — auto-detection
	// is intentionally not offered (declaring intent is part of the contract).
	// +required
	Format BackupFormat `json:"format"`

	// probeInterval is how often the E1 (existence) probe runs in the
	// controller process. Bounded to [1m, 1h].
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m') && duration(self) <= duration('1h')",message="probeInterval must be between 1m and 1h"
	// +required
	ProbeInterval metav1.Duration `json:"probeInterval"`

	// metadataValidationInterval is how often the E2 (format-aware metadata)
	// validation Job runs (wal-g backup-list, restic check). For wal-g it is
	// also how often the files of the newest base backup and the WAL behind it
	// are checked (condition BackupComplete). A new base backup is checked on
	// the next probe, and any result but "complete" is checked again earlier,
	// with a growing pause. Bounded to [1h, 24h].
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1h') && duration(self) <= duration('24h')",message="metadataValidationInterval must be between 1h and 24h"
	// +required
	MetadataValidationInterval metav1.Duration `json:"metadataValidationInterval"`

	// sampledRetrievalInterval is how often the E3 (sampled retrieval) Job
	// runs. Optional: setting it enables E3. Bounded to [6h, 168h] when set.
	// There is no unit for days: 7 days are 168h.
	// +optional
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('6h') && duration(self) <= duration('168h')",message="sampledRetrievalInterval must be between 6h and 168h when set, in hours, minutes or seconds (there is no unit for days)"
	SampledRetrievalInterval *metav1.Duration `json:"sampledRetrievalInterval,omitempty"`

	// sampledRetrievalObjects is the number of objects to download per E3
	// cycle. Fixed count (NOT a percent) keeps cost scale-invariant as the
	// repo grows. Required iff sampledRetrievalInterval is set. Bounded to
	// [10, 1000].
	// +optional
	// +kubebuilder:validation:Minimum=10
	// +kubebuilder:validation:Maximum=1000
	SampledRetrievalObjects *int32 `json:"sampledRetrievalObjects,omitempty"`

	// fullRetrievalInterval is how often the E4 (full retrieval) performance-
	// test Job runs on a schedule. Optional — setting it enables recurring
	// E4 cycles. Bounded to [24h, 720h] when set. There is no unit for days:
	// 7 days are 168h. A run without a good result is repeated after a day,
	// then with a growing pause.
	//
	// Every run downloads the whole backup, which can be terabytes. Leave this
	// unset in defaults that apply to many repositories, and start single runs
	// with the arete.io/force-e4 annotation instead.
	// +optional
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('24h') && duration(self) <= duration('720h')",message="fullRetrievalInterval must be between 24h and 720h when set, in hours, minutes or seconds (there is no unit for days)"
	FullRetrievalInterval *metav1.Duration `json:"fullRetrievalInterval,omitempty"`

	// fullRetrievalStorageClass is the StorageClass of the volume an E4 Job
	// writes to. Kubernetes provisions the volume for each run and deletes it
	// with the Job's pod, ten minutes after the run at the latest. The class
	// must provision volumes dynamically and should have the reclaim policy
	// Delete: with Retain every run leaves a released volume, including
	// restored data after a run that was stopped. Use the class a real
	// restore would write to, so that the measured throughput applies to it.
	// Required for E4 to spawn — whether triggered by fullRetrievalInterval
	// or by the arete.io/force-e4 annotation. Loud error at spawn time if
	// E4 is requested but this is unset.
	// +optional
	// +kubebuilder:validation:MinLength=1
	FullRetrievalStorageClass *string `json:"fullRetrievalStorageClass,omitempty"`

	// fullRetrievalPVCSize is the size of the volume of an E4 Job. arete does
	// not limit it.
	//
	// wal-g: the whole database is restored to it. It needs at least the
	// uncompressed size of the data directory, plus room for its growth.
	//
	// restic: it holds a cache with the index, the snapshots and the directory
	// metadata of the repository. File contents are read, but not stored.
	//
	// When the volume is full, the validator fails without having judged the
	// repository, and the condition says so (reason ValidatorVolumeFull).
	//
	// Required for E4 to spawn, whether triggered by fullRetrievalInterval
	// or by the arete.io/force-e4 annotation. Loud error at spawn time if
	// E4 is requested but this is unset.
	// +optional
	FullRetrievalPVCSize *resource.Quantity `json:"fullRetrievalPVCSize,omitempty"`

	// maxBackupLag is the maximum age of the most recent successful backup
	// before BackupCurrent flips to False. Bounded to [1h, 168h]. There is no
	// unit for days: 7 days are 168h.
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1h') && duration(self) <= duration('168h')",message="maxBackupLag must be between 1h and 168h, in hours, minutes or seconds (there is no unit for days)"
	// +required
	MaxBackupLag metav1.Duration `json:"maxBackupLag"`

	// expectedSizeBudget is an optional cap on observedInventory.totalBytes.
	// When set, SizeWithinBudget condition is emitted; when exceeded,
	// SizeWithinBudget is False with reason SizeBudgetExceeded.
	// +optional
	ExpectedSizeBudget *resource.Quantity `json:"expectedSizeBudget,omitempty"`

	// autoCleanStaleLocks, when true, makes E2 and E3 validation Jobs
	// run `restic unlock` (which removes any lock older than restic's
	// 30 min stale-lock window) as their first step.
	//
	// Closes a recurring papercut on restic repos whose producers
	// (notably VolSync's restic mover, upstream issue backube/volsync#1042)
	// don't clean their own orphan locks. A mover SIGKILLed mid-backup
	// leaves a lock that no subsequent operation auto-removes — restic's
	// own self-healing only fires when something explicitly calls
	// `unlock`. With this flag, arete provides that "something" on
	// every validation cycle.
	//
	// Safety: `restic unlock` (no flags) only removes locks beyond the
	// stale-lock window (default 30 min). It will never remove an active
	// lock from a real concurrent operation. The flag therefore has no
	// downside in practice; it is opt-in to preserve existing behavior
	// on upgrade.
	//
	// Only meaningful for format=restic. Silently ignored for wal-g.
	//
	// Default: false. Recommended: true for any repo whose producer
	// is VolSync or similar (no in-band stale-lock handling).
	//
	// +optional
	AutoCleanStaleLocks *bool `json:"autoCleanStaleLocks,omitempty"`
}

// ----- status sub-types -----

// LatestBackupStatus is the producer-claimed metadata of the most recent
// backup, parsed from format-specific sentinel files. NOT verified by arete.
type LatestBackupStatus struct {
	// name is the backup identifier as the producer wrote it (e.g. wal-g
	// BackupName, restic snapshot ID).
	Name string `json:"name"`

	// createdAt is the FinishTime parsed from the sentinel.
	CreatedAt metav1.Time `json:"createdAt"`

	// sizeBytes is the producer-reported compressed size.
	SizeBytes resource.Quantity `json:"sizeBytes"`

	// uncompressedSizeBytes is the producer-reported uncompressed size, if
	// available in the sentinel.
	// +optional
	UncompressedSizeBytes *resource.Quantity `json:"uncompressedSizeBytes,omitempty"`
}

// InventoryStatus is the arete-observed summary of repository contents
// (from S3 LIST). Lives under status.observedInventory.
type InventoryStatus struct {
	// objectCount is the total number of S3 objects under spec.s3.prefix. Folder
	// objects, which have zero bytes and a key that ends with "/", do not count.
	ObjectCount int64 `json:"objectCount"`

	// totalBytes is the cumulative size of all objects.
	TotalBytes resource.Quantity `json:"totalBytes"`

	// oldestObject is the LastModified of the earliest object.
	// +optional
	OldestObject *metav1.Time `json:"oldestObject,omitempty"`

	// newestObject is the LastModified of the latest object.
	// +optional
	NewestObject *metav1.Time `json:"newestObject,omitempty"`

	// observedAt is when the listing behind these numbers finished.
	// +optional
	ObservedAt *metav1.Time `json:"observedAt,omitempty"`
}

// WALSegmentStatus identifies one archived WAL segment.
type WALSegmentStatus struct {
	// name is the segment's 24-digit name (timeline and position), without
	// the compression suffix.
	Name string `json:"name"`

	// archivedAt is when the store received the segment (LastModified).
	ArchivedAt metav1.Time `json:"archivedAt"`
}

// GrowthStatus tracks repository growth over a sliding window. Populated
// once arete has enough history to compute a delta (Pass 3-growth).
type GrowthStatus struct {
	// window is the time span this delta covers (e.g. 168h).
	Window metav1.Duration `json:"window"`

	// bytes is the increase in observedInventory.totalBytes over the window.
	Bytes resource.Quantity `json:"bytes"`

	// sampledAt is when the growth measurement completed.
	SampledAt metav1.Time `json:"sampledAt"`
}

// FullRetrievalStatus is the result of the most recent E4 Job — both pass/
// fail and a performance baseline. Throughput trended over time flags
// backend or network degradation BEFORE it becomes a recovery emergency.
type FullRetrievalStatus struct {
	// completedAt is when the E4 Job ended (regardless of success, and also if
	// its validator never started), or when it was created if the Job was gone
	// before arete read its result (reason ValidationResultLost).
	CompletedAt metav1.Time `json:"completedAt"`

	// durationSeconds is total wall time for the retrieval.
	DurationSeconds int64 `json:"durationSeconds"`

	// bytesTransferred is the cumulative bytes read across all objects.
	BytesTransferred int64 `json:"bytesTransferred"`

	// throughputBytesPerSec is bytesTransferred / durationSeconds. For wal-g
	// it includes writing the restored files to the volume, as a real restore
	// does. Use it to estimate how long a restore takes.
	ThroughputBytesPerSec int64 `json:"throughputBytesPerSec"`

	// objectsRetrieved is the number of S3 objects successfully fetched.
	ObjectsRetrieved int64 `json:"objectsRetrieved"`

	// failedObjects is the number of GETs that errored mid-stream.
	FailedObjects int64 `json:"failedObjects"`

	// triggerSource records who started this run.
	TriggerSource TriggerSource `json:"triggerSource"`
}

// ----- condition + reason taxonomy -----

// Standard condition types emitted on BackupRepository. Each is binary
// (True | False | Unknown). No Warning tier — strict contract.
const (
	// E1 sub-conditions
	ConditionReachable           = "Reachable"
	ConditionBackupCurrent       = "BackupCurrent"
	ConditionBucketSecurityValid = "BucketSecurityValid"
	ConditionSizeWithinBudget    = "SizeWithinBudget"

	// E1 rollup
	ConditionProbeHealthy = "ProbeHealthy"

	// E2-E4 sub-conditions
	ConditionMetadataValid = "MetadataValid"
	// BackupComplete (wal-g only) is True when every file of the newest base
	// backup exists, including those of the backups a delta backup builds on,
	// and the WAL is archived without a gap from the start of that backup to
	// the newest archived segment. It is judged by names and sizes, not by
	// content.
	ConditionBackupComplete         = "BackupComplete"
	ConditionSampledIntegrityValid  = "SampledIntegrityValid"
	ConditionFullRetrievalCompleted = "FullRetrievalCompleted"

	// E2-E4 rollup
	ConditionValidationHealthy = "ValidationHealthy"

	// Overall rollup
	ConditionHealthy = "Healthy"
)

// Stable reason codes. CamelCase strings — used as Prometheus alert labels
// and condition.reason values. Do NOT add ad-hoc reason strings in code;
// add them here first.
const (
	// Success reasons
	ReasonProbeSucceeded = "ProbeSucceeded"

	// Setup / connectivity failures (E1)
	ReasonClientBuildFailed      = "ClientBuildFailed"
	ReasonCredentialsUnavailable = "CredentialsUnavailable"
	ReasonCredentialsRejected    = "CredentialsRejected"
	ReasonBucketNotFound         = "BucketNotFound"
	ReasonS3Unreachable          = "S3Unreachable"
	ReasonS3APIError             = "S3APIError"

	// Bucket security failures (E1)
	ReasonInsecureEndpoint          = "InsecureEndpoint"
	ReasonBucketPubliclyAccessible  = "BucketPubliclyAccessible"
	ReasonObjectLockMissing         = "ObjectLockMissing"
	ReasonBucketEncryptionMissing   = "BucketEncryptionMissing"
	ReasonBucketSecurityConfigDrift = "BucketSecurityConfigDrift"

	// Backup-state failures (E1)
	//
	// RepositoryEmpty means the store answered and there is no backup. It is
	// never used when the answer could not be obtained: that is
	// BackupStateUnreadable (or FormatNotImplemented), reported as Unknown.
	// BackupTimeInFuture is Unknown as well: the store dates every backup in the
	// future, so the age cannot be told.
	ReasonRepositoryEmpty       = "RepositoryEmpty"
	ReasonBackupStateUnreadable = "BackupStateUnreadable"
	ReasonBackupTimeInFuture    = "BackupTimeInFuture"
	ReasonFormatNotImplemented  = "FormatNotImplemented"
	ReasonBackupLagExceeded     = "BackupLagExceeded"
	ReasonSizeBudgetExceeded    = "SizeBudgetExceeded"

	// E2-E4 and BackupComplete: the repository was checked and rejected. These
	// are the only reasons for which these conditions are False.
	ReasonMetadataValidationFailed = "MetadataValidationFailed"
	ReasonBackupFilesMissing       = "BackupFilesMissing"
	ReasonWALSegmentsMissing       = "WALSegmentsMissing"
	ReasonSampledIntegrityFailed   = "SampledIntegrityFailed"
	ReasonFullRetrievalFailed      = "FullRetrievalFailed"

	// E2-E4 without an answer: always reported as Unknown. arete has no
	// evidence against the backup, and none for it that is recent enough.

	// ReasonValidationOverdue: the last good result is older than the level's
	// interval allows and no newer one arrived.
	ReasonValidationOverdue = "ValidationOverdue"
	// ReasonLocationChanged: the spec points at another repository than the
	// one the results belonged to; the new one has not been validated yet.
	ReasonLocationChanged = "LocationChanged"

	// No Job could be created: arete has no validator image configured, could
	// not prepare the run, or the API server refused the Job (quota, admission,
	// missing namespace, permissions).
	ReasonValidatorImageMissing = "ValidatorImageMissing"
	ReasonValidationSetupFailed = "ValidationSetupFailed"
	ReasonValidationJobRefused  = "ValidationJobRefused"

	// The Job exists but its validator did not start.
	ReasonValidatorPodMissing        = "ValidatorPodMissing"
	ReasonValidatorPodUnschedulable  = "ValidatorPodUnschedulable"
	ReasonValidatorImagePullFailed   = "ValidatorImagePullFailed"
	ReasonValidatorConfigError       = "ValidatorConfigError"
	ReasonValidatorVolumeUnavailable = "ValidatorVolumeUnavailable"
	ReasonValidatorPodNotStarted     = "ValidatorPodNotStarted"

	// The validator started but was stopped before it could give an answer.
	ReasonValidationDeadlineExceeded = "ValidationDeadlineExceeded"
	ReasonValidatorOutOfMemory       = "ValidatorOutOfMemory"
	ReasonValidationInterrupted      = "ValidationInterrupted"

	// ReasonValidatorVolumeFull: the volume of a full retrieval
	// (spec.fullRetrievalPVCSize) was full when the validator failed.
	ReasonValidatorVolumeFull = "ValidatorVolumeFull"

	// ReasonValidationResultLost: a validation Job failed and its pod is gone, or
	// the Job of a full retrieval was gone before arete read its result. The run
	// may have rejected the repository.
	//
	// The same goes for ReasonS3Unreachable on a level: the validator failed, and
	// a probe during the run could not read from the store either. With an
	// interval, an earlier good result stays until it expires, and the run is
	// repeated soon. Without one (a full retrieval started by hand) nothing would
	// repeat it, so the condition becomes Unknown.
	ReasonValidationResultLost = "ValidationResultLost"

	// ReasonRepositoryLocked: the validator could not lock the repository,
	// because another process held a lock for too long (restic only).
	ReasonRepositoryLocked = "RepositoryLocked"

	// ReasonSampledSegmentDeleted: retention deleted a WAL segment between the
	// choice of the sample and its retrieval (E3 of wal-g only).
	ReasonSampledSegmentDeleted = "SampledSegmentDeleted"

	// ReasonValidationPending: an earlier attempt gave no answer and a new
	// run is in progress.
	ReasonValidationPending = "ValidationPending"

	// ReasonWALNotYetArchived: the newest base backup finished a moment ago and
	// its last WAL segment has not arrived yet. Reported as Unknown for at most
	// an hour, then as WALSegmentsMissing.
	ReasonWALNotYetArchived = "WALNotYetArchived"

	// ReasonTimelineStartUnknown: no WAL is missing as far as the names tell,
	// but they do not show in which segment a timeline begins. Segments missing
	// there would go unnoticed. Also when nothing of the newest timeline is
	// archived while an older one is still being archived.
	ReasonTimelineStartUnknown = "TimelineStartUnknown"

	// Healthy=Unknown reasons (e.g. E2 not yet shipped, or first cycle pending)
	ReasonLayerTwoNotYetAvailable = "LayerTwoNotYetAvailable"
)

// ----- status -----

// BackupRepositoryStatus defines the observed state of BackupRepository.
//
// Field naming uses provenance prefixes: claimed* (producer self-reports
// parsed from sentinels — NOT verified by arete), observed* (arete
// measured directly via S3 API), verified* (arete proved via E2-E4
// validators). Conditions describe what passed and what didn't; the
// substructs hold the data behind those conditions.
type BackupRepositoryStatus struct {
	// observedGeneration is the .metadata.generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// conditions reflect the current state of the repository. See the
	// Condition* constants in the api package for the enumerable types.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// lastProbedAt is when the most recent E1 probe completed.
	// +optional
	LastProbedAt *metav1.Time `json:"lastProbedAt,omitempty"`

	// lastUnreachableAt is when a probe last could not reach the store or not
	// read from it. A validator that failed in a run during which this happened
	// gave no answer about the repository (reason S3Unreachable).
	// +optional
	LastUnreachableAt *metav1.Time `json:"lastUnreachableAt,omitempty"`

	// claimedLatestBackup is the producer-reported metadata of the most
	// recent backup (parsed from format-specific sentinel files).
	// +optional
	ClaimedLatestBackup *LatestBackupStatus `json:"claimedLatestBackup,omitempty"`

	// claimedLastSuccessfulBackup is a convenience surface of
	// claimedLatestBackup.createdAt — the single most operationally
	// important field for "how long since the last backup."
	// +optional
	ClaimedLastSuccessfulBackup *metav1.Time `json:"claimedLastSuccessfulBackup,omitempty"`

	// detectedFormat is the on-disk format inferred from sentinel files
	// in the repository. Informational.
	// +optional
	DetectedFormat string `json:"detectedFormat,omitempty"`

	// detectedVersion is the producer-claimed version string parsed from
	// the sentinel (e.g. "sentinel-v2/pg-16.0.8" for wal-g). Informational
	// — the validator binary used at E2-E4 is always arete's pinned latest,
	// independent of detected version.
	// +optional
	DetectedVersion string `json:"detectedVersion,omitempty"`

	// observedLocation identifies the repository this status describes: the
	// format, endpoint, bucket and prefix, in a normalised form. When the spec
	// points somewhere else, arete drops the results of the old location.
	// +optional
	ObservedLocation string `json:"observedLocation,omitempty"`

	// observedBackupLocation is the repository in which arete last knew of a
	// finished backup, in the form of observedLocation: one was listed or
	// claimed there, or a retrieval (E3, E4) succeeded. It stays when the backup
	// disappears. A repository that was seen with a backup is not a new one, so
	// a BackupRepositoryConditional does not apply whenEmpty when it is empty.
	// +optional
	ObservedBackupLocation string `json:"observedBackupLocation,omitempty"`

	// locationChangedAt is when arete last noticed that the spec points at a
	// different repository than before. Unset if that never happened.
	// +optional
	LocationChangedAt *metav1.Time `json:"locationChangedAt,omitempty"`

	// observedNewestWALSegment is the last WAL segment in the archive, by
	// timeline and position (wal-g only). Whatever the database wrote after it
	// is lost if the database is lost now.
	//
	// Its age is information, not a fault. PostgreSQL archives a segment when
	// it is full, or when archive_timeout expires after a change, so a database
	// nobody writes to archives nothing for days and loses nothing. arete
	// cannot tell that case from an archiver that has stopped, so the age does
	// not influence any condition. Compare it with the write activity of the
	// database before alerting on it.
	// +optional
	ObservedNewestWALSegment *WALSegmentStatus `json:"observedNewestWALSegment,omitempty"`

	// lastCompletenessCheckAt is when arete last checked the newest base backup
	// and the WAL behind it, whatever the outcome (wal-g only). The
	// BackupComplete condition carries the outcome. A result that is True
	// expires when no newer check has finished in time.
	// +optional
	LastCompletenessCheckAt *metav1.Time `json:"lastCompletenessCheckAt,omitempty"`

	// observedInventory is arete's direct measurement of repository contents,
	// from a full listing. Recomputed once per metadataValidationInterval, at
	// a point in the interval that is fixed for each repository. One
	// repository is listed at a time, so the first inventory of a repository
	// that holds objects can be absent for a while.
	// +optional
	ObservedInventory *InventoryStatus `json:"observedInventory,omitempty"`

	// observedGrowth is arete's measurement of inventory growth over a
	// rolling window. Stays nil until 3-growth ships.
	// +optional
	ObservedGrowth *GrowthStatus `json:"observedGrowth,omitempty"`

	// verifiedLastValidationAt is when the most recent E2 Job ended, whatever
	// became of it, also if its validator never started. The MetadataValid
	// condition carries the outcome. For "when was this last proven good" read
	// verifiedLastSuccessfulValidationAt.
	// +optional
	VerifiedLastValidationAt *metav1.Time `json:"verifiedLastValidationAt,omitempty"`

	// verifiedLastSuccessfulValidationAt is when the most recent E2 run that
	// found the metadata valid finished. A failed run does not change it.
	// +optional
	VerifiedLastSuccessfulValidationAt *metav1.Time `json:"verifiedLastSuccessfulValidationAt,omitempty"`

	// verifiedLastSampledRetrievalAt is when the most recent E3 Job ended,
	// whatever became of it, also if its validator never started. The
	// SampledIntegrityValid condition carries the outcome. For "when was this
	// last proven good" read verifiedLastSuccessfulSampledRetrievalAt.
	// +optional
	VerifiedLastSampledRetrievalAt *metav1.Time `json:"verifiedLastSampledRetrievalAt,omitempty"`

	// verifiedLastSuccessfulSampledRetrievalAt is when the most recent E3 run
	// that read every sampled object finished. A failed run does not change it.
	// +optional
	VerifiedLastSuccessfulSampledRetrievalAt *metav1.Time `json:"verifiedLastSuccessfulSampledRetrievalAt,omitempty"`

	// verifiedLastSuccessfulFullRetrievalAt is when the most recent E4 run that
	// retrieved the whole backup finished. A failed run does not change it;
	// lastFullRetrieval describes the most recent run, whatever its outcome.
	// +optional
	VerifiedLastSuccessfulFullRetrievalAt *metav1.Time `json:"verifiedLastSuccessfulFullRetrievalAt,omitempty"`

	// lastFullRetrieval is the result of the most recent E4 Job. Stays nil
	// until E4 has been enabled and run at least once.
	// +optional
	LastFullRetrieval *FullRetrievalStatus `json:"lastFullRetrieval,omitempty"`

	// fullRetrievalStartedAt is when the E4 Job was created whose result arete
	// has not read yet. Absent when there is none. If that Job disappears before
	// its result was read, FullRetrievalCompleted reports it with the reason
	// ValidationResultLost.
	// +optional
	FullRetrievalStartedAt *metav1.Time `json:"fullRetrievalStartedAt,omitempty"`

	// readFutureJobs holds the UIDs of validation Jobs that ended in the future
	// according to their own times, and whose result has been read. Those times
	// cannot tell that, and a Job must count only once. Absent unless a clock in
	// the cluster is wrong or was corrected.
	// +listType=atomic
	// +optional
	ReadFutureJobs []types.UID `json:"readFutureJobs,omitempty"`

	// lastForceRevalidatedAt records the value of the
	// `arete.io/force-revalidate` annotation that was most recently
	// honored. While the annotation is newer than this field, E2 and then E3
	// (if enabled) are due whatever their interval says, and go first in the
	// queue for validation Jobs. They still need a free slot and a store that
	// can be reached. The field is updated when both have finished.
	// +optional
	LastForceRevalidatedAt *metav1.Time `json:"lastForceRevalidatedAt,omitempty"`

	// lastForcedE4At records the value of the `arete.io/force-e4`
	// annotation that was most recently honored. Same idempotency
	// pattern as lastForceRevalidatedAt: annotation > status fires
	// E4 once, the value is written back so the same annotation
	// doesn't re-loop. Enables on-demand E4 runs without setting
	// fullRetrievalInterval, which would create a recurring schedule.
	// +optional
	LastForcedE4At *metav1.Time `json:"lastForcedE4At,omitempty"`
}

// AnnotationForceRevalidate is the BackupRepository annotation that
// asks for a run of E2 (and then E3 if enabled) whatever their interval
// says (see status.lastForceRevalidatedAt). Value MUST be an RFC3339 timestamp; the
// controller honors it once and records it in
// status.lastForceRevalidatedAt so the same value doesn't loop.
const AnnotationForceRevalidate = "arete.io/force-revalidate"

// AnnotationForceE4 is the BackupRepository annotation that triggers a
// one-shot E4 (full retrieval) Job, bypassing the fullRetrievalInterval
// schedule. Value MUST be an RFC3339 timestamp; the controller honors
// it once and records it in status.lastForcedE4At so the same value
// doesn't loop. fullRetrievalStorageClass and fullRetrievalPVCSize
// must still be set in spec — the annotation triggers the run but
// the controller needs to know where and how big to provision the
// download PVC. Loud error if either is missing.
const AnnotationForceE4 = "arete.io/force-e4"

// ----- root resource -----

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=backuprepo;br
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Format",type=string,JSONPath=`.spec.format`
// +kubebuilder:printcolumn:name="Health",type=string,JSONPath=`.status.conditions[?(@.type=="Healthy")].status`
// +kubebuilder:printcolumn:name="Probe",type=string,JSONPath=`.status.conditions[?(@.type=="ProbeHealthy")].status`
// +kubebuilder:printcolumn:name="Reachable",type=string,JSONPath=`.status.conditions[?(@.type=="Reachable")].status`
// +kubebuilder:printcolumn:name="Current",type=string,JSONPath=`.status.conditions[?(@.type=="BackupCurrent")].status`
// +kubebuilder:printcolumn:name="Last Backup",type=date,JSONPath=`.status.claimedLastSuccessfulBackup`
// +kubebuilder:printcolumn:name="Backup Size",type=string,JSONPath=`.status.claimedLatestBackup.sizeBytes`
// +kubebuilder:printcolumn:name="Last Probed",type=date,JSONPath=`.status.lastProbedAt`
// E2/E3/E4 columns surface each validation depth explicitly. A blank
// cell means the layer isn't configured for this BR (e.g. no
// sampledRetrievalInterval set → E3 doesn't run → empty cell). True
// = proven good, recently enough; False = the validator rejected the
// repository; Unknown = arete has no current answer. The Health column
// rolls up everything that IS configured; per-layer columns tell
// you WHICH layers are running.
// +kubebuilder:printcolumn:name="E2",type=string,JSONPath=`.status.conditions[?(@.type=="MetadataValid")].status`
// +kubebuilder:printcolumn:name="E3",type=string,JSONPath=`.status.conditions[?(@.type=="SampledIntegrityValid")].status`
// +kubebuilder:printcolumn:name="E4",type=string,JSONPath=`.status.conditions[?(@.type=="FullRetrievalCompleted")].status`
// +kubebuilder:printcolumn:name="Last Validated",type=date,JSONPath=`.status.verifiedLastValidationAt`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:printcolumn:name="Detected",type=string,priority=1,JSONPath=`.status.detectedVersion`
// +kubebuilder:printcolumn:name="Objects",type=integer,priority=1,JSONPath=`.status.observedInventory.objectCount`
// +kubebuilder:printcolumn:name="Total Size",type=string,priority=1,JSONPath=`.status.observedInventory.totalBytes`
// +kubebuilder:printcolumn:name="Oldest",type=date,priority=1,JSONPath=`.status.observedInventory.oldestObject`
// +kubebuilder:printcolumn:name="Newest",type=date,priority=1,JSONPath=`.status.observedInventory.newestObject`
// +kubebuilder:printcolumn:name="Complete",type=string,priority=1,JSONPath=`.status.conditions[?(@.type=="BackupComplete")].status`
// +kubebuilder:printcolumn:name="Newest WAL",type=date,priority=1,JSONPath=`.status.observedNewestWALSegment.archivedAt`
// +kubebuilder:printcolumn:name="Bucket Security",type=string,priority=1,JSONPath=`.status.conditions[?(@.type=="BucketSecurityValid")].status`
// +kubebuilder:printcolumn:name="Budget",type=string,priority=1,JSONPath=`.status.conditions[?(@.type=="SizeWithinBudget")].status`
// +kubebuilder:printcolumn:name="Validation",type=string,priority=1,JSONPath=`.status.conditions[?(@.type=="ValidationHealthy")].status`
// +kubebuilder:printcolumn:name="E4 Throughput",type=integer,priority=1,JSONPath=`.status.lastFullRetrieval.throughputBytesPerSec`

// BackupRepository declares an S3-backed backup location to be continuously
// validated by the arete operator at four depth levels (E1 existence →
// E2 metadata → E3 sampled retrieval → E4 full retrieval). Each level proves
// more than the one before and costs more, so each has its own interval and
// its own condition.
type BackupRepository struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec BackupRepositorySpec `json:"spec"`

	// +optional
	Status BackupRepositoryStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// BackupRepositoryList contains a list of BackupRepository.
type BackupRepositoryList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []BackupRepository `json:"items"`
}

func init() {
	SchemeBuilder.Register(&BackupRepository{}, &BackupRepositoryList{})
}
