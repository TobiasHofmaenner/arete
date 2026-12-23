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

package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// We use minio-go (not aws-sdk-go-v2) because aws-sdk-go-v2 emits
// `Amz-Sdk-Invocation-Id` / `Amz-Sdk-Request` middleware headers. They are
// part of the signature, and some reverse proxies in front of a store change
// them, which breaks SigV4 verification at the backend. minio-go is built for
// S3-compatible backends and avoids those headers entirely.

// A store that stops in the middle of an answer keeps the connection open, and
// neither the S3 client nor the operating system ends the wait. Every read
// therefore has a limit:
//
//   - storeSilence is part of listObjects and readObject, which all listings
//     and downloads go through,
//   - each caller bounds the whole of what it reads (smallReadTimeout,
//     inventoryTimeout, walgCheckTimeout),
//   - storeTimeout bounds the probe, the listing and the check of one reconcile
//     together.
//
// A read that runs into a limit is an error like any other, never an answer.

// storeSilence is how long a listing or a download waits for the next piece of
// an answer. The S3 client gives up on a request without any answer after a
// minute and repeats it, so this leaves room for a second attempt. A variable
// so that tests need not wait.
var storeSilence = 2 * time.Minute

// smallReadTimeout bounds a request that every working store answers at once:
// a short listing or a small file. A variable for the same reason.
var smallReadTimeout = 30 * time.Second

// S3Credentials carries the resolved values from the credentialsSecret.
type S3Credentials struct {
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string // optional, for STS-issued creds
}

// probeResult is the structured outcome of one E1 cycle. Each block maps
// 1:1 to an E1 sub-condition; the controller composes them into rollups.
type probeResult struct {
	// Reachable (E1 sub) — bucket+prefix accessible via LIST
	Reachable        bool
	ReachableReason  string
	ReachableMessage string

	// BucketSecurityValid (E1 sub) — declared bucket security posture
	// matches what the backend reports
	BucketSecurityValid   bool
	BucketSecurityReason  string
	BucketSecurityMessage string

	// Producer-claimed metadata. Each format has one level that owns
	// claimedLatestBackup, so that two sources never overwrite each other:
	//   - wal-g: E1 sentinel parsing OWNS the full LatestBackup struct
	//     (sentinels are plaintext; size + timestamp + name all available
	//     here for free). E2 doesn't touch it.
	//   - restic: E2 `restic snapshots --json` OWNS the full struct
	//     (everything's encrypted, E1 can't see beyond LastModified).
	//     E1 only sets LastSuccessfulBackup (timestamp) for BackupCurrent.
	// LastSuccessfulBackup is set by E1 for both formats — the load-bearing
	// timestamp for BackupCurrent.
	DetectedFormat       string
	DetectedVersion      string
	LastSuccessfulBackup *metav1.Time
	LatestBackup         *aretev1alpha1.LatestBackupStatus // wal-g only at E1; nil for restic

	// BackupListed says that the store lists a finished backup, also when
	// BackupStateErr says that nothing more could be found out about it.
	BackupListed bool

	// IgnoredBackup says which backup does not count because it is dated in the
	// future (see byAge), "" if there is none.
	IgnoredBackup string

	// NewestWALSegment and BackupComplete exist for wal-g only and are filled
	// in by probeWalg, not by probeRepository.
	NewestWALSegment *aretev1alpha1.WALSegmentStatus
	BackupComplete   *metav1.Condition

	// BackupStateErr is non-nil when the probe reached the store but could
	// not determine whether a backup exists: the listing failed, the format's
	// marker file could not be read or parsed, or the format is not
	// implemented. It must never be confused with an empty repository.
	// LastSuccessfulBackup == nil means "no backup" only when this is nil.
	BackupStateErr error

	// Inventory is the result of a full listing made in this cycle, nil if
	// there was none. probeRepository never sets it; the reconciler does when
	// the listing is due and it is the repository's turn (see
	// full_listing.go).
	Inventory *aretev1alpha1.InventoryStatus

	// InventoryObsolete says that the inventory in status says "empty" and the
	// store holds an object. Without a new Inventory the old one is removed,
	// not kept. (That of another location is gone already, see
	// discardObsoleteResults.)
	InventoryObsolete bool
}

// storeAnswered reports whether the store could be reached and delivered what
// the probe asked for. A store can list and still not deliver, and a validator
// fails then as it does for a damaged repository. A marker file that arrived
// and cannot be parsed is an answer.
func (p probeResult) storeAnswered() bool {
	return p.Reachable && (p.BackupStateErr == nil ||
		errors.Is(p.BackupStateErr, errMarkerDamaged) || errors.Is(p.BackupStateErr, errFormatNotImplemented))
}

// probeRepository runs one E1 cycle. Pure function over (spec, creds) — no
// Kubernetes side effects. The returned probeResult captures every E1 sub-
// signal the controller needs to set conditions; downstream computations
// (BackupCurrent, ProbeHealthy rollup) live in the controller.
//
// It makes a handful of requests however large the repository is. The full
// listing behind the inventory is separate, see full_listing.go.
func probeRepository(
	ctx context.Context, spec aretev1alpha1.BackupRepositorySpec, creds S3Credentials,
) probeResult {
	client, err := buildS3Client(spec.S3, creds)
	if err != nil {
		return probeResult{
			Reachable:        false,
			ReachableReason:  aretev1alpha1.ReasonClientBuildFailed,
			ReachableMessage: err.Error(),
		}
	}

	// Phase 1: reachability via cheap non-recursive LIST.
	reachable, rReason, rMsg := checkReachability(ctx, client, spec)
	result := probeResult{
		Reachable:        reachable,
		ReachableReason:  rReason,
		ReachableMessage: rMsg,
	}
	if !reachable {
		// No point checking security or sentinels if we can't list.
		return result
	}

	// Phase 2: bucket security posture (independent of phase 1 success).
	secValid, secReason, secMsg := checkBucketSecurity(ctx, client, spec)
	result.BucketSecurityValid = secValid
	result.BucketSecurityReason = secReason
	result.BucketSecurityMessage = secMsg

	// Phase 3: format-aware sentinel parse. wal-g returns full latestBackup
	// (sentinel is plaintext); restic returns only the timestamp (everything
	// else needs decryption — that's E2's job).
	result.BackupStateErr = readBackupState(ctx, client, spec, &result)

	return result
}

func buildS3Client(src aretev1alpha1.S3Source, creds S3Credentials) (*minio.Client, error) {
	u, err := url.Parse(src.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("parse endpoint %q: %w", src.Endpoint, err)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("endpoint %q has no host", src.Endpoint)
	}
	secure := u.Scheme == "https"
	return minio.New(u.Host, &minio.Options{
		Creds: credentials.NewStaticV4(
			creds.AccessKeyID, creds.SecretAccessKey, creds.SessionToken,
		),
		Secure: secure,
		Region: src.Region,
	})
}

// checkReachability runs a bounded non-recursive LIST under the prefix to
// confirm creds + auth + that the prefix is queryable. Empty prefix is
// still Reachable=True (BackupCurrent will reject it via lag check).
func checkReachability(
	ctx context.Context, client *minio.Client, spec aretev1alpha1.BackupRepositorySpec,
) (bool, string, string) {
	const probeReachabilityCap = 10
	listCtx, cancel := context.WithTimeout(ctx, smallReadTimeout)
	defer cancel()

	count := 0
	for _, err := range listObjects(listCtx, client, spec.S3.Bucket, minio.ListObjectsOptions{
		Prefix:    spec.S3.Prefix + "/",
		Recursive: false,
	}) {
		if err != nil {
			reason, msg := classifyS3Error(err)
			return false, reason, msg
		}
		count++
		if count >= probeReachabilityCap {
			break
		}
	}
	return true, aretev1alpha1.ReasonProbeSucceeded,
		fmt.Sprintf("prefix reachable, %d top-level entries sampled", count)
}

// checkBucketSecurity verifies the declared bucket security posture matches
// what the backend reports. Today's checks:
//   - HTTPS endpoint (admission rejects http://, but re-verify defensively)
//   - Object lock (only if spec.s3.requireObjectLock == true)
//   - Bucket encryption (only if spec.s3.requireBucketEncryption == true)
//
// Public-access-block parsing is deferred (requires bucket policy
// inspection — not all S3-compat backends expose it consistently).
func checkBucketSecurity(
	ctx context.Context, client *minio.Client, spec aretev1alpha1.BackupRepositorySpec,
) (bool, string, string) {
	if !strings.HasPrefix(spec.S3.Endpoint, "https://") {
		return false, aretev1alpha1.ReasonInsecureEndpoint,
			"endpoint must use https://"
	}

	checked, ok, reason, msg := checkDeclaredBucketSettings(ctx, client, spec)
	if !ok {
		return false, reason, msg
	}

	msg = "https endpoint"
	if len(checked) > 0 {
		msg = fmt.Sprintf("https endpoint, verified: %s", strings.Join(checked, ", "))
	}
	return true, aretev1alpha1.ReasonProbeSucceeded, msg
}

// S3 error codes a backend returns when the setting simply is not configured.
// Any other error means the question could not be answered (no permission,
// backend unreachable) and must not be reported as "missing".
const (
	s3CodeObjectLockNotConfigured = "ObjectLockConfigurationNotFoundError"
	s3CodeEncryptionNotConfigured = "ServerSideEncryptionConfigurationNotFoundError"
)

// checkDeclaredBucketSettings verifies the bucket settings the spec declares
// as required. It returns the names of the settings it verified. On failure
// the reason says whether the setting is absent (ObjectLockMissing,
// BucketEncryptionMissing) or whether arete could not find out (the
// classifyS3Error reasons, e.g. CredentialsRejected when the credentials
// lack permission to read the bucket's configuration).
func checkDeclaredBucketSettings(
	ctx context.Context, client *minio.Client, spec aretev1alpha1.BackupRepositorySpec,
) (checked []string, ok bool, reason, message string) {
	checkCtx, cancel := context.WithTimeout(ctx, smallReadTimeout)
	defer cancel()

	if spec.S3.RequireObjectLock {
		if _, _, _, _, err := client.GetObjectLockConfig(checkCtx, spec.S3.Bucket); err != nil {
			if s3ErrorCode(err) == s3CodeObjectLockNotConfigured {
				return checked, false, aretev1alpha1.ReasonObjectLockMissing,
					"requireObjectLock=true but the bucket has no Object Lock configuration"
			}
			r, m := classifyS3Error(err)
			return checked, false, r, "could not read the bucket's Object Lock configuration: " + m
		}
		checked = append(checked, "object-lock")
	}

	if spec.S3.RequireBucketEncryption {
		if _, err := client.GetBucketEncryption(checkCtx, spec.S3.Bucket); err != nil {
			if s3ErrorCode(err) == s3CodeEncryptionNotConfigured {
				return checked, false, aretev1alpha1.ReasonBucketEncryptionMissing,
					"requireBucketEncryption=true but the bucket has no encryption configuration"
			}
			r, m := classifyS3Error(err)
			return checked, false, r, "could not read the bucket's encryption configuration: " + m
		}
		checked = append(checked, "bucket-encryption")
	}

	return checked, true, "", ""
}

// s3ErrorCode returns the S3 error code of err, or "" if err is not an S3
// error response.
func s3ErrorCode(err error) string {
	if resp, ok := errors.AsType[minio.ErrorResponse](err); ok {
		return resp.Code
	}
	return ""
}

// classifyS3Error turns a raw minio-go error into a (reason, message) pair
// suitable for a Reachable=False condition. CamelCase reason → alert label.
func classifyS3Error(err error) (string, string) {
	if resp, ok := errors.AsType[minio.ErrorResponse](err); ok {
		switch resp.Code {
		case "NoSuchBucket":
			return aretev1alpha1.ReasonBucketNotFound, resp.Message
		case "AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch":
			return aretev1alpha1.ReasonCredentialsRejected, resp.Message
		default:
			if resp.Code != "" {
				return aretev1alpha1.ReasonS3APIError,
					fmt.Sprintf("%s: %s", resp.Code, resp.Message)
			}
		}
	}
	return aretev1alpha1.ReasonS3Unreachable, err.Error()
}

// readBackupState does a format-specific lookup. It sets the detected format +
// version, the most recent successful backup's timestamp (drives
// BackupCurrent) and, for formats whose E1 can produce it, the full
// LatestBackup struct.
//
// Per-format ownership of claimedLatestBackup:
//   - wal-g: E1 owns it (sentinel is plaintext)
//   - restic: E2 owns it (E1 can only see encrypted file timestamps)
//   - barman: deferred
//
// The returned error is non-nil when the lookup could not be completed. A nil
// timestamp with a nil error means the store answered and holds no backup.
func readBackupState(
	ctx context.Context, client *minio.Client, spec aretev1alpha1.BackupRepositorySpec, out *probeResult,
) error {
	switch spec.Format {
	case aretev1alpha1.BackupFormatWalg:
		out.DetectedFormat = "walg"
		return readWalgSentinel(ctx, client, spec, out)
	case aretev1alpha1.BackupFormatRestic:
		// DetectedVersion stays empty for restic at E1: restic encrypts
		// the config file, so version determination requires E2.
		// LatestBackup nil here; E2 populates it from `restic snapshots`.
		out.DetectedFormat = "restic"
		return readResticLatestSnapshotTime(ctx, client, spec, out)
	case aretev1alpha1.BackupFormatBarman:
		out.DetectedFormat = "barman"
	}
	return errFormatNotImplemented
}

// byAge sorts backups by the time at which the store received them: the newest
// first, and those dated in the future behind all others. How old such a backup
// is cannot be told, and it would hide every later one until that date.
func byAge(a, b, now time.Time) int {
	switch aheadA, aheadB := forceTimestampInFuture(a, now), forceTimestampInFuture(b, now); {
	case aheadA && !aheadB:
		return 1
	case aheadB && !aheadA:
		return -1
	}
	return b.Compare(a)
}

// ignoredBackup describes the backup with the latest date if it is not the one
// that counts.
func ignoredBackup(kind, name string, latest, counts time.Time) string {
	if !latest.After(counts) {
		return ""
	}
	return fmt.Sprintf("%s %s is ignored, because it is dated %s, which is in the future", kind, name, stamp(latest))
}

// errFormatNotImplemented marks a format the API accepts but arete cannot
// read yet. Reported as Unknown, never as an empty repository.
var errFormatNotImplemented = errors.New("backup format is not implemented")

// errMarkerDamaged marks a marker file that was read and makes no sense.
var errMarkerDamaged = errors.New("not valid")

// --- wal-g ---

// walgSentinel is the subset of fields we read from
// basebackups_005/<TS>_backup_stop_sentinel.json at E1.
//
// NOTE: wal-g does NOT write its binary version into the sentinel. The
// `Version` field is the sentinel JSON FORMAT version (an int). The
// closest forward-compat signal we can surface from E1 is the
// (sentinel-format, postgres-version) tuple — actual wal-g binary
// compatibility is enforced by E2 (where arete's pinned validator either
// parses the repo or doesn't).
//
// Wal-g sentinels are PLAINTEXT (encryption applies to basebackup data
// + WAL segments only). So E1 owns the full claimedLatestBackup struct
// for wal-g — name from the sentinel filename pattern, size + timestamp
// from the JSON body. E2 doesn't touch claimedLatestBackup for wal-g.
type walgSentinel struct {
	Version          int    `json:"Version"`   // sentinel format version (e.g. 2)
	PgVersion        int    `json:"PgVersion"` // packed: 160008 = "16.0.8"
	FinishTime       string `json:"FinishTime"`
	CompressedSize   int64  `json:"CompressedSize"`
	UncompressedSize int64  `json:"UncompressedSize"`
}

// readWalgSentinel parses the most-recent backup_stop_sentinel.json under
// <prefix>/basebackups_005/ (see byAge) to extract:
//   - detected version string (sentinel-vN/pg-X.Y.Z)
//   - claimedLastSuccessfulBackup timestamp (load-bearing for BackupCurrent)
//   - full claimedLatestBackup struct (name from filename, size + time
//     from sentinel JSON)
//
// No sentinel at all is not an error: it leaves nil values and returns a nil
// error (the repository holds no completed base backup). A listing that fails,
// or a sentinel that cannot be fetched or parsed, returns an error.
func readWalgSentinel(
	ctx context.Context, client *minio.Client, spec aretev1alpha1.BackupRepositorySpec, out *probeResult,
) error {
	// wal-g writes one sentinel per base backup at the top of
	// `<prefix>/basebackups_005/`, next to the per-backup directories.
	listCtx, cancel := context.WithTimeout(ctx, smallReadTimeout)
	defer cancel()

	store := newWalgStore(client, spec)
	backups, err := store.backups(listCtx)
	if err != nil || len(backups) == 0 {
		return err
	}
	out.BackupListed = true
	newest := backups[0]
	var s walgSentinel
	if err := store.sentinel(ctx, newest.name, &s); err != nil {
		return err
	}

	out.DetectedVersion = fmt.Sprintf("sentinel-v%d/pg-%s", s.Version, formatPgVersion(s.PgVersion))
	createdAt := parseWalgTime(s.FinishTime, newest.completed)
	// wal-g uploads the sentinel after the backup has finished. A later finish
	// time comes from a wrong clock on the database host.
	if newest.completed.Before(createdAt) {
		createdAt = newest.completed
	}
	out.LastSuccessfulBackup = new(metav1.NewTime(createdAt))

	latest := &aretev1alpha1.LatestBackupStatus{
		Name:      newest.name,
		CreatedAt: *out.LastSuccessfulBackup,
		SizeBytes: *resource.NewQuantity(s.CompressedSize, resource.BinarySI),
	}
	if s.UncompressedSize > 0 {
		uq := resource.NewQuantity(s.UncompressedSize, resource.BinarySI)
		latest.UncompressedSizeBytes = uq
	}
	out.LatestBackup = latest

	last := slices.MaxFunc(backups, func(a, b walgBackup) int { return a.completed.Compare(b.completed) })
	out.IgnoredBackup = ignoredBackup("base backup", last.name, last.completed, newest.completed)
	return nil
}

// parseWalgTime parses wal-g's time format (RFC3339-ish with microseconds)
// with fallback to the supplied default if parsing fails.
func parseWalgTime(raw string, fallback time.Time) time.Time {
	if raw == "" {
		return fallback
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		"2006-01-02T15:04:05.000000Z",
		"2006-01-02T15:04:05Z",
	} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t
		}
	}
	return fallback
}

// formatPgVersion turns wal-g's packed PgVersion (160008) into "16.0.8".
// Postgres encoding: major*10000 + minor*100 + patch (pre-10) or
// major*10000 + patch (10+). For 10+, the middle digit is always 0.
func formatPgVersion(v int) string {
	if v == 0 {
		return "unknown"
	}
	major := v / 10000
	patch := v % 100
	return fmt.Sprintf("%d.0.%d", major, patch)
}

// --- restic ---

// readResticLatestSnapshotTime enumerates <prefix>/snapshots/ and reads
// the LastModified of the most recent snapshot file (see byAge), the
// load-bearing timestamp for BackupCurrent.
//
// IMPORTANT: restic encrypts EVERYTHING in the repo, including config and
// snapshot contents. We can't determine the restic format version, the
// snapshot ID's metadata, or the per-backup size at E1. Those live in
// claimedLatestBackup, populated by E2 from `restic snapshots --json`.
//
// Snapshot file LastModified is reliable — restic creates one file per
// snapshot and never rewrites them.
//
// An empty snapshots/ directory leaves no timestamp and returns no error. A
// listing that fails returns an error, so "could not list" is never mistaken
// for "no snapshots".
func readResticLatestSnapshotTime(
	ctx context.Context, client *minio.Client, spec aretev1alpha1.BackupRepositorySpec, out *probeResult,
) error {
	listCtx, cancel := context.WithTimeout(ctx, smallReadTimeout)
	defer cancel()

	now := time.Now()
	dir := spec.S3.Prefix + "/snapshots/"
	var newest, last minio.ObjectInfo // the one that counts, and the one with the latest date
	for obj, err := range listObjects(listCtx, client, spec.S3.Bucket, minio.ListObjectsOptions{
		Prefix:    dir,
		Recursive: false,
	}) {
		if err != nil {
			return fmt.Errorf("list %s: %w", dir, err)
		}
		if !out.BackupListed || byAge(obj.LastModified, newest.LastModified, now) < 0 {
			newest = obj
		}
		if obj.LastModified.After(last.LastModified) {
			last = obj
		}
		out.BackupListed = true
	}
	if out.BackupListed {
		out.LastSuccessfulBackup = new(metav1.NewTime(newest.LastModified))
		out.IgnoredBackup = ignoredBackup("snapshot", strings.TrimPrefix(last.Key, dir), last.LastModified, newest.LastModified)
	}
	return nil
}

// ----- reading with a limit -----

// listObjects lists what lies under opts.Prefix. A listing that did not reach
// its end always yields an error as its last element. minio-go ends the loop
// without one when the context expires between two pages, and half a listing
// would look like missing objects.
//
// It leaves out folder objects: zero bytes, and a key that ends with "/". The
// web console of a store and some other clients create them. They hold nothing,
// and no backup tool writes or reads them. A common prefix looks the same, but
// has no date.
func listObjects(
	ctx context.Context, client *minio.Client, bucket string, opts minio.ListObjectsOptions,
) iter.Seq2[minio.ObjectInfo, error] {
	return func(yield func(minio.ObjectInfo, error) bool) {
		ctx, heard, stop := untilSilent(ctx)
		defer stop()
		for obj := range client.ListObjectsIter(ctx, bucket, opts) {
			if obj.Err != nil {
				yield(minio.ObjectInfo{}, readError(ctx, obj.Err))
				return
			}
			heard()
			if obj.Size == 0 && strings.HasSuffix(obj.Key, "/") && !obj.LastModified.IsZero() {
				continue
			}
			if !yield(obj, nil) {
				return
			}
		}
		if err := context.Cause(ctx); err != nil {
			yield(minio.ObjectInfo{}, err)
		}
	}
}

// readObject passes the content of an object to consume, as a stream.
func readObject(
	ctx context.Context, client *minio.Client, bucket, key string, consume func(io.Reader) error,
) error {
	ctx, heard, stop := untilSilent(ctx)
	defer stop()
	obj, err := client.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = obj.Close() }()
	if err := consume(readerFunc(func(p []byte) (int, error) {
		n, err := obj.Read(p)
		heard()
		return n, err
	})); err != nil {
		return readError(ctx, err)
	}
	return nil
}

type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// untilSilent returns a context that ends when heard has not been called for
// storeSilence. stop releases it.
func untilSilent(parent context.Context) (ctx context.Context, heard, stop func()) {
	limit := storeSilence
	ctx, cancel := context.WithCancelCause(parent)
	timer := time.AfterFunc(limit, func() { cancel(fmt.Errorf("the store sent nothing for %s", limit)) })
	return ctx, func() { timer.Reset(limit) }, func() { timer.Stop(); cancel(nil) }
}

// readError returns why a read failed. When its context has ended that is the
// reason, and err only says that the connection was closed.
func readError(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return err
}

// getObjectBody reads an S3 object fully into memory. Only used for tiny
// sentinel and config files, and guarded by a hard size cap to refuse to slurp
// anything large by accident.
func getObjectBody(ctx context.Context, client *minio.Client, bucket, key string) (body []byte, err error) {
	const maxBytes = 64 * 1024 // sentinel files are well under 1 KiB

	ctx, cancel := context.WithTimeout(ctx, smallReadTimeout)
	defer cancel()
	err = readObject(ctx, client, bucket, key, func(r io.Reader) (err error) {
		body, err = io.ReadAll(io.LimitReader(r, maxBytes))
		return err
	})
	return body, err
}
