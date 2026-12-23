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
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// This file decides whether a BackupRepositoryConditional may apply whenEmpty,
// which typically initialises an empty database. That is final, and wrong if
// backups exist, so "empty" has to pass two gates:
//
//   - emptyRefusedByStatus: the status of the BackupRepository is a current
//     observation of the repository the spec points at, and arete never knew of
//     a backup there (recordKnownBackup).
//   - confirmEmpty: the store itself, asked right before the manifest is
//     applied, holds nothing, and both objects are still the ones the decision
//     was derived from.
//
// Whoever is refused waits. Every probe of the repository changes its status
// and thereby triggers the next attempt.

// emptyEvidenceProbes is how many probe intervals old the observation "no
// objects" may be. It is renewed on every successful probe.
const emptyEvidenceProbes = 3

// storeLookTimeout bounds the requests of confirmEmpty to the store together.
const storeLookTimeout = 30 * time.Second

// refusal says why nothing is applied for the state that the status of the
// BackupRepository shows. The reason is one of
// BRConditionalReasonRepositoryUnproven and BRConditionalReasonRepositoryNotNew.
type refusal struct{ reason, message string }

func unproven(format string, args ...any) *refusal {
	return &refusal{aretev1alpha1.BRConditionalReasonRepositoryUnproven,
		"no current proof that the repository is empty: " + fmt.Sprintf(format, args...)}
}

func notNew(format string, args ...any) *refusal {
	return &refusal{aretev1alpha1.BRConditionalReasonRepositoryNotNew,
		"the repository is empty but not new: " + fmt.Sprintf(format, args...) +
			". Restore its content, or point the BackupRepository at an unused prefix to start from scratch"}
}

// recordKnownBackup notes in status.observedBackupLocation that the repository
// holds or held a backup, if the probe listed one or anything in the status
// says so. It runs twice in a reconcile: before the probe, which may find that
// the backup is gone and overwrite the claims, and once the results of the
// probe and of the validators are recorded.
//
// The status must describe the location in the spec, except for the time of the
// last backup: that is still the one of the previous location until the new one
// was read, and detectedFormat is empty for as long (see discardLocation).
//
// A successful E2 is no sign of a backup. wal-g backup-list also succeeds in a
// repository without one, and restic reports its snapshot as
// claimedLatestBackup.
func recordKnownBackup(br *aretev1alpha1.BackupRepository, listed bool) {
	st := &br.Status
	if listed || st.ClaimedLatestBackup != nil ||
		st.ClaimedLastSuccessfulBackup != nil && st.DetectedFormat != "" ||
		st.VerifiedLastSuccessfulSampledRetrievalAt != nil ||
		st.VerifiedLastSuccessfulFullRetrievalAt != nil {
		st.ObservedBackupLocation = repositoryLocation(br.Spec)
	}
}

// outdatedStatus returns a refusal if the status of the BackupRepository
// describes another location or an older spec, or if there is none yet.
func outdatedStatus(br *aretev1alpha1.BackupRepository) *refusal {
	var why string
	switch {
	case br.Status.ObservedLocation != repositoryLocation(br.Spec):
		why = "the status of BackupRepository %q does not describe the location in its spec yet"
	case br.Status.ObservedGeneration != br.Generation:
		why = "the spec of BackupRepository %q changed since its last probe"
	default:
		return nil
	}
	return &refusal{aretev1alpha1.BRConditionalReasonRepositoryUnproven,
		"waiting for the next probe: " + fmt.Sprintf(why, br.Name)}
}

// emptyRefusedByStatus returns why a status that shows no backup and no
// objects is no reason to apply whenEmpty, or nil if it is one.
func emptyRefusedByStatus(
	brc *aretev1alpha1.BackupRepositoryConditional, br *aretev1alpha1.BackupRepository, now time.Time,
) *refusal {
	if refused := outdatedStatus(br); refused != nil {
		return refused
	}
	st := &br.Status
	if !apimeta.IsStatusConditionTrue(st.Conditions, aretev1alpha1.ConditionReachable) {
		return unproven("the last probe of BackupRepository %q did not reach the store", br.Name)
	}

	taken := st.ObservedInventory.ObservedAt
	switch {
	case taken == nil:
		return unproven("the status of BackupRepository %q does not say when it was last seen empty", br.Name)
	case taken.Before(&brc.CreationTimestamp) && !forceTimestampInFuture(brc.CreationTimestamp.Time, now):
		// Timestamps have a resolution of one second. The same second counts:
		// a repository and its conditional are often created together, and
		// confirmEmpty makes an observation that is newer in any case. That
		// is enough when the creation time lies in the future because the
		// clock was wrong: no probe would be newer until then.
		return unproven("BackupRepository %q was last seen empty at %s, before this object was created",
			br.Name, stamp(taken.Time))
	case now.Sub(taken.Time) > emptyEvidenceProbes*br.Spec.ProbeInterval.Duration,
		forceTimestampInFuture(taken.Time, now):
		return unproven("BackupRepository %q was last seen empty at %s, and the time is %s now",
			br.Name, stamp(taken.Time), stamp(now))
	}

	switch seen := brc.Status.ObservedBackupLocation; {
	case seen == st.ObservedLocation:
		known := ""
		if st.ClaimedLatestBackup != nil {
			known = ", the last one known is from " + stamp(st.ClaimedLatestBackup.CreatedAt.Time)
		}
		return notNew("it held a finished backup or validated data earlier%s", known)
	case seen == "" && brc.Status.Decided == slotHealthy:
		// Decided by a version that did not record the location.
		return notNew("this object applied %s before, so it held a finished backup", slotHealthy)
	}
	return nil
}

// confirmEmpty asks the store whether the repository is empty and then makes
// sure that neither object has changed in the meantime. The cache is not good
// enough for that: it can lag behind a corrected spec or a re-created object.
//
// note is an addition to the message of the decision when the store did not
// let arete look for deleted objects.
func (r *BackupRepositoryConditionalReconciler) confirmEmpty(
	ctx context.Context, brc *aretev1alpha1.BackupRepositoryConditional, br *aretev1alpha1.BackupRepository,
) (note string, refused *refusal) {
	note, refused = r.askStore(ctx, br)
	if refused != nil {
		return "", refused
	}

	var live client.Reader = r.Client
	if r.APIReader != nil {
		live = r.APIReader
	}
	for _, o := range []struct {
		was, is client.Object
		kind    string
	}{
		{br, &aretev1alpha1.BackupRepository{}, "BackupRepository"},
		{brc, &aretev1alpha1.BackupRepositoryConditional{}, "BackupRepositoryConditional"},
	} {
		if err := live.Get(ctx, client.ObjectKeyFromObject(o.was), o.is); err != nil {
			return "", unproven("%s %q could not be read again: %v", o.kind, o.was.GetName(), err)
		}
		if o.is.GetUID() != o.was.GetUID() || o.is.GetGeneration() != o.was.GetGeneration() {
			return "", unproven("%s %q changed during the decision", o.kind, o.was.GetName())
		}
	}
	return note, nil
}

// askStore looks for objects under the prefix, and then for deleted ones: a
// versioned bucket keeps those as older versions and delete markers, and a
// repository whose backups were deleted is not a new one.
//
// Listing versions needs a permission (s3:ListBucketVersions) that a
// repository does without otherwise, and some stores do not offer it at all.
// An unused prefix looks the same as a wiped one then. Refusing would keep
// every new repository there from starting, so whenEmpty is applied and the
// message says what was not checked. The deleted backups, if there are any,
// are still in the bucket: initialising adds objects and removes none.
func (r *BackupRepositoryConditionalReconciler) askStore(
	ctx context.Context, br *aretev1alpha1.BackupRepository,
) (note string, refused *refusal) {
	ctx, cancel := context.WithTimeout(ctx, storeLookTimeout)
	defer cancel()

	creds, err := resolveCredentials(ctx, r.Client, br)
	if err != nil {
		return "", unproven("the store could not be asked: %v", err)
	}
	store, err := buildS3Client(br.Spec.S3, creds)
	if err != nil {
		return "", unproven("the store could not be asked: %v", err)
	}
	bucket, prefix := br.Spec.S3.Bucket, br.Spec.S3.Prefix+"/"

	const holdsObjectsNow = "the store holds objects under its prefix, and arete has not read them yet"
	found, err := holdsObjects(ctx, store, bucket, prefix)
	if err != nil {
		return "", unproven("the store could not be asked: %s", describeS3Error(err))
	}
	if found {
		return "", unproven(holdsObjectsNow)
	}

	version, err := firstVersion(ctx, store, bucket, prefix)
	switch {
	case err != nil && versionsNotOffered(err):
		return "; not checked: whether backups were deleted from it, because the store does not list object versions " +
			"for these credentials (s3:ListBucketVersions): " + describeS3Error(err), nil
	case err != nil:
		return "", unproven("the store could not be asked for deleted objects: %s", describeS3Error(err))
	case version == nil:
		return "", nil
	case version.IsLatest && !version.IsDeleteMarker: // written since the first request
		return "", unproven(holdsObjectsNow)
	}
	return "", notNew("the bucket still has versions of deleted objects under its prefix, for example of %q from %s",
		strings.TrimPrefix(version.Key, prefix), stamp(version.LastModified))
}

// firstVersion returns the first object version or delete marker under the
// prefix, nil if there is none. In a bucket without versioning, every object
// is its own only version.
func firstVersion(ctx context.Context, store *minio.Client, bucket, prefix string) (*minio.ObjectInfo, error) {
	for v, err := range listObjects(ctx, store, bucket, minio.ListObjectsOptions{
		Prefix:       prefix,
		Recursive:    true,
		WithVersions: true,
		MaxKeys:      1,
	}) {
		return &v, err
	}
	return nil, nil
}

// versionsNotOffered reports whether err is the store's answer that it does
// not list object versions, for these credentials or for anyone. Any other
// error leaves the question open, and it is asked again.
func versionsNotOffered(err error) bool {
	resp := minio.ToErrorResponse(err)
	return resp.Code == "AccessDenied" || resp.StatusCode == http.StatusNotImplemented ||
		// Some stores ignore the parameter and return a plain listing, which
		// minio-go does not accept as an answer.
		strings.HasPrefix(err.Error(), "unrecognized option:")
}

// describeS3Error returns the reason and message of an error for a condition.
func describeS3Error(err error) string {
	reason, message := classifyS3Error(err)
	return shorten(redact(reason+": "+message, nil), foreignMessageLimit)
}

// refuse records that nothing is applied, and why. The object applied earlier,
// if any, is left alone.
func (r *BackupRepositoryConditionalReconciler) refuse(
	ctx context.Context, brc *aretev1alpha1.BackupRepositoryConditional, patch client.Patch, refused *refusal,
) error {
	brc.Status.ObservedRepositoryState = string(brStateDegraded)
	status, reason, message := metav1.ConditionFalse, refused.reason, refused.message
	if brc.Status.Decided != "" && refused.reason == aretev1alpha1.BRConditionalReasonRepositoryUnproven {
		// An open question does not take back an earlier decision.
		status, reason = metav1.ConditionTrue, aretev1alpha1.BRConditionalReasonOK
		message = fmt.Sprintf("preserving prior decision %q: %s", brc.Status.Decided, refused.message)
	}
	r.setBRConditionalCondition(brc, aretev1alpha1.BRConditionalDecided, status, reason, message)
	// The object may be gone, which is one of the reasons to end up here.
	return client.IgnoreNotFound(r.Status().Patch(ctx, brc, patch))
}
