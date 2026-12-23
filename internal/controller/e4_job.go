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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

const labelLevelE4 = "e4"

// labelTriggerSource records who initiated the Job (scheduled vs the
// arete.io/force-e4 annotation). Read back by ingestE4Result so
// status.lastFullRetrieval.triggerSource reports the truth instead of
// defaulting to "scheduled" for every run.
const labelTriggerSource = "arete.arete.io/trigger-source"

// e4ActiveDeadline caps a single E4 Job at 1 hour. A full restic check
// --read-data over a multi-GB repo or wal-g backup-fetch of a hot DB
// can take much longer than E2/E3's 10-minute window.
const e4ActiveDeadline = 1 * time.Hour

// listE4Jobs returns the E4 Jobs that validate the repository br points at now.
func (r *BackupRepositoryReconciler) listE4Jobs(
	ctx context.Context, br *aretev1alpha1.BackupRepository,
) ([]batchv1.Job, error) {
	jobs, err := r.listValidationJobs(ctx, r.Client, br, labelLevelE4)
	jobs = jobsAtCurrentLocation(br, jobs)
	if err != nil || len(jobs) > 0 || br.Status.FullRetrievalStartedAt == nil {
		return jobs, err
	}
	// There should be one. Ask the API server before it counts as lost: a Job
	// created a moment ago may not have reached the cache.
	jobs, err = r.listValidationJobs(ctx, r.liveReader(), br, labelLevelE4)
	return jobsAtCurrentLocation(br, jobs), err
}

// lostFullRetrieval returns the outcome of a full retrieval whose Job is gone
// and whose result was never read, because arete did not run during the ten
// minutes Kubernetes keeps a finished Job, or somebody deleted the Job.
//
// Nothing repeats an E4 without an interval, so a rejection would vanish
// without a trace. E2 and E3 need no such record: they stay due and run again.
func lostFullRetrieval(br *aretev1alpha1.BackupRepository, l validationLevel, startedAt metav1.Time) e4Outcome {
	trigger := aretev1alpha1.TriggerSourceScheduled
	if br.Spec.FullRetrievalInterval == nil {
		trigger = aretev1alpha1.TriggerSourceManual
	}
	out := e4Outcome{stats: &aretev1alpha1.FullRetrievalStatus{CompletedAt: startedAt, TriggerSource: trigger}}
	out.completedAt = &startedAt.Time
	out.completedResult = condUnknown(aretev1alpha1.ReasonValidationResultLost, fmt.Sprintf(
		"the full retrieval started at %s has no Job any more and arete had not read its result, "+
			"which may have been a rejection; %s", stamp(startedAt.Time), l.proven()))
	return out
}

// e4JobName produces a deterministic name unique per (BR, time-bucket).
func e4JobName(br *aretev1alpha1.BackupRepository) string {
	now := time.Now().UTC().Format("20060102-1504")
	hash := sha256.Sum256(fmt.Appendf(nil, "%s-e4-%d-%s", br.Name, br.Generation, now))
	short := hex.EncodeToString(hash[:4])
	base := fmt.Sprintf("arete-e4-%s", br.Name)
	if len(base) > 40 {
		base = base[:40]
	}
	return fmt.Sprintf("%s-%s", base, short)
}

// e4WorkVolumeName names the volume a full retrieval writes to.
const e4WorkVolumeName = "work"

// e4WorkVolume returns the volume a full retrieval writes to.
//
// It is a generic ephemeral volume: Kubernetes creates the claim for the pod
// and deletes it with the pod, whether the run succeeds, fails, is stopped at
// its deadline or loses its BackupRepository. Every run therefore starts on an
// empty volume, nothing it restored outlives it, and arete never deletes a
// claim itself. If a claim of the same name exists already and does not belong
// to the pod, Kubernetes does not use it and the pod does not start.
func e4WorkVolume(br *aretev1alpha1.BackupRepository) corev1.Volume {
	return corev1.Volume{
		Name: e4WorkVolumeName,
		VolumeSource: corev1.VolumeSource{
			Ephemeral: &corev1.EphemeralVolumeSource{
				VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{labelOwnerName: br.Name, labelLevel: labelLevelE4},
					},
					Spec: corev1.PersistentVolumeClaimSpec{
						AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
						StorageClassName: br.Spec.FullRetrievalStorageClass,
						Resources: corev1.VolumeResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceStorage: *br.Spec.FullRetrievalPVCSize,
							},
						},
					},
				},
			},
		},
	}
}

// legacyE4ClaimName is the name of the claim earlier versions created once per
// repository and kept until the BackupRepository was deleted.
func legacyE4ClaimName(br *aretev1alpha1.BackupRepository) string {
	base := fmt.Sprintf("arete-e4-%s", br.Name)
	if len(base) > 50 {
		base = base[:50]
	}
	return base
}

// removeLegacyE4Claim deletes the claim an earlier version left for br. It can
// still hold restored data from a run that was stopped.
//
// Only a claim that arete's labels mark and that this very BackupRepository
// controls is deleted. The name alone proves nothing: anyone can create a
// claim with that name, and long repository names were cut off.
//
// It looks once per repository after a start. Call it only while no Job of br
// runs.
func (r *BackupRepositoryReconciler) removeLegacyE4Claim(
	ctx context.Context, br *aretev1alpha1.BackupRepository,
) error {
	if _, done := r.legacyClaimsChecked.Load(br.Name); done {
		return nil
	}
	var pvc corev1.PersistentVolumeClaim
	key := types.NamespacedName{Namespace: br.Spec.S3.CredentialsSecret.Namespace, Name: legacyE4ClaimName(br)}
	err := r.Get(ctx, key, &pvc)
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return fmt.Errorf("get claim %s: %w", key, err)
	case metav1.IsControlledBy(&pvc, br) &&
		pvc.Labels[labelOwnerName] == br.Name && pvc.Labels[labelLevel] == labelLevelE4:
		if err := r.Delete(ctx, &pvc, client.Preconditions{UID: &pvc.UID}); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete claim %s: %w", key, err)
		}
		logf.FromContext(ctx).Info("Deleted the full retrieval volume of an earlier version", "claim", key)
	}
	r.legacyClaimsChecked.Store(br.Name, struct{}{})
	return nil
}

// spawnE4Job creates an E4 full-retrieval Job with its own volume at /work.
// forced is recorded as the trigger-source label so ingest can report it.
func (r *BackupRepositoryReconciler) spawnE4Job(
	ctx context.Context, br *aretev1alpha1.BackupRepository, forced bool,
) (*batchv1.Job, error) {
	// The CRD does not require these two, because they only matter when E4
	// runs. A pending force annotation stays, so the run starts as soon as the
	// spec is complete.
	if br.Spec.FullRetrievalStorageClass == nil || br.Spec.FullRetrievalPVCSize == nil {
		return nil, &setupError{aretev1alpha1.ReasonValidationSetupFailed,
			"a full retrieval needs spec.fullRetrievalStorageClass and spec.fullRetrievalPVCSize"}
	}
	cmd, args, env, err := r.e4CommandArgsEnv(br)
	if err != nil {
		return nil, err
	}
	job, err := r.newValidationJob(br, validatorRun{
		level:    labelLevelE4,
		jobName:  e4JobName(br),
		command:  cmd,
		args:     args,
		env:      env,
		deadline: e4ActiveDeadline,
	})
	if err != nil {
		return nil, err
	}

	job.Labels[labelTriggerSource] = string(aretev1alpha1.TriggerSourceScheduled)
	if forced {
		job.Labels[labelTriggerSource] = string(aretev1alpha1.TriggerSourceManual)
	}
	pod := &job.Spec.Template.Spec
	pod.Volumes = append(pod.Volumes, e4WorkVolume(br))
	pod.Containers[0].VolumeMounts = append(pod.Containers[0].VolumeMounts,
		corev1.VolumeMount{Name: e4WorkVolumeName, MountPath: e4WorkDir})

	return job, r.submitValidationJob(ctx, job)
}

// e4CommandArgsEnv builds per-format Job invocation parameters. Each
// script runs the format-specific full-retrieval command and emits a final
// `STATS rc=… duration=… bytes=…` line that ingestE4Result parses into
// FullRetrievalStatus.
func (r *BackupRepositoryReconciler) e4CommandArgsEnv(
	br *aretev1alpha1.BackupRepository,
) (cmd, args []string, env []corev1.EnvVar, err error) {
	baseEnv := validatorEnv(br.Spec)
	script, err := e4Script(br.Spec.Format, e4WorkDir)
	if err != nil {
		return nil, nil, nil, err
	}
	return []string{"sh", "-c"}, []string{script}, baseEnv, nil
}

// e4WorkDir is where the E4 Job's work volume is mounted.
const e4WorkDir = "/work"

// e4VolumeFull is the exit code of an E4 script whose tool failed while the
// work volume was full. Neither tool has an exit code of its own for that, and
// neither uses this one. It is the number of the error ENOSPC.
const e4VolumeFull = 28

// e4CheckVolume replaces the exit code in $RC when the tool failed and less
// than 64 MiB and less than a tenth of the work volume are free. It has to run
// before anything is deleted there. A write fails as soon as the rest is
// smaller than what is written, so the volume does not have to be full to the
// last block. On a small volume 64 MiB alone would say nothing.
var e4CheckVolume = "if [ $RC -ne 0 ] && df -Pk \"$W\" 2>/dev/null | " +
	"awk 'NR==2 && $4 < 65536 && $4 * 10 < $2 {full=1} END {exit !full}'; then RC=" + strconv.Itoa(e4VolumeFull) + "; fi; "

// e4Script returns the shell script an E4 Job runs. workDir is a parameter
// so tests can run the script outside a pod.
//
// The script's exit status must be the validator's. The tool's output goes
// to a file and is tailed afterwards: piping it into tail made $? the exit
// status of tail, which is always 0, so a failed retrieval was reported as
// a successful one.
func e4Script(format aretev1alpha1.BackupFormat, workDir string) (string, error) {
	switch format {
	case aretev1alpha1.BackupFormatWalg:
		// Fetch the latest base into /work/extract; bytes = du of the
		// extracted directory (decompressed PG data dir). Throughput
		// includes the PVC write, which is what the user actually pays
		// for in a real restore — that's the number worth trending.
		//
		// WALG_DOWNLOAD_FILE_RETRIES: wal-g downloads a file it could not
		// extract again and again, with pauses of up to five minutes. With its
		// default of 15 a damaged file outlasts the deadline of the Job, which
		// would hide the rejection. With 2 it gives up about seven minutes
		// after the first attempt, which still covers a short outage.
		return "set -e; " +
			"W='" + workDir + "'; " +
			"rm -rf \"$W/extract\" \"$W/.wal-g\"; " +
			"mkdir -p \"$W/extract\"; " +
			"START=$(date +%s); " +
			"RC=0; WALG_DOWNLOAD_FILE_RETRIES=2 wal-g backup-fetch \"$W/extract\" LATEST >\"$W/arete-e4.log\" 2>&1 || RC=$?; " +
			e4CheckVolume +
			"tail -10 \"$W/arete-e4.log\"; " +
			"END=$(date +%s); " +
			"DURATION=$((END - START)); " +
			"[ $DURATION -lt 1 ] && DURATION=1; " +
			"BYTES=$(du -sb \"$W/extract\" 2>/dev/null | awk '{print $1}'); " +
			"[ -z \"$BYTES\" ] && BYTES=0; " +
			// The restored data directory is decrypted tenant data. It has
			// been measured; do not leave it on the volume.
			"rm -rf \"$W/extract\"; " +
			"FAILED=0; [ $RC -eq 0 ] || FAILED=1; " +
			"echo \"STATS rc=$RC duration=$DURATION bytes=$BYTES objects=1 failed=$FAILED\"; " +
			"exit $RC", nil

	case aretev1alpha1.BackupFormatRestic:
		// Bytes reported = actual bytes received over the network during
		// `restic check --read-data`, measured via a /sys/class/net delta.
		// Previously we ran `restic stats` to get this — first with
		// --mode=raw-data (which walks every pack, doubling the work) and
		// then with --mode=restore-size (cheap but reports the logical
		// post-dedup-expanded size, giving meaningless throughput
		// numbers). The net delta is what S3 actually delivered through
		// the wire (slight ~2% TLS/HTTP overhead inflation acceptable)
		// and costs us one extra `cat` before + after.
		//
		// --retry-lock 15m: lock contention should never be a failure
		// reason — only genuine "lock never clears" should fail. Same
		// treatment as E2/E3; E4 is on-demand and the operator can wait
		// out a VolSync mover holding the lock. See jobActiveDeadline
		// for the wall-clock upper bound.
		//
		// --with-cache: check uses the cache directory itself instead of a
		// temporary one that it deletes on exit, which would hide that the
		// volume was full. The directory is empty at the start, so nothing is
		// taken from an older cache.
		return "set -e; " +
			"W='" + workDir + "'; " +
			"rm -rf \"$W/cache\"; " +
			"mkdir -p \"$W/cache\"; " +
			"export RESTIC_CACHE_DIR=\"$W/cache\"; " +
			"RX_BEFORE=$(cat /sys/class/net/eth0/statistics/rx_bytes 2>/dev/null || echo 0); " +
			"START=$(date +%s); " +
			"RC=0; restic --retry-lock 15m check --with-cache --read-data >\"$W/arete-e4.log\" 2>&1 || RC=$?; " +
			e4CheckVolume +
			"tail -10 \"$W/arete-e4.log\"; " +
			"END=$(date +%s); " +
			"RX_AFTER=$(cat /sys/class/net/eth0/statistics/rx_bytes 2>/dev/null || echo 0); " +
			"BYTES=$((RX_AFTER - RX_BEFORE)); " +
			"[ $BYTES -lt 0 ] && BYTES=0; " +
			"DURATION=$((END - START)); " +
			"[ $DURATION -lt 1 ] && DURATION=1; " +
			"FAILED=0; [ $RC -eq 0 ] || FAILED=1; " +
			"echo \"STATS rc=$RC duration=$DURATION bytes=$BYTES objects=1 failed=$FAILED\"; " +
			"exit $RC", nil
	}
	return "", fmt.Errorf("E4 not implemented for format %q", format)
}

// parseE4Stats extracts the FullRetrievalStatus from the validator's
// final "STATS rc=… duration=… bytes=… objects=… failed=…" line.
// Returns nil if no STATS line is present (validator died before emitting).
func parseE4Stats(logs string) *aretev1alpha1.FullRetrievalStatus {
	var statsLine string
	for line := range strings.SplitSeq(logs, "\n") {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, "STATS ") {
			statsLine = t
		}
	}
	if statsLine == "" {
		return nil
	}
	fields := map[string]int64{}
	for tok := range strings.FieldsSeq(strings.TrimPrefix(statsLine, "STATS ")) {
		kv := strings.SplitN(tok, "=", 2)
		if len(kv) != 2 {
			continue
		}
		v, err := strconv.ParseInt(kv[1], 10, 64)
		if err != nil {
			continue
		}
		fields[kv[0]] = v
	}
	duration := fields["duration"]
	bytes := fields["bytes"]
	var throughput int64
	if duration > 0 {
		throughput = bytes / duration
	}
	return &aretev1alpha1.FullRetrievalStatus{
		DurationSeconds:       duration,
		BytesTransferred:      bytes,
		ThroughputBytesPerSec: throughput,
		ObjectsRetrieved:      fields["objects"],
		FailedObjects:         fields["failed"],
		TriggerSource:         aretev1alpha1.TriggerSourceScheduled,
	}
}
