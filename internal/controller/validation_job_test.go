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
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

func defaultJobResources(t *testing.T) corev1.ResourceRequirements {
	t.Helper()
	res, err := ParseValidationJobResources(DefaultValidationJobResources)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// spawnEveryLevel creates one Job per level and returns them by level.
func spawnEveryLevel(t *testing.T, r *BackupRepositoryReconciler, br *aretev1alpha1.BackupRepository) map[string]*batchv1.Job {
	t.Helper()
	ctx := context.Background()
	e2, err := r.spawnE2Job(ctx, br)
	if err != nil {
		t.Fatal(err)
	}
	e3, err := r.spawnE3Job(ctx, br, nil)
	if err != nil {
		t.Fatal(err)
	}
	e4, err := r.spawnE4Job(ctx, br, true)
	if err != nil {
		t.Fatal(err)
	}
	return map[string]*batchv1.Job{labelLevelE2: e2, labelLevelE3: e3, labelLevelE4: e4}
}

func e4Repository() *aretev1alpha1.BackupRepository {
	br := jobTestRepository()
	br.Spec.FullRetrievalStorageClass = new("fast")
	br.Spec.FullRetrievalPVCSize = new(resource.MustParse("10Gi"))
	return br
}

func TestValidationJobs_PodSettings(t *testing.T) {
	r := jobTestReconciler(t)
	r.JobResources = defaultJobResources(t)
	br := e4Repository()

	for level, job := range spawnEveryLevel(t, r, br) {
		t.Run(level, func(t *testing.T) {
			wantDeadline := int64(1800)
			if level == labelLevelE4 {
				wantDeadline = 3600
			}
			if *job.Spec.BackoffLimit != 0 || *job.Spec.TTLSecondsAfterFinished != 600 ||
				*job.Spec.ActiveDeadlineSeconds != wantDeadline {
				t.Errorf("backoffLimit=%d ttl=%d deadline=%d", *job.Spec.BackoffLimit,
					*job.Spec.TTLSecondsAfterFinished, *job.Spec.ActiveDeadlineSeconds)
			}
			if !metav1.IsControlledBy(job, br) {
				t.Error("the Job is not controlled by the BackupRepository")
			}
			rules := job.Spec.PodFailurePolicy.Rules
			if len(rules) != 1 || rules[0].Action != batchv1.PodFailurePolicyActionIgnore ||
				rules[0].OnPodConditions[0].Type != corev1.DisruptionTarget {
				t.Errorf("an evicted pod must not count as a failure: %+v", rules)
			}

			pod := job.Spec.Template
			if pod.Labels[labelOwnerName] != br.Name || pod.Labels[labelLevel] != level {
				t.Errorf("pod labels = %v", pod.Labels)
			}
			if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
				t.Error("a service account token is mounted")
			}
			if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
				t.Errorf("restartPolicy = %s", pod.Spec.RestartPolicy)
			}
			if psc := pod.Spec.SecurityContext; !*psc.RunAsNonRoot || psc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
				t.Errorf("pod security context = %+v", psc)
			}

			checkValidatorContainer(t, pod.Spec)
		})
	}
}

func checkValidatorContainer(t *testing.T, pod corev1.PodSpec) {
	t.Helper()
	c := pod.Containers[0]
	sc := c.SecurityContext
	if sc.ReadOnlyRootFilesystem == nil || !*sc.ReadOnlyRootFilesystem {
		t.Error("the root file system is writable")
	}
	if *sc.AllowPrivilegeEscalation || !*sc.RunAsNonRoot || sc.Privileged != nil ||
		len(sc.Capabilities.Drop) != 1 || sc.Capabilities.Drop[0] != "ALL" || len(sc.Capabilities.Add) != 0 {
		t.Errorf("container security context = %+v", sc)
	}
	if c.VolumeMounts[0].MountPath != "/tmp" || pod.Volumes[0].EmptyDir == nil {
		t.Error("the validators need a writable /tmp")
	}

	if _, limited := c.Resources.Limits[corev1.ResourceCPU]; limited {
		t.Error("a CPU limit only makes a validation slower")
	}
	if got := c.Resources.Limits.Memory().String(); got != "2Gi" {
		t.Errorf("memory limit = %s", got)
	}
	if c.Resources.Requests.Cpu().IsZero() || c.Resources.Requests.Memory().IsZero() {
		t.Errorf("requests = %v", c.Resources.Requests)
	}
	if i := envIndex(c.Env, "GOMEMLIMIT"); i < 0 || c.Env[i].Value != "1932735276" {
		t.Errorf("GOMEMLIMIT must be 90%% of the memory limit: %+v", c.Env)
	}
}

func TestValidationJobs_WithoutMemoryLimit(t *testing.T) {
	r := jobTestReconciler(t)
	job, err := r.spawnE2Job(context.Background(), jobTestRepository())
	if err != nil {
		t.Fatal(err)
	}
	if envIndex(job.Spec.Template.Spec.Containers[0].Env, "GOMEMLIMIT") >= 0 {
		t.Error("GOMEMLIMIT set without a memory limit")
	}
}

func TestParseValidationJobResources(t *testing.T) {
	for raw, wantErr := range map[string]string{
		DefaultValidationJobResources: "",
		`{}`:                          "",
		`{"limits":{"memory":"8Gi"}}`: "",
		`{"requests":{"ephemeral-storage":"1Gi"}}`:                "",
		`{"limit":{"memory":"8Gi"}}`:                              "unknown field",
		`{"limits":{"memory":"64Mi"}}`:                            "below the minimum",
		`{"limits":{"memory":"2"}}`:                               "below the minimum",
		`{"limits":{"memory":"-1Gi"}}`:                            "greater than zero",
		`{"limits":{"memory":"much"}}`:                            "parse",
		`{"limits":{"nvidia.com/gpu":"1"}}`:                       "not supported",
		`{"requests":{"memory":"3Gi"},"limits":{"memory":"2Gi"}}`: "larger than its limit",
		`{"claims":[{"name":"x"}]}`:                               "claims",
		`not json`:                                                "parse",
	} {
		_, err := ParseValidationJobResources(raw)
		switch {
		case wantErr == "" && err != nil:
			t.Errorf("%s: %v", raw, err)
		case wantErr != "" && (err == nil || !strings.Contains(err.Error(), wantErr)):
			t.Errorf("%s: got %v, want an error containing %q", raw, err, wantErr)
		}
	}
}

// ----- the volume of a full retrieval -----

func TestE4Volume_BelongsToThePod(t *testing.T) {
	r := jobTestReconciler(t)
	job := spawnEveryLevel(t, r, e4Repository())[labelLevelE4]

	var work *corev1.Volume
	for i, v := range job.Spec.Template.Spec.Volumes {
		if v.PersistentVolumeClaim != nil {
			t.Fatalf("the Job mounts the claim %q, which outlives it and may hold old data", v.PersistentVolumeClaim.ClaimName)
		}
		if v.Name == e4WorkVolumeName {
			work = &job.Spec.Template.Spec.Volumes[i]
		}
	}
	if work == nil || work.Ephemeral == nil {
		t.Fatalf("no ephemeral work volume: %+v", work)
	}
	spec := work.Ephemeral.VolumeClaimTemplate.Spec
	if *spec.StorageClassName != "fast" || spec.Resources.Requests.Storage().String() != "10Gi" {
		t.Errorf("volume = %+v", spec)
	}
	mounts := job.Spec.Template.Spec.Containers[0].VolumeMounts
	if len(mounts) != 2 || mounts[1].Name != e4WorkVolumeName || mounts[1].MountPath != e4WorkDir {
		t.Errorf("mounts = %+v", mounts)
	}

	var claims corev1.PersistentVolumeClaimList
	if err := r.List(context.Background(), &claims); err != nil {
		t.Fatal(err)
	}
	if len(claims.Items) != 0 {
		t.Errorf("arete created %d claims itself; nothing would delete them", len(claims.Items))
	}
}

func TestRemoveLegacyE4Claim(t *testing.T) {
	br := e4Repository()
	claim := func(change func(*corev1.PersistentVolumeClaim)) *corev1.PersistentVolumeClaim {
		pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
			Name: "arete-e4-" + br.Name, Namespace: jobTestNamespace, UID: "claim",
			Labels: map[string]string{labelOwnerName: br.Name, labelLevel: labelLevelE4},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: aretev1alpha1.GroupVersion.String(), Kind: "BackupRepository",
				Name: br.Name, UID: br.UID, Controller: new(true),
			}},
		}}
		change(pvc)
		return pvc
	}
	for name, tc := range map[string]struct {
		change      func(*corev1.PersistentVolumeClaim)
		wantDeleted bool
	}{
		"left by an earlier version": {func(*corev1.PersistentVolumeClaim) {}, true},
		"created by someone else":    {func(p *corev1.PersistentVolumeClaim) { p.OwnerReferences, p.Labels = nil, nil }, false},
		"only labelled like ours":    {func(p *corev1.PersistentVolumeClaim) { p.OwnerReferences = nil }, false},
		"owned but not labelled":     {func(p *corev1.PersistentVolumeClaim) { p.Labels = nil }, false},
		"of another repository": {func(p *corev1.PersistentVolumeClaim) {
			p.OwnerReferences[0].UID = types.UID("22222222-2222-2222-2222-222222222222")
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			pvc := claim(tc.change)
			r := jobTestReconciler(t, pvc)
			if err := r.removeLegacyE4Claim(context.Background(), br); err != nil {
				t.Fatal(err)
			}
			err := r.Get(context.Background(), client.ObjectKeyFromObject(pvc), &corev1.PersistentVolumeClaim{})
			if gone := apierrors.IsNotFound(err); gone != tc.wantDeleted {
				t.Errorf("deleted=%v, want %v (err=%v)", gone, tc.wantDeleted, err)
			}
		})
	}
}

// ----- runs without a verdict -----

// killedPod is the pod of a Job whose validator ended with the given reason.
func killedPod(job *batchv1.Job, reason string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: job.Name + "-abcde", Namespace: job.Namespace, Labels: map[string]string{jobNameLabel: job.Name},
		},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name:  validatorContainerName,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: reason}},
		}}},
	}
}

func failedJobWithLimit(level string, br *aretev1alpha1.BackupRepository) *batchv1.Job {
	job := finishedJob(level+"-failed", level, br, time.Now().Add(-2*time.Minute), false)
	job.Spec.Template.Spec.Containers = []corev1.Container{{
		Name: validatorContainerName,
		Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
		},
	}}
	return job
}

// resultOf ingests the finished Job of a level.
func resultOf(r *BackupRepositoryReconciler, br *aretev1alpha1.BackupRepository, level string) *metav1.Condition {
	ctx := context.Background()
	switch level {
	case labelLevelE2:
		return r.processE2(ctx, br, time.Time{}, false, false).completedResult
	case labelLevelE3:
		return r.processE3(ctx, br, nil, time.Time{}, false, false).completedResult
	}
	return r.processE4(ctx, br, false, false).completedResult
}

var conditionOfLevel = map[string]string{
	labelLevelE2: aretev1alpha1.ConditionMetadataValid,
	labelLevelE3: aretev1alpha1.ConditionSampledIntegrityValid,
	labelLevelE4: aretev1alpha1.ConditionFullRetrievalCompleted,
}

func TestOutOfMemory_IsNotAnInvalidBackup(t *testing.T) {
	for level, condType := range conditionOfLevel {
		t.Run(level, func(t *testing.T) {
			br := e4Repository()
			job := failedJobWithLimit(level, br)
			r := jobTestReconciler(t, job, killedPod(job, containerReasonOOMKilled))

			got := resultOf(r, br, level)
			if got == nil || got.Status != metav1.ConditionUnknown || got.Reason != aretev1alpha1.ReasonValidatorOutOfMemory {
				t.Fatalf("got %+v, want Unknown/%s", got, aretev1alpha1.ReasonValidatorOutOfMemory)
			}
			if !strings.Contains(got.Message, "ran out of memory") || !strings.Contains(got.Message, "2Gi") {
				t.Errorf("message = %q", got.Message)
			}

			// A problem that was found before is still there, however often
			// later runs give no result.
			known := metav1.Condition{Type: condType, Status: metav1.ConditionFalse,
				Reason: aretev1alpha1.ReasonMetadataValidationFailed, Message: "pack 0815 is damaged"}
			for range 3 {
				br.Status.Conditions = []metav1.Condition{known}
				got = resultOf(r, br, level)
				if got.Status != metav1.ConditionFalse || got.Reason != known.Reason {
					t.Fatalf("a known problem was replaced: %+v", got)
				}
				known.Message = got.Message
			}
			if strings.Count(got.Message, "ran out of memory") != 1 || !strings.HasPrefix(got.Message, "pack 0815 is damaged") {
				t.Errorf("message = %q", got.Message)
			}
		})
	}
}

func TestFailedRun_VerdictOfTheValidatorStays(t *testing.T) {
	br := jobTestRepository()
	job := failedJobWithLimit(labelLevelE2, br)
	r := jobTestReconciler(t, job, killedPod(job, "Error"))
	got := resultOf(r, br, labelLevelE2)
	if got == nil || got.Status != metav1.ConditionFalse || got.Reason != aretev1alpha1.ReasonMetadataValidationFailed {
		t.Fatalf("got %+v, want False/%s", got, aretev1alpha1.ReasonMetadataValidationFailed)
	}
}

func TestFailedRun_DeadlineSaysSo(t *testing.T) {
	br := jobTestRepository()
	job := failedJobWithLimit(labelLevelE3, br)
	job.Spec.ActiveDeadlineSeconds = new(int64(1800))
	job.Status.Conditions[0].Reason = batchv1.JobReasonDeadlineExceeded
	got := resultOf(jobTestReconciler(t, job), br, labelLevelE3)
	if got == nil || got.Status != metav1.ConditionUnknown ||
		got.Reason != aretev1alpha1.ReasonValidationDeadlineExceeded {
		t.Fatalf("got %+v, want Unknown/%s", got, aretev1alpha1.ReasonValidationDeadlineExceeded)
	}
	if !strings.Contains(got.Message, "30m0s") {
		t.Errorf("message = %q", got.Message)
	}
}

// Pods are not cached. One unanswered request must not turn "out of memory"
// into "invalid".
func TestOutOfMemory_SurvivesAFailedRequest(t *testing.T) {
	br := jobTestRepository()
	job := failedJobWithLimit(labelLevelE2, br)
	r := jobTestReconciler(t, job, killedPod(job, containerReasonOOMKilled))
	failures := 1
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
			if _, ok := l.(*corev1.PodList); ok && failures > 0 {
				failures--
				return errors.New("etcdserver: request timed out")
			}
			return c.List(ctx, l, opts...)
		},
	})
	if got := r.runOutOfMemory(context.Background(), job); got == nil {
		t.Fatal("the reason was lost")
	}
}

// The decision between "initialise empty" and "restore" reads the backup
// timestamp, the inventory and Healthy. A run without a verdict, or one that
// waits, must not move it towards "empty".
func TestRestoreDecision_UnaffectedByRunsWithoutVerdict(t *testing.T) {
	r, br := waitingRepository(t, "decision", runningJobOf(namedRepository("other", time.Hour)))
	oomJob := failedJobWithLimit(labelLevelE2, br)
	oomJob.Labels[labelOwnerName] = br.Name
	for _, o := range []client.Object{oomJob, killedPod(oomJob, containerReasonOOMKilled)} {
		o.SetResourceVersion("")
		if err := r.Create(context.Background(), o); err != nil {
			t.Fatal(err)
		}
	}
	reconcileOnce(t, r, br.Name)

	var got aretev1alpha1.BackupRepository
	if err := r.Get(context.Background(), client.ObjectKeyFromObject(br), &got); err != nil {
		t.Fatal(err)
	}
	validation := apimeta.FindStatusCondition(got.Status.Conditions, aretev1alpha1.ConditionValidationHealthy)
	if validation == nil || validation.Status != metav1.ConditionUnknown {
		t.Errorf("ValidationHealthy must be Unknown after an unfinished validation: %+v", validation)
	}
	if got.Status.ClaimedLastSuccessfulBackup == nil || got.Status.ObservedInventory == nil {
		t.Error("the unfinished run erased what is known about the backups")
	}
	if state := deriveBRState(&got); state != brStateDegraded {
		t.Errorf("state = %s, want %s", state, brStateDegraded)
	}
}
