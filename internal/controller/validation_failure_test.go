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
	"cmp"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// failedPod returns a pod whose validator container ended as given.
func failedPod(ended corev1.ContainerStateTerminated) *corev1.Pod {
	p := &corev1.Pod{}
	p.Name, p.Namespace = "validator-pod", jobTestNamespace
	p.Status.Phase = corev1.PodFailed
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: validatorContainerName, State: corev1.ContainerState{Terminated: &ended},
	}}
	return p
}

// waitingPod returns a scheduled pod whose validator container waits.
func waitingPod(reason, message string) *corev1.Pod {
	p := &corev1.Pod{}
	p.Name, p.Namespace = "validator-pod", jobTestNamespace
	p.Status.Phase = corev1.PodPending
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}}
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  validatorContainerName,
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}},
	}}
	return p
}

func unschedulablePod(message string) *corev1.Pod {
	p := &corev1.Pod{}
	p.Name, p.Namespace = "validator-pod", jobTestNamespace
	p.Status.Phase = corev1.PodPending
	p.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
		Reason: corev1.PodReasonUnschedulable, Message: message,
	}}
	return p
}

func TestExplainFailedJob(t *testing.T) {
	jobFailedBecause := func(reason string) *batchv1.Job {
		j := finishedJob("e2-failed", labelLevelE2, jobTestRepository(), time.Now(), false)
		j.Status.Conditions[0].Reason = reason
		j.Spec.ActiveDeadlineSeconds = new(int64(1800))
		return j
	}
	exit := func(code int32, reason string) *corev1.Pod {
		return failedPod(corev1.ContainerStateTerminated{ExitCode: code, Reason: reason})
	}
	evicted := exit(143, "Error")
	evicted.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue,
		Reason: corev1.PodReasonTerminationByKubelet, Message: "node was low on memory",
	}}
	rejectedByKubelet := &corev1.Pod{Status: corev1.PodStatus{
		Phase: corev1.PodFailed, Reason: "UnexpectedAdmissionError", Message: "allocate failed",
	}}
	waited := condUnknown(aretev1alpha1.ReasonValidatorPodUnschedulable, "0/3 nodes are available")

	const (
		backoff  = batchv1.JobReasonBackoffLimitExceeded
		deadline = batchv1.JobReasonDeadlineExceeded
	)
	fullRetrieval := jobFailedBecause(backoff)
	fullRetrieval.Labels[labelLevel] = labelLevelE4
	cases := []struct {
		name     string
		job      *batchv1.Job
		pod      *corev1.Pod
		previous *metav1.Condition
		format   aretev1alpha1.BackupFormat // restic when empty

		reason, contains string // no reason: the repository was rejected
	}{
		{name: "the validator exits with an error", job: jobFailedBecause(backoff), pod: exit(1, "Error")},
		{name: "the validator crashes while reading", job: jobFailedBecause(backoff), pod: exit(139, "Error")},
		{name: "restic: wrong password", job: jobFailedBecause(backoff), pod: exit(12, "Error")},
		{name: "restic: somebody else holds the lock", job: jobFailedBecause(backoff), pod: exit(11, "Error"),
			reason: aretev1alpha1.ReasonRepositoryLocked, contains: "exit code 11"},
		{name: "wal-g gives 11 no meaning", job: jobFailedBecause(backoff), pod: exit(11, "Error"),
			format: aretev1alpha1.BackupFormatWalg},
		{name: "E4: the volume is full", job: fullRetrieval, pod: exit(28, "Error"),
			format: aretev1alpha1.BackupFormatWalg,
			reason: aretev1alpha1.ReasonValidatorVolumeFull, contains: "fullRetrievalPVCSize"},
		{name: "the other levels give 28 no meaning", job: jobFailedBecause(backoff), pod: exit(28, "Error")},
		{name: "out of memory", job: jobFailedBecause(backoff), pod: exit(137, "OOMKilled"),
			reason: aretev1alpha1.ReasonValidatorOutOfMemory},
		{name: "killed by a signal", job: jobFailedBecause(backoff), pod: exit(137, "Error"),
			reason: aretev1alpha1.ReasonValidationInterrupted, contains: "exit code 137"},
		{name: "evicted", job: jobFailedBecause(backoff), pod: evicted,
			reason: aretev1alpha1.ReasonValidationInterrupted, contains: "node was low on memory"},
		{name: "rejected by the kubelet", job: jobFailedBecause(backoff), pod: rejectedByKubelet,
			reason: aretev1alpha1.ReasonValidationInterrupted, contains: "allocate failed"},
		{name: "the validator is not in the image", job: jobFailedBecause(backoff), pod: exit(127, "Error"),
			reason: aretev1alpha1.ReasonValidatorConfigError, contains: "127"},
		{name: "the pod is gone", job: jobFailedBecause(backoff),
			reason: aretev1alpha1.ReasonValidationResultLost, contains: "pod is gone"},
		{name: "deadline while running", job: jobFailedBecause(deadline), previous: goodResult,
			reason: aretev1alpha1.ReasonValidationDeadlineExceeded, contains: "30m0s"},
		{name: "deadline while running after a slow start", job: jobFailedBecause(deadline),
			previous: condUnknown(aretev1alpha1.ReasonValidationPending, ""),
			reason:   aretev1alpha1.ReasonValidationDeadlineExceeded},
		{name: "deadline without ever starting: the known cause stays", job: jobFailedBecause(deadline), previous: waited,
			reason: aretev1alpha1.ReasonValidatorPodUnschedulable, contains: "0/3 nodes are available"},
		{name: "the same after a rejection", job: jobFailedBecause(deadline),
			previous: replaceResult(condFalse(aretev1alpha1.ReasonMetadataValidationFailed, "bad"), waited),
			reason:   aretev1alpha1.ReasonValidatorPodUnschedulable, contains: "0/3 nodes are available"},
		{name: "the same after the result expired", job: jobFailedBecause(deadline),
			previous: keepNote(condUnknown(aretev1alpha1.ReasonValidationOverdue, "expired"), withNoAnswer(goodResult, waited, false)),
			reason:   aretev1alpha1.ReasonValidatorPodUnschedulable, contains: "0/3 nodes are available"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := explainFailedJob(cmp.Or(tc.format, aretev1alpha1.BackupFormatRestic), tc.job, tc.pod, tc.previous)
			if got == nil {
				got = &noAnswer{}
			}
			if got.reason != tc.reason || !strings.Contains(got.message, tc.contains) {
				t.Errorf("got %+v, want reason %q and a message with %q", got, tc.reason, tc.contains)
			}
		})
	}
}

// activeJob returns an E2 Job of br in progress, created at the given time.
func activeJob(br *aretev1alpha1.BackupRepository, created time.Time) *batchv1.Job {
	j := finishedJob("e2-active", labelLevelE2, br, created, true)
	j.UID = types.UID("job-uid")
	j.CreationTimestamp = metav1.NewTime(created)
	j.Annotations = map[string]string{annotationLocation: repositoryLocation(br.Spec)}
	j.Status = batchv1.JobStatus{Active: 1}
	return j
}

func warningEvent(uid types.UID, reason, message string, at time.Time) *corev1.Event {
	e := &corev1.Event{Type: corev1.EventTypeWarning, Reason: reason, Message: message, LastTimestamp: metav1.NewTime(at)}
	e.Name, e.Namespace = strings.ToLower(reason)+"-"+string(uid), jobTestNamespace
	e.InvolvedObject.UID = uid
	return e
}

// eventReconciler is jobTestReconciler with the index the fake client needs
// to answer the field selector on events.
func eventReconciler(t *testing.T, objs ...client.Object) *BackupRepositoryReconciler {
	t.Helper()
	r := jobTestReconciler(t)
	r.Client = fake.NewClientBuilder().WithScheme(r.Scheme).WithObjects(objs...).
		WithIndex(&corev1.Event{}, "involvedObject.uid", func(o client.Object) []string {
			return []string{string(o.(*corev1.Event).InvolvedObject.UID)}
		}).Build()
	return r
}

func TestProcessE2_ValidatorDoesNotStart(t *testing.T) {
	now := time.Now()
	if podStartGrace > jobActiveDeadline/2 {
		t.Errorf("podStartGrace = %v: the cause has to be reported well before the Job's deadline (%v) removes the pod",
			podStartGrace, jobActiveDeadline)
	}
	forJob := func(p *corev1.Pod) *corev1.Pod {
		p.UID = types.UID("pod-uid")
		p.Labels = map[string]string{"job-name": "e2-active"}
		return p
	}
	cases := []struct {
		name             string
		pod              *corev1.Pod
		event            *corev1.Event
		reason, contains string
	}{
		{"no pod: the quota is exhausted", nil,
			warningEvent("job-uid", "FailedCreate", `Error creating: pods "x" is forbidden: exceeded quota: small`, now),
			aretev1alpha1.ReasonValidatorPodMissing, "exceeded quota: small"},
		{"no pod and no event", nil, nil, aretev1alpha1.ReasonValidatorPodMissing, "has not created a pod"},
		{"unschedulable", unschedulablePod("0/3 nodes are available: 3 Insufficient cpu."), nil,
			aretev1alpha1.ReasonValidatorPodUnschedulable, "3 Insufficient cpu"},
		{"image", waitingPod("ImagePullBackOff", `Back-off pulling image "restic:test"`), nil,
			aretev1alpha1.ReasonValidatorImagePullFailed, "restic:test"},
		{"secret", waitingPod("CreateContainerConfigError", "couldn't find key RESTIC_PASSWORD in Secret tenant/creds"), nil,
			aretev1alpha1.ReasonValidatorConfigError, "couldn't find key RESTIC_PASSWORD"},
		{"volume", waitingPod("ContainerCreating", ""),
			warningEvent("pod-uid", "FailedMount", `MountVolume.SetUp failed for volume "work"`, now),
			aretev1alpha1.ReasonValidatorVolumeUnavailable, `volume "work"`},
		{"anything else", waitingPod("ContainerCreating", ""),
			warningEvent("pod-uid", "FailedCreatePodSandBox", "network not ready", now),
			aretev1alpha1.ReasonValidatorPodNotStarted, "network not ready"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run := func(age time.Duration) e2Outcome {
				br := provenAt(now.Add(-7 * time.Hour))
				objs := []client.Object{activeJob(br, now.Add(-age))}
				if tc.pod != nil {
					pod := forJob(tc.pod.DeepCopy())
					pod.CreationTimestamp = metav1.NewTime(now.Add(-age))
					objs = append(objs, pod)
				}
				if tc.event != nil {
					objs = append(objs, tc.event.DeepCopy(),
						warningEvent("someone-else", "Unrelated", "not about this Job", now.Add(time.Minute)))
				}
				return eventReconciler(t, objs...).processE2(context.Background(), br, time.Time{}, false, false)
			}

			// A minute is normal: no change, but a look before the next probe.
			early := run(time.Minute)
			if early.notRun != nil || early.recheckAfter <= 0 || early.recheckAfter > podStartGrace {
				t.Fatalf("after one minute: %+v", early.levelOutcome)
			}
			late := run(podStartGrace + time.Minute)
			wantCond(t, late.notRun, metav1.ConditionUnknown, tc.reason)
			if !strings.Contains(late.notRun.Message, tc.contains) || !strings.Contains(late.notRun.Message, "last proven good at") {
				t.Errorf("message = %q", late.notRun.Message)
			}
		})
	}

	// Drained nodes and evictions replace the pod of a Job that has been
	// running for a while.
	t.Run("a replaced pod gets the same time", func(t *testing.T) {
		br := provenAt(now.Add(-7 * time.Hour))
		created := warningEvent("job-uid", eventPodCreated, "Created pod: e2-active-abcde", now.Add(-20*time.Minute))
		created.Type = corev1.EventTypeNormal
		job := activeJob(br, now.Add(-20*time.Minute))

		gone := eventReconciler(t, job.DeepCopy(), created.DeepCopy()).
			processE2(context.Background(), br, time.Time{}, false, false)
		if gone.notRun != nil || gone.recheckAfter <= 0 {
			t.Errorf("the old pod is gone and the new one not there yet: %+v", gone.levelOutcome)
		}

		pod := forJob(waitingPod("ContainerCreating", ""))
		pod.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))
		replaced := eventReconciler(t, job.DeepCopy(), created.DeepCopy(), pod).
			processE2(context.Background(), br, time.Time{}, false, false)
		if replaced.notRun != nil || replaced.recheckAfter <= 0 {
			t.Errorf("the new pod has only just been created: %+v", replaced.levelOutcome)
		}

		refused := warningEvent("job-uid", "FailedCreate", "exceeded quota: small", now)
		late := eventReconciler(t, job.DeepCopy(), created.DeepCopy(), refused).
			processE2(context.Background(), br, time.Time{}, false, false)
		wantCond(t, late.notRun, metav1.ConditionUnknown, aretev1alpha1.ReasonValidatorPodMissing)
	})

	t.Run("a running validator is left alone", func(t *testing.T) {
		br := provenAt(now.Add(-7 * time.Hour))
		pod := forJob(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: jobTestNamespace}})
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: validatorContainerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		out := eventReconciler(t, activeJob(br, now.Add(-20*time.Minute)), pod).
			processE2(context.Background(), br, time.Time{}, false, false)
		if out.notRun != nil || !out.running || out.recheckAfter != 0 {
			t.Fatalf("%+v", out.levelOutcome)
		}
	})
}

// refusing makes every Create of an object of the given kind fail.
func refusing(r *BackupRepositoryReconciler, objs []client.Object, match func(client.Object) bool, err error) {
	r.Client = fake.NewClientBuilder().WithScheme(r.Scheme).WithObjects(objs...).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if match(obj) {
					return err
				}
				return c.Create(ctx, obj, opts...)
			},
		}).Build()
}

func isJob(o client.Object) bool { _, ok := o.(*batchv1.Job); return ok }

func TestLevels_JobCannotBeCreated(t *testing.T) {
	ctx := context.Background()
	jobs := schema.GroupResource{Group: "batch", Resource: "jobs"}
	quota := apierrors.NewForbidden(jobs, "arete-e2-x", errors.New("exceeded quota: small, used: count/jobs.batch=1"))
	noNamespace := apierrors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, jobTestNamespace)
	webhook := apierrors.NewInternalError(errors.New(
		`failed calling webhook "x": Post "https://hook.example.com/v?token=s3cr3t": EOF`))

	t.Run("refused by the API server", func(t *testing.T) {
		for want, err := range map[string]error{
			"exceeded quota": quota, `namespaces "tenant" not found`: noNamespace, "failed calling webhook": webhook,
		} {
			br := provenAt(time.Now().Add(-7 * time.Hour))
			r := jobTestReconciler(t)
			refusing(r, nil, isJob, err)
			out := r.processE2(ctx, br, time.Time{}, false, true)
			wantCond(t, out.notRun, metav1.ConditionUnknown, aretev1alpha1.ReasonValidationJobRefused)
			if out.jobActive || !strings.Contains(out.notRun.Message, want) || strings.Contains(out.notRun.Message, "s3cr3t") {
				t.Errorf("outcome = %+v, message = %q", out.levelOutcome, out.notRun.Message)
			}
		}
	})

	t.Run("no validator image configured", func(t *testing.T) {
		br := provenAt(time.Now().Add(-7 * time.Hour))
		r := jobTestReconciler(t)
		r.ValidatorImages = ValidatorImages{}
		wantCond(t, r.processE2(ctx, br, time.Time{}, false, true).notRun,
			metav1.ConditionUnknown, aretev1alpha1.ReasonValidatorImageMissing)
	})

	t.Run("E3 without anything to sample", func(t *testing.T) {
		br := provenAt(time.Now().Add(-7 * time.Hour))
		br.Spec.Format = aretev1alpha1.BackupFormatWalg
		noWAL := func() (*fullListing, error) { return &fullListing{}, nil }
		out := jobTestReconciler(t).processE3(ctx, br, noWAL, time.Time{}, false, true)
		wantCond(t, out.notRun, metav1.ConditionUnknown, aretev1alpha1.ReasonValidationSetupFailed)
	})

	t.Run("E3 waits for the listing it draws its sample from", func(t *testing.T) {
		br := provenAt(time.Now().Add(-7 * time.Hour))
		br.Spec.Format = aretev1alpha1.BackupFormatWalg
		queued := func() (*fullListing, error) { return nil, errListingQueued }
		out := jobTestReconciler(t).processE3(ctx, br, queued, time.Time{}, false, true)
		if out.notRun != nil || out.wait == nil || out.wait.reason != waitListingPending {
			t.Errorf("waiting for a turn must not make a good result Unknown: %+v", out)
		}
	})

	t.Run("E4 requested without a storage class", func(t *testing.T) {
		br := provenAt(time.Now().Add(-7 * time.Hour))
		requestE4(br)
		out := jobTestReconciler(t).processE4(ctx, br, true, true)
		wantCond(t, out.notRun, metav1.ConditionUnknown, aretev1alpha1.ReasonValidationSetupFailed)
	})
}

// Every Job that ended is an attempt, whatever became of it: the next one comes
// after a pause, and the message says once when the repository was last proven
// good.
func TestProcessE2_EveryEndedJobIsAnAttempt(t *testing.T) {
	ctx := context.Background()
	const deadline, backoff = batchv1.JobReasonDeadlineExceeded, batchv1.JobReasonBackoffLimitExceeded
	for name, tc := range map[string]struct {
		failed, waited, want string
		pod                  *corev1.Pod
	}{
		"stopped at the deadline": {failed: deadline, want: aretev1alpha1.ReasonValidationDeadlineExceeded},
		"never started": {failed: deadline, waited: aretev1alpha1.ReasonValidatorImagePullFailed,
			want: aretev1alpha1.ReasonValidatorImagePullFailed},
		"could not be executed": {failed: backoff, want: aretev1alpha1.ReasonValidatorConfigError,
			pod: failedPod(corev1.ContainerStateTerminated{ExitCode: 127, Reason: "Error"})},
	} {
		t.Run(name, func(t *testing.T) {
			br := provenAt(time.Now().Add(-7 * time.Hour))
			if tc.waited != "" {
				setCond(br, aretev1alpha1.ConditionMetadataValid, withNoAnswer(goodResult,
					condUnknown(tc.waited, "ErrImagePull; "+e2Level(br).proven()), false))
			}
			job := finishedJob("e2-failed", labelLevelE2, br, time.Now().Add(-time.Minute), false)
			job.Status.Conditions[0].Reason = tc.failed
			objs := []client.Object{job}
			if tc.pod != nil {
				tc.pod.Labels = map[string]string{jobNameLabel: job.Name}
				objs = append(objs, tc.pod)
			}

			r := jobTestReconciler(t, objs...)
			out := r.processE2(ctx, br, time.Time{}, false, true)
			wantCond(t, out.completedResult, metav1.ConditionUnknown, tc.want)
			if n := strings.Count(out.completedResult.Message, "last proven good at"); n != 1 {
				t.Errorf("message = %q", out.completedResult.Message)
			}
			if n := countJobs(t, r); n != 1 {
				t.Errorf("the next attempt started without a pause: %d Jobs", n)
			}
			recordRun(&br.Status.VerifiedLastValidationAt, &br.Status.VerifiedLastSuccessfulValidationAt, out.levelOutcome)
			if since := time.Since(br.Status.VerifiedLastValidationAt.Time); since > 2*time.Minute {
				t.Errorf("the attempt was not recorded: last one %v ago", since)
			}
		})
	}
}

func TestRequeueAfter(t *testing.T) {
	br := provenAt(time.Now())
	br.Spec.ProbeInterval.Duration = time.Hour
	if got := requeueAfter(br, levelOutcome{}, levelOutcome{}); got != time.Hour {
		t.Errorf("got %v", got)
	}
	if got := requeueAfter(br, levelOutcome{}, levelOutcome{recheckAfter: 10 * time.Minute}); got != 10*time.Minute {
		t.Errorf("got %v", got)
	}
	setCond(br, aretev1alpha1.ConditionMetadataValid, condFalse(aretev1alpha1.ReasonMetadataValidationFailed, "x"))
	br.Status.VerifiedLastSuccessfulValidationAt = nil
	if got := requeueAfter(br, levelOutcome{}); got < 9*time.Minute || got > 11*time.Minute {
		t.Errorf("a rejected repository is looked at again after %v, want when the run is repeated", got)
	}
	br.Spec.ProbeInterval.Duration = time.Minute
	if got := requeueAfter(br, levelOutcome{recheckAfter: 10 * time.Minute}); got != time.Minute {
		t.Errorf("got %v", got)
	}
}
