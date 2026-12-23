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
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
	aretemetrics "github.com/TobiasHofmaenner/arete/internal/metrics"
)

// The tests in this file follow the result of a validation Job through whole
// reconciles.

// neverValidated is a repository with E2 only, on which no validation has run.
func neverValidated(name string) *aretev1alpha1.BackupRepository {
	br := e2Only(name, time.Now())
	br.Status = aretev1alpha1.BackupRepositoryStatus{}
	return br
}

// runs returns how many finished runs of a level were counted with a result.
func (l *lifecycle) runs(level, result string) int {
	l.t.Helper()
	n := 0
	for _, labels := range seriesFor(l.t, aretemetrics.ValidationRunsTotal, l.name) {
		if labels["level"] == level && labels["result"] == result {
			n++
		}
	}
	return n
}

// pass moves everything recorded in status into the past, as if the given time
// had passed, and deletes the finished Jobs like their TTL does.
func (l *lifecycle) pass(d time.Duration) {
	l.t.Helper()
	l.deleteJobs()
	br := l.get()
	st := &br.Status
	times := []*metav1.Time{
		st.LastProbedAt, st.VerifiedLastValidationAt, st.VerifiedLastSuccessfulValidationAt,
		st.VerifiedLastSampledRetrievalAt, st.VerifiedLastSuccessfulSampledRetrievalAt,
		st.VerifiedLastSuccessfulFullRetrievalAt,
	}
	if st.LastFullRetrieval != nil {
		times = append(times, &st.LastFullRetrieval.CompletedAt)
	}
	for i := range st.Conditions {
		times = append(times, &st.Conditions[i].LastTransitionTime)
	}
	for _, t := range times {
		if t != nil {
			*t = metav1.NewTime(t.Add(-d))
		}
	}
	if err := l.r.Status().Update(context.Background(), br); err != nil {
		l.t.Fatal(err)
	}
}

// A rejection that had a passing cause must not stand for a whole interval.
func TestReconcile_RejectedRepositoryIsValidatedAgainSoon(t *testing.T) {
	l := startLifecycle(t, e2Only("again", time.Now().Add(-7*time.Hour)))
	l.reconcile()
	l.finish(labelLevelE2, 1, "Fatal: unable to open repository")
	wantCond(t, find(l.reconcile(), aretev1alpha1.ConditionMetadataValid),
		metav1.ConditionFalse, aretev1alpha1.ReasonMetadataValidationFailed)

	l.pass(50 * time.Minute)
	l.reconcile()
	if n := countJobs(t, l.r); n != 0 {
		t.Fatalf("started again after less than an hour: %d Jobs", n)
	}
	l.pass(11 * time.Minute)
	l.reconcile()
	l.finish(labelLevelE2, 0, "[]")
	wantCond(t, find(l.reconcile(), aretev1alpha1.ConditionHealthy), metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
}

// interrupt ends a level's Job the way a drained node or a lost pod does.
func (l *lifecycle) interrupt(level string) {
	l.t.Helper()
	j := l.job(level)
	j.Status.Conditions = []batchv1.JobCondition{{
		Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: batchv1.JobReasonBackoffLimitExceeded,
		LastTransitionTime: metav1.Now(),
	}}
	if err := l.r.Status().Update(context.Background(), j); err != nil {
		l.t.Fatal(err)
	}
}

func TestReconcile_InterruptedRunKeepsTheProofAndIsRepeated(t *testing.T) {
	l := startLifecycle(t, e2Only("interrupted", time.Now().Add(-6*time.Hour-time.Minute)))
	l.reconcile()
	l.interrupt(labelLevelE2)
	br := l.reconcile()
	c := find(br, aretev1alpha1.ConditionMetadataValid)
	wantCond(t, c, metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
	if attemptReason(c) != aretev1alpha1.ReasonValidationInterrupted {
		t.Errorf("message = %q, want it to mention the interrupted run", c.Message)
	}
	wantCond(t, find(br, aretev1alpha1.ConditionHealthy), metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
	l.wantEvents(eventValidationNoResult)
	l.reconcile()
	l.wantEvents() // reported once

	l.pass(61 * time.Minute)
	l.reconcile()
	l.finish(labelLevelE2, 0, "[]")
	br = l.reconcile()
	if c := find(br, aretev1alpha1.ConditionMetadataValid); c.Status != metav1.ConditionTrue || attemptReason(c) != "" {
		t.Errorf("after a good run: %+v", c)
	}
	l.wantEvents()

	// Interrupted every time: the proof runs out.
	l.pass(7 * time.Hour)
	l.reconcile()
	l.interrupt(labelLevelE2)
	l.reconcile()
	l.pass(2 * time.Hour)
	br = l.reconcile()
	wantCond(t, find(br, aretev1alpha1.ConditionHealthy), metav1.ConditionUnknown, aretev1alpha1.ReasonValidationOverdue)
}

func TestReconcile_LockedRepositoryIsNotRejected(t *testing.T) {
	l := startLifecycle(t, neverValidated("locked"))
	l.reconcile()
	l.finish(labelLevelE2, 11, "unable to create lock in backend: repository is already locked by PID 7 on backup-host")
	br := l.reconcile()
	wantCond(t, find(br, aretev1alpha1.ConditionMetadataValid), metav1.ConditionUnknown, aretev1alpha1.ReasonRepositoryLocked)
	if l.runs(labelLevelE2, runIncomplete) != 1 || l.runs(labelLevelE2, runRejected) != 0 {
		t.Error("a run without an answer was not counted as incomplete")
	}
}

// A validator that cannot reach the store exits with the same code as one
// that finds the repository damaged. What arete's own probe saw decides.
func TestReconcile_FailureWhileTheStoreWasUnreachable(t *testing.T) {
	const down = "ServiceUnavailable"
	failed := "Fatal: unable to open repository: Stat: 503 Service Unavailable"

	cases := map[string]struct {
		during func(l *lifecycle) // while the validator runs
		after  string             // the store's answer when the result is read
		status metav1.ConditionStatus
		reason string
	}{
		"unreachable when the result is read": {after: down,
			status: metav1.ConditionUnknown, reason: aretev1alpha1.ReasonS3Unreachable},
		"unreachable at a probe during the run": {
			during: func(l *lifecycle) { l.s3.bucketErr = down; l.reconcile() },
			status: metav1.ConditionUnknown, reason: aretev1alpha1.ReasonS3Unreachable},
		"always reachable": {
			status: metav1.ConditionFalse, reason: aretev1alpha1.ReasonMetadataValidationFailed},
		"only arete's credentials were missing during the run": {
			during: func(l *lifecycle) {
				br := l.get()
				setCond(br, aretev1alpha1.ConditionReachable, condFalse(aretev1alpha1.ReasonCredentialsUnavailable, "no Secret"))
				if err := l.r.Status().Update(t.Context(), br); err != nil {
					t.Fatal(err)
				}
			},
			status: metav1.ConditionFalse, reason: aretev1alpha1.ReasonMetadataValidationFailed},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			l := startLifecycle(t, neverValidated("store-outage"))
			l.reconcile()
			if tc.during != nil {
				tc.during(l)
			}
			l.s3.bucketErr = tc.after
			l.finish(labelLevelE2, 1, failed)
			br := l.reconcile()
			wantCond(t, find(br, aretev1alpha1.ConditionMetadataValid), tc.status, tc.reason)
			if br.Status.VerifiedLastValidationAt == nil {
				t.Error("the run was not recorded")
			}
			want := runIncomplete
			if tc.status == metav1.ConditionFalse {
				want = runRejected
			}
			if l.runs(labelLevelE2, want) != 1 {
				t.Errorf("the run was not counted as %s", want)
			}
		})
	}
}

func TestReconcile_NoJobWhileTheStoreIsUnreachable(t *testing.T) {
	l := startLifecycle(t, e2Only("no-store", time.Now().Add(-7*time.Hour)))
	l.r.queue.waiting = map[string]queueTicket{l.name: {}} // it waited for a slot when the outage began
	l.s3.bucketErr = "ServiceUnavailable"
	l.reconcile()
	if n := countJobs(t, l.r); n != 0 {
		t.Errorf("%d Jobs were started that can only fail", n)
	}
	if series := waitingSeries(t, l.name, labelLevelE2); len(series) != 1 || series[waitStoreUnreachable] == 0 {
		t.Errorf("the run is due and does not start, but the metric does not say why: %v", series)
	}
	if front := l.r.queue.front(1); len(front) != 0 {
		t.Errorf("a repository that cannot start holds up the queue: %v", front)
	}

	l.s3.bucketErr = ""
	l.reconcile()
	l.job(labelLevelE2)
	if series := waitingSeries(t, l.name, labelLevelE2); len(series) != 0 {
		t.Errorf("the Job runs, but the metric says it waits: %v", series)
	}
}

// The controller is set back to a version that does not know the time of the
// last success, and then updated again.
func TestReconcile_ResultsOfAnOlderVersionInBetweenCount(t *testing.T) {
	br := e2Only("downgraded", time.Now().Add(-48*time.Hour))
	br.Status.VerifiedLastValidationAt = mtime(time.Now().Add(-time.Hour))
	l := startLifecycle(t, br)
	got := l.reconcile()
	wantCond(t, find(got, aretev1alpha1.ConditionHealthy), metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
	if st := got.Status; !st.VerifiedLastSuccessfulValidationAt.Equal(st.VerifiedLastValidationAt) {
		t.Errorf("last success = %v, last run = %v", st.VerifiedLastSuccessfulValidationAt, st.VerifiedLastValidationAt)
	}
}

func TestReconcile_LevelEnabledAgainStartsLikeANewOne(t *testing.T) {
	br := provenAt(time.Now().Add(-time.Hour))
	br.Name = "enabled-again"
	l := startLifecycle(t, br)
	l.update(func(br *aretev1alpha1.BackupRepository) { br.Spec.SampledRetrievalInterval = nil })
	l.reconcile()
	if st := l.reconcile().Status; st.VerifiedLastSampledRetrievalAt != nil || st.VerifiedLastSuccessfulSampledRetrievalAt != nil {
		t.Errorf("times of a disabled level are left: %v, %v",
			st.VerifiedLastSampledRetrievalAt, st.VerifiedLastSuccessfulSampledRetrievalAt)
	}

	l.pass(30 * 24 * time.Hour)
	l.update(func(br *aretev1alpha1.BackupRepository) {
		br.Spec.SampledRetrievalInterval = &metav1.Duration{Duration: 6 * time.Hour}
	})
	l.reconcile()
	for _, labels := range seriesFor(t, aretemetrics.ValidationValidUntil, l.name) {
		if labels["level"] == labelLevelE3 {
			t.Error("the alert on expired results fires before the first run could finish")
		}
	}
}

// E3 stays due while its Job cannot be created. That must not list the whole
// repository on every probe.
func TestReconcile_E3WithoutAJobDoesNotListAgain(t *testing.T) {
	const probes = 4
	refused := func(t *testing.T) (*fakeS3, *BackupRepositoryReconciler, *aretev1alpha1.BackupRepository, *error) {
		f := newFakeS3(t)
		br := e3Repository(f, "refused", 30)
		br.Status.ObservedInventory = inventoryOf(time.Now().Add(-time.Minute), 31) // not due
		r := startController(t, br)
		err := error(quotaExceeded)
		r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if isJob(obj) && obj.GetLabels()[labelLevel] == labelLevelE3 && err != nil {
					return err
				}
				return c.Create(ctx, obj, opts...)
			},
		})
		return f, r, br, &err
	}

	t.Run("the Job is refused", func(t *testing.T) {
		f, r, br, refusal := refused(t)
		for range probes {
			got := probe(t.Context(), t, r, br.Name)
			wantCond(t, find(got, aretev1alpha1.ConditionSampledIntegrityValid),
				metav1.ConditionUnknown, aretev1alpha1.ReasonValidationJobRefused)
		}
		if n := f.walks(); n != 1 {
			t.Errorf("%d full listings in %d probes, want 1", n, probes)
		}

		// An old sample may name segments that retention has deleted since.
		v, _ := r.unusedListings.Load(br.Name)
		old := v.(unusedListing)
		old.at = old.at.Add(-inventoryRetryInterval)
		r.unusedListings.Store(br.Name, old)
		probe(t.Context(), t, r, br.Name)
		if n := f.walks(); n != 2 {
			t.Errorf("an hour later: %d full listings, want 2", n)
		}

		*refusal = nil
		probe(t.Context(), t, r, br.Name)
		if len(e3Samples(t, r)) == 0 || f.walks() != 2 {
			t.Errorf("the Job was not created from the sample at hand: %d full listings", f.walks())
		}
		if _, ok := r.unusedListings.Load(br.Name); ok {
			t.Error("the next run would retrieve the same segments again")
		}
	})

	t.Run("there is no validator image", func(t *testing.T) {
		f, r, br, _ := refused(t)
		r.ValidatorImages.Walg = ""
		for range probes {
			probe(t.Context(), t, r, br.Name)
		}
		if n := f.walks(); n != 0 {
			t.Errorf("%d full listings for a Job that cannot be built", n)
		}
	})
}

// staleClient answers reads of BackupRepositories with an older state, as the
// cache does right after a status update.
type staleClient struct {
	client.Client
	br *aretev1alpha1.BackupRepository
}

func (c staleClient) Get(
	ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption,
) error {
	if br, ok := obj.(*aretev1alpha1.BackupRepository); ok {
		c.br.DeepCopyInto(br)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func TestReconcile_FinishedJobIsReadOnceWhenTheCacheIsBehind(t *testing.T) {
	l := startLifecycle(t, neverValidated("cache-behind"))
	started := l.reconcile()
	l.finish(labelLevelE2, 1, "Fatal: wrong password or no key found")
	l.reconcile()
	l.wantEvents(eventValidationFailed, eventUnhealthy)

	api := l.r.Client
	l.r.Client, l.r.APIReader = staleClient{api, started}, api
	if _, err := l.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: l.name}}); err != nil {
		t.Fatal(err)
	}
	l.wantEvents()
	var runs dto.Metric
	if err := aretemetrics.ValidationRunsTotal.WithLabelValues(l.name, "restic", labelLevelE2, runRejected).Write(&runs); err != nil {
		t.Fatal(err)
	}
	if n := runs.GetCounter().GetValue(); n != 1 {
		t.Errorf("one run was counted %v times", n)
	}
}
