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

	dto "github.com/prometheus/client_model/go"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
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
		st.VerifiedLastSuccessfulFullRetrievalAt, st.FullRetrievalStartedAt, st.LastUnreachableAt,
	}
	if st.LastFullRetrieval != nil {
		times = append(times, &st.LastFullRetrieval.CompletedAt)
	}
	for i := range st.Conditions {
		c := &st.Conditions[i]
		times = append(times, &c.LastTransitionTime)
		if since := noAnswerSince(c); since != nil {
			c.Message = strings.Replace(c.Message, noAnswerNote+stamp(since.Time), noAnswerNote+stamp(since.Add(-d)), 1)
		}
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

	l.pass(8 * time.Minute)
	l.reconcile()
	if n := countJobs(t, l.r); n != 0 {
		t.Fatalf("started again after less than ten minutes: %d Jobs", n)
	}
	l.pass(3 * time.Minute)
	l.reconcile()
	l.finish(labelLevelE2, 0, "[]")
	wantCond(t, find(l.reconcile(), aretev1alpha1.ConditionHealthy), metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
}

// interrupt ends a level's Job for the given reason, and its pod is gone.
func (l *lifecycle) interrupt(level, reason string) {
	l.t.Helper()
	j := l.job(level)
	j.Status.Conditions = []batchv1.JobCondition{{
		Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: reason, LastTransitionTime: metav1.Now(),
	}}
	if err := l.r.Status().Update(context.Background(), j); err != nil {
		l.t.Fatal(err)
	}
}

func TestReconcile_InterruptedRunKeepsTheProofAndIsRepeated(t *testing.T) {
	l := startLifecycle(t, e2Only("interrupted", time.Now().Add(-6*time.Hour-time.Minute)))
	l.reconcile()
	l.interrupt(labelLevelE2, batchv1.JobReasonDeadlineExceeded)
	br := l.reconcile()
	c := find(br, aretev1alpha1.ConditionMetadataValid)
	wantCond(t, c, metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
	if attemptReason(c) != aretev1alpha1.ReasonValidationDeadlineExceeded {
		t.Errorf("message = %q, want it to mention the interrupted run", c.Message)
	}
	wantCond(t, find(br, aretev1alpha1.ConditionHealthy), metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
	l.wantEvents(eventValidationNoResult)
	l.reconcile()
	l.wantEvents() // reported once

	l.pass(11 * time.Minute)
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
	l.interrupt(labelLevelE2, batchv1.JobReasonDeadlineExceeded)
	l.reconcile()
	l.pass(2 * time.Hour)
	br = l.reconcile()
	wantCond(t, find(br, aretev1alpha1.ConditionHealthy), metav1.ConditionUnknown, aretev1alpha1.ReasonValidationOverdue)
}

// The pause counts from the first run without an answer, whether or not the last
// good result still stands and however long there has been none.
func TestReconcile_PauseBetweenRunsWithoutAnAnswer(t *testing.T) {
	for name, proven := range map[string]time.Duration{"proof stands": 7 * time.Hour, "expired long ago": 20 * time.Hour} {
		t.Run(name, func(t *testing.T) {
			l := startLifecycle(t, e2Only("pause", time.Now().Add(-proven)))
			l.s3.bucketErr = "ServiceUnavailable"
			l.reconcile()
			if proven > 9*time.Hour {
				l.pass(5 * time.Hour) // Unknown for five hours, and no run could start
			}
			l.s3.bucketErr = ""
			l.reconcile()
			for _, pause := range []time.Duration{10 * time.Minute, 11 * time.Minute, 23 * time.Minute} {
				l.interrupt(labelLevelE2, batchv1.JobReasonDeadlineExceeded)
				l.reconcile()
				l.pass(pause - time.Minute)
				l.reconcile()
				if n := countJobs(t, l.r); n != 0 {
					t.Fatalf("repeated before %v have passed", pause)
				}
				l.pass(2 * time.Minute)
				l.reconcile()
				l.job(labelLevelE2)
			}
		})
	}
}

// An E4 is repeated after a day only. A node that is drained once must not
// raise an alarm until then, and the proof must not last for ever either.
func TestReconcile_InterruptedFullRetrieval(t *testing.T) {
	const week = 7 * 24 * time.Hour
	br := forcedE4("e4-interrupted")
	br.Annotations = nil
	br.Spec.FullRetrievalInterval = &metav1.Duration{Duration: week}
	br.Spec.MetadataValidationInterval.Duration = 2 * week // out of the way
	at := metav1.NewTime(time.Now().Add(-week - time.Minute))
	br.Status.LastFullRetrieval = &aretev1alpha1.FullRetrievalStatus{CompletedAt: at, TriggerSource: aretev1alpha1.TriggerSourceScheduled}
	br.Status.VerifiedLastSuccessfulFullRetrievalAt = &at
	setCond(br, aretev1alpha1.ConditionFullRetrievalCompleted, goodResult)
	if until, _ := e4Level(br).validUntil(0); !until.Equal(at.Add(week + 3*time.Hour)) {
		t.Errorf("without an interrupted run the proof counts until %s", until)
	}

	l := startLifecycle(t, br)
	l.reconcile()
	l.interrupt(labelLevelE4, batchv1.JobReasonDeadlineExceeded)
	l.reconcile()
	l.pass(23 * time.Hour)
	br = l.reconcile()
	if n := countJobs(t, l.r); n != 0 {
		t.Fatalf("repeated after less than a day: %d Jobs", n)
	}
	wantCond(t, find(br, aretev1alpha1.ConditionFullRetrievalCompleted), metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)

	l.pass(2 * time.Hour)
	l.reconcile()
	l.interrupt(labelLevelE4, batchv1.JobReasonDeadlineExceeded)
	l.reconcile()
	l.pass(3 * time.Hour)
	wantCond(t, find(l.reconcile(), aretev1alpha1.ConditionFullRetrievalCompleted),
		metav1.ConditionUnknown, aretev1alpha1.ReasonValidationOverdue)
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
		"unreachable at a probe during the run, but not at the last one": {
			during: func(l *lifecycle) { l.s3.bucketErr = down; l.reconcile(); l.s3.bucketErr = ""; l.reconcile() },
			status: metav1.ConditionUnknown, reason: aretev1alpha1.ReasonS3Unreachable},
		"unreachable only before the run": {
			during: func(l *lifecycle) {
				l.setStatus(func(br *aretev1alpha1.BackupRepository) {
					br.Status.LastUnreachableAt = mtime(l.job(labelLevelE2).CreationTimestamp.Add(-time.Second))
				})
			},
			status: metav1.ConditionFalse, reason: aretev1alpha1.ReasonMetadataValidationFailed},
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

// A run by hand that may have ended with a rejection must not vanish behind an
// earlier good result.
func TestReconcile_DoubtfulRunByHand(t *testing.T) {
	const rejected = "Fatal: repository contains errors\nSTATS rc=1 duration=10 bytes=5 objects=1 failed=1"
	cases := map[string]struct {
		end    func(l *lifecycle, level string)
		reason string
	}{
		"the store was unreachable for a moment": {func(l *lifecycle, level string) {
			l.s3.bucketErr = "SlowDown"
			l.reconcile()
			l.s3.bucketErr = ""
			l.finish(level, 1, rejected)
		}, aretev1alpha1.ReasonS3Unreachable},
		"the pod is gone": {func(l *lifecycle, level string) {
			l.interrupt(level, batchv1.JobReasonBackoffLimitExceeded)
		}, aretev1alpha1.ReasonValidationResultLost},
	}
	for name, tc := range cases {
		t.Run("full retrieval without an interval: "+name, func(t *testing.T) {
			br := forcedE4("doubt-e4")
			at := metav1.NewTime(time.Now().Add(-90 * 24 * time.Hour))
			br.Status.LastFullRetrieval = &aretev1alpha1.FullRetrievalStatus{CompletedAt: at, TriggerSource: aretev1alpha1.TriggerSourceManual}
			br.Status.VerifiedLastSuccessfulFullRetrievalAt = &at
			setCond(br, aretev1alpha1.ConditionFullRetrievalCompleted, goodResult)
			l := startLifecycle(t, br)
			l.reconcile()
			tc.end(l, labelLevelE4)
			for range 2 {
				br = l.reconcile()
				wantCond(t, find(br, aretev1alpha1.ConditionFullRetrievalCompleted), metav1.ConditionUnknown, tc.reason)
				wantCond(t, find(br, aretev1alpha1.ConditionHealthy), metav1.ConditionUnknown, tc.reason)
			}
		})

		t.Run("sampled retrieval: "+name, func(t *testing.T) {
			br := provenAt(time.Now().Add(-time.Hour))
			br.Name = "doubt-e3"
			br.Spec.MetadataValidationInterval.Duration = 24 * time.Hour
			br.Spec.SampledRetrievalInterval.Duration = 7 * 24 * time.Hour
			br.Status.VerifiedLastValidationAt = mtime(time.Now().Add(-time.Second)) // E2 ran already
			br.Annotations = map[string]string{
				aretev1alpha1.AnnotationForceRevalidate: time.Now().Add(-2 * time.Second).Format(time.RFC3339),
			}
			l := startLifecycle(t, br)
			l.reconcile()
			tc.end(l, labelLevelE3)
			c := find(l.reconcile(), aretev1alpha1.ConditionSampledIntegrityValid)
			wantCond(t, c, metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
			if attemptReason(c) != tc.reason {
				t.Errorf("message = %q", c.Message)
			}
			l.update(func(br *aretev1alpha1.BackupRepository) { br.Annotations = nil })
			l.pass(11 * time.Minute)
			l.reconcile()
			l.job(labelLevelE3) // not only after a week
		})
	}
}

// A clock was ahead while a Job ended, and Kubernetes does not delete a Job
// that ended in the future.
func TestReconcile_JobThatEndedInTheFutureIsReadOnce(t *testing.T) {
	for exitCode, result := range map[int32]string{0: runSucceeded, 1: runRejected} {
		t.Run(result, func(t *testing.T) {
			l := startLifecycle(t, e2Only("future-job", time.Now().Add(-7*time.Hour)))
			l.reconcile()
			l.finish(labelLevelE2, exitCode, "[]")
			job, future := l.job(labelLevelE2), metav1.NewTime(time.Now().Add(30*24*time.Hour))
			if exitCode == 0 {
				job.Status.CompletionTime = &future
			}
			job.Status.Conditions[0].LastTransitionTime = future
			if err := l.r.Status().Update(t.Context(), job); err != nil {
				t.Fatal(err)
			}
			read := l.reconcile().Status.VerifiedLastValidationAt
			if time.Since(read.Time).Abs() > time.Minute {
				t.Errorf("the run is recorded at %v", read)
			}
			l.setStatus(func(br *aretev1alpha1.BackupRepository) {
				br.Status.VerifiedLastValidationAt = mtime(read.Add(-time.Minute))
			})
			l.events()
			for range 2 {
				if got := l.reconcile().Status.VerifiedLastValidationAt; !got.Time.Equal(read.Add(-time.Minute)) {
					t.Errorf("the Job was read again: %v", got)
				}
			}
			l.wantEvents()
			if n := len(l.get().Status.ReadFutureJobs); n != 1 {
				t.Errorf("%d Jobs are remembered", n)
			}
			l.deleteJobs()
			if left := l.reconcile().Status.ReadFutureJobs; len(left) > 0 {
				t.Errorf("a Job that is gone is still remembered: %v", left)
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

// requestE4 asks for a full retrieval by hand.
func requestE4(br *aretev1alpha1.BackupRepository) {
	metav1.SetMetaDataAnnotation(&br.ObjectMeta, aretev1alpha1.AnnotationForceE4,
		time.Now().Add(-2*time.Second).Format(time.RFC3339))
}

// forcedE4 is a repository that is validated at E2, has no fullRetrievalInterval
// and has never been retrieved. A full retrieval is requested.
func forcedE4(name string) *aretev1alpha1.BackupRepository {
	br := e2Only(name, time.Now())
	class, size := "fast", resource.MustParse("10Gi")
	br.Spec.FullRetrievalStorageClass, br.Spec.FullRetrievalPVCSize = &class, &size
	requestE4(br)
	return br
}

// Somebody reads why the backup was rejected, repairs it, and asks for another
// full retrieval, all within a minute.
func TestReconcile_SecondFullRetrievalInTheSameMinute(t *testing.T) {
	l := startLifecycle(t, forcedE4("again-e4"))
	l.reconcile()
	l.finish(labelLevelE4, 1, "ERROR: failed to decrypt\nSTATS rc=1 duration=10 bytes=5 objects=1 failed=1")
	c := find(l.reconcile(), aretev1alpha1.ConditionFullRetrievalCompleted)
	wantCond(t, c, metav1.ConditionFalse, aretev1alpha1.ReasonFullRetrievalFailed)
	if !strings.Contains(c.Message, "failed to decrypt") || strings.Contains(c.Message, "STATS") {
		t.Errorf("message = %q, want what the tool said last", c.Message)
	}

	l.update(func(br *aretev1alpha1.BackupRepository) {
		br.Annotations = map[string]string{aretev1alpha1.AnnotationForceE4: time.Now().Format(time.RFC3339)}
	})
	if br := l.reconcile(); br.Status.FullRetrievalStartedAt == nil || countJobs(t, l.r) != 2 {
		t.Errorf("the second full retrieval was not started: %d Jobs", countJobs(t, l.r))
	}
}

// Kubernetes deletes a finished Job after ten minutes. If arete does not read
// it in that time, a rejection must not vanish.
func TestReconcile_ResultOfAFullRetrievalIsLost(t *testing.T) {
	const rejected = "ERROR: failed to decrypt\nSTATS rc=1 duration=10 bytes=5 objects=1 failed=1"
	lose := func(t *testing.T, br *aretev1alpha1.BackupRepository) (*lifecycle, *aretev1alpha1.BackupRepository) {
		t.Helper()
		l := startLifecycle(t, br)
		if got := l.reconcile(); got.Status.FullRetrievalStartedAt == nil {
			t.Fatal("the status does not say that a full retrieval was started")
		}
		l.finish(labelLevelE4, 1, rejected)
		l.deleteJobs()
		l.events()
		return l, l.reconcile()
	}

	t.Run("without an interval", func(t *testing.T) {
		l, br := lose(t, forcedE4("lost-forced"))
		wantCond(t, find(br, aretev1alpha1.ConditionFullRetrievalCompleted),
			metav1.ConditionUnknown, aretev1alpha1.ReasonValidationResultLost)
		wantCond(t, find(br, aretev1alpha1.ConditionHealthy),
			metav1.ConditionUnknown, aretev1alpha1.ReasonValidationResultLost)
		l.wantEvents(eventValidationNoResult)
		if l.runs(labelLevelE4, runIncomplete) != 1 {
			t.Error("the lost run was not counted")
		}
		if br.Status.FullRetrievalStartedAt != nil || br.Status.LastFullRetrieval == nil {
			t.Errorf("the run was not recorded: %+v", br.Status)
		}

		// Nobody asked for a second one, and only a second one can answer.
		l.pass(5 * time.Hour)
		br = l.reconcile()
		if n := countJobs(t, l.r); n != 0 {
			t.Fatalf("%d Jobs started without a request", n)
		}
		wantCond(t, find(br, aretev1alpha1.ConditionHealthy),
			metav1.ConditionUnknown, aretev1alpha1.ReasonValidationResultLost)
		l.wantEvents()

		l.update(requestE4)
		l.reconcile()
		l.finish(labelLevelE4, 0, "STATS rc=0 duration=10 bytes=5 objects=1 failed=0")
		wantCond(t, find(l.reconcile(), aretev1alpha1.ConditionHealthy), metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
	})

	t.Run("after a good result", func(t *testing.T) {
		br := forcedE4("lost-proven")
		at := metav1.NewTime(time.Now().Add(-time.Hour))
		br.Status.LastFullRetrieval = &aretev1alpha1.FullRetrievalStatus{CompletedAt: at, TriggerSource: aretev1alpha1.TriggerSourceManual}
		br.Status.VerifiedLastSuccessfulFullRetrievalAt = &at
		setCond(br, aretev1alpha1.ConditionFullRetrievalCompleted, goodResult)
		_, br = lose(t, br)
		wantCond(t, find(br, aretev1alpha1.ConditionFullRetrievalCompleted),
			metav1.ConditionUnknown, aretev1alpha1.ReasonValidationResultLost)
	})

	t.Run("after a rejection", func(t *testing.T) {
		br := forcedE4("lost-rejected")
		br.Status.LastFullRetrieval = &aretev1alpha1.FullRetrievalStatus{
			CompletedAt: metav1.NewTime(time.Now().Add(-time.Hour)), TriggerSource: aretev1alpha1.TriggerSourceManual}
		setCond(br, aretev1alpha1.ConditionFullRetrievalCompleted, condFalse(aretev1alpha1.ReasonFullRetrievalFailed, "damaged"))
		_, br = lose(t, br)
		c := find(br, aretev1alpha1.ConditionFullRetrievalCompleted)
		wantCond(t, c, metav1.ConditionFalse, aretev1alpha1.ReasonFullRetrievalFailed)
		if attemptReason(c) != aretev1alpha1.ReasonValidationResultLost {
			t.Errorf("message = %q", c.Message)
		}
	})

	t.Run("the clock was set back in between", func(t *testing.T) {
		l := startLifecycle(t, forcedE4("lost-clock"))
		l.reconcile()
		l.finish(labelLevelE4, 1, rejected)
		l.deleteJobs()
		l.setStatus(func(br *aretev1alpha1.BackupRepository) {
			br.Status.FullRetrievalStartedAt = mtime(time.Now().Add(24 * time.Hour))
		})
		wantCond(t, find(l.reconcile(), aretev1alpha1.ConditionHealthy),
			metav1.ConditionUnknown, aretev1alpha1.ReasonValidationResultLost)
	})

	t.Run("with an interval: repeated after a day", func(t *testing.T) {
		br := forcedE4("lost-scheduled")
		br.Annotations = nil
		br.Spec.FullRetrievalInterval = &metav1.Duration{Duration: 7 * 24 * time.Hour}
		l, _ := lose(t, br)
		l.pass(5 * time.Hour)
		l.reconcile()
		if n := countJobs(t, l.r); n != 0 {
			t.Fatalf("a full retrieval was repeated after five hours: %d Jobs", n)
		}
		l.update(func(br *aretev1alpha1.BackupRepository) { br.Spec.MetadataValidationInterval.Duration = 48 * time.Hour })
		l.pass(20 * time.Hour)
		l.reconcile()
		l.job(labelLevelE4)
	})
}

func TestReconcile_FullRetrievalIsNotTakenForLost(t *testing.T) {
	t.Run("its result was read", func(t *testing.T) {
		l := startLifecycle(t, forcedE4("read"))
		l.reconcile()
		l.finish(labelLevelE4, 0, "STATS rc=0 duration=10 bytes=5 objects=1 failed=0")
		if br := l.reconcile(); br.Status.FullRetrievalStartedAt != nil {
			t.Error("the result was read, but the run still counts as unread")
		}
		l.deleteJobs()
		wantCond(t, find(l.reconcile(), aretev1alpha1.ConditionFullRetrievalCompleted),
			metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
	})

	t.Run("its validator never started", func(t *testing.T) {
		l := startLifecycle(t, forcedE4("not-started"))
		l.reconcile()
		l.finish(labelLevelE4, 128, "")
		var pods corev1.PodList
		if err := l.r.List(t.Context(), &pods); err != nil || len(pods.Items) != 1 {
			t.Fatal(len(pods.Items), err)
		}
		pods.Items[0].Status = failedPod(corev1.ContainerStateTerminated{ExitCode: 128, Reason: "StartError"}).Status
		if err := l.r.Status().Update(t.Context(), &pods.Items[0]); err != nil {
			t.Fatal(err)
		}
		l.reconcile()
		l.deleteJobs()
		wantCond(t, find(l.reconcile(), aretev1alpha1.ConditionFullRetrievalCompleted),
			metav1.ConditionUnknown, aretev1alpha1.ReasonValidatorConfigError)
	})

	t.Run("the cache does not have its Job yet", func(t *testing.T) {
		l := startLifecycle(t, forcedE4("e4-cache-behind"))
		l.reconcile()
		api := l.r.Client
		l.r.APIReader = api
		l.r.Client = interceptor.NewClient(api.(client.WithWatch), interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*batchv1.JobList); ok {
					return nil
				}
				return c.List(ctx, list, opts...)
			},
		})
		br := l.reconcile()
		if br.Status.FullRetrievalStartedAt == nil || br.Status.LastFullRetrieval != nil {
			t.Errorf("a running full retrieval was given up: %+v", br.Status)
		}
	})

	t.Run("a version without the field read its result", func(t *testing.T) {
		br := forcedE4("read-by-older")
		br.Annotations = nil
		at := metav1.Now()
		br.Status.FullRetrievalStartedAt = mtime(at.Add(-time.Minute))
		br.Status.LastFullRetrieval = &aretev1alpha1.FullRetrievalStatus{CompletedAt: at, TriggerSource: aretev1alpha1.TriggerSourceManual}
		setCond(br, aretev1alpha1.ConditionFullRetrievalCompleted, goodResult)
		br = startLifecycle(t, br).reconcile()
		wantCond(t, find(br, aretev1alpha1.ConditionFullRetrievalCompleted),
			metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
		if br.Status.FullRetrievalStartedAt != nil {
			t.Error("the run still counts as unread")
		}
	})
}

// The request may only go once the status says that the run was started.
func TestReconcile_ForcedE4RequestSurvivesAFailedStatusWrite(t *testing.T) {
	l := startLifecycle(t, forcedE4("status-write-fails"))
	api := l.r.Client
	l.r.Client = interceptor.NewClient(api.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
			return errors.New("the API server does not answer")
		},
	})
	if _, err := l.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: l.name}}); err == nil {
		t.Fatal("the status was written")
	}
	l.job(labelLevelE4)
	l.r.Client = api
	if br := l.get(); br.Annotations[aretev1alpha1.AnnotationForceE4] == "" {
		t.Fatal("neither the status nor the annotation says that a full retrieval was wanted")
	}

	if br := l.reconcile(); br.Status.FullRetrievalStartedAt == nil {
		t.Error("the running Job was not recorded")
	}
	l.finish(labelLevelE4, 1, "ERROR: failed to decrypt")
	l.reconcile()
	br := l.reconcile()
	l.job(labelLevelE4) // not started again for the same request
	if br.Status.LastForcedE4At == nil {
		t.Error("the request was not recorded as honored")
	}
}
