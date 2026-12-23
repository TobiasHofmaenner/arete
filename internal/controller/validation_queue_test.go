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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
	aretemetrics "github.com/TobiasHofmaenner/arete/internal/metrics"
)

// namedRepository is a repository whose E2 became due the given time ago.
func namedRepository(name string, overdue time.Duration) *aretev1alpha1.BackupRepository {
	br := jobTestRepository()
	br.Name = name
	br.UID = types.UID("uid-" + name)
	br.Spec.SampledRetrievalInterval = nil
	br.Status.VerifiedLastValidationAt = mtime(
		time.Now().Add(-overdue - br.Spec.MetadataValidationInterval.Duration))
	br.Status.VerifiedLastSuccessfulValidationAt = br.Status.VerifiedLastValidationAt
	return br
}

// askE2 lets the repository ask for its E2 run, as one reconcile does.
func askE2(r *BackupRepositoryReconciler, br *aretev1alpha1.BackupRepository) e2Outcome {
	return r.processE2(context.Background(), br, time.Time{}, false, true)
}

// finishJobOf marks the running Job of a repository as complete.
func finishJobOf(t *testing.T, r *BackupRepositoryReconciler, br *aretev1alpha1.BackupRepository) {
	t.Helper()
	jobs, err := r.listValidationJobs(context.Background(), r.Client, br, "")
	if err != nil {
		t.Fatal(err)
	}
	for i := range jobs {
		now := metav1.Now()
		jobs[i].Status.CompletionTime = &now
		jobs[i].Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
		if err := r.Status().Update(context.Background(), &jobs[i]); err != nil {
			t.Fatal(err)
		}
	}
}

func TestValidationLimit_HoldsAcrossRepositoriesAndRestarts(t *testing.T) {
	a, b, c := namedRepository("a", 3*time.Hour), namedRepository("b", 2*time.Hour), namedRepository("c", time.Hour)
	r := jobTestReconciler(t, a, b, c)
	r.MaxConcurrentValidations = 2

	for _, br := range []*aretev1alpha1.BackupRepository{a, b} {
		if out := askE2(r, br); !out.jobActive || out.wait != nil {
			t.Fatalf("%s: expected a Job, got wait %+v", br.Name, out.wait)
		}
	}
	out := askE2(r, c)
	if out.jobActive || countJobs(t, r) != 2 {
		t.Fatalf("a third Job was started with a limit of two (%d Jobs)", countJobs(t, r))
	}
	if out.wait == nil || out.wait.reason != waitLimitReached {
		t.Fatalf("the wait has no reason: %+v", out.wait)
	}
	if got := time.Since(out.wait.since); got < 59*time.Minute || got > 61*time.Minute {
		t.Errorf("waiting since %v ago, want the hour since the run became due", got)
	}
	if !strings.Contains(out.wait.detail, "2 of at most 2") {
		t.Errorf("detail does not name the limit: %q", out.wait.detail)
	}

	// A new process knows nothing, but the Jobs are still there.
	restarted := &BackupRepositoryReconciler{
		Client: r.Client, Scheme: r.Scheme, ValidatorImages: r.ValidatorImages, MaxConcurrentValidations: 2,
	}
	if out := askE2(restarted, c); out.jobActive || countJobs(t, r) != 2 {
		t.Fatal("the limit was forgotten after a restart")
	}

	finishJobOf(t, r, a)
	if out := askE2(restarted, c); !out.jobActive {
		t.Fatalf("a slot is free but c did not get it: %+v", out.wait)
	}
}

// The last attempt counts at any level, also one that was read just now and is
// not in the status yet. When the run became due does not matter.
func TestValidationLimit_LongestAgoGoesFirst(t *testing.T) {
	running := namedRepository("running", 9*time.Hour)
	recent, old := namedRepository("recent", 6*time.Hour), namedRepository("old", 5*time.Hour)
	tried := finishedJob("e3-failed", labelLevelE3, recent, time.Now().Add(-time.Minute), false)
	tried.Labels[labelOwnerName] = recent.Name
	r := jobTestReconciler(t, running, recent, old, tried)
	r.MaxConcurrentValidations = 1

	askE2(r, running)
	askE2(r, recent)
	askE2(r, old)
	finishJobOf(t, r, running)

	// The one tried a minute ago happens to be reconciled first. It must leave
	// the slot, although it has been due for longer.
	out := askE2(r, recent)
	if out.jobActive {
		t.Fatal("a repository that was tried a minute ago overtook one that was tried eleven hours ago")
	}
	if !strings.Contains(out.wait.detail, "1 repositories go first") {
		t.Errorf("detail does not say that another goes first: %q", out.wait.detail)
	}
	if out := askE2(r, old); !out.jobActive {
		t.Fatalf("the repository whose turn it is did not get the free slot: %+v", out.wait)
	}
	finishJobOf(t, r, old)
	if out := askE2(r, recent); !out.jobActive {
		t.Fatalf("the last in the queue never got a slot: %+v", out.wait)
	}
}

func TestValidationLimit_ForcedGoesFirstButCounts(t *testing.T) {
	running := namedRepository("running", 9*time.Hour)
	scheduled, forced := namedRepository("scheduled", 5*time.Hour), namedRepository("forced", -time.Hour)
	r := jobTestReconciler(t, running, scheduled, forced)
	r.MaxConcurrentValidations = 1
	forceTS := time.Now().Add(-time.Second)
	forced.Annotations = map[string]string{aretev1alpha1.AnnotationForceRevalidate: forceTS.Format(time.RFC3339Nano)}

	askE2(r, running)
	askE2(r, scheduled)
	if out := r.processE2(context.Background(), forced, forceTS, true, true); out.jobActive {
		t.Fatal("a forced validation ignored the limit")
	}
	finishJobOf(t, r, running)
	if out := askE2(r, scheduled); out.jobActive {
		t.Fatal("a scheduled validation went before a forced one")
	}
	if out := r.processE2(context.Background(), forced, forceTS, true, true); !out.jobActive {
		t.Fatalf("the forced validation did not get the free slot: %+v", out.wait)
	}
}

// A forced E4 comes after a scheduled E2 of the same repository. That E2 must
// not have to wait at the end of the queue, or the forced run would too.
func TestValidationLimit_ForceCarriesOverToEarlierLevels(t *testing.T) {
	running, scheduled := namedRepository("running", 9*time.Hour), namedRepository("scheduled", 5*time.Hour)
	forced := namedRepository("forced-e4", time.Minute)
	r := jobTestReconciler(t, running, scheduled, forced)
	r.MaxConcurrentValidations = 1
	forced.Annotations = map[string]string{
		aretev1alpha1.AnnotationForceE4: time.Now().Add(-time.Second).Format(time.RFC3339Nano),
	}

	askE2(r, running)
	askE2(r, scheduled)
	askE2(r, forced)
	finishJobOf(t, r, running)
	if out := askE2(r, scheduled); out.jobActive {
		t.Fatal("the scheduled repository went before the one with a pending force annotation")
	}
	if out := askE2(r, forced); !out.jobActive {
		t.Fatalf("got wait %+v", out.wait)
	}
}

func TestValidationLimit_FailingStartDoesNotBlockTheQueue(t *testing.T) {
	r := jobTestReconciler(t)
	r.MaxConcurrentValidations = 1
	broken, healthy := namedRepository("broken", 9*time.Hour), namedRepository("healthy", time.Hour)
	broken.Spec.Format = aretev1alpha1.BackupFormatBarman // has no validator image

	for range 3 {
		out := askE2(r, broken)
		if out.jobActive || out.wait == nil || out.wait.reason != waitStartFailed {
			t.Fatalf("expected StartFailed, got %+v", out.wait)
		}
	}
	if out := askE2(r, healthy); !out.jobActive {
		t.Fatalf("a repository that cannot start holds up the others: %+v", out.wait)
	}
}

func TestValidationLimit_UnknownCountStartsNothing(t *testing.T) {
	r := jobTestReconciler(t)
	r.APIReader = fake.NewClientBuilder().WithScheme(r.Scheme).WithInterceptorFuncs(interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("the server is overloaded")
		},
	}).Build()

	out := askE2(r, namedRepository("a", time.Hour))
	if out.wait == nil || out.wait.reason != waitLimitReached || len(r.queue.front(1)) != 1 {
		t.Fatalf("an unknown number of Jobs must count as full: %+v", out.wait)
	}
	if out.jobActive || countJobs(t, r) != 0 {
		t.Fatal("a Job was started although the number of running Jobs is unknown")
	}
	if out.wait == nil || !strings.Contains(out.wait.detail, "overloaded") {
		t.Fatalf("the cause is missing: %+v", out.wait)
	}
}

func TestValidationLimit_ParallelWorkers(t *testing.T) {
	r := jobTestReconciler(t)
	r.MaxConcurrentValidations = 3
	var wg sync.WaitGroup
	for i := range 20 {
		br := namedRepository(fmt.Sprintf("repo-%02d", i), time.Duration(i)*time.Minute)
		if err := r.Create(t.Context(), br.DeepCopy()); err != nil {
			t.Fatal(err)
		}
		wg.Go(func() { askE2(r, br) })
	}
	wg.Wait()
	if n := countJobs(t, r); n != 3 {
		t.Fatalf("%d Jobs run, want exactly the limit of 3", n)
	}
}

// Two workers have asked, the first is still preparing its Job (a sampled
// retrieval lists the store for that). Its slot must count already.
func TestClaimSlot_CountsJobsBeingCreated(t *testing.T) {
	r := jobTestReconciler(t)
	r.MaxConcurrentValidations = 1
	a, b := namedRepository("a", 2*time.Hour), namedRepository("b", time.Hour)
	if wait := r.claimSlot(t.Context(), a, e2Level(a), time.Now()); wait != nil {
		t.Fatalf("got wait %+v", wait)
	}
	if wait := r.claimSlot(t.Context(), b, e2Level(b), time.Now()); wait == nil {
		t.Fatal("the slot was given away twice")
	}
	r.queue.started(a.UID, false)
	if wait := r.claimSlot(t.Context(), b, e2Level(b), time.Now()); wait != nil {
		t.Fatalf("the reservation was not given back: %+v", wait)
	}
}

// wokenNow empties the channel that asks for a reconcile and returns the names.
func wokenNow(r *BackupRepositoryReconciler) []string {
	var names []string
	for {
		select {
		case e := <-r.listings.wake: // both queues use the same one
			names = append(names, e.Object.GetName())
		default:
			return names
		}
	}
}

// The end of a Job wakes the next repository. A slot that is given back
// without a Job has no such event, and the queue must not stand still.
func TestValidationQueue_HandsOnASlotWithoutAJob(t *testing.T) {
	repos := map[string]*aretev1alpha1.BackupRepository{
		"a": namedRepository("a", 3*time.Hour), "b": namedRepository("b", 2*time.Hour), "c": namedRepository("c", time.Hour),
	}
	newQueue := func(t *testing.T, refuse *bool) *BackupRepositoryReconciler {
		r := startController(t, repos["a"].DeepCopy(), repos["b"].DeepCopy(), repos["c"].DeepCopy())
		r.queue.wake = r.listings.wake
		r.MaxConcurrentValidations = 1
		r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if *refuse && isJob(obj) {
					return errors.New("exceeded quota")
				}
				return c.Create(ctx, obj, opts...)
			},
		})
		return r
	}

	t.Run("every Job is refused", func(t *testing.T) {
		refuse := true
		r := newQueue(t, &refuse)
		// All three wait for the slot that another repository holds.
		r.queue.starting = map[types.UID]struct{}{"other": {}}
		for _, name := range []string{"c", "a", "b"} {
			askE2(r, repos[name])
		}
		if got := r.queue.front(5); !slices.Equal(got, []string{"a", "b", "c"}) {
			t.Fatalf("queue: %v", got)
		}
		// That one is refused as well. Everybody gets a chance, once.
		r.queue.started("other", false)
		var order []string
		for next := wokenNow(r); len(next) > 0; next = wokenNow(r) {
			order = append(order, next...)
			if len(order) > 5 {
				t.Fatalf("the repositories wake each other for ever: %v", order)
			}
			askE2(r, repos[next[0]])
		}
		if !slices.Equal(order, []string{"a", "b", "c"}) {
			t.Errorf("woken: %v, want a, b, c", order)
		}

		// The next one in line can start a Job, and nobody else is asked.
		refuse = false
		askE2(r, repos["b"])
		if got := wokenNow(r); countJobs(t, r) != 1 || len(got) != 0 {
			t.Errorf("%d Jobs, woken %v", countJobs(t, r), got)
		}
	})

	t.Run("a sampled retrieval waits for the listing", func(t *testing.T) {
		refuse := false
		r := newQueue(t, &refuse)
		r.MaxConcurrentValidations = 2
		r.queue.waiting = map[string]queueTicket{"b": {last: time.Now()}}
		sampled := e3Repository(newFakeS3(t), "sampled", 3)
		out := r.processE3(t.Context(), sampled, func() (*fullListing, error) { return nil, errListingQueued },
			time.Time{}, false, true)
		if out.wait == nil || out.wait.reason != waitListingPending {
			t.Fatalf("got wait %+v", out.wait)
		}
		if got := wokenNow(r); !slices.Equal(got, []string{"b"}) {
			t.Errorf("woken: %v, want b", got)
		}
	})

	// It was woken because a Job ended, and does not want the slot any more.
	t.Run("the first in the queue leaves it", func(t *testing.T) {
		refuse := false
		r := newQueue(t, &refuse)
		r.queue.waiting = map[string]queueTicket{"a": {last: t0}, "b": {last: t1}}
		if err := r.Delete(t.Context(), namedRepository("a", 0)); err != nil {
			t.Fatal(err)
		}
		reconcileOnce(t, r, "a")
		if got := wokenNow(r); !slices.Equal(got, []string{"b"}) {
			t.Errorf("woken: %v, want b", got)
		}
	})
}

// Whoever may create Jobs in the namespace of a repository can copy the label
// and the owner reference of a validation Job.
func TestValidationLimit_CopiedOwnerReferences(t *testing.T) {
	victim, tenant := namedRepository("victim", time.Hour), namedRepository("tenant", 0)
	r := jobTestReconciler(t, victim, tenant)
	copies := func(prefix string, owner *aretev1alpha1.BackupRepository) {
		for i := range 2 * DefaultMaxConcurrentValidations {
			j := runningJobOf(owner)
			j.Name = fmt.Sprintf("%s-%d", prefix, i)
			if err := r.Create(t.Context(), j); err != nil {
				t.Fatal(err)
			}
		}
	}
	copies("copied", tenant)
	for i := range DefaultMaxConcurrentValidations {
		copies(fmt.Sprintf("invented-%d", i), namedRepository(fmt.Sprintf("does-not-exist-%d", i), 0))
	}
	running, err := r.runningValidations(t.Context(), r.Client)
	if err != nil || len(running) != 1 || !running[tenant.UID] {
		t.Errorf("slots in use: %v (%v), want one, that of %s", running, err, tenant.UID)
	}
	if out := askE2(r, victim); !out.jobActive {
		t.Errorf("copied owner references used up the limit: %+v", out.wait)
	}
	// They still keep their own repository from a second run.
	before := countJobs(t, r)
	if askE2(r, tenant); countJobs(t, r) != before {
		t.Error("two validations of one repository run at the same time")
	}
}

func TestRunningValidations(t *testing.T) {
	owner := jobTestRepository()
	job := func(name string, by *aretev1alpha1.BackupRepository, change func(*batchv1.Job)) *batchv1.Job {
		j := finishedJob(name, labelLevelE2, by, time.Now(), true)
		j.Status = batchv1.JobStatus{}
		if change != nil {
			change(j)
		}
		return j
	}
	condition := func(t batchv1.JobConditionType) func(*batchv1.Job) {
		return func(j *batchv1.Job) {
			j.Status.Conditions = []batchv1.JobCondition{{Type: t, Status: corev1.ConditionTrue}}
		}
	}
	r := jobTestReconciler(t, owner,
		job("counts-pending", owner, nil),
		job("counts-running", owner, func(j *batchv1.Job) { j.Status.Active = 1 }),
		// Anyone can put the label on a Job.
		job("foreign", nil, nil),
		job("done", owner, condition(batchv1.JobComplete)),
		job("failed", owner, condition(batchv1.JobFailed)),
		// Decided, but its pod is stuck on a node that is down.
		job("decided", owner, condition(batchv1.JobFailureTarget)),
		job("suspended", owner, func(j *batchv1.Job) { j.Spec.Suspend = new(true) }),
	)
	got, err := r.runningValidations(context.Background(), r.Client)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !got[owner.UID] {
		t.Fatalf("got %v, want %s only", got, owner.UID)
	}
}

// A Job whose validator does not start gives its slot to the next repository
// as soon as the status says why, and keeps its own repository busy.
func TestRunningValidations_ValidatorDoesNotStart(t *testing.T) {
	stuck := namedRepository("stuck", 2*time.Hour)
	setCond(stuck, aretev1alpha1.ConditionMetadataValid, withNoAnswer(goodResult,
		condUnknown(aretev1alpha1.ReasonValidatorImagePullFailed, "ErrImagePull"), false))
	for age, want := range map[time.Duration]int{
		time.Minute:                 1, // the status is about an earlier Job
		podStartGrace + time.Minute: 0,
	} {
		r := jobTestReconciler(t, stuck, func() *batchv1.Job {
			job := activeJob(stuck, time.Now().Add(-age))
			job.Labels[labelOwnerName] = stuck.Name
			return job
		}())
		running, err := r.runningValidations(t.Context(), r.Client)
		if err != nil || len(running) != want {
			t.Errorf("a Job that has waited for %v: %d slots used, want %d (%v)", age, len(running), want, err)
		}
		if e2, _, _ := r.runValidations(t.Context(), stuck.DeepCopy(), S3Credentials{}, probeResult{Reachable: true},
			nil, time.Time{}, false, false, false); !e2.jobActive || countJobs(t, r) != 1 {
			t.Errorf("the repository got a second Job: %+v", e2.levelOutcome)
		}
	}
}

func TestNextInQueue_WakesAsManyAsThereAreFreeSlots(t *testing.T) {
	a, b := namedRepository("run-a", 9*time.Hour), namedRepository("run-b", 9*time.Hour)
	third, first, second := namedRepository("third", time.Minute), namedRepository("first", 3*time.Hour),
		namedRepository("second", 2*time.Hour)
	r := jobTestReconciler(t, a, b, third, first, second)
	r.MaxConcurrentValidations = 2
	for _, br := range []*aretev1alpha1.BackupRepository{a, b, third, first, second} {
		askE2(r, br)
	}

	woken := func() []string {
		requests := r.nextInQueue(context.Background(), nil)
		names := make([]string, 0, len(requests))
		for _, req := range requests {
			names = append(names, req.Name)
		}
		return names
	}
	if got := woken(); len(got) != 0 {
		t.Errorf("no slot is free but %v were woken", got)
	}
	finishJobOf(t, r, a)
	if got := woken(); !slices.Equal(got, []string{"first"}) {
		t.Errorf("one slot is free: got %v", got)
	}
	finishJobOf(t, r, b)
	if got := woken(); !slices.Equal(got, []string{"first", "second"}) {
		t.Errorf("two slots are free: got %v", got)
	}
}

func TestSlotFreedPredicate(t *testing.T) {
	br := jobTestRepository()
	done := finishedJob("j", labelLevelE2, br, time.Now(), true)
	running := done.DeepCopy()
	running.Status = batchv1.JobStatus{Active: 1}
	p := slotFreedPredicate{}
	if !p.Update(updateEvent(running, done)) {
		t.Error("a Job that finished frees a slot")
	}
	if p.Update(updateEvent(running, running)) || p.Update(updateEvent(done, done)) || p.Create(createEvent(running)) {
		t.Error("an event that frees no slot must not wake the queue")
	}
	if !p.Delete(deleteEvent(running)) || p.Delete(deleteEvent(done)) {
		t.Error("only the deletion of a running Job frees a slot")
	}
}

func TestWaitingSince(t *testing.T) {
	now := time.Now()
	br := jobTestRepository()
	forcedAt := now.Add(-5 * time.Minute)
	since := func(last *metav1.Time) time.Time {
		l := e2Level(br)
		l.lastRun, l.lastSuccess = last, last
		return waitingSince(br, l, forcedAt, now)
	}
	if got := since(mtime(now.Add(-8 * time.Hour))); got.Sub(now.Add(-2*time.Hour)).Abs() > time.Second {
		t.Errorf("due by schedule: got %v", got)
	}
	if got := since(mtime(now.Add(-time.Hour))); !got.Equal(forcedAt) {
		t.Errorf("not due, but forced: got %v", got)
	}
	if got := since(nil); !got.Equal(now) {
		t.Errorf("first reconcile of a new repository: got %v", got)
	}
	repeated := e2Level(br)
	repeated.lastRun = mtime(now.Add(-40 * time.Minute))
	if got := waitingSince(br, repeated, forcedAt, now); got.Sub(now.Add(-30*time.Minute)).Abs() > time.Second {
		t.Errorf("a run without a good result is repeated after ten minutes: got %v", got)
	}
	// Never ran: the wait began when the condition was first set to Unknown,
	// however often the controller has been restarted since.
	enabled := now.Add(-3 * time.Hour)
	br.Status.Conditions = []metav1.Condition{{
		Type: aretev1alpha1.ConditionMetadataValid, Status: metav1.ConditionUnknown,
		LastTransitionTime: metav1.NewTime(enabled),
	}}
	if got := since(nil); !got.Equal(enabled) {
		t.Errorf("never ran: got %v, want %v", got, enabled)
	}
	// The condition was Unknown before the location changed as well.
	moved := now.Add(-time.Hour)
	br.Status.LocationChangedAt = mtime(moved)
	if got := since(nil); !got.Equal(moved) {
		t.Errorf("not validated at the new location: got %v, want %v", got, moved)
	}
}

// waitingSeries returns reason -> value of the waiting metric for one level.
func waitingSeries(t *testing.T, br, level string) map[string]float64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 1000)
	aretemetrics.ValidationWaitingSince.Collect(ch)
	close(ch)
	out := map[string]float64{}
	for m := range ch {
		var pb dto.Metric
		if err := m.Write(&pb); err != nil {
			t.Fatal(err)
		}
		l := map[string]string{}
		for _, p := range pb.Label {
			l[p.GetName()] = p.GetValue()
		}
		if l["br"] == br && l["level"] == level {
			out[l["reason"]] = pb.GetGauge().GetValue()
		}
	}
	return out
}

// waitingRepository stores a repository that points at a fake S3 server, with
// its credentials, and returns the reconciler for it.
func waitingRepository(t *testing.T, name string, objs ...client.Object) (
	*BackupRepositoryReconciler, *aretev1alpha1.BackupRepository,
) {
	t.Helper()
	s3 := newFakeS3(t)
	s3.put("tenant/data/snapshots/abc", "x", time.Now().Add(-time.Hour))
	br := namedRepository(name, 3*time.Hour)
	br.Spec.S3.Endpoint = s3.srv.URL
	br.Spec.ProbeInterval = metav1.Duration{Duration: 5 * time.Minute}
	br.Spec.MaxBackupLag = metav1.Duration{Duration: 25 * time.Hour}
	br.Spec.SampledRetrievalInterval = &metav1.Duration{Duration: 6 * time.Hour}
	br.Status.VerifiedLastSampledRetrievalAt = mtime(time.Now().Add(-8 * time.Hour))
	br.Status.Conditions = []metav1.Condition{
		{Type: aretev1alpha1.ConditionMetadataValid, Status: metav1.ConditionTrue,
			Reason: aretev1alpha1.ReasonProbeSucceeded, LastTransitionTime: metav1.Now()},
		{Type: aretev1alpha1.ConditionSampledIntegrityValid, Status: metav1.ConditionTrue,
			Reason: aretev1alpha1.ReasonProbeSucceeded, LastTransitionTime: metav1.Now()},
	}
	creds := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "creds", Namespace: jobTestNamespace},
		Data:       map[string][]byte{"AWS_ACCESS_KEY_ID": []byte("k"), "AWS_SECRET_ACCESS_KEY": []byte("s")},
	}
	r := jobTestReconciler(t)
	r.Client = fake.NewClientBuilder().WithScheme(r.Scheme).
		WithObjects(append(objs, br, creds)...).WithStatusSubresource(br).Build()
	r.MaxConcurrentValidations = 1
	return r, br
}

// runningJobOf returns an E2 Job of the repository that has not finished.
func runningJobOf(br *aretev1alpha1.BackupRepository) *batchv1.Job {
	j := finishedJob("running-"+br.Name, labelLevelE2, br, time.Now(), true)
	j.Labels[labelOwnerName] = br.Name
	j.Status = batchv1.JobStatus{Active: 1}
	return j
}

func reconcileOnce(t *testing.T, r *BackupRepositoryReconciler, name string) {
	t.Helper()
	req := reconcileRequest(name)
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
}

func TestReconcile_WaitIsVisible(t *testing.T) {
	other := namedRepository("other", time.Hour)
	blocker := runningJobOf(other)
	r, br := waitingRepository(t, "visible", other, blocker)

	reconcileOnce(t, r, br.Name)
	due := float64(br.Status.VerifiedLastValidationAt.Add(6 * time.Hour).Unix())
	if got := waitingSeries(t, br.Name, labelLevelE2); len(got) != 1 || got[waitLimitReached] != due {
		t.Fatalf("E2 waiting series: got %v, want %s=%v", got, waitLimitReached, due)
	}
	// E3 is due as well. It comes after E2 and must not ask on its own.
	if got := waitingSeries(t, br.Name, labelLevelE3); len(got) != 1 || got[waitRepositoryBusy] == 0 {
		t.Fatalf("E3 waiting series: got %v", got)
	}

	// The slot is free again: E2 starts, only E3 still waits.
	finishJobOf(t, r, other)
	reconcileOnce(t, r, br.Name)
	if got := waitingSeries(t, br.Name, labelLevelE2); len(got) != 0 {
		t.Fatalf("E2 runs but is still reported as waiting: %v", got)
	}
	if got := r.queue.front(10); len(got) != 0 {
		t.Fatalf("still in the queue: %v", got)
	}

	// The object is deleted: no series and no place in the queue remain.
	if err := r.Delete(context.Background(), br); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, br.Name)
	if got := waitingSeries(t, br.Name, labelLevelE3); len(got) != 0 {
		t.Fatalf("series of a deleted repository: %v", got)
	}
}

func TestReconcile_WaitIsVisibleBeforeTheFirstRun(t *testing.T) {
	other := namedRepository("other", time.Hour)
	blocker := runningJobOf(other)
	r, br := waitingRepository(t, "never-ran", other, blocker)
	br.Status = aretev1alpha1.BackupRepositoryStatus{}
	if err := r.Status().Update(context.Background(), br); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, br.Name)

	var got aretev1alpha1.BackupRepository
	if err := r.Get(context.Background(), client.ObjectKeyFromObject(br), &got); err != nil {
		t.Fatal(err)
	}
	for _, c := range got.Status.Conditions {
		if c.Type != aretev1alpha1.ConditionMetadataValid {
			continue
		}
		if c.Status != metav1.ConditionUnknown || !strings.Contains(c.Message, waitLimitReached) {
			t.Fatalf("MetadataValid = %s %q, want Unknown with the reason of the wait", c.Status, c.Message)
		}
		return
	}
	t.Fatal("no MetadataValid condition")
}

func TestReconcile_LostCredentialsLeaveTheQueueButStayVisible(t *testing.T) {
	other := namedRepository("other", time.Hour)
	blocker := runningJobOf(other)
	r, br := waitingRepository(t, "lost-creds", other, blocker)
	reconcileOnce(t, r, br.Name)
	if got := r.queue.front(10); !slices.Equal(got, []string{br.Name}) {
		t.Fatalf("queue: %v", got)
	}

	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "creds", Namespace: jobTestNamespace}}
	if err := r.Delete(context.Background(), secret); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, br.Name) // within the tolerance
	if got := r.queue.front(10); len(got) != 0 {
		t.Fatalf("a repository without credentials holds up the queue: %v", got)
	}
	r.credsTransient.Store(reconcileRequest(br.Name).NamespacedName, time.Now().Add(-time.Hour))
	reconcileOnce(t, r, br.Name)
	for _, level := range []string{labelLevelE2, labelLevelE3} {
		if got := waitingSeries(t, br.Name, level); len(got) != 1 || got[waitCredentialsUnavailable] == 0 {
			t.Errorf("%s waiting series: got %v", level, got)
		}
	}
}

// Secrets are read from the API server in every reconcile. A server that does
// not answer once must not turn a healthy repository into an unreachable one.
func TestReconcile_UnreadableSecretIsToleratedBriefly(t *testing.T) {
	r, br := waitingRepository(t, "slow-api")
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if _, ok := o.(*corev1.Secret); ok {
				return errors.New("etcdserver: request timed out")
			}
			return c.Get(ctx, key, o, opts...)
		},
	})
	status := func() *metav1.Condition {
		var got aretev1alpha1.BackupRepository
		if err := r.Get(context.Background(), client.ObjectKeyFromObject(br), &got); err != nil {
			t.Fatal(err)
		}
		for i := range got.Status.Conditions {
			if got.Status.Conditions[i].Type == aretev1alpha1.ConditionReachable {
				return &got.Status.Conditions[i]
			}
		}
		return nil
	}
	reconcileOnce(t, r, br.Name)
	if c := status(); c != nil {
		t.Fatalf("status changed after a single failed read: %+v", c)
	}
	// It lasts: now it has to be said.
	r.credsTransient.Store(reconcileRequest(br.Name).NamespacedName, time.Now().Add(-time.Hour))
	reconcileOnce(t, r, br.Name)
	if c := status(); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("a Secret that stays unreadable is not reported: %+v", c)
	}
}

func TestCheckMaxConcurrentValidations(t *testing.T) {
	for n, ok := range map[int]bool{-1: false, 0: false, 1: true, 4: true, 64: true, 65: false} {
		if err := CheckMaxConcurrentValidations(n); (err == nil) != ok {
			t.Errorf("%d: err=%v", n, err)
		}
	}
	if (&BackupRepositoryReconciler{}).maxConcurrentValidations() != DefaultMaxConcurrentValidations {
		t.Error("an unset limit must mean the default, not unlimited")
	}
}

func reconcileRequest(name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Name: name}}
}
