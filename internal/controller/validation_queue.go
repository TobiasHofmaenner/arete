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
	"sort"
	"sync"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
	aretemetrics "github.com/TobiasHofmaenner/arete/internal/metrics"
)

// Bounds of the cluster-wide limit on validation Jobs that run at the same
// time. There is no value for "unlimited".
//
// Four is small enough that a burst (after an installation, or when many
// repositories share the same schedule) does not saturate the store or the
// nodes, and large enough for the usual load: with validations of ten minutes
// four slots complete 144 runs in six hours.
const (
	DefaultMaxConcurrentValidations = 4
	minMaxConcurrentValidations     = 1
	maxMaxConcurrentValidations     = 64
)

// CheckMaxConcurrentValidations rejects a limit outside the supported range.
func CheckMaxConcurrentValidations(n int) error {
	if n < minMaxConcurrentValidations || n > maxMaxConcurrentValidations {
		return fmt.Errorf("maximum number of concurrent validation Jobs is %d, must be between %d and %d",
			n, minMaxConcurrentValidations, maxMaxConcurrentValidations)
	}
	return nil
}

// Reasons why a validation that is due has not started. They are the values
// of the metric's "reason" label.
const (
	// waitLimitReached: the cluster-wide limit is used up, the free slots
	// belong to repositories that go first, or it is not known how many Jobs
	// run.
	waitLimitReached = "LimitReached"
	// waitRepositoryBusy: another validation of the same repository runs or
	// comes first.
	waitRepositoryBusy = "RepositoryBusy"
	// waitListingPending: a sampled retrieval needs a full listing of the
	// repository, and others are listed first or the last attempt failed.
	waitListingPending = "ListingPending"
	// waitStartFailed: the Job could not be created.
	waitStartFailed = "StartFailed"
	// waitCredentialsUnavailable: the credentials Secret cannot be used.
	waitCredentialsUnavailable = "CredentialsUnavailable"
	// waitStoreUnreachable: the probe could not reach the store, so a
	// validator could not either.
	waitStoreUnreachable = "S3Unreachable"
)

var allWaitReasons = []string{
	waitLimitReached, waitRepositoryBusy, waitListingPending, waitStartFailed, waitCredentialsUnavailable,
	waitStoreUnreachable,
}

// validationWait describes a validation that is due and has not started.
type validationWait struct {
	since  time.Time // when the run became due
	reason string    // one of the wait* constants
	detail string    // the same for a human, with the numbers or the error
}

// queued reports whether the validation waits for a slot under the
// cluster-wide limit. It then keeps the repository's place: a later level of
// the same repository must not ask for a slot of its own.
func (w *validationWait) queued() bool {
	return w != nil && w.reason == waitLimitReached
}

// note returns the reason as a suffix for a condition message, or "".
func (w *validationWait) note() string {
	if w == nil {
		return ""
	}
	return fmt.Sprintf("; due since %s but not started: %s (%s)",
		w.since.UTC().Format(time.RFC3339), w.reason, w.detail)
}

// queueTicket is a repository's place in the queue for a validation slot.
type queueTicket struct {
	forced bool      // an operator asked for the run through an annotation
	last   time.Time // when the last Job of the repository ended, zero: none has
}

// validationQueue decides who gets a free validation slot.
//
// The repository whose last attempt is longest ago goes first, not the one that
// has been due longest: what cannot be validated is always due, and would keep
// all others from their schedule. It also puts every first E2 before a first
// E3 when everything is due after an installation (see also firstE4Delay).
//
// Only the order of the repositories that are waiting right now is kept in
// memory. How many Jobs run is always read from the API server, and the time of
// the last attempt from the status, so after a restart the limit holds from
// the first Job and the order is the same again as soon as each repository has
// been reconciled once.
//
// A repository is in the queue only if its last reconcile asked for a slot and
// did not get one. One that cannot start a Job for another reason does not
// hold up those behind it.
type validationQueue struct {
	mu      sync.Mutex
	waiting map[string]queueTicket // by BackupRepository name
	// starting holds the repositories (by UID) that were given a slot and are
	// creating their Job. They count as running until that is done.
	starting map[types.UID]struct{}

	// wake is the channel of listingQueue.wake. A Job that ends wakes the next
	// repositories by itself (nextInQueue). It is needed when a slot becomes
	// available without such an event.
	wake chan<- event.GenericEvent
}

// before reports whether ticket a (of repository an) goes before ticket b:
// forced runs first, then the one whose last attempt is longest ago.
func (a queueTicket) before(b queueTicket, an, bn string) bool {
	if a.forced != b.forced {
		return a.forced
	}
	if !a.last.Equal(b.last) {
		return a.last.Before(b.last)
	}
	return an < bn
}

// ahead counts the waiting repositories that go before the given one.
// The caller holds q.mu.
func (q *validationQueue) ahead(name string, t queueTicket) int {
	n := 0
	for other, ticket := range q.waiting {
		if other != name && ticket.before(t, other, name) {
			n++
		}
	}
	return n
}

// leave removes a repository from the queue. It may have been woken for a free
// slot that it no longer wants, so the next one is asked.
func (q *validationQueue) leave(name string) {
	q.mu.Lock()
	_, waited := q.waiting[name]
	delete(q.waiting, name)
	q.mu.Unlock()
	if waited {
		q.wakeNext()
	}
}

// started gives back the reservation made by claimSlot. By now the Job exists
// and counts by itself. If it could not be created, the next repository is
// asked. A repository leaves the queue when it asks, so this comes to an end
// also when the Jobs of all of them are refused.
func (q *validationQueue) started(uid types.UID, jobExists bool) {
	q.mu.Lock()
	delete(q.starting, uid)
	q.mu.Unlock()
	if !jobExists {
		q.wakeNext()
	}
}

// wakeNext lets the first waiting repository ask for a slot again.
func (q *validationQueue) wakeNext() {
	for _, name := range q.front(1) {
		wakeUp(q.wake, name)
	}
}

// front returns the names of the first n waiting repositories, in order.
func (q *validationQueue) front(n int) []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	names := make([]string, 0, len(q.waiting))
	for name := range q.waiting {
		names = append(names, name)
	}
	sort.Slice(names, func(i, k int) bool {
		return q.waiting[names[i]].before(q.waiting[names[k]], names[i], names[k])
	})
	return names[:min(max(n, 0), len(names))]
}

// slotCountTimeout bounds the one API call made while the queue is locked.
const slotCountTimeout = 15 * time.Second

// startValidation starts a validation that is due, or records in out why it has
// not started.
//
// allowed is false while another validation of the same repository runs or
// comes first. create builds and submits the Job. It runs outside the queue's
// lock, because a sampled retrieval may have to list the repository first. The
// slot is claimed before that, so that no repository is listed in vain. While
// it is listed the slot counts as used; only one is listed at a time.
//
// A run that waits for its turn leaves the level's condition as it is: the
// last result stays until it expires. So does one that cannot start
// (out.notRun), but then the condition says so.
func (r *BackupRepositoryReconciler) startValidation(
	ctx context.Context, br *aretev1alpha1.BackupRepository, l validationLevel, since time.Time, allowed bool,
	out *levelOutcome, create func() error,
) {
	log := logf.FromContext(ctx).WithValues("level", l.name)
	if !allowed {
		out.wait = &validationWait{since: since, reason: waitRepositoryBusy,
			detail: "another validation of this repository runs or comes first"}
		return
	}
	if out.wait = r.claimSlot(ctx, br, l, since); out.wait == nil {
		defer func() { r.queue.started(br.UID, out.jobActive) }()
		err := create()
		switch {
		case err == nil:
			out.jobActive = true
			out.recheckAfter = podStartGrace
			log.Info("Started validation Job", "format", br.Spec.Format, "dueSince", since)
			return
		case errors.Is(err, errNoSample):
			out.wait = &validationWait{since: since, reason: waitListingPending, detail: err.Error()}
		default:
			out.notRun = r.noAnswerCondition(ctx, br, l, whyNoJob(err))
			out.wait = &validationWait{since: since, reason: waitStartFailed, detail: out.notRun.Reason}
			// Log the cleaned message, not err: it can quote foreign text.
			log.Error(nil, "Could not start validation Job",
				"reason", out.notRun.Reason, "message", out.notRun.Message)
			return
		}
	}
	log.Info("Validation is due but has to wait",
		"dueSince", since, "reason", out.wait.reason, "detail", out.wait.detail)
}

// firstE4Delay moves the first full retrieval of a repository back in the
// queue, as if its last attempt had been this much later. When E4 is new
// everywhere, all of them are due at once and take long, and the other levels
// of every repository must not wait for that.
const firstE4Delay = 24 * time.Hour

// claimSlot reserves one of the cluster-wide validation slots for level l of
// br. It returns nil when br may create a Job now; the caller must then call
// queue.started. Otherwise it returns why br has to wait.
func (r *BackupRepositoryReconciler) claimSlot(
	ctx context.Context, br *aretev1alpha1.BackupRepository, l validationLevel, since time.Time,
) *validationWait {
	q := &r.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.waiting, br.Name)
	ticket := queueTicket{forced: r.forcePending(br), last: r.lastAttempt(ctx, br)}
	if l.name == labelLevelE4 && l.lastRun == nil {
		ticket.last = ticket.last.Add(firstE4Delay)
	}
	wait := func(detail string) *validationWait {
		if q.waiting == nil {
			q.waiting = map[string]queueTicket{}
		}
		q.waiting[br.Name] = ticket
		return &validationWait{since: since, reason: waitLimitReached, detail: detail}
	}

	// Read from the API server, not from the cache: a Job another worker has
	// just created may not have reached the cache yet.
	ctx, cancel := context.WithTimeout(ctx, slotCountTimeout)
	defer cancel()
	running, err := r.runningValidations(ctx, r.liveReader())
	if err != nil {
		// Unknown is treated as full: better a late run than too many.
		return wait("could not count the running validation Jobs: " + err.Error())
	}
	if running[br.UID] {
		return &validationWait{since: since, reason: waitRepositoryBusy,
			detail: "another validation of this repository runs"}
	}

	used := len(running)
	for uid := range q.starting {
		if !running[uid] {
			used++
		}
	}

	limit := r.maxConcurrentValidations()
	if ahead := q.ahead(br.Name, ticket); used+ahead >= limit {
		return wait(fmt.Sprintf("%d of at most %d validation Jobs run in the cluster, %d repositories go first",
			used, limit, ahead))
	}
	if q.starting == nil {
		q.starting = map[types.UID]struct{}{}
	}
	q.starting[br.UID] = struct{}{}
	return nil
}

// lastAttempt returns when the last validation Job of br ended, at any level.
// The Jobs count as well as the status: one that was read in this reconcile is
// not in the status yet.
func (r *BackupRepositoryReconciler) lastAttempt(
	ctx context.Context, br *aretev1alpha1.BackupRepository,
) (last time.Time) {
	jobs, _ := r.listValidationJobs(ctx, r.Client, br, "") // without them the place is only less exact
	for _, l := range validationLevels(br) {
		if l = l.afterJobs(jobsAtCurrentLocation(br, jobs)); l.lastRun != nil && l.lastRun.After(last) {
			last = l.lastRun.Time
		}
	}
	return last
}

// levelOrder returns in which order the levels of br may use its turn: the one
// that has been due longest first. A repository gets one turn per round of the
// queue. When a round takes longer than the interval of a level, that level is
// due at every turn, and in a fixed order the others would never run.
//
// A level that never ran goes before those that did, so that a first E3 follows
// the first E2 directly. Only a first E4 goes last, because it takes long. jobs
// holds the validation Jobs of br: one that has just ended counts as well.
func levelOrder(br *aretev1alpha1.BackupRepository, jobs []batchv1.Job, now time.Time) []string {
	levels := validationLevels(br)
	names, rank := make([]string, 0, len(levels)), make(map[string]time.Time, len(levels))
	last := now.Add(time.Second) // after everything that is due
	for _, l := range levels {
		l = l.afterJobs(slices.DeleteFunc(slices.Clone(jobs), func(j batchv1.Job) bool {
			return j.Labels[labelLevel] != l.name
		}))
		names, rank[l.name] = append(names, l.name), last
		if at, _ := l.dueAt(); l.due(now) && (l.lastRun != nil || l.name != labelLevelE4) {
			rank[l.name] = at
		}
	}
	slices.SortStableFunc(names, func(a, b string) int { return rank[a].Compare(rank[b]) })
	return names
}

// maxConcurrentValidations returns the configured limit, or the default when
// the reconciler was built without one.
func (r *BackupRepositoryReconciler) maxConcurrentValidations() int {
	if r.MaxConcurrentValidations == 0 {
		return DefaultMaxConcurrentValidations
	}
	return r.MaxConcurrentValidations
}

// liveReader returns the client that reads from the API server, not from the
// cache. It is used where the cache may be behind (a Job created a moment ago)
// or should not hold the objects at all (events).
func (r *BackupRepositoryReconciler) liveReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// forcePending reports whether an annotation asks for a validation of br that
// has not been honoured yet. The whole repository then goes first, not only
// the level that was asked for: a scheduled run that comes before the forced
// one would otherwise make it wait at the end of the queue.
func (r *BackupRepositoryReconciler) forcePending(br *aretev1alpha1.BackupRepository) bool {
	_, revalidate := r.resolveForceRevalidate(br, logr.Discard())
	_, e4 := r.resolveForceE4(br, logr.Discard())
	return revalidate || e4
}

// runningValidations returns the repositories (by UID) that have a validation
// Job running, in the whole cluster. Each of them uses one slot. The Jobs are
// read through c. A Job whose validator does not start is left out: it uses
// neither the store nor a node, and would keep the slot until its deadline.
//
// Validation Jobs run in the namespaces of the tenants, and whoever may create
// Jobs there can copy the label and the owner reference of one. Such copies
// must not use up the limit for everybody. They cost at most the one slot that
// their repository may use anyway, and none if the repository does not exist.
func (r *BackupRepositoryReconciler) runningValidations(
	ctx context.Context, c client.Reader,
) (map[types.UID]bool, error) {
	var repositories aretev1alpha1.BackupRepositoryList
	if err := r.List(ctx, &repositories); err != nil {
		return nil, err
	}
	byUID := make(map[types.UID]*aretev1alpha1.BackupRepository, len(repositories.Items))
	for i := range repositories.Items {
		byUID[repositories.Items[i].UID] = &repositories.Items[i]
	}
	var jobs batchv1.JobList
	if err := c.List(ctx, &jobs, client.HasLabels{labelOwnerName}); err != nil {
		return nil, err
	}
	running := map[types.UID]bool{}
	for i := range jobs.Items {
		job := &jobs.Items[i]
		if owner := validationJobOwner(job); owner != nil && byUID[owner.UID] != nil &&
			jobHoldsSlot(job) && !doesNotStart(byUID[owner.UID], job) {
			running[owner.UID] = true
		}
	}
	return running, nil
}

// doesNotStart reports whether the status of br says why the validator of the
// Job, which had podStartGrace to start, has not.
func doesNotStart(br *aretev1alpha1.BackupRepository, job *batchv1.Job) bool {
	for _, l := range validationLevels(br) {
		if l.name == job.Labels[labelLevel] {
			c := apimeta.FindStatusCondition(br.Status.Conditions, l.condition)
			return notStartedReasons[attemptReason(c)] && time.Since(job.CreationTimestamp.Time) >= podStartGrace
		}
	}
	return false
}

// validationJobOwner returns the owner reference of the BackupRepository that
// controls the object, or nil when it is not one of arete's.
func validationJobOwner(obj client.Object) *metav1.OwnerReference {
	ref := metav1.GetControllerOf(obj)
	if ref == nil || ref.Kind != "BackupRepository" {
		return nil
	}
	if gv, err := schema.ParseGroupVersion(ref.APIVersion); err != nil || gv.Group != aretev1alpha1.GroupVersion.Group {
		return nil
	}
	return ref
}

// jobHoldsSlot reports whether a Job counts against the cluster-wide limit.
//
// That is narrower than jobInFlight. A Job whose outcome is decided
// (FailureTarget, SuccessCriteriaMet) only waits for its pods to go away. On a
// node that is down this takes until the node returns, and validation of every
// other repository must not wait for that. A suspended Job does not run.
func jobHoldsSlot(j *batchv1.Job) bool {
	if j.Spec.Suspend != nil && *j.Spec.Suspend {
		return false
	}
	for _, c := range j.Status.Conditions {
		if c.Status == corev1.ConditionTrue &&
			(c.Type == batchv1.JobFailureTarget || c.Type == batchv1.JobSuccessCriteriaMet) {
			return false
		}
	}
	return jobInFlight(j)
}

// waitingSince returns when a run that has to start now became due.
//
// For a level that never ran, the transition time of its condition is used: it
// was set to Unknown when the level was enabled. A level that was Unknown
// already when the location changed is due since that change. The start time of
// the controller is never used, so a restart does not reset the wait. forcedAt
// is the time in the annotation when the run was asked for by hand and is not
// due by its schedule.
func waitingSince(
	br *aretev1alpha1.BackupRepository, l validationLevel, forcedAt, now time.Time,
) time.Time {
	switch at, _ := l.dueAt(); {
	case !l.due(now):
		return forcedAt
	case l.lastRun != nil:
		return at
	}
	since := now
	if c := apimeta.FindStatusCondition(br.Status.Conditions, l.condition); c != nil {
		since = c.LastTransitionTime.Time
	}
	if moved := br.Status.LocationChangedAt; moved != nil && moved.After(since) {
		since = moved.Time
	}
	return since
}

// publishWaits exports, per level, since when and why a due validation has
// not started. A level that does not wait has no series.
func publishWaits(br *aretev1alpha1.BackupRepository, waits map[string]*validationWait) {
	for _, level := range []string{labelLevelE2, labelLevelE3, labelLevelE4} {
		w := waits[level]
		for _, reason := range allWaitReasons {
			labels := []string{br.Name, string(br.Spec.Format), level, reason}
			if w != nil && w.reason == reason {
				aretemetrics.ValidationWaitingSince.WithLabelValues(labels...).Set(float64(w.since.Unix()))
			} else {
				aretemetrics.ValidationWaitingSince.DeleteLabelValues(labels...)
			}
		}
	}
}

// waitsForCredentials returns the levels that are due by their schedule while
// the credentials cannot be used. Nothing is started in that state, and the
// wait must be as visible as any other.
func waitsForCredentials(br *aretev1alpha1.BackupRepository, now time.Time, cause error) map[string]*validationWait {
	waits := map[string]*validationWait{}
	for _, l := range validationLevels(br) {
		if l.due(now) {
			waits[l.name] = &validationWait{
				since:  waitingSince(br, l, now, now),
				reason: waitCredentialsUnavailable,
				detail: cause.Error(),
			}
		}
	}
	return waits
}

// slotFreedPredicate passes the Job events after which a slot is free: the
// Job stopped running, or was deleted while it ran.
type slotFreedPredicate struct {
	predicate.Funcs
}

func (slotFreedPredicate) Create(event.CreateEvent) bool   { return false }
func (slotFreedPredicate) Generic(event.GenericEvent) bool { return false }

func (slotFreedPredicate) Update(e event.UpdateEvent) bool {
	before, ok1 := e.ObjectOld.(*batchv1.Job)
	after, ok2 := e.ObjectNew.(*batchv1.Job)
	return ok1 && ok2 && jobHoldsSlot(before) && !jobHoldsSlot(after)
}

func (slotFreedPredicate) Delete(e event.DeleteEvent) bool {
	job, ok := e.Object.(*batchv1.Job)
	return ok && jobHoldsSlot(job)
}

// nextInQueue wakes as many of the first waiting repositories as there are
// free slots. Without it a free slot would stay unused until the next probe
// of the repository whose turn it is. That probe remains the fallback.
func (r *BackupRepositoryReconciler) nextInQueue(ctx context.Context, _ client.Object) []reconcile.Request {
	running, err := r.runningValidations(ctx, r.Client)
	if err != nil {
		logf.FromContext(ctx).Error(err, "Could not count the running validation Jobs")
		return nil
	}
	names := r.queue.front(r.maxConcurrentValidations() - len(running))
	requests := make([]reconcile.Request, 0, len(names))
	for _, name := range names {
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
	}
	return requests
}
