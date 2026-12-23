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
	"fmt"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// This file decides what the condition of a validation level (E2 to E4) says.
//
//   - True: the validator proved the repository good, and that proof is not
//     older than the level's interval allows.
//   - False: the validator ran and rejected the repository. This stays until
//     a later run accepts it; age does not turn "known bad" into "unknown".
//   - Unknown: arete has no current answer. The reason says why.
//
// A run that gave no answer changes neither True nor False. It is noted in the
// message and repeated soon. The one exception is a run that may have ended
// with a rejection (doubtReasons) at a level that nothing repeats.

// validationLevel is one validation level of one repository: which condition
// it owns, how often it runs and when it last did.
type validationLevel struct {
	name      string // e2, e3 or e4, as in the Job label and in metrics
	condition string
	interval  *metav1.Duration // nil: runs only when started by hand
	deadline  time.Duration    // of the level's Job

	// retryPause is the shortest pause before a run that did not end with a
	// good result is repeated.
	retryPause time.Duration

	lastRun     *metav1.Time // the end of the last Job, whatever became of it
	lastSuccess *metav1.Time
	// notGoodSince is since when runs have not given a good result, nil if the
	// last one did or none has ended.
	notGoodSince *metav1.Time
}

// retryPause is the shortest pause before E2 and E3 are repeated. A passing
// fault that only the validator met is then corrected before an alert that
// waits half an hour fires.
const retryPause = 10 * time.Minute

func e2Level(br *aretev1alpha1.BackupRepository) validationLevel {
	return validationLevel{
		name: labelLevelE2, condition: aretev1alpha1.ConditionMetadataValid,
		interval: &br.Spec.MetadataValidationInterval, deadline: jobActiveDeadline, retryPause: retryPause,
		notGoodSince: notGoodSince(br, aretev1alpha1.ConditionMetadataValid),
		lastRun:      br.Status.VerifiedLastValidationAt,
		lastSuccess:  br.Status.VerifiedLastSuccessfulValidationAt,
	}
}

func e3Level(br *aretev1alpha1.BackupRepository) validationLevel {
	return validationLevel{
		name: labelLevelE3, condition: aretev1alpha1.ConditionSampledIntegrityValid,
		interval: br.Spec.SampledRetrievalInterval, deadline: jobActiveDeadline, retryPause: retryPause,
		notGoodSince: notGoodSince(br, aretev1alpha1.ConditionSampledIntegrityValid),
		lastRun:      br.Status.VerifiedLastSampledRetrievalAt,
		lastSuccess:  br.Status.VerifiedLastSuccessfulSampledRetrievalAt,
	}
}

func e4Level(br *aretev1alpha1.BackupRepository) validationLevel {
	l := validationLevel{
		name: labelLevelE4, condition: aretev1alpha1.ConditionFullRetrievalCompleted,
		interval: br.Spec.FullRetrievalInterval, deadline: e4ActiveDeadline,
		// It can move terabytes. A day is also the shortest interval allowed.
		retryPause:   24 * time.Hour,
		notGoodSince: notGoodSince(br, aretev1alpha1.ConditionFullRetrievalCompleted),
		lastSuccess:  br.Status.VerifiedLastSuccessfulFullRetrievalAt,
	}
	if br.Status.LastFullRetrieval != nil {
		l.lastRun = &br.Status.LastFullRetrieval.CompletedAt
	}
	return l
}

func notGoodSince(br *aretev1alpha1.BackupRepository, condition string) *metav1.Time {
	c := apimeta.FindStatusCondition(br.Status.Conditions, condition)
	if c != nil && c.Status == metav1.ConditionFalse {
		return &c.LastTransitionTime
	}
	return noAnswerSince(c)
}

func validationLevels(br *aretev1alpha1.BackupRepository) []validationLevel {
	return []validationLevel{e2Level(br), e3Level(br), e4Level(br)}
}

// lastRunSucceeded reports whether the most recent run proved the repository
// good.
func (l validationLevel) lastRunSucceeded() bool {
	return l.lastRun != nil && l.lastSuccess != nil && !l.lastSuccess.Before(l.lastRun)
}

// afterJobs returns the level as it is after the newest finished Job in jobs.
//
// The "is a run due?" check must use it. Status is only patched at the end of
// a reconcile, so in the reconcile that reads a finished Job the recorded time
// is still the previous run's: checking against it started a second Job
// straight after every first one.
func (l validationLevel) afterJobs(jobs []batchv1.Job) validationLevel {
	job := pickLatestCompletedJob(jobs)
	if job == nil {
		return l
	}
	done := metav1.NewTime(jobEndedAt(job, time.Now()))
	if l.lastRun != nil && !done.After(l.lastRun.Time) {
		return l
	}
	l.lastRun = &done
	if jobSucceeded(job) {
		l.lastSuccess = &done
	}
	return l
}

// dueAt returns when the level has to run again. ok is false when it has no
// interval: it is then started by hand only, whatever its last run said.
//
// A good result is renewed after the interval. A run that ended in any other
// way is repeated earlier: that confirms a rejection, corrects one that had a
// passing cause arete did not see, and replaces a missing answer. The pause
// is as long as the level has gone without a good result, at least retryPause
// and at most the interval, so it doubles from run to run.
func (l validationLevel) dueAt() (at time.Time, ok bool) {
	switch {
	case l.interval == nil:
		return time.Time{}, false
	case l.lastRun == nil:
		return time.Time{}, true
	case l.lastRunSucceeded():
		return l.lastRun.Add(l.interval.Duration), true
	}
	pause := l.retryPause
	if l.notGoodSince != nil {
		pause = max(pause, l.lastRun.Sub(l.notGoodSince.Time))
	}
	return l.lastRun.Add(min(pause, l.interval.Duration)), true
}

// due reports whether the level has to run now by its schedule.
func (l validationLevel) due(now time.Time) bool {
	at, ok := l.dueAt()
	return ok && !at.After(now)
}

// acceptedWait is how long a due validation may wait for its turn before that
// counts as a problem. The alert AreteValidationWaiting fires after the same
// time, so whoever operates arete hears of the queue before results expire.
const acceptedWait = 2 * time.Hour

// validUntil returns when the last good result expires. ok is false when
// there is none, or when the level has no interval (E4 started by hand),
// because then nobody promised a newer one.
//
// The allowance is what a healthy arete can need at most: the interval, one
// probe interval until the due run is noticed, the wait for its turn, and the
// run itself. The wait also covers that a run is stopped and repeated, except
// for E4, whose pause is a day. An E4 that was stopped gets this day in
// addition, but only one: if the repetition is stopped as well, the proof
// expires.
func (l validationLevel) validUntil(probeInterval time.Duration) (until time.Time, ok bool) {
	if l.interval == nil || l.lastSuccess == nil {
		return time.Time{}, false
	}
	allowance := l.interval.Duration + probeInterval + acceptedWait + l.deadline
	if l.retryPause > acceptedWait && !l.lastRunSucceeded() {
		allowance += l.retryPause
	}
	return l.lastSuccess.Add(allowance), true
}

// proven says when the repository was last proven good at this level.
func (l validationLevel) proven() string {
	if l.lastSuccess == nil {
		return "never proven good at this location"
	}
	return "last proven good at " + stamp(l.lastSuccess.Time)
}

// succeeded is the condition of a level whose last good result still counts.
func (l validationLevel) succeeded() *metav1.Condition {
	return condTrue(aretev1alpha1.ReasonProbeSucceeded, "validation succeeded at "+stamp(l.lastSuccess.Time))
}

// recorded rebuilds the level's condition from the recorded times, for when
// the condition itself was replaced by one that no longer applies.
func (l validationLevel) recorded() *metav1.Condition {
	switch {
	case l.lastRun == nil:
		return nil
	case l.lastRunSucceeded():
		return l.succeeded()
	default:
		return condUnknown(aretev1alpha1.ReasonValidationInterrupted,
			fmt.Sprintf("the last run (%s) gave no result; %s", stamp(l.lastRun.Time), l.proven()))
	}
}

// stamp formats a time for a condition message. Messages carry points in
// time, never ages: an age would change the message on every probe.
func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// levelOutcome is what one reconcile learned about a validation level.
type levelOutcome struct {
	// jobActive: a Job of this level is in progress.
	jobActive bool
	// running: its validator has started.
	running bool
	// recheckAfter: look again after this time (0: no wish).
	recheckAfter time.Duration

	// completedResult is the result of a Job that ended since the last
	// reconcile, nil if there is none. Unknown means that its validator gave no
	// answer, or never started.
	completedResult *metav1.Condition
	completedAt     *time.Time

	// finishedJob is that Job. It is nil when the Job was gone already.
	finishedJob *batchv1.Job

	// notRun says why a wanted run could not start; nil if it did, if none is
	// wanted, or if it only waits for its turn. Always Unknown.
	notRun *metav1.Condition

	// wait is set while a run is due and has not started, for any reason.
	wait *validationWait

	// idle: arete looked, and no run is due, requested or in progress.
	idle bool
}

// recordRun writes the times of a finished run to the level's status fields.
func recordRun(lastRun, lastSuccess **metav1.Time, out levelOutcome) {
	if out.completedResult == nil {
		return
	}
	at := metav1.NewTime(*out.completedAt)
	*lastRun = &at
	recordSuccess(lastSuccess, out)
}

func recordSuccess(lastSuccess **metav1.Time, out levelOutcome) {
	if out.completedResult != nil && out.completedResult.Status == metav1.ConditionTrue {
		at := metav1.NewTime(*out.completedAt)
		*lastSuccess = &at
	}
}

// adoptSuccessTimes fills the verifiedLastSuccessful* fields of a status
// written by a version of arete that does not have them, also when that version
// ran in between and left older times in them. A condition that is True
// describes the most recent run, so that run succeeded, unless the message
// says that it gave no answer.
func adoptSuccessTimes(br *aretev1alpha1.BackupRepository) {
	st := &br.Status
	for _, l := range validationLevels(br) {
		c := apimeta.FindStatusCondition(st.Conditions, l.condition)
		if l.lastRun == nil || l.lastRunSucceeded() ||
			c == nil || c.Status != metav1.ConditionTrue || attemptReason(c) != "" {
			continue
		}
		at := l.lastRun.DeepCopy()
		switch l.name {
		case labelLevelE2:
			st.VerifiedLastSuccessfulValidationAt = at
		case labelLevelE3:
			st.VerifiedLastSuccessfulSampledRetrievalAt = at
		case labelLevelE4:
			st.VerifiedLastSuccessfulFullRetrievalAt = at
		}
	}
}

// noJobReasons are the reasons for which no validation Job exists: once none
// is wanted any more, they no longer apply.
var noJobReasons = map[string]bool{
	aretev1alpha1.ReasonLocationChanged:       true,
	aretev1alpha1.ReasonValidatorImageMissing: true,
	aretev1alpha1.ReasonValidationSetupFailed: true,
	aretev1alpha1.ReasonValidationJobRefused:  true,
	aretev1alpha1.ReasonFormatNotImplemented:  true,
}

// notStartedReasons are the reasons for which a Job exists but its validator
// has not started.
var notStartedReasons = map[string]bool{
	aretev1alpha1.ReasonValidatorPodMissing:        true,
	aretev1alpha1.ReasonValidatorPodUnschedulable:  true,
	aretev1alpha1.ReasonValidatorImagePullFailed:   true,
	aretev1alpha1.ReasonValidatorConfigError:       true,
	aretev1alpha1.ReasonValidatorVolumeUnavailable: true,
	aretev1alpha1.ReasonValidatorPodNotStarted:     true,
}

// doubtReasons are the reasons of a run that may have ended with a rejection
// which arete could not confirm or did not see.
var doubtReasons = map[string]bool{
	aretev1alpha1.ReasonS3Unreachable:        true,
	aretev1alpha1.ReasonValidationResultLost: true,
}

// answer returns what this reconcile learned about the latest attempt: its
// result, why it could not start, or that a new one is in progress after one
// that did not start. nil means nothing new. latest is the reason of the
// latest attempt so far.
func (out levelOutcome) answer(l validationLevel, latest string) *metav1.Condition {
	switch {
	case out.completedResult != nil:
		return out.completedResult
	case out.notRun != nil:
		return out.notRun
	case out.jobActive && noJobReasons[latest] && latest != aretev1alpha1.ReasonLocationChanged,
		out.running && notStartedReasons[latest]:
		return condUnknown(aretev1alpha1.ReasonValidationPending,
			"a validation run is in progress after an earlier attempt gave no result; "+l.proven())
	}
	return nil
}

// settleLevel returns the condition of a level after this reconcile, or nil
// if there has been no result and no failed attempt yet. l must describe the
// status after recordRun.
func settleLevel(
	br *aretev1alpha1.BackupRepository, l validationLevel, out levelOutcome, now time.Time,
) *metav1.Condition {
	current := preservedCondition(br, l.condition)
	good := func() bool { return current != nil && current.Status == metav1.ConditionTrue }
	if good() && l.lastRun == nil {
		current = nil // nothing says since when
	}
	latest := attemptReason(current)
	answer := out.answer(l, latest)
	if answer == nil && current == nil {
		return nil
	}
	if answer == nil && out.idle && noJobReasons[latest] {
		// The run that could not start is not wanted any more.
		if answer = l.recorded(); answer == nil {
			return nil
		}
		if current.Status == metav1.ConditionFalse {
			answer, current.Message = nil, strings.Split(current.Message, noAnswerNote)[0]
		}
	}

	until, expires := l.validUntil(br.Spec.ProbeInterval.Duration)
	expired := expires && now.After(until)
	switch {
	case answer == nil:
		if current.Reason == aretev1alpha1.ReasonValidationOverdue && !expired && l.lastSuccess != nil {
			// For example after the interval was raised. It was True before.
			current = keepNote(l.succeeded(), current)
		}
	case answer.Status != metav1.ConditionUnknown:
		current = answer
	default:
		current = withNoAnswer(current, answer, good() && expired)
	}

	reason, message := latestAttempt(current)
	switch {
	case good() && l.interval == nil && doubtReasons[reason]:
		return condUnknown(reason, message)
	case good() && l.lastSuccess == nil:
		// The API server does not store when that was: its CRD is older.
		return keepNote(condUnknown(aretev1alpha1.ReasonValidationOverdue,
			"the last run gave no result, and it is not recorded when the repository was last proven good"), current)
	case expired && (good() || current.Reason == aretev1alpha1.ReasonValidationOverdue):
		return keepNote(condUnknown(aretev1alpha1.ReasonValidationOverdue, fmt.Sprintf(
			"%s; the result expired at %s because no newer run (interval %s) has finished%s",
			l.proven(), stamp(until), l.interval.Duration, out.wait.note())), current)
	}
	return current
}

// noAnswerNote introduces the note about runs that gave no answer: since when,
// and next to a result also the reason and message of the last of them.
const noAnswerNote = "; no result from runs since "

// withNoAnswer returns the condition after a run gave no answer. The result in
// current stays, with a note that replaces the one about an earlier run. If
// there is none, or it does not count any more (lapsed), answer takes its place.
func withNoAnswer(current, answer *metav1.Condition, lapsed bool) *metav1.Condition {
	since := noAnswerSince(current)
	if since == nil {
		since = new(metav1.Now())
	}
	note := noAnswerNote + stamp(since.Time)
	if lapsed || current == nil || current.Status == metav1.ConditionUnknown {
		return condUnknown(answer.Reason, answer.Message+note)
	}
	result, _, _ := strings.Cut(current.Message, noAnswerNote)
	kept := *current
	kept.Message = result + note + ": " + answer.Reason + ": " + answer.Message
	return &kept
}

// noAnswerSince reads from a level's condition since when runs have given no
// answer, nil if the last one did.
func noAnswerSince(c *metav1.Condition) *metav1.Time {
	if c == nil {
		return nil
	}
	_, note, _ := strings.Cut(c.Message, noAnswerNote)
	since, _, _ := strings.Cut(note, ": ")
	t, err := time.Parse(time.RFC3339, since)
	if err != nil {
		return nil
	}
	return &metav1.Time{Time: t}
}

// keepNote copies the note about later runs without an answer from the
// condition that next replaces.
func keepNote(next, current *metav1.Condition) *metav1.Condition {
	if _, note, ok := strings.Cut(current.Message, noAnswerNote); ok {
		next.Message += noAnswerNote + note
	}
	return next
}

// replaceResult returns the condition after next arrived. A repository the
// validator rejected stays rejected until a validator accepts it: a later run
// that gave no answer is added to the message, it does not replace the
// verdict.
func replaceResult(current, next *metav1.Condition) *metav1.Condition {
	if current == nil || current.Status != metav1.ConditionFalse || next.Status != metav1.ConditionUnknown {
		return next
	}
	return withNoAnswer(current, next, false)
}

// latestAttempt returns why the latest attempt gave no answer according to a
// level's condition: reason and message, or "" if it gave one.
func latestAttempt(c *metav1.Condition) (reason, message string) {
	if c == nil {
		return "", ""
	}
	result, note, _ := strings.Cut(c.Message, noAnswerNote)
	if _, attempt, ok := strings.Cut(note, ": "); ok {
		reason, message, _ = strings.Cut(attempt, ": ")
	} else if c.Status == metav1.ConditionUnknown {
		reason, message = c.Reason, result
	}
	return reason, message
}

func attemptReason(c *metav1.Condition) string {
	reason, _ := latestAttempt(c)
	return reason
}

// provenResultLapsed reports whether arete cannot vouch for the repository
// only because a result that used to be good is too old, could not be
// renewed, or belongs to an earlier location, because the result of a run was
// lost, or because the check of the newest base backup has no answer yet (its
// last WAL segment may still be on its way).
// The most recent answer of the validator, if there is one at this location,
// was not a rejection: a rejected level stays False until it is accepted.
func provenResultLapsed(br *aretev1alpha1.BackupRepository) bool {
	for _, l := range validationLevels(br) {
		c := apimeta.FindStatusCondition(br.Status.Conditions, l.condition)
		if c != nil && c.Status == metav1.ConditionUnknown &&
			(l.lastSuccess != nil || c.Reason == aretev1alpha1.ReasonValidationOverdue ||
				c.Reason == aretev1alpha1.ReasonValidationResultLost || br.Status.LocationChangedAt != nil) {
			return true
		}
	}
	return e2Level(br).lastSuccess != nil && apimeta.IsStatusConditionPresentAndEqual(
		br.Status.Conditions, aretev1alpha1.ConditionBackupComplete, metav1.ConditionUnknown)
}

// hasResults reports whether st holds anything learned about a repository.
func hasResults(st *aretev1alpha1.BackupRepositoryStatus) bool {
	return len(st.Conditions) > 0 || st.VerifiedLastValidationAt != nil ||
		st.VerifiedLastSampledRetrievalAt != nil || st.LastFullRetrieval != nil
}

// discardObsoleteResults removes from br.Status, in memory, the results that
// say nothing about the repository as it is now. When that is because the
// location changed, it returns a description of the change, otherwise "".
func discardObsoleteResults(br *aretev1alpha1.BackupRepository, now time.Time) (locationChange string) {
	st := &br.Status
	location := repositoryLocation(br.Spec)
	switch {
	case !hasResults(st):
		return ""
	case st.ObservedLocation == location,
		// Written by a version that did not record the location, and the spec
		// has not been touched since: the results belong to this location.
		st.ObservedLocation == "" && st.ObservedGeneration == br.Generation:
		discardFutureResults(br, now)
		return ""
	case st.ObservedLocation == "":
		locationChange = "the spec changed since the last results were recorded, " +
			"and they do not say which location they belong to; it is " + location + " now"
	default:
		locationChange = fmt.Sprintf("the location changed from %s to %s", st.ObservedLocation, location)
	}
	discardLocation(br, locationChange, now)
	return locationChange
}

// discardLocation drops everything learned about the previous location.
//
// claimedLastSuccessfulBackup is the exception. It is replaced as soon as the
// new location was read (and BackupCurrent is Unknown until then), but it is
// not cleared before that: a repository with no known backup and an empty
// listing counts as empty, and "could not read the new location" must not
// end there.
func discardLocation(br *aretev1alpha1.BackupRepository, note string, now time.Time) {
	st := &br.Status
	at := metav1.NewTime(now)
	st.ObservedLocation = repositoryLocation(br.Spec)
	st.LocationChangedAt = &at
	st.VerifiedLastValidationAt, st.VerifiedLastSuccessfulValidationAt = nil, nil
	st.VerifiedLastSampledRetrievalAt, st.VerifiedLastSuccessfulSampledRetrievalAt = nil, nil
	st.LastFullRetrieval, st.VerifiedLastSuccessfulFullRetrievalAt = nil, nil
	st.FullRetrievalStartedAt, st.LastUnreachableAt = nil, nil
	st.ClaimedLatestBackup, st.DetectedFormat, st.DetectedVersion = nil, "", ""
	st.ObservedInventory, st.ObservedGrowth, st.ObservedNewestWALSegment = nil, nil, nil
	st.LastCompletenessCheckAt = nil

	if br.Spec.FullRetrievalInterval == nil {
		// Nobody asked for E4 at the new location, so it is not missing.
		removeCondition(&st.Conditions, aretev1alpha1.ConditionFullRetrievalCompleted)
	}
	unvalidated := condUnknown(aretev1alpha1.ReasonLocationChanged, fmt.Sprintf(
		"not validated yet: %s (noticed at %s), and the results of the old location were dropped",
		note, stamp(now)))
	for i := range st.Conditions {
		unvalidated.ObservedGeneration = br.Generation
		setCondition(&st.Conditions, st.Conditions[i].Type, unvalidated)
	}
}

// discardFutureResults handles a clock that was set back: a recorded time in
// the future would never become due again, and a new result would look older
// than the recorded one and be ignored.
func discardFutureResults(br *aretev1alpha1.BackupRepository, now time.Time) {
	st := &br.Status
	inFuture := func(t *metav1.Time) bool { return t != nil && forceTimestampInFuture(t.Time, now) }
	forget := func(t **metav1.Time) {
		if inFuture(*t) {
			*t = nil
		}
	}

	for _, l := range []validationLevel{e2Level(br), e3Level(br)} {
		if inFuture(l.lastRun) && apimeta.IsStatusConditionTrue(st.Conditions, l.condition) {
			setCondition(&st.Conditions, l.condition, condUnknown(aretev1alpha1.ReasonValidationOverdue, fmt.Sprintf(
				"the last result is recorded at %s, which is in the future: the clock was changed, "+
					"so its age is not known; validating again", stamp(l.lastRun.Time))))
		}
	}
	forget(&st.VerifiedLastValidationAt)
	forget(&st.VerifiedLastSuccessfulValidationAt)
	forget(&st.VerifiedLastSampledRetrievalAt)
	forget(&st.VerifiedLastSuccessfulSampledRetrievalAt)
	forget(&st.LastUnreachableAt)
	forget(&st.LastForceRevalidatedAt)
	forget(&st.LastForcedE4At)
	if st.ObservedInventory != nil {
		forget(&st.ObservedInventory.ObservedAt) // of unknown age, so it is taken again
	}

	// E4 may have been started by hand, and nothing would repeat it. Count
	// its age from now instead of dropping the result.
	if e4 := e4Level(br); inFuture(e4.lastRun) {
		st.LastFullRetrieval.CompletedAt = metav1.NewTime(now)
		if e4.lastRunSucceeded() {
			st.VerifiedLastSuccessfulFullRetrievalAt = st.LastFullRetrieval.CompletedAt.DeepCopy()
		}
	}
	forget(&st.VerifiedLastSuccessfulFullRetrievalAt)
	// The same for one whose result has not been read. Without its start time
	// nobody would notice that the result was lost.
	if inFuture(st.FullRetrievalStartedAt) {
		st.FullRetrievalStartedAt = new(metav1.NewTime(now))
	}
}
