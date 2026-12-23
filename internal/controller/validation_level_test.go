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
	"strings"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

func setCond(br *aretev1alpha1.BackupRepository, condType string, c *metav1.Condition) {
	setCondition(&br.Status.Conditions, condType, c)
}

func wantCond(t *testing.T, got *metav1.Condition, status metav1.ConditionStatus, reason string) {
	t.Helper()
	if got == nil {
		t.Fatalf("no condition, want %s/%s", status, reason)
	}
	if got.Status != status || got.Reason != reason {
		t.Fatalf("got %s/%s (%s), want %s/%s", got.Status, got.Reason, got.Message, status, reason)
	}
}

var goodResult = condTrue(aretev1alpha1.ReasonProbeSucceeded, "validator exit 0")

// provenAt returns a repository (E2 and E3 every 6h, probed every 10m) whose
// three levels were last proven good at the given time.
func provenAt(at time.Time) *aretev1alpha1.BackupRepository {
	br := jobTestRepository()
	br.Generation = 1
	br.Spec.ProbeInterval = metav1.Duration{Duration: 10 * time.Minute}
	br.Spec.MaxBackupLag = metav1.Duration{Duration: 25 * time.Hour}
	st := &br.Status
	st.ObservedGeneration = 1
	st.ObservedLocation = repositoryLocation(br.Spec)
	st.VerifiedLastValidationAt, st.VerifiedLastSuccessfulValidationAt = mtime(at), mtime(at)
	st.VerifiedLastSampledRetrievalAt, st.VerifiedLastSuccessfulSampledRetrievalAt = mtime(at), mtime(at)
	st.LastFullRetrieval = &aretev1alpha1.FullRetrievalStatus{
		CompletedAt: *mtime(at), ThroughputBytesPerSec: 5, TriggerSource: aretev1alpha1.TriggerSourceManual,
	}
	st.VerifiedLastSuccessfulFullRetrievalAt = mtime(at)
	for _, l := range validationLevels(br) {
		setCond(br, l.condition, goodResult)
	}
	for _, c := range []string{aretev1alpha1.ConditionValidationHealthy, aretev1alpha1.ConditionHealthy} {
		setCond(br, c, condTrue(aretev1alpha1.ReasonProbeSucceeded, "all required sub-conditions True"))
	}
	return br
}

func TestSettleLevel_ResultsExpire(t *testing.T) {
	// interval 6h + probe 10m + wait 2h + deadline 30m
	const allowance = 8*time.Hour + 40*time.Minute
	br := provenAt(t0)

	for _, l := range []validationLevel{e2Level(br), e3Level(br)} {
		wantCond(t, settleLevel(br, l, levelOutcome{}, t0.Add(allowance)),
			metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)

		got := settleLevel(br, l, levelOutcome{}, t0.Add(allowance+time.Second))
		wantCond(t, got, metav1.ConditionUnknown, aretev1alpha1.ReasonValidationOverdue)
		if !strings.Contains(got.Message, "last proven good at "+stamp(t0)) {
			t.Errorf("%s: the message does not say since when: %q", l.name, got.Message)
		}
	}
}

// A run that waits for its turn changes nothing until the result expires. The
// message then says what it waits for.
func TestSettleLevel_WaitingRun(t *testing.T) {
	br := provenAt(t0)
	due := t0.Add(6 * time.Hour)
	out := levelOutcome{wait: &validationWait{since: due, reason: waitLimitReached, detail: "4 of at most 4"}}

	wantCond(t, settleLevel(br, e2Level(br), out, due.Add(time.Hour)),
		metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
	got := settleLevel(br, e2Level(br), out, due.Add(3*time.Hour))
	wantCond(t, got, metav1.ConditionUnknown, aretev1alpha1.ReasonValidationOverdue)
	if !strings.Contains(got.Message, waitLimitReached) || !strings.Contains(got.Message, stamp(due)) {
		t.Errorf("message = %q", got.Message)
	}
}

func TestSettleLevel_FullRetrievalExpiresOnlyOnASchedule(t *testing.T) {
	br := provenAt(t0)
	year := t0.Add(365 * 24 * time.Hour)

	// Started by hand: nobody promised a newer result.
	wantCond(t, settleLevel(br, e4Level(br), levelOutcome{idle: true}, year),
		metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)

	br.Spec.FullRetrievalInterval = &metav1.Duration{Duration: 7 * 24 * time.Hour}
	got := settleLevel(br, e4Level(br), levelOutcome{}, year)
	wantCond(t, got, metav1.ConditionUnknown, aretev1alpha1.ReasonValidationOverdue)

	// The schedule is removed again: the result counts again.
	setCond(br, aretev1alpha1.ConditionFullRetrievalCompleted, got)
	br.Spec.FullRetrievalInterval = nil
	wantCond(t, settleLevel(br, e4Level(br), levelOutcome{idle: true}, year),
		metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
}

func TestSettleLevel_OverdueFollowsTheInterval(t *testing.T) {
	br := provenAt(t0)
	now := t0.Add(10 * time.Hour)
	overdue := settleLevel(br, e2Level(br), levelOutcome{}, now)
	wantCond(t, overdue, metav1.ConditionUnknown, aretev1alpha1.ReasonValidationOverdue)

	setCond(br, aretev1alpha1.ConditionMetadataValid, overdue)
	br.Spec.MetadataValidationInterval.Duration = 24 * time.Hour
	wantCond(t, settleLevel(br, e2Level(br), levelOutcome{idle: true}, now),
		metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
}

func TestSettleLevel_NeverValidated(t *testing.T) {
	br := jobTestRepository()
	if got := settleLevel(br, e2Level(br), levelOutcome{jobActive: true}, t0); got != nil {
		t.Errorf("a new repository is pending, not overdue: got %+v", got)
	}
	// Good, but nothing records when: not to be trusted.
	setCond(br, aretev1alpha1.ConditionMetadataValid, goodResult)
	if got := settleLevel(br, e2Level(br), levelOutcome{}, t0); got != nil {
		t.Errorf("got %+v", got)
	}
}

// It makes no difference whether a run was stopped, its validator never
// started or its Job was refused: a valid proof stays, and says so.
func TestSettleLevel_ARunThatCouldNotStart(t *testing.T) {
	refused := levelOutcome{notRun: condUnknown(aretev1alpha1.ReasonValidationJobRefused, "exceeded quota")}
	br := provenAt(t0)
	got := settleLevel(br, e2Level(br), refused, t0.Add(8*time.Hour))
	wantCond(t, got, metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
	if attemptReason(got) != aretev1alpha1.ReasonValidationJobRefused {
		t.Errorf("message = %q", got.Message)
	}

	// The proof has expired: Unknown, with the cause.
	setCond(br, aretev1alpha1.ConditionMetadataValid, got)
	got = settleLevel(br, e2Level(br), refused, t0.Add(9*time.Hour))
	wantCond(t, got, metav1.ConditionUnknown, aretev1alpha1.ReasonValidationJobRefused)

	// Another level's Job is running, so nothing is attempted: still unknown.
	setCond(br, aretev1alpha1.ConditionMetadataValid, got)
	wantCond(t, settleLevel(br, e2Level(br), levelOutcome{}, t0.Add(9*time.Hour)),
		metav1.ConditionUnknown, aretev1alpha1.ReasonValidationJobRefused)

	// The Job could be created: it is not green before it has a result.
	wantCond(t, settleLevel(br, e2Level(br), levelOutcome{jobActive: true}, t0.Add(9*time.Hour)),
		metav1.ConditionUnknown, aretev1alpha1.ReasonValidationPending)
}

// A run that may have ended with a rejection. With an interval it is repeated
// soon. Without one nothing would ever repeat it, so the proof must not stand.
func TestSettleLevel_DoubtNeedsAnotherRun(t *testing.T) {
	for reason := range doubtReasons {
		out := levelOutcome{completedResult: condUnknown(reason, "x"), completedAt: &t1}
		br := provenAt(t0)
		br.Status.LastFullRetrieval.CompletedAt = *mtime(t1)
		wantCond(t, settleLevel(br, e4Level(br), out, t1), metav1.ConditionUnknown, reason)

		br.Spec.FullRetrievalInterval = &metav1.Duration{Duration: 30 * 24 * time.Hour}
		got := settleLevel(br, e4Level(br), out, t1)
		wantCond(t, got, metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
		setCond(br, aretev1alpha1.ConditionFullRetrievalCompleted, got)
		if at, _ := e4Level(br).dueAt(); !at.Equal(t1.Add(24 * time.Hour)) {
			t.Errorf("%s: repeated at %v, want a day after %v", reason, at, t1)
		}

		// The interval is removed before the repetition.
		br.Spec.FullRetrievalInterval = nil
		wantCond(t, settleLevel(br, e4Level(br), levelOutcome{idle: true}, t1), metav1.ConditionUnknown, reason)
	}
}

// An API server with an older CRD drops the time of the last success, so the
// expiry of a good result is not known. It must not last for ever.
func TestSettleLevel_NoRecordedSuccess(t *testing.T) {
	br, now := provenAt(t0), t0.Add(time.Hour)
	stopped := levelOutcome{
		completedResult: condUnknown(aretev1alpha1.ReasonRepositoryLocked, "locked"), completedAt: &now,
	}
	reconcile := func(out levelOutcome) *metav1.Condition {
		br.Status.VerifiedLastSuccessfulValidationAt = nil
		adoptSuccessTimes(br)
		recordRun(&br.Status.VerifiedLastValidationAt, &br.Status.VerifiedLastSuccessfulValidationAt, out)
		c := settleLevel(br, e2Level(br), out, now)
		setCond(br, aretev1alpha1.ConditionMetadataValid, c)
		return c
	}
	wantCond(t, reconcile(levelOutcome{}), metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
	reconcile(stopped)
	for range 2 {
		got := reconcile(levelOutcome{})
		wantCond(t, got, metav1.ConditionUnknown, aretev1alpha1.ReasonValidationOverdue)
		if attemptReason(got) != aretev1alpha1.ReasonRepositoryLocked {
			t.Errorf("message = %q", got.Message)
		}
	}
	good := levelOutcome{completedResult: goodResult, completedAt: &now}
	wantCond(t, reconcile(good), metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
}

func TestSettleLevel_AStoppedRunTakesNothingFromAValidProof(t *testing.T) {
	const allowance = 8*time.Hour + 40*time.Minute // see TestSettleLevel_ResultsExpire
	stopped := func(reason string) levelOutcome {
		return levelOutcome{completedResult: condUnknown(reason, "stopped"), completedAt: new(t0.Add(6 * time.Hour))}
	}
	settle := func(br *aretev1alpha1.BackupRepository, out levelOutcome, now time.Time) *metav1.Condition {
		recordRun(&br.Status.VerifiedLastValidationAt, &br.Status.VerifiedLastSuccessfulValidationAt, out)
		c := settleLevel(br, e2Level(br), out, now)
		setCond(br, aretev1alpha1.ConditionMetadataValid, c)
		return c
	}
	br := provenAt(t0)

	for _, reason := range []string{aretev1alpha1.ReasonValidationInterrupted, aretev1alpha1.ReasonRepositoryLocked} {
		got := settle(br, stopped(reason), t0.Add(7*time.Hour))
		wantCond(t, got, metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
		if attemptReason(got) != reason || strings.Count(got.Message, noAnswerNote) != 1 {
			t.Fatalf("message = %q, want it to name the last attempt only", got.Message)
		}
	}
	// It is not extended either, and the message then says what happened.
	got := settle(br, levelOutcome{}, t0.Add(allowance+time.Second))
	wantCond(t, got, metav1.ConditionUnknown, aretev1alpha1.ReasonValidationOverdue)
	if !strings.Contains(got.Message, aretev1alpha1.ReasonRepositoryLocked) {
		t.Errorf("message = %q", got.Message)
	}
	if again := settle(br, levelOutcome{}, t0.Add(allowance+time.Minute)); again.Message != got.Message {
		t.Errorf("the message changes on every probe:\n%s\n%s", got.Message, again.Message)
	}
	// A run without an answer proves nothing once the proof has expired.
	wantCond(t, settle(br, stopped(aretev1alpha1.ReasonValidationInterrupted), t0.Add(allowance+time.Hour)),
		metav1.ConditionUnknown, aretev1alpha1.ReasonValidationInterrupted)

	t.Run("the interval is raised", func(t *testing.T) {
		br := provenAt(t0)
		settle(br, stopped(aretev1alpha1.ReasonRepositoryLocked), t0.Add(7*time.Hour))
		settle(br, levelOutcome{}, t0.Add(10*time.Hour))
		br.Spec.MetadataValidationInterval.Duration = 24 * time.Hour
		got := settle(br, levelOutcome{}, t0.Add(10*time.Hour))
		wantCond(t, got, metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
		if attemptReason(got) != aretev1alpha1.ReasonRepositoryLocked {
			t.Errorf("message = %q", got.Message)
		}
	})

	t.Run("a rejection replaces it at once", func(t *testing.T) {
		br := provenAt(t0)
		settle(br, stopped(aretev1alpha1.ReasonValidationInterrupted), t0.Add(7*time.Hour))
		bad := condFalse(aretev1alpha1.ReasonMetadataValidationFailed, "bad pack")
		got := settle(br, levelOutcome{completedResult: bad, completedAt: new(t0.Add(8 * time.Hour))}, t0.Add(8*time.Hour))
		wantCond(t, got, metav1.ConditionFalse, aretev1alpha1.ReasonMetadataValidationFailed)
	})
}

func TestSettleLevel_StartedAfterADelay(t *testing.T) {
	br := provenAt(t0)
	setCond(br, aretev1alpha1.ConditionMetadataValid,
		condUnknown(aretev1alpha1.ReasonValidatorPodUnschedulable, "0/3 nodes are available"))

	// A new Job that is still waiting keeps the cause.
	wantCond(t, settleLevel(br, e2Level(br), levelOutcome{jobActive: true}, t0),
		metav1.ConditionUnknown, aretev1alpha1.ReasonValidatorPodUnschedulable)
	wantCond(t, settleLevel(br, e2Level(br), levelOutcome{jobActive: true, running: true}, t0),
		metav1.ConditionUnknown, aretev1alpha1.ReasonValidationPending)
}

func TestSettleLevel_ARejectionStaysUntilItIsRefuted(t *testing.T) {
	br := provenAt(t0)
	br.Status.VerifiedLastValidationAt = mtime(t1) // a later run rejected it
	setCond(br, aretev1alpha1.ConditionMetadataValid,
		condFalse(aretev1alpha1.ReasonMetadataValidationFailed, "validator failed; last log: bad pack"))
	rejected := func(out levelOutcome, now time.Time) *metav1.Condition {
		t.Helper()
		got := settleLevel(br, e2Level(br), out, now)
		wantCond(t, got, metav1.ConditionFalse, aretev1alpha1.ReasonMetadataValidationFailed)
		if !strings.HasPrefix(got.Message, "validator failed; last log: bad pack") {
			t.Fatalf("the verdict is gone from the message: %q", got.Message)
		}
		setCond(br, aretev1alpha1.ConditionMetadataValid, got)
		return got
	}

	rejected(levelOutcome{}, t1.Add(30*24*time.Hour)) // age does not make it unknown

	for range 3 { // the note about later attempts does not pile up
		got := rejected(levelOutcome{notRun: condUnknown(aretev1alpha1.ReasonValidationJobRefused, "quota")}, t2)
		if strings.Count(got.Message, noAnswerNote) != 1 || !strings.HasSuffix(got.Message, "ValidationJobRefused: quota") {
			t.Fatalf("message = %q", got.Message)
		}
		if r := attemptReason(got); r != aretev1alpha1.ReasonValidationJobRefused {
			t.Fatalf("attemptReason = %q", r)
		}
	}
	stopped := condUnknown(aretev1alpha1.ReasonValidationDeadlineExceeded, "stopped")
	rejected(levelOutcome{completedResult: stopped, completedAt: &t2}, t2)
	got := rejected(levelOutcome{notRun: condUnknown(aretev1alpha1.ReasonValidatorImagePullFailed, "x")}, t2)
	if attemptReason(got) != aretev1alpha1.ReasonValidatorImagePullFailed {
		t.Fatalf("message = %q", got.Message)
	}
	got = rejected(levelOutcome{jobActive: true, running: true}, t2)
	if attemptReason(got) != aretev1alpha1.ReasonValidationPending {
		t.Fatalf("the validator runs, the note about its start is outdated: %q", got.Message)
	}

	accepted := levelOutcome{completedResult: goodResult, completedAt: &t2}
	recordRun(&br.Status.VerifiedLastValidationAt, &br.Status.VerifiedLastSuccessfulValidationAt, accepted)
	wantCond(t, settleLevel(br, e2Level(br), accepted, t2),
		metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
}

func TestSettleLevel_AWithdrawnRequestLeavesNoTrace(t *testing.T) {
	refused := condUnknown(aretev1alpha1.ReasonValidationSetupFailed, "needs spec.fullRetrievalStorageClass")

	br := provenAt(t0)
	setCond(br, aretev1alpha1.ConditionFullRetrievalCompleted, refused)
	wantCond(t, settleLevel(br, e4Level(br), levelOutcome{idle: true}, t2),
		metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)

	never := jobTestRepository()
	setCond(never, aretev1alpha1.ConditionFullRetrievalCompleted, refused)
	if got := settleLevel(never, e4Level(never), levelOutcome{idle: true}, t2); got != nil {
		t.Errorf("E4 never ran and is not wanted: got %+v", got)
	}
	// Not idle: arete did not look (for example the credentials are missing).
	wantCond(t, settleLevel(br, e4Level(br), levelOutcome{}, t2),
		metav1.ConditionUnknown, aretev1alpha1.ReasonValidationSetupFailed)
}

func TestRecordRun(t *testing.T) {
	last, success := mtime(t0), mtime(t0)
	recordRun(&last, &success, levelOutcome{})
	if !last.Time.Equal(t0) || !success.Time.Equal(t0) {
		t.Fatal("nothing finished, nothing to record")
	}
	bad := condFalse(aretev1alpha1.ReasonMetadataValidationFailed, "x")
	recordRun(&last, &success, levelOutcome{completedResult: bad, completedAt: &t1})
	if !last.Time.Equal(t1) || !success.Time.Equal(t0) {
		t.Fatalf("after a failed run: last=%v success=%v", last, success)
	}
	recordRun(&last, &success, levelOutcome{completedResult: goodResult, completedAt: &t2})
	if !last.Time.Equal(t2) || !success.Time.Equal(t2) {
		t.Fatalf("after a good run: last=%v success=%v", last, success)
	}
}

func TestAdoptSuccessTimes(t *testing.T) {
	br := provenAt(t0)
	st := &br.Status
	st.VerifiedLastSuccessfulValidationAt = nil
	st.VerifiedLastSuccessfulSampledRetrievalAt = nil
	st.VerifiedLastSuccessfulFullRetrievalAt = nil
	setCond(br, aretev1alpha1.ConditionSampledIntegrityValid, condFalse(aretev1alpha1.ReasonSampledIntegrityFailed, "x"))

	adoptSuccessTimes(br)
	if st.VerifiedLastSuccessfulValidationAt == nil || !st.VerifiedLastSuccessfulValidationAt.Time.Equal(t0) ||
		st.VerifiedLastSuccessfulFullRetrievalAt == nil {
		t.Error("the last run succeeded, so its time is the time of the last success")
	}
	if st.VerifiedLastSuccessfulSampledRetrievalAt != nil {
		t.Error("the last run failed; when one succeeded is not known")
	}

	// The older version ran in between: it recorded a newer good run, but not
	// that it was the last good one.
	st.VerifiedLastValidationAt = mtime(t1)
	adoptSuccessTimes(br)
	if !st.VerifiedLastSuccessfulValidationAt.Time.Equal(t1) {
		t.Errorf("last success = %v, want the time of the good run after it, %v", st.VerifiedLastSuccessfulValidationAt, t1)
	}
	// Still True, but the last run gave no answer.
	st.VerifiedLastValidationAt = mtime(t2)
	setCond(br, aretev1alpha1.ConditionMetadataValid,
		withNoAnswer(goodResult, condUnknown(aretev1alpha1.ReasonValidationInterrupted, "x"), false))
	adoptSuccessTimes(br)
	if !st.VerifiedLastSuccessfulValidationAt.Time.Equal(t1) {
		t.Errorf("an interrupted run was taken for a proof: %v", st.VerifiedLastSuccessfulValidationAt)
	}
}

func TestDiscardObsoleteResults(t *testing.T) {
	now := t0.Add(time.Hour)
	kept := func(t *testing.T, br *aretev1alpha1.BackupRepository) {
		t.Helper()
		before := br.Status.DeepCopy()
		if note := discardObsoleteResults(br, now); note != "" {
			t.Fatalf("dropped: %s", note)
		}
		if !apimeta.IsStatusConditionTrue(br.Status.Conditions, aretev1alpha1.ConditionMetadataValid) ||
			!br.Status.VerifiedLastValidationAt.Equal(before.VerifiedLastValidationAt) || br.Status.LastFullRetrieval == nil {
			t.Fatalf("results were lost: %+v", br.Status)
		}
	}

	t.Run("unchanged location, changed spec", func(t *testing.T) {
		br := provenAt(t0)
		br.Generation = 2
		br.Spec.MetadataValidationInterval.Duration = 12 * time.Hour
		kept(t, br)
	})

	t.Run("status of a version that did not record the location", func(t *testing.T) {
		br := provenAt(t0)
		br.Status.ObservedLocation = ""
		kept(t, br)
	})

	t.Run("such a status, and the spec changed meanwhile", func(t *testing.T) {
		br := provenAt(t0)
		br.Status.ObservedLocation = ""
		br.Generation = 2
		if discardObsoleteResults(br, now) == "" {
			t.Fatal("nothing says that the results belong to this location")
		}
	})

	t.Run("new repository", func(t *testing.T) {
		br := jobTestRepository()
		br.Generation = 1
		if discardObsoleteResults(br, now) != "" || br.Status.LocationChangedAt != nil {
			t.Fatal("there is no old location")
		}
	})

	t.Run("changed prefix", func(t *testing.T) {
		br := provenAt(t0)
		st := &br.Status
		st.ClaimedLastSuccessfulBackup = mtime(t0)
		st.ClaimedLatestBackup = &aretev1alpha1.LatestBackupStatus{Name: "old"}
		st.ObservedInventory = &aretev1alpha1.InventoryStatus{ObjectCount: 0}
		setCond(br, aretev1alpha1.ConditionReachable, goodResult)
		br.Spec.S3.Prefix = "tenant/data-v2"

		note := discardObsoleteResults(br, now)
		if !strings.Contains(note, "tenant/data to ") || !strings.HasSuffix(note, "tenant/data-v2") {
			t.Errorf("note = %q", note)
		}
		if st.VerifiedLastValidationAt != nil || st.VerifiedLastSuccessfulValidationAt != nil ||
			st.VerifiedLastSampledRetrievalAt != nil || st.VerifiedLastSuccessfulSampledRetrievalAt != nil ||
			st.LastFullRetrieval != nil || st.VerifiedLastSuccessfulFullRetrievalAt != nil ||
			st.ClaimedLatestBackup != nil || st.ObservedInventory != nil {
			t.Errorf("results of the old location are left: %+v", st)
		}
		for _, c := range st.Conditions {
			if c.Status != metav1.ConditionUnknown || c.Reason != aretev1alpha1.ReasonLocationChanged {
				t.Errorf("%s = %s/%s", c.Type, c.Status, c.Reason)
			}
		}
		// Not enabled at the new location, so it is absent, not missing.
		if got := condStatus(br, aretev1alpha1.ConditionFullRetrievalCompleted); got != "(absent)" {
			t.Errorf("E4 = %s", got)
		}
		if st.LocationChangedAt == nil || st.ObservedLocation != repositoryLocation(br.Spec) {
			t.Errorf("the new location was not recorded: %+v", st)
		}
		// The next probe finds the location unchanged.
		if discardObsoleteResults(br, now) != "" {
			t.Error("dropped twice")
		}
	})
}

func TestDiscardObsoleteResults_ClockSetBack(t *testing.T) {
	future := t0.Add(48 * time.Hour)
	br := provenAt(future)
	br.Status.LastForcedE4At, br.Status.LastForceRevalidatedAt = mtime(future), mtime(future)
	setCond(br, aretev1alpha1.ConditionSampledIntegrityValid, condFalse(aretev1alpha1.ReasonSampledIntegrityFailed, "bad"))
	if discardObsoleteResults(br, t0) != "" {
		t.Fatal("the location did not change")
	}

	st := &br.Status
	if st.VerifiedLastValidationAt != nil || st.VerifiedLastSampledRetrievalAt != nil {
		t.Error("a time in the future would never become due, and hide every new result")
	}
	wantCond(t, settleLevel(br, e2Level(br), levelOutcome{}, t0),
		metav1.ConditionUnknown, aretev1alpha1.ReasonValidationOverdue)
	wantCond(t, settleLevel(br, e3Level(br), levelOutcome{}, t0),
		metav1.ConditionFalse, aretev1alpha1.ReasonSampledIntegrityFailed) // still rejected
	if st.LastFullRetrieval == nil || !st.LastFullRetrieval.CompletedAt.Time.Equal(t0) || !e4Level(br).lastRunSucceeded() {
		t.Errorf("E4 started by hand must survive, dated now: %+v", st.LastFullRetrieval)
	}
	if st.LastForcedE4At != nil || st.LastForceRevalidatedAt != nil {
		t.Error("a new annotation would be ignored until the old one's time has come")
	}

	// Ordinary clock differences between machines are not a change.
	skewed := provenAt(t0.Add(2 * time.Minute))
	discardObsoleteResults(skewed, t0)
	if skewed.Status.VerifiedLastValidationAt == nil {
		t.Error("two minutes of skew must be tolerated")
	}
}

func TestValidUntil(t *testing.T) {
	br := provenAt(t0)
	if _, ok := e4Level(br).validUntil(br.Spec.ProbeInterval.Duration); ok {
		t.Error("E4 without an interval has no expiry")
	}
	br.Status.VerifiedLastSuccessfulValidationAt = nil
	if _, ok := e2Level(br).validUntil(br.Spec.ProbeInterval.Duration); ok {
		t.Error("without a good result there is nothing that could expire")
	}
}

func TestDueAt(t *testing.T) {
	const day = 24 * time.Hour
	hours := func(h float64) *metav1.Time { return mtime(t0.Add(time.Duration(h * float64(time.Hour)))) }
	every := func(d time.Duration) *metav1.Duration { return &metav1.Duration{Duration: d} }

	// Times are in hours after t0.
	cases := map[string]struct {
		level validationLevel
		want  float64
	}{
		"a good result": {
			validationLevel{interval: every(6 * time.Hour), lastRun: hours(1), lastSuccess: hours(1)}, 7},
		"rejected for the first time": {
			validationLevel{interval: every(6 * time.Hour), lastRun: hours(6), lastSuccess: hours(0), notGoodSince: hours(6.01)}, 7},
		"rejected for two hours": {
			validationLevel{interval: every(6 * time.Hour), lastRun: hours(8), lastSuccess: hours(0), notGoodSince: hours(6)}, 10},
		"rejected for days": {
			validationLevel{interval: every(6 * time.Hour), lastRun: hours(100), lastSuccess: hours(0), notGoodSince: hours(6)}, 106},
		"rejected, never proven good": {
			validationLevel{interval: every(6 * time.Hour), lastRun: hours(1), notGoodSince: hours(1)}, 2},
		"no answer from a run by hand, the scheduled one is not due yet": {
			validationLevel{interval: every(6 * time.Hour), lastRun: hours(2), lastSuccess: hours(0)}, 3},
		"never more often than the interval": {
			validationLevel{interval: every(30 * time.Minute), lastRun: hours(1), notGoodSince: hours(1)}, 1.5},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			tc.level.retryPause = time.Hour
			at, ok := tc.level.dueAt()
			if want := hours(tc.want).Time; !ok || !at.Equal(want) {
				t.Errorf("due at %v (%v), want %v", at, ok, want)
			}
		})
	}

	t.Run("a level that never ran is due", func(t *testing.T) {
		if !(validationLevel{interval: every(time.Hour)}).due(t0) {
			t.Error("not due")
		}
	})

	t.Run("a full retrieval by hand is never repeated", func(t *testing.T) {
		br := provenAt(t0)
		br.Status.VerifiedLastSuccessfulFullRetrievalAt = nil
		setCond(br, aretev1alpha1.ConditionFullRetrievalCompleted, condFalse(aretev1alpha1.ReasonFullRetrievalFailed, "x"))
		if e4Level(br).due(t0.Add(365 * day)) {
			t.Error("due without fullRetrievalInterval")
		}
	})

	// The traffic of a repository that is rejected every time.
	t.Run("the pause grows", func(t *testing.T) {
		br := provenAt(t0)
		br.Spec.SampledRetrievalInterval, br.Spec.FullRetrievalInterval = every(7*day), every(30*day)
		for _, tc := range []struct {
			level   validationLevel
			most    int
			atLeast time.Duration
		}{{e3Level(br), 11, 10 * time.Minute}, {e4Level(br), 6, day}} {
			l, runs := tc.level, 0
			first := t0.Add(l.interval.Duration)
			l.lastRun, l.notGoodSince = mtime(first), mtime(first)
			for {
				next, _ := l.dueAt()
				if next.Sub(l.lastRun.Time) < tc.atLeast {
					t.Fatalf("%s is repeated after %v", l.name, next.Sub(l.lastRun.Time))
				}
				if next.After(first.Add(l.interval.Duration)) {
					break
				}
				l.lastRun = mtime(next)
				runs++
			}
			if runs < 3 || runs > tc.most {
				t.Errorf("%s was repeated %d times within one interval, want 3 to %d", l.name, runs, tc.most)
			}
		}
	})
}
