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
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
	aretemetrics "github.com/TobiasHofmaenner/arete/internal/metrics"
)

var fakeCreds = S3Credentials{AccessKeyID: "test", SecretAccessKey: "test"}

// walgBR is a BackupRepository for the store, checked every 6 hours.
func (w walgRepo) walgBR() *aretev1alpha1.BackupRepository {
	br := jobTestRepository()
	br.Generation = 1
	spec := w.spec(walgPrefix, aretev1alpha1.BackupFormatWalg)
	br.Spec.Format, spec.S3.CredentialsSecret = spec.Format, br.Spec.S3.CredentialsSecret
	br.Spec.S3 = spec.S3
	br.Spec.SampledRetrievalInterval = nil
	br.Spec.MaxBackupLag = metav1.Duration{Duration: 25 * time.Hour}
	return br
}

// probe runs one E1 cycle without the inventory and writes the result to
// status, like Reconcile.
func (w walgRepo) probe(
	r *BackupRepositoryReconciler, br *aretev1alpha1.BackupRepository, forcedAt, now time.Time,
) probeResult {
	w.t.Helper()
	p := probeRepository(context.Background(), br.Spec, fakeCreds)
	if !r.probeWalg(context.Background(), br, fakeCreds, &p, forcedAt, now) {
		r.listings.leave(br.Name)
	}
	applyProbeToStatus(&br.Status, p)
	return p
}

func TestProbeWalg_CheckSchedule(t *testing.T) {
	const files = walgPrefix + "/basebackups_005/base_000000010000000000000005/"
	w := newWalgRepo(t)
	w.backup(1, 5, 7, t0, "")
	w.wal(1, 5, 20, t1)
	r, br := &BackupRepositoryReconciler{}, w.walgBR()

	// checked reports whether a probe at the given time looked at the files of
	// the first backup.
	checked := func(forcedAt, now time.Time) bool {
		before := w.listedKeys[files]
		w.probe(r, br, forcedAt, now)
		return w.listedKeys[files] > before
	}
	if !checked(time.Time{}, t2) {
		t.Fatal("the first probe after a start must check")
	}
	if checked(time.Time{}, t2.Add(10*time.Minute)) {
		t.Error("a complete backup must not be checked again on every probe")
	}
	if !checked(t2.Add(15*time.Minute), t2.Add(20*time.Minute)) {
		t.Error("force-revalidate must check at once")
	}
	if checked(t2.Add(15*time.Minute), t2.Add(30*time.Minute)) {
		t.Error("one annotation must cause one check, not one per probe")
	}
	if !checked(time.Time{}, t2.Add(7*time.Hour)) {
		t.Error("the check is due again after metadataValidationInterval")
	}
	br.Generation++
	if !checked(time.Time{}, t2.Add(7*time.Hour)) {
		t.Error("a changed spec may point somewhere else and must be checked")
	}

	// A new backup is checked as soon as it is there, not hours later.
	w.backup(1, 18, 19, t2.Add(7*time.Hour), "")
	w.remove(walgPrefix + "/basebackups_005/base_000000010000000000000012/metadata.json")
	at := t2.Add(7*time.Hour + 10*time.Minute)
	if p := w.probe(r, br, time.Time{}, at); p.BackupComplete.Status != condIsFalse {
		t.Fatalf("a new incomplete backup went unnoticed: %s", p.BackupComplete.Message)
	}
	// A bad result is looked at again on the next probe, so repairs show.
	w.put(walgPrefix+"/basebackups_005/base_000000010000000000000012/metadata.json", "{}", at)
	if p := w.probe(r, br, time.Time{}, at.Add(10*time.Minute)); p.BackupComplete.Status != condIsTrue {
		t.Fatalf("the repaired backup is still reported: %s", p.BackupComplete.Message)
	}
}

// The check lists all WAL behind the backup and takes the only turn for long
// listings. A gap can stay for days, until the next base backup.
func TestProbeWalg_PauseGrowsWhileTheResultStays(t *testing.T) {
	const files = walgPrefix + "/basebackups_005/base_000000010000000000000005/"
	w := newWalgRepo(t)
	w.backup(1, 5, 7, t0, "")
	w.wal(1, 5, 20, t1)
	w.remove(walgPrefix + "/wal_005/" + segName(1, 10))
	r, br := &BackupRepositoryReconciler{}, w.walgBR()

	var checks []int
	for minute := 0; minute < 24*60; minute += 10 {
		now := t2.Add(time.Duration(minute) * time.Minute)
		w.wal(1, 21+uint64(minute/10), 21+uint64(minute/10), now) // the database is in use
		before := w.listedKeys[files]
		if p := w.probe(r, br, time.Time{}, now); p.BackupComplete.Status != condIsFalse {
			t.Fatalf("after %d minutes: %+v", minute, p.BackupComplete)
		}
		if w.listedKeys[files] > before {
			checks = append(checks, minute)
		}
	}
	if want := []int{0, 10, 20, 40, 80, 160, 320, 640, 1000, 1360}; !slices.Equal(checks, want) {
		t.Errorf("checked after %v minutes, want %v", checks, want)
	}

	// The next base backup settles it, and is not kept waiting.
	now := t2.Add(24 * time.Hour)
	w.backup(1, 100, 101, now, "")
	if p := w.probe(r, br, time.Time{}, now); p.BackupComplete.Status != condIsTrue {
		t.Errorf("a new base backup: %+v", p.BackupComplete)
	}
}

// WAL that can change the result does not have to wait for the pause.
func TestProbeWalg_NewWALThatMatters(t *testing.T) {
	const files = walgPrefix + "/basebackups_005/"
	w := newWalgRepo(t)
	name := w.backup(1, 5, 7, t0, "")
	r, br := &BackupRepositoryReconciler{}, w.walgBR()
	now := t2
	want := func(what string, checked bool, status metav1.ConditionStatus) {
		t.Helper()
		before := w.listedKeys[files+name+"/"]
		p := w.probe(r, br, time.Time{}, now)
		if got := w.listedKeys[files+name+"/"] > before; got != checked || p.BackupComplete.Status != status {
			t.Errorf("%s: checked = %v, want %v; BackupComplete = %+v, want %s", what, got, checked, p.BackupComplete, status)
		}
		now = now.Add(time.Minute)
	}

	// The archiver did not work while the backup was made.
	want("no WAL at all", true, condIsFalse)
	hoursLater := func() {
		t.Helper()
		now = now.Add(5 * time.Hour)
		want("the same after hours", true, condIsFalse)
		want("a minute after that", false, condIsFalse)
	}
	hoursLater()
	w.wal(1, 5, 6, now)
	want("the archive approaches the end of the backup", true, condIsFalse)
	hoursLater()
	r.listings.start(someoneElse)
	w.wal(1, 7, 7, now)
	want("the archive reaches the end of the backup, but the line does not move", false, condIsFalse)
	r.listings.leave(someoneElse)
	want("its turn has come", true, condIsTrue)
	w.wal(1, 8, 9, now)
	want("more WAL", false, condIsTrue)

	// A failover. Its first segment is lost.
	w.history(2, now.Add(-2*walgSettleTime))
	w.wal(2, 11, 11, now.Add(-2*walgSettleTime))
	want("a new timeline", true, condIsFalse)
}

// The time of the last check outlives the process. Otherwise every restart would
// make an old result count as new, however long nothing has been checked.
func TestProbeWalg_RestartDoesNotRenewTheResult(t *testing.T) {
	w := newWalgRepo(t)
	w.backup(1, 5, 7, t0, "")
	w.wal(1, 5, 20, t1)
	br := w.walgBR()
	br.Status.ObservedLocation = repositoryLocation(br.Spec)
	probe := func(r *BackupRepositoryReconciler, now time.Time) *metav1.Condition {
		t.Helper()
		p := w.probe(r, br, time.Time{}, now)
		setCond(br, aretev1alpha1.ConditionBackupComplete, p.BackupComplete)
		return find(br, aretev1alpha1.ConditionBackupComplete)
	}
	blocked := func() *BackupRepositoryReconciler { // a new process whose line does not move
		r := &BackupRepositoryReconciler{}
		r.listings.start(someoneElse)
		return r
	}
	r := &BackupRepositoryReconciler{}
	wantCond(t, probe(r, t2), condIsTrue, aretev1alpha1.ReasonProbeSucceeded)
	if at := br.Status.LastCompletenessCheckAt; at == nil || !at.Time.Equal(t2) {
		t.Fatalf("lastCompletenessCheckAt = %v, want %v", at, t2)
	}

	// The time belongs to the condition, also if a status patch was lost.
	br.Status.LastCompletenessCheckAt = nil
	probe(r, t2.Add(10*time.Minute))
	if at := br.Status.LastCompletenessCheckAt; at == nil || !at.Time.Equal(t2) {
		t.Errorf("lastCompletenessCheckAt = %v after a lost patch, want %v", at, t2)
	}

	// The result stands for 6 h, 10 min probe interval and 2 h in the line.
	wantCond(t, probe(blocked(), t2.Add(4*time.Hour)), condIsTrue, aretev1alpha1.ReasonProbeSucceeded)
	wantCond(t, probe(blocked(), t2.Add(8*time.Hour)), condIsTrue, aretev1alpha1.ReasonProbeSucceeded)
	if at := br.Status.LastCompletenessCheckAt; at == nil || !at.Time.Equal(t2) {
		t.Errorf("lastCompletenessCheckAt = %v without a check, want still %v", at, t2)
	}
	wantCond(t, probe(blocked(), t2.Add(9*time.Hour)), condIsUnknown, aretev1alpha1.ReasonValidationOverdue)
	wantCond(t, probe(&BackupRepositoryReconciler{}, t2.Add(10*time.Hour)), condIsTrue, aretev1alpha1.ReasonProbeSucceeded)

	// Good, but nothing says since when: the installed CRD does not know the
	// field, or the clock was set back.
	for name, at := range map[string]*metav1.Time{"no time": nil, "a time in the future": mtime(t2.Add(48 * time.Hour))} {
		setCond(br, aretev1alpha1.ConditionBackupComplete, condTrue(aretev1alpha1.ReasonProbeSucceeded, "complete"))
		br.Status.LastCompletenessCheckAt = at
		if c := probe(blocked(), t2.Add(10*time.Hour)); c.Status != condIsUnknown ||
			c.Reason != aretev1alpha1.ReasonLayerTwoNotYetAvailable {
			t.Errorf("%s: BackupComplete = %+v, want Unknown because nothing is known", name, c)
		}
	}
}

func TestProbeWalg_KeepsTheVerdictWhenNothingNewIsKnown(t *testing.T) {
	w := newWalgRepo(t)
	w.backup(1, 5, 7, t0, "")
	w.wal(1, 5, 5, t0) // broken: 6 and 7 are missing
	r, br := &BackupRepositoryReconciler{}, w.walgBR()
	if p := w.probe(r, br, time.Time{}, t2); p.BackupComplete.Status != condIsFalse {
		t.Fatalf("got %s", p.BackupComplete.Status)
	}

	w.listErr[walgPrefix+"/basebackups_005/"] = "AccessDenied"
	if p := w.probe(r, br, time.Time{}, t2); p.BackupComplete.Status != condIsFalse {
		t.Errorf("a failed lookup turned a broken backup into %s", p.BackupComplete.Status)
	}
	w.bucketErr = "NoSuchBucket"
	if p := w.probe(r, br, time.Time{}, t2); p.BackupComplete.Status != condIsFalse {
		t.Errorf("an unreachable store turned a broken backup into %s", p.BackupComplete.Status)
	}

	// After a restart the verdict comes from status.
	br.Status.Conditions = []metav1.Condition{cond(aretev1alpha1.ConditionBackupComplete, condIsFalse)}
	if p := w.probe(&BackupRepositoryReconciler{}, br, time.Time{}, t2); p.BackupComplete.Status != condIsFalse {
		t.Errorf("a restart turned a broken backup into %s", p.BackupComplete.Status)
	}
	// Without any earlier verdict it is Unknown, not absent.
	br.Status.Conditions = nil
	if p := w.probe(&BackupRepositoryReconciler{}, br, time.Time{}, t2); p.BackupComplete == nil ||
		p.BackupComplete.Status != condIsUnknown {
		t.Errorf("never checked: got %+v, want Unknown", p.BackupComplete)
	}
}

// A check that gives no answer is no evidence against an earlier rejection.
func TestProbeWalg_NoAnswerDoesNotReplaceARejection(t *testing.T) {
	const sentinel = walgPrefix + "/basebackups_005/base_000000010000000000000005_backup_stop_sentinel.json"
	w := newWalgRepo(t)
	w.backup(1, 5, 7, t0, "")
	w.wal(1, 5, 5, t0) // broken: 6 and 7 are missing
	r, br := &BackupRepositoryReconciler{}, w.walgBR()
	w.probe(r, br, time.Time{}, t2)

	// The probe can read the sentinel, the check a moment later cannot.
	reads := 0
	w.before = func(req *http.Request) {
		if strings.HasSuffix(req.URL.Path, sentinel) {
			if reads++; reads > 1 {
				w.getErr[sentinel] = "AccessDenied"
			}
		}
	}
	p := w.probe(r, br, time.Time{}, t2.Add(10*time.Minute))
	if p.BackupComplete.Status != condIsFalse || !strings.Contains(p.BackupComplete.Message, "AccessDenied") {
		t.Errorf("BackupComplete = %s (%s), want False with a note about the failed check",
			p.BackupComplete.Status, p.BackupComplete.Message)
	}
	if reads < 2 {
		t.Fatal("the check did not read the sentinel; the test proves nothing")
	}
}

// The newest segment is looked up on every probe. When that fails, the store
// may have lost the WAL, and the last check says nothing about it.
func TestProbeWalg_WALCannotBeListed(t *testing.T) {
	const walDir = walgPrefix + "/wal_005/"
	const files = walgPrefix + "/basebackups_005/base_000000010000000000000005/"
	w := newWalgRepo(t)
	w.backup(1, 5, 7, t0, "")
	w.wal(1, 5, 20, t1)
	r, br := &BackupRepositoryReconciler{}, w.walgBR()
	want := func(now time.Time, status metav1.ConditionStatus) {
		t.Helper()
		if p := w.probe(r, br, time.Time{}, now); p.BackupComplete.Status != status {
			t.Fatalf("BackupComplete = %+v, want %s", p.BackupComplete, status)
		}
		if n := br.Status.ObservedNewestWALSegment; n == nil || n.Name != segName(1, 20) {
			t.Errorf("newest segment = %+v, want the last known one", n)
		}
	}
	want(t2, condIsTrue)
	w.listErr[walDir] = "AccessDenied"
	want(t2.Add(10*time.Minute), condIsUnknown)
	delete(w.listErr, walDir)
	checked := w.listedKeys[files]
	want(t2.Add(20*time.Minute), condIsTrue)
	if w.listedKeys[files] != checked {
		t.Error("the files were checked again although only the lookup had failed")
	}

	// A check that was due while the WAL could not be listed stays due.
	w.listErr[walDir] = "AccessDenied"
	want(t2.Add(7*time.Hour), condIsUnknown)
	delete(w.listErr, walDir)
	w.remove(walDir + segName(1, 10))
	want(t2.Add(7*time.Hour+10*time.Minute), condIsFalse)
	// And no answer does not replace a proven gap.
	w.listErr[walDir] = "AccessDenied"
	want(t2.Add(7*time.Hour+20*time.Minute), condIsFalse)
}

// The check can list as much as an inventory, so only one of either kind runs
// at a time.
func TestProbeWalg_WaitsForItsTurn(t *testing.T) {
	const files = walgPrefix + "/basebackups_005/base_000000010000000000000005/"
	w := newWalgRepo(t)
	w.backup(1, 5, 7, t0, "")
	w.wal(1, 5, 20, t1)
	r, br := &BackupRepositoryReconciler{}, w.walgBR()
	probe := func(forcedAt, now time.Time) (p probeResult, queued, checked bool) {
		t.Helper()
		p = probeRepository(context.Background(), br.Spec, fakeCreds)
		before := w.listedKeys[files]
		queued = r.probeWalg(context.Background(), br, fakeCreds, &p, forcedAt, now)
		if !queued {
			r.listings.leave(br.Name)
		}
		applyProbeToStatus(&br.Status, p)
		return p, queued, w.listedKeys[files] > before
	}

	r.listings.start(someoneElse)
	p, queued, checked := probe(time.Time{}, t2)
	if !queued || checked || p.BackupComplete.Status != condIsUnknown || br.Status.ObservedNewestWALSegment != nil {
		t.Fatalf("queued = %v, checked = %v, BackupComplete = %+v, newest segment = %+v",
			queued, checked, p.BackupComplete, br.Status.ObservedNewestWALSegment)
	}
	r.listings.leave(someoneElse)
	if p, queued, checked = probe(time.Time{}, t2); queued || !checked || p.BackupComplete.Status != condIsTrue ||
		br.Status.ObservedNewestWALSegment == nil {
		t.Fatalf("its turn has come: queued = %v, checked = %v, BackupComplete = %+v", queued, checked, p.BackupComplete)
	}

	// New segments show without a turn. The verdict stands while it waits.
	r.listings.start(someoneElse)
	w.wal(1, 21, 22, t2)
	if _, queued, _ = probe(time.Time{}, t2.Add(10*time.Minute)); queued ||
		br.Status.ObservedNewestWALSegment.Name != segName(1, 22) {
		t.Errorf("queued = %v, newest segment = %+v", queued, br.Status.ObservedNewestWALSegment)
	}
	force := t2.Add(15 * time.Minute)
	if p, queued, checked = probe(force, t2.Add(20*time.Minute)); !queued || checked || p.BackupComplete.Status != condIsTrue {
		t.Errorf("forced: queued = %v, checked = %v, BackupComplete = %+v", queued, checked, p.BackupComplete)
	}
	// But not for ever: 6 h interval, 10 min probe interval, 2 h in the line.
	if p, _, _ = probe(time.Time{}, t2.Add(8*time.Hour)); p.BackupComplete.Status != condIsTrue {
		t.Errorf("after 8h of waiting: %+v", p.BackupComplete)
	}
	if p, _, _ = probe(time.Time{}, t2.Add(9*time.Hour)); p.BackupComplete.Status != condIsUnknown ||
		p.BackupComplete.Reason != aretev1alpha1.ReasonValidationOverdue {
		t.Errorf("after 9h of waiting: %+v", p.BackupComplete)
	}
	r.listings.leave(someoneElse)

	// The annotation was honoured by the validation Jobs in the meantime. The
	// check it asked for still runs, also right behind the repository's own
	// inventory.
	if !r.listings.start(br.Name) {
		t.Fatal("it is the repository's turn")
	}
	if p, queued, checked = probe(time.Time{}, t2.Add(30*time.Minute)); queued || !checked || p.BackupComplete.Status != condIsTrue {
		t.Errorf("queued = %v, checked = %v, BackupComplete = %+v", queued, checked, p.BackupComplete)
	}
}

// What was found at the old location says nothing about the new one.
func TestProbeWalg_ChangedLocation(t *testing.T) {
	w := newWalgRepo(t)
	w.backup(1, 5, 7, t0, "")
	w.wal(1, 5, 20, t1)
	r, br := &BackupRepositoryReconciler{}, w.walgBR()
	p := w.probe(r, br, time.Time{}, t2)
	setCond(br, aretev1alpha1.ConditionBackupComplete, p.BackupComplete)
	br.Status.ObservedLocation = repositoryLocation(br.Spec)
	if p.BackupComplete.Status != condIsTrue || br.Status.ObservedNewestWALSegment == nil {
		t.Fatalf("BackupComplete = %+v, newest segment = %+v", p.BackupComplete, br.Status.ObservedNewestWALSegment)
	}

	br.Spec.S3.Prefix = "tenant/moved"
	br.Generation++
	discardObsoleteResults(br, t2)
	if br.Status.ObservedNewestWALSegment != nil || br.Status.LastCompletenessCheckAt != nil {
		t.Errorf("still in status from the old location: newest segment %+v, check at %v",
			br.Status.ObservedNewestWALSegment, br.Status.LastCompletenessCheckAt)
	}
	w.bucketErr = "AccessDenied" // the new location cannot be read yet
	if p = w.probe(r, br, time.Time{}, t2); p.BackupComplete.Status != condIsUnknown ||
		p.BackupComplete.Reason != aretev1alpha1.ReasonLocationChanged {
		t.Errorf("BackupComplete = %+v, want Unknown because the location changed", p.BackupComplete)
	}
}

func TestProbeWalg_OtherFormatsHaveNoSuchCheck(t *testing.T) {
	f := newFakeS3(t)
	f.put(testPrefix+"/snapshots/aaa", "x", t1)
	br := jobTestRepository()
	p := probeResult{Reachable: true}
	queued := (&BackupRepositoryReconciler{}).probeWalg(context.Background(), br, fakeCreds, &p, time.Time{}, t2)
	if queued || p.BackupComplete != nil || p.NewestWALSegment != nil {
		t.Errorf("restic got wal-g results: %+v", p)
	}
}

func TestProbeWalg_NewestSegment(t *testing.T) {
	w := newWalgRepo(t)
	r, br := &BackupRepositoryReconciler{}, w.walgBR()
	want := func(t *testing.T, name string, at time.Time) {
		t.Helper()
		got := br.Status.ObservedNewestWALSegment
		if got == nil || got.Name != name || !got.ArchivedAt.Time.Equal(at) {
			t.Fatalf("newest segment = %+v, want %s at %s", got, name, at)
		}
	}
	const walDir = walgPrefix + "/wal_005/"

	// WAL without a base backup cannot be restored, so there is no newest one.
	w.wal(1, 0, 100, t0)
	w.probe(r, br, time.Time{}, t1)
	if br.Status.ObservedNewestWALSegment != nil {
		t.Fatalf("no base backup, but newest segment = %+v", br.Status.ObservedNewestWALSegment)
	}

	w.backup(1, 90, 91, t0, "")
	w.probe(r, br, time.Time{}, t1)
	want(t, "000000010000000000000064", t0)

	// From now on only what is new is listed.
	w.wal(1, 101, 102, t1)
	w.put(walDir+"000000010000000000000067.partial.br", "x", t2)
	before := w.listedKeys[walDir]
	w.probe(r, br, time.Time{}, t1.Add(time.Minute))
	want(t, "000000010000000000000066", t1)
	if n := w.listedKeys[walDir] - before; n > 15 {
		t.Errorf("listed %d objects to find two new segments", n)
	}

	// A new timeline is newer, whatever its position.
	w.history(2, t2)
	w.wal(2, 103, 103, t2)
	w.probe(r, br, time.Time{}, t2)
	want(t, "000000020000000000000067", t2)

	// A failed listing erases nothing.
	w.listErr[walDir] = "AccessDenied"
	w.probe(r, br, time.Time{}, t2)
	want(t, "000000020000000000000067", t2)
	delete(w.listErr, walDir)

	// The repository was replaced by one that holds less.
	w.remove(walDir)
	w.wal(1, 90, 95, t1)
	w.probe(r, br, time.Time{}, t2)
	want(t, "00000001000000000000005F", t1)
}

// The age of the newest segment is information. An idle database archives
// nothing for weeks, and its repository is as healthy as before.
func TestNewestSegmentAgeIsNoFault(t *testing.T) {
	w := newWalgRepo(t)
	w.backup(1, 5, 7, t0, "")
	w.wal(1, 5, 7, t0)
	r, br := &BackupRepositoryReconciler{}, w.walgBR()
	p := w.probe(r, br, time.Time{}, t0.Add(60*24*time.Hour))
	ok := condTrue(aretev1alpha1.ReasonProbeSucceeded, "ok")
	r.applyConditions(br, conditionInputs{
		reachable: ok, bucketSecurityValid: ok, backupCurrent: ok, metadataValid: ok, backupComplete: p.BackupComplete,
	})
	if got := condStatus(br, aretev1alpha1.ConditionHealthy); got != condIsTrue {
		t.Errorf("Healthy = %s for an idle database, want True", got)
	}

	br.Name = "metrics-newest-segment"
	publishMetrics(br)
	if n := len(seriesFor(t, aretemetrics.NewestWALSegmentAgeSeconds, br.Name)); n != 1 {
		t.Fatalf("age series = %d, want 1", n)
	}
	br.Status.ObservedNewestWALSegment = nil
	publishMetrics(br)
	if n := len(seriesFor(t, aretemetrics.NewestWALSegmentAgeSeconds, br.Name)); n != 0 {
		t.Error("the age stays frozen at its last value after the segment is gone")
	}
	br.Status.ObservedNewestWALSegment = &aretev1alpha1.WALSegmentStatus{Name: "x", ArchivedAt: metav1.Now()}
	publishMetrics(br)
	aretemetrics.DeleteRepository(br.Name)
	if n := len(seriesFor(t, aretemetrics.NewestWALSegmentAgeSeconds, br.Name)); n != 0 {
		t.Error("the series survives the repository")
	}
}

func TestApplyConditions_BackupComplete(t *testing.T) {
	r := &BackupRepositoryReconciler{}
	ok := condTrue(aretev1alpha1.ReasonProbeSucceeded, "ok")
	in := conditionInputs{reachable: ok, bucketSecurityValid: ok, backupCurrent: ok, metadataValid: ok}
	br := testRepository(mtime(t1))
	br.Status.ObservedInventory = &aretev1alpha1.InventoryStatus{ObjectCount: 42}

	for _, tc := range []struct {
		condition *metav1.Condition
		want      metav1.ConditionStatus
		state     brState
	}{
		{ok, condIsTrue, brStateHealthy},
		// Neither may ever make the restore decision "empty".
		{condFalse(aretev1alpha1.ReasonBackupFilesMissing, "part missing"), condIsFalse, brStateDegraded},
		{condUnknown(aretev1alpha1.ReasonWALNotYetArchived, "waiting"), condIsUnknown, brStateDegraded},
	} {
		in.backupComplete = tc.condition
		r.applyConditions(br, in)
		for _, ct := range []string{
			aretev1alpha1.ConditionBackupComplete, aretev1alpha1.ConditionValidationHealthy, aretev1alpha1.ConditionHealthy,
		} {
			if got := condStatus(br, ct); got != tc.want {
				t.Errorf("BackupComplete %s: %s = %s", tc.condition.Status, ct, got)
			}
		}
		if got := deriveBRState(br); got != tc.state {
			t.Errorf("BackupComplete %s: repository state = %s, want %s", tc.condition.Status, got, tc.state)
		}
	}

	// A repository of another format does not have the condition at all.
	in.backupComplete = nil
	r.applyConditions(br, in)
	if got := condStatus(br, aretev1alpha1.ConditionBackupComplete); got != "(absent)" {
		t.Errorf("BackupComplete = %s, want absent", got)
	}
	if got := condStatus(br, aretev1alpha1.ConditionHealthy); got != condIsTrue {
		t.Errorf("Healthy = %s without the condition, want True", got)
	}
}

// TestReconcile_WalgBackupComplete runs the whole reconcile: an incomplete
// backup must reach status, and a credentials gap must not hide it.
func TestReconcile_WalgBackupComplete(t *testing.T) {
	now := time.Now()
	w := newWalgRepo(t)
	w.backup(1, 5, 7, now.Add(-3*time.Hour), "")
	w.wal(1, 5, 20, now.Add(-2*time.Hour))
	w.remove(walgPrefix + "/wal_005/" + segName(1, 10))
	br := w.walgBR()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "creds", Namespace: jobTestNamespace}, Data: map[string][]byte{
		"AWS_ACCESS_KEY_ID": []byte("test"), "AWS_SECRET_ACCESS_KEY": []byte("test"),
	}}
	s := jobTestScheme(t)
	recorder := events.NewFakeRecorder(10)
	r := &BackupRepositoryReconciler{
		Client: fake.NewClientBuilder().WithScheme(s).WithObjects(br, secret).WithStatusSubresource(br).Build(),
		Scheme: s, ValidatorImages: ValidatorImages{Walg: "walg:test"}, Recorder: recorder,
	}
	ctx, req := context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Name: br.Name}}
	reconcileAndGet := func() *aretev1alpha1.BackupRepository {
		t.Helper()
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		var got aretev1alpha1.BackupRepository
		if err := r.Get(ctx, req.NamespacedName, &got); err != nil {
			t.Fatal(err)
		}
		return &got
	}

	// It keeps its place in the line for the check while another repository is
	// listed. The inventory is recent, so nothing else would hold the place.
	br.Status.ObservedInventory = inventoryOf(now, 20)
	if err := r.Status().Update(ctx, br); err != nil {
		t.Fatal(err)
	}
	r.listings.start(someoneElse)
	if s := condStatus(reconcileAndGet(), aretev1alpha1.ConditionBackupComplete); s != condIsUnknown {
		t.Errorf("not checked yet: BackupComplete = %s, want Unknown", s)
	}
	if !slices.Equal(r.listings.waiting, []string{br.Name}) {
		t.Fatalf("waiting = %v", r.listings.waiting)
	}
	r.listings.leave(someoneElse)

	got := reconcileAndGet()
	if r.listings.running != "" || len(r.listings.waiting) != 0 {
		t.Errorf("the turn did not end: %q runs, %v wait", r.listings.running, r.listings.waiting)
	}
	if s := condStatus(got, aretev1alpha1.ConditionBackupComplete); s != condIsFalse {
		t.Errorf("BackupComplete = %s, want False", s)
	}
	if s := condStatus(got, aretev1alpha1.ConditionValidationHealthy); s != condIsFalse {
		t.Errorf("ValidationHealthy = %s, want False", s)
	}
	if wal := got.Status.ObservedNewestWALSegment; wal == nil || wal.Name != segName(1, 20) {
		t.Errorf("newest segment = %+v", wal)
	}
	if at := got.Status.LastCompletenessCheckAt; at == nil || at.Before(mtime(now.Truncate(time.Second))) {
		t.Errorf("lastCompletenessCheckAt = %v, want the time of this reconcile", at)
	}

	// One event when it is found, none while it lasts.
	reconcileAndGet()
	reported := 0
	for len(recorder.Events) > 0 {
		if e := <-recorder.Events; strings.Contains(e, "ValidationFailed BackupComplete: ") {
			reported++
		}
	}
	if reported != 1 {
		t.Errorf("%d events about the incomplete backup, want 1", reported)
	}

	if err := r.Delete(ctx, secret); err != nil {
		t.Fatal(err)
	}
	r.credsTransient.Store(req.NamespacedName, now.Add(-2*credentialsTransientTolerance))
	if s := condStatus(reconcileAndGet(), aretev1alpha1.ConditionBackupComplete); s != condIsFalse {
		t.Errorf("without credentials BackupComplete = %s, want the last verdict (False)", s)
	}
}

// The place in the line belongs to the repository. E3 asking for a listing it
// turns out not to need must not give up the place the check waits in.
func TestReconcile_CheckKeepsItsPlaceWhenE3NeedsNoListing(t *testing.T) {
	br := e3Repository(newFakeS3(t), "no-wal", 0)
	br.Status.ObservedInventory = inventoryOf(time.Now().Add(-time.Minute), 1)
	r := startController(t, br)

	r.listings.start(someoneElse)
	probe(t.Context(), t, r, br.Name)
	if !slices.Equal(r.listings.waiting, []string{br.Name}) {
		t.Errorf("waiting = %v, want %s", r.listings.waiting, br.Name)
	}
}

// Every condition the reconciler sets must be known to the metrics, or its
// series outlives it.
func TestAllConditionTypes_IncludeBackupComplete(t *testing.T) {
	br := testRepository(mtime(time.Now()))
	br.Name = "metrics-backup-complete"
	br.Status.Conditions = []metav1.Condition{cond(aretev1alpha1.ConditionBackupComplete, condIsFalse)}
	publishMetrics(br)
	br.Status.Conditions = nil
	publishMetrics(br)
	if n := len(seriesFor(t, aretemetrics.ConditionState, br.Name)); n != 0 {
		t.Errorf("%d condition series left", n)
	}
}
