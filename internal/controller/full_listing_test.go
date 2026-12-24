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
	"math/rand/v2"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
	aretemetrics "github.com/TobiasHofmaenner/arete/internal/metrics"
)

// ----- the line -----

func TestListingQueue(t *testing.T) {
	woken := func(q *listingQueue) string {
		select {
		case e := <-q.wake:
			return e.Object.GetName()
		default:
			return ""
		}
	}
	newQueue := func() *listingQueue { return &listingQueue{wake: make(chan event.GenericEvent, 4)} }

	t.Run("one at a time, in order of arrival", func(t *testing.T) {
		q := newQueue()
		if !q.start("a") {
			t.Fatal("the first one must be able to start")
		}
		for _, n := range []string{"b", "c", "b"} { // asking twice does not change the place
			if q.start(n) {
				t.Fatalf("%s started while a was being listed", n)
			}
		}
		if !q.start("a") {
			t.Fatal("a lost its turn before leave")
		}
		q.leave("a")
		if got := woken(q); got != "b" {
			t.Fatalf("woke %q, want b", got)
		}
		// The way is clear, but it is b's turn.
		if q.start("c") || q.start("d") {
			t.Fatal("a later arrival overtook b")
		}
		if !q.start("b") {
			t.Fatal("b could not start although it is its turn")
		}
		q.leave("b")
		if got := woken(q); got != "c" {
			t.Fatalf("woke %q, want c", got)
		}
	})

	t.Run("giving up the first place wakes the next", func(t *testing.T) {
		q := newQueue()
		q.start("a")
		q.start("b")
		q.start("c")
		q.leave("a")
		_ = woken(q)
		q.leave("b") // deleted, for example
		if got := woken(q); got != "c" {
			t.Fatalf("woke %q, want c", got)
		}
	})

	t.Run("nobody is woken while a listing runs", func(t *testing.T) {
		q := newQueue()
		q.start("a")
		q.start("b")
		q.start("c")
		q.leave("b")
		q.leave("stranger")
		if got := woken(q); got != "" {
			t.Fatalf("woke %q while a was being listed", got)
		}
	})

	t.Run("a full wake-up channel does not block", func(t *testing.T) {
		q := &listingQueue{} // no channel at all: the same case
		q.start("a")
		q.start("b")
		q.leave("a")
		if !q.start("b") {
			t.Fatal("b must get its turn on its next regular reconcile")
		}
	})
}

// ----- the schedule -----

func TestNextInventory(t *testing.T) {
	const interval = 6 * time.Hour
	start := time.Date(2026, 11, 1, 3, 17, 0, 0, time.UTC)

	names := make([]string, 0, 200)
	for i := range 100 {
		names = append(names, fmt.Sprintf("tenant-%02d-postgres", i), fmt.Sprintf("tenant-%02d-files", i))
	}

	quarter := map[int]int{}
	for _, name := range names {
		first := nextInventory(name, interval, start)
		if gap := first.Sub(start); gap < interval/2 || gap >= interval*3/2 {
			t.Errorf("%s: first gap %v, want between half and one and a half intervals", name, gap)
		}
		// Steady state: the listing finishes some time after it came due (it
		// waited, it took a while). The due times do not drift.
		due := first
		for range 5 {
			next := nextInventory(name, interval, due.Add(25*time.Minute))
			if next.Sub(due) != interval {
				t.Fatalf("%s: due %v after the previous one, want %v", name, next.Sub(due), interval)
			}
			due = next
		}
		quarter[int(first.Sub(first.Truncate(interval))/(interval/4))]++
	}

	// 200 repositories listed at the same moment must not come due together.
	for i := range 4 {
		if n := quarter[i]; n < 25 || n > 75 {
			t.Errorf("%d of %d repositories come due in quarter %d of the interval", n, len(names), i)
		}
	}
}

func TestInventoryDue(t *testing.T) {
	br := jobTestRepository() // metadataValidationInterval 6h
	now := time.Now()
	taken := func(ago time.Duration, objects int64) *aretev1alpha1.InventoryStatus {
		return &aretev1alpha1.InventoryStatus{ObservedAt: mtime(now.Add(-ago)), ObjectCount: objects}
	}
	cases := []struct {
		name  string
		known *aretev1alpha1.InventoryStatus
		want  bool
	}{
		{"nothing known", nil, true},
		{"taken at an unknown time", &aretev1alpha1.InventoryStatus{ObjectCount: 5}, true},
		{"taken recently", taken(time.Hour, 5), false},
		{"older than any allowed gap", taken(9*time.Hour, 5), true},
		{"no objects is always checked again", taken(time.Minute, 0), true},
	}
	r := &BackupRepositoryReconciler{}
	for _, tc := range cases {
		if got := r.inventoryDue(br, tc.known, now); got != tc.want {
			t.Errorf("%s: due = %v, want %v", tc.name, got, tc.want)
		}
	}

	// The same when status does not say when it was (an older CRD).
	unknownTime := &aretev1alpha1.InventoryStatus{ObjectCount: 5}
	for ago, want := range map[time.Duration]bool{
		time.Hour: false, 9 * time.Hour: true, -time.Minute: false, -365 * 24 * time.Hour: true,
	} {
		r.lastListings.Store(br.Name, lastListing{at: now.Add(-ago), generation: br.Generation})
		if got := r.inventoryDue(br, unknownTime, now); got != want {
			t.Errorf("listed %s ago according to memory: due = %v, want %v", ago, got, want)
		}
	}
}

// A clock that was ahead leaves an inventory from the future behind once it is
// set right. It must not count as current until that time has come.
func TestReconcile_InventoryFromTheFuture(t *testing.T) {
	f := newFakeS3(t)
	f.put("tenant/ahead/snapshots/aaa", "x", time.Now())
	br := listingRepository(f, "ahead")
	br.Status.ObservedInventory = inventoryOf(time.Now().Add(365*24*time.Hour), 42)
	r := startController(t, br)

	// Its turn has not come yet: the numbers stay, their time is not known.
	r.listings.start(someoneElse)
	got := probe(t.Context(), t, r, br.Name)
	if objectCount(got) != 42 || got.Status.ObservedInventory.ObservedAt != nil {
		t.Errorf("inventory = %+v, want 42 objects without a time", got.Status.ObservedInventory)
	}
	if at := gaugeValue(t, aretemetrics.InventoryTimestamp.WithLabelValues(br.Name, "restic")); at != 0 {
		t.Errorf("exported time = %v, want 0, which raises the alert for an outdated inventory", at)
	}
	r.listings.leave(someoneElse)
	got = probe(t.Context(), t, r, br.Name)
	if at := got.Status.ObservedInventory.ObservedAt; objectCount(got) != 1 || at == nil || time.Since(at.Time).Abs() > time.Minute {
		t.Errorf("the inventory was not renewed: %+v", got.Status.ObservedInventory)
	}
}

// ----- the walk -----

func TestWalkRepository_Inventory(t *testing.T) {
	f := newFakeS3(t)
	f.pageSize = 2
	f.put(testPrefix+"/config", "cfg", t1)
	f.put(testPrefix+"/data/00/pack", "0123456789", t2)
	f.put(testPrefix+"/data/01/pack", "0123456789", t0)
	f.put(testPrefix+"/snapshots/aaa", "snap", t1)
	f.put(testPrefix+"/snapshots/bbb", "snap", t1)
	f.put(testPrefix+"-other/config", "another repository", t0.Add(-time.Hour))

	l, err := walkRepository(context.Background(), f.client(t), f.spec(testPrefix, aretev1alpha1.BackupFormatRestic))
	if err != nil {
		t.Fatal(err)
	}
	inv := l.inventory
	if inv.ObjectCount != 5 || inv.TotalBytes.Value() != 31 {
		t.Errorf("counted %d objects, %d bytes", inv.ObjectCount, inv.TotalBytes.Value())
	}
	if !inv.OldestObject.Time.Equal(t0) || !inv.NewestObject.Time.Equal(t2) {
		t.Errorf("oldest %v, newest %v", inv.OldestObject, inv.NewestObject)
	}
	if inv.ObservedAt == nil || time.Since(inv.ObservedAt.Time) > time.Minute {
		t.Errorf("observedAt = %v", inv.ObservedAt)
	}
}

// A listing that is cut off must never count as a complete one: its numbers
// would be too small, down to "no objects". minio-go reports no error when
// the context ends between two pages, so the moment of the cut is varied.
func TestWalkRepository_InterruptedIsAnError(t *testing.T) {
	f := newFakeS3(t)
	f.pageSize = 50
	const objects = 500
	for i := range objects {
		f.put(fmt.Sprintf("%s/data/%04d", testPrefix, i), "x", t0)
	}
	spec := f.spec(testPrefix, aretev1alpha1.BackupFormatRestic)

	interrupted := 0
	for range 100 {
		ctx, cancel := context.WithCancel(context.Background())
		cutAt := rand.IntN(objects / f.pageSize)
		page := 0
		f.setOnWalk(func(*http.Request) {
			if page == cutAt {
				time.AfterFunc(time.Duration(rand.IntN(1500))*time.Microsecond, cancel)
			}
			page++
		})
		l, err := walkRepository(ctx, f.client(t), spec)
		cancel()
		if err != nil {
			interrupted++
		} else if l.inventory.ObjectCount != objects {
			t.Fatalf("a listing cut off after %d of %d objects was reported as complete",
				l.inventory.ObjectCount, objects)
		}
	}
	if interrupted == 0 {
		t.Fatal("no listing was cut off; the test proves nothing")
	}
}

// Every segment must have the same chance to be retrieved, in particular the
// old ones: damage in data nobody reads any more is what E3 has to find.
func TestWalkRepository_SampleIsFair(t *testing.T) {
	f := newFakeS3(t)
	f.pageSize = 7
	const segments, sampled, rounds = 40, 10, 600
	for i := range segments {
		f.put(walgPrefix+"/wal_005/"+segName(1, uint64(i))+".lz4", "x", t0)
	}
	// None of these is a segment wal-g can fetch.
	f.put(walgPrefix+"/wal_005/00000002.history.lz4", "x", t0)
	f.put(walgPrefix+"/wal_005/"+segName(1, 3)+".00000028.backup.lz4", "x", t0)
	f.put(walgPrefix+"/basebackups_005/base_"+segName(1, 3)+"/tar_partitions/part_1.tar.lz4", "x", t0)

	spec := f.spec(walgPrefix, aretev1alpha1.BackupFormatWalg)
	spec.SampledRetrievalObjects = new(int32(sampled))
	s3 := f.client(t)

	drawn := map[string]int{}
	for range rounds {
		l, err := walkRepository(context.Background(), s3, spec)
		if err != nil {
			t.Fatal(err)
		}
		names := make([]string, 0, sampled)
		for _, s := range l.walSample {
			names = append(names, s.String())
			drawn[s.String()]++
			// Also when it was drawn from the middle of the listing.
			if s.first != (s.walgSegment == walgSegment{1, 0, 0}) {
				t.Fatalf("%v is marked first = %v", s, s.first)
			}
		}
		if n := len(slices.Compact(slices.Clone(names))); n != sampled || !slices.IsSorted(names) {
			t.Fatalf("want %d different segments in order, got %v", sampled, names)
		}
	}
	// Expected 150 draws each, standard deviation 10.6. Six of them off by
	// chance happens about once in ten million runs.
	const want, tolerance = rounds * sampled / segments, 64
	for i := range segments {
		if n := drawn[segName(1, uint64(i))]; n < want-tolerance || n > want+tolerance {
			t.Errorf("segment %d of %d was drawn %d times, want about %d", i, segments, n, want)
		}
	}
	if len(drawn) != segments {
		t.Errorf("drew %d different names from %d segments", len(drawn), segments)
	}

	spec.SampledRetrievalObjects = new(int32(1000))
	if l, err := walkRepository(context.Background(), s3, spec); err != nil || len(l.walSample) != segments {
		t.Errorf("with fewer segments than asked for, all of them are the sample: %v %v", l, err)
	}
}

// ----- the reconcile -----

const someoneElse = "someone-else"

// listingRepository is a restic repository on f that exists since an hour and
// was validated just now, so no E2 Job is due.
func listingRepository(f *fakeS3, name string) *aretev1alpha1.BackupRepository {
	br := &aretev1alpha1.BackupRepository{}
	br.Name = name
	br.UID = types.UID(name)
	br.Generation = 1
	br.Spec = f.spec("tenant/"+name, aretev1alpha1.BackupFormatRestic)
	br.Spec.S3.CredentialsSecret = aretev1alpha1.SecretReference{Name: "creds", Namespace: jobTestNamespace}
	br.Spec.ProbeInterval.Duration = 10 * time.Minute
	br.Spec.MetadataValidationInterval.Duration = 6 * time.Hour
	br.Spec.MaxBackupLag.Duration = 25 * time.Hour
	br.Status.ObservedGeneration = 1
	br.Status.ObservedLocation = repositoryLocation(br.Spec)
	br.Status.VerifiedLastValidationAt = mtime(time.Now())
	br.Status.Conditions = []metav1.Condition{cond(aretev1alpha1.ConditionMetadataValid, metav1.ConditionTrue)}
	return br
}

func inventoryOf(taken time.Time, objects int64) *aretev1alpha1.InventoryStatus {
	return &aretev1alpha1.InventoryStatus{
		ObjectCount: objects, TotalBytes: resource.MustParse("1Ki"), ObservedAt: mtime(taken),
	}
}

// startController returns a reconciler as it is after a start: status is what
// the API server holds, everything kept in memory is gone.
func startController(t *testing.T, objs ...client.Object) *BackupRepositoryReconciler {
	t.Helper()
	secret := &corev1.Secret{}
	secret.Name, secret.Namespace = "creds", jobTestNamespace
	secret.Data = map[string][]byte{"AWS_ACCESS_KEY_ID": []byte("k"), "AWS_SECRET_ACCESS_KEY": []byte("s")}
	s := jobTestScheme(t)
	r := &BackupRepositoryReconciler{
		Client: fake.NewClientBuilder().WithScheme(s).WithObjects(append(objs, secret)...).
			WithStatusSubresource(&aretev1alpha1.BackupRepository{}).Build(),
		Scheme:          s,
		ValidatorImages: ValidatorImages{Restic: "restic:test", Walg: "walg:test"},
	}
	r.listings.wake = make(chan event.GenericEvent, maxConcurrentRepositories)
	return r
}

// probe runs one reconcile of the named repository and returns it as the API
// server holds it afterwards.
func probe(ctx context.Context, t *testing.T, r *BackupRepositoryReconciler, name string) *aretev1alpha1.BackupRepository {
	t.Helper()
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: name}}); err != nil {
		t.Fatalf("reconcile %s: %v", name, err)
	}
	br := &aretev1alpha1.BackupRepository{}
	if err := r.Get(ctx, types.NamespacedName{Name: name}, br); client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	return br
}

func wantWoken(t *testing.T, r *BackupRepositoryReconciler, name string) {
	t.Helper()
	select {
	case e := <-r.listings.wake:
		if e.Object.GetName() != name {
			t.Errorf("woke %q, want %q", e.Object.GetName(), name)
		}
	default:
		t.Errorf("%q was not woken", name)
	}
}

func objectCount(br *aretev1alpha1.BackupRepository) int64 {
	if br.Status.ObservedInventory == nil {
		return -1
	}
	return br.Status.ObservedInventory.ObjectCount
}

func TestReconcile_RestartKeepsARecentInventory(t *testing.T) {
	f := newFakeS3(t)
	f.put("tenant/recent/snapshots/aaa", "x", time.Now())
	f.put("tenant/old/snapshots/aaa", "x", time.Now())
	f.put("tenant/upgraded/snapshots/aaa", "x", time.Now())

	recent, old, upgraded := listingRepository(f, "recent"), listingRepository(f, "old"), listingRepository(f, "upgraded")
	recent.Status.ObservedInventory = inventoryOf(time.Now().Add(-time.Hour), 42)
	old.Status.ObservedInventory = inventoryOf(time.Now().Add(-10*time.Hour), 42)
	// Recorded by a version that noted neither time nor location.
	upgraded.Status.ObservedInventory = &aretev1alpha1.InventoryStatus{ObjectCount: 42}
	upgraded.Status.ObservedLocation = ""
	r := startController(t, recent, old, upgraded)

	if br := probe(t.Context(), t, r, "recent"); objectCount(br) != 42 || f.walks() != 0 {
		t.Errorf("a recent inventory was not kept: %d objects after %d full listings", objectCount(br), f.walks())
	}
	if br := probe(t.Context(), t, r, "old"); objectCount(br) != 1 || f.walks() != 1 {
		t.Errorf("an old inventory was not renewed: %d objects after %d full listings", objectCount(br), f.walks())
	}
	if br := probe(t.Context(), t, r, "upgraded"); objectCount(br) != 1 || f.walks() != 2 {
		t.Errorf("an inventory of unknown age was not renewed: %d objects after %d full listings", objectCount(br), f.walks())
	}
	// And from now on neither is listed again.
	probe(t.Context(), t, r, "old")
	probe(t.Context(), t, r, "upgraded")
	if f.walks() != 2 {
		t.Errorf("listed again right after a listing: %d", f.walks())
	}
}

// The CRD can be managed separately from the controller and be older. The API
// server then drops the new fields; that must not cause a listing per probe.
func TestReconcile_OlderCRD(t *testing.T) {
	f := newFakeS3(t)
	f.put("tenant/old-crd/snapshots/aaa", "x", time.Now())
	r := startController(t, listingRepository(f, "old-crd"))
	for range 3 {
		br := probe(t.Context(), t, r, "old-crd")
		if objectCount(br) != 1 {
			t.Fatalf("objects = %d, want 1", objectCount(br))
		}
		br.Status.ObservedInventory.ObservedAt, br.Status.ObservedLocation = nil, ""
		if err := r.Status().Update(t.Context(), br); err != nil {
			t.Fatal(err)
		}
	}
	if f.walks() != 1 {
		t.Errorf("%d full listings in three probes, want 1", f.walks())
	}
}

func TestReconcile_WaitsForItsTurnWithoutBlocking(t *testing.T) {
	f := newFakeS3(t)
	f.put("tenant/a/snapshots/aaa", "x", time.Now())
	f.put("tenant/b/snapshots/aaa", "x", time.Now())
	r := startController(t, listingRepository(f, "a"), listingRepository(f, "b"))

	r.listings.start(someoneElse)
	for _, name := range []string{"a", "b"} {
		br := probe(t.Context(), t, r, name)
		if br.Status.LastProbedAt == nil || br.Status.ClaimedLastSuccessfulBackup == nil ||
			condStatus(br, aretev1alpha1.ConditionBackupCurrent) != metav1.ConditionTrue {
			t.Errorf("%s: the light probe must not wait for the listing: %+v", name, br.Status)
		}
		if objectCount(br) != -1 || f.walks() != 0 {
			t.Fatalf("%s was listed while another listing was running", name)
		}
	}

	r.listings.leave(someoneElse)
	wantWoken(t, r, "a")
	if br := probe(t.Context(), t, r, "a"); objectCount(br) != 1 {
		t.Errorf("a got its turn but no inventory: %d", objectCount(br))
	}
	wantWoken(t, r, "b")
	if br := probe(t.Context(), t, r, "b"); objectCount(br) != 1 {
		t.Errorf("b got its turn but no inventory: %d", objectCount(br))
	}
	if f.walks() != 2 {
		t.Errorf("%d full listings for two repositories", f.walks())
	}
}

func TestReconcile_ChangedLocationDropsTheInventory(t *testing.T) {
	f := newFakeS3(t)
	f.put("tenant/moved/snapshots/aaa", "x", time.Now())
	f.put("tenant/moved-new/config", "x", time.Now())
	f.put("tenant/moved-new/snapshots/aaa", "x", time.Now())
	br := listingRepository(f, "moved")
	budget := resource.MustParse("1Gi")
	br.Spec.ExpectedSizeBudget = &budget
	br.Status.ObservedInventory = inventoryOf(time.Now().Add(-time.Minute), 42)
	r := startController(t, br)
	if got := probe(t.Context(), t, r, "moved"); condStatus(got, aretev1alpha1.ConditionSizeWithinBudget) != metav1.ConditionTrue {
		t.Fatal("precondition: the old location is within its budget")
	}

	br = probe(t.Context(), t, r, "moved")
	br.Generation = 2
	br.Spec.S3.Prefix = "tenant/moved-new"
	if err := r.Update(t.Context(), br); err != nil {
		t.Fatal(err)
	}

	// While it waits, the old numbers must not stand for the new location.
	r.listings.start(someoneElse)
	got := probe(t.Context(), t, r, "moved")
	if objectCount(got) != -1 {
		t.Errorf("the inventory of the old location was kept: %+v", got.Status.ObservedInventory)
	}
	if s := condStatus(got, aretev1alpha1.ConditionSizeWithinBudget); s != metav1.ConditionUnknown {
		t.Errorf("SizeWithinBudget = %s without an inventory, want Unknown", s)
	}
	if n := len(seriesFor(t, aretemetrics.InventoryObjects, "moved")); n != 0 {
		t.Error("the object count of the old location is still exported")
	}

	r.listings.leave(someoneElse)
	wantWoken(t, r, "moved")
	if got := probe(t.Context(), t, r, "moved"); objectCount(got) != 2 {
		t.Errorf("the new location holds 2 objects, status says %d", objectCount(got))
	}
}

func TestReconcile_ChangedLocationWithoutCredentials(t *testing.T) {
	f := newFakeS3(t)
	br := listingRepository(f, "moved-locked")
	br.Status.ObservedInventory = inventoryOf(time.Now().Add(-time.Minute), 0)
	br.Generation = 2
	br.Spec.S3.Prefix = "tenant/elsewhere"
	br.Spec.S3.CredentialsSecret.Name = "missing"
	r := startController(t, br)
	r.credsTransient.Store(types.NamespacedName{Name: br.Name}, time.Now().Add(-time.Hour)) // beyond the tolerance

	got := probe(t.Context(), t, r, br.Name)
	if objectCount(got) != -1 {
		t.Errorf("the inventory of the old location was kept: %d objects", objectCount(got))
	}
	if s := deriveBRState(got); s == brStateEmpty {
		t.Error("nothing is known about the new location, but it counts as empty")
	}
}

func TestReconcile_GivesUpItsPlace(t *testing.T) {
	cases := map[string]func(t *testing.T, f *fakeS3, r *BackupRepositoryReconciler){
		"deleted": func(t *testing.T, _ *fakeS3, r *BackupRepositoryReconciler) {
			br := &aretev1alpha1.BackupRepository{ObjectMeta: metav1.ObjectMeta{Name: "first"}}
			if err := r.Delete(t.Context(), br); err != nil {
				t.Fatal(err)
			}
		},
		"unreachable": func(_ *testing.T, f *fakeS3, _ *BackupRepositoryReconciler) {
			f.listErr["tenant/first/"] = "AccessDenied"
		},
		"credentials gone": func(t *testing.T, _ *fakeS3, r *BackupRepositoryReconciler) {
			s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "creds", Namespace: jobTestNamespace}}
			if err := r.Delete(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, happens := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFakeS3(t)
			f.put("tenant/first/snapshots/aaa", "x", time.Now())
			f.put("tenant/second/snapshots/aaa", "x", time.Now())
			r := startController(t, listingRepository(f, "first"), listingRepository(f, "second"))
			r.listings.start(someoneElse)
			probe(t.Context(), t, r, "first")
			probe(t.Context(), t, r, "second")

			happens(t, f, r)
			r.listings.leave(someoneElse)
			wantWoken(t, r, "first")
			probe(t.Context(), t, r, "first")
			wantWoken(t, r, "second")
			if !r.listings.start("second") {
				t.Error("the line is stuck")
			}
		})
	}
}

func TestReconcile_FailedListing(t *testing.T) {
	f := newFakeS3(t)
	f.put("tenant/slow/snapshots/aaa", "x", time.Now())
	f.put("tenant/next/snapshots/aaa", "x", time.Now())
	slow := listingRepository(f, "slow")
	slow.Status.ObservedInventory = inventoryOf(time.Now().Add(-10*time.Hour), 42)
	r := startController(t, slow, listingRepository(f, "next"))

	// The store accepts the listing and never answers.
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	f.setOnWalk(func(req *http.Request) {
		select {
		case <-req.Context().Done():
		case <-release:
		}
	})
	short, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	r.listings.start(someoneElse)
	probe(short, t, r, "slow")
	probe(short, t, r, "next")
	r.listings.leave(someoneElse)
	wantWoken(t, r, "slow")
	br := probe(short, t, r, "slow") // the listing ends with its context
	if objectCount(br) != 42 {
		t.Errorf("a failed listing must keep the previous inventory, got %d", objectCount(br))
	}
	wantWoken(t, r, "next") // the turn passes on
	f.setOnWalk(nil)
	if got := probe(t.Context(), t, r, "next"); objectCount(got) != 1 {
		t.Error("the failure of one repository keeps the next from being listed")
	}

	// Nobody is in the way now, but the last attempt has only just failed.
	before := f.walks()
	br = probe(t.Context(), t, r, "slow")
	if f.walks() != before {
		t.Error("a failed listing was repeated on the next probe")
	}

	// The operator fixed the store and says so.
	br.SetAnnotations(map[string]string{
		aretev1alpha1.AnnotationForceRevalidate: time.Now().Add(time.Second).Format(time.RFC3339Nano),
	})
	if err := r.Update(t.Context(), br); err != nil {
		t.Fatal(err)
	}
	if got := probe(t.Context(), t, r, "slow"); objectCount(got) != 1 {
		t.Errorf("force-revalidate must lift the wait after a failure, got %d", objectCount(got))
	}

	// Without it, the wait ends by itself.
	r.lastListings.Store("next", lastListing{at: time.Now().Add(-61 * time.Minute), failed: true, generation: 1})
	next := probe(t.Context(), t, r, "next")
	next.Status.ObservedInventory.ObservedAt = mtime(time.Now().Add(-10 * time.Hour))
	if err := r.Status().Update(t.Context(), next); err != nil {
		t.Fatal(err)
	}
	before = f.walks()
	probe(t.Context(), t, r, "next")
	if f.walks() != before+1 {
		t.Error("a failed listing was not repeated after the retry interval")
	}
}

// The next tests pin what the "restore or initialise" decision reads: no
// known backup and an inventory of zero objects mean "empty".

func TestReconcile_EmptyRepositoryNeedsNoTurn(t *testing.T) {
	f := newFakeS3(t)
	r := startController(t, listingRepository(f, "fresh"))
	r.listings.start(someoneElse)

	br := probe(t.Context(), t, r, "fresh")
	if objectCount(br) != 0 || deriveBRState(br) != brStateEmpty {
		t.Errorf("a new repository must be known to be empty after its first probe: objects=%d state=%s",
			objectCount(br), deriveBRState(br))
	}
}

func TestReconcile_EmptyIsNotBelievedAcrossARestart(t *testing.T) {
	f := newFakeS3(t)
	br := listingRepository(f, "filled")
	br.Status.ObservedInventory = inventoryOf(time.Now().Add(-time.Minute), 0)
	r := startController(t, br)
	// Data arrived, no backup is complete yet, and the store is busy.
	f.put("tenant/filled/config", "x", time.Now())
	r.listings.start(someoneElse)

	got := probe(t.Context(), t, r, "filled")
	if s := deriveBRState(got); s == brStateEmpty {
		t.Fatal("the repository holds an object but still counts as empty while it waits for its listing")
	}
	r.listings.leave(someoneElse)
	if got := probe(t.Context(), t, r, "filled"); objectCount(got) != 1 {
		t.Errorf("objects = %d, want 1", objectCount(got))
	}
}

func TestReconcile_EmptyStaysKnownWhenItCannotBeChecked(t *testing.T) {
	f := newFakeS3(t)
	br := listingRepository(f, "flaky")
	br.Spec.S3.Prefix = testPrefix
	br.Status.ObservedInventory = inventoryOf(time.Now().Add(-time.Minute), 0)
	p := probeResult{Reachable: true}
	f.listErr[testPrefix+"/"] = "AccessDenied"
	r := startController(t, br)

	_, err := r.listRepository(t.Context(), br, S3Credentials{AccessKeyID: "k", SecretAccessKey: "s"},
		br.Status.ObservedInventory, true, &p, time.Time{})
	if err == nil || p.InventoryObsolete {
		t.Errorf("err=%v obsolete=%v: a failed check is not evidence against the inventory", err, p.InventoryObsolete)
	}
}

// ----- E3 -----

func e3Repository(f *fakeS3, name string, segments int) *aretev1alpha1.BackupRepository {
	br := listingRepository(f, name)
	br.Spec.Format = aretev1alpha1.BackupFormatWalg
	br.Status.ObservedLocation = repositoryLocation(br.Spec)
	br.Spec.SampledRetrievalInterval = &metav1.Duration{Duration: 6 * time.Hour}
	br.Spec.SampledRetrievalObjects = new(int32(10))
	f.put(br.Spec.S3.Prefix+"/basebackups_005/base_000000010000000000000001_backup_stop_sentinel.json", validSentinel, t0)
	for i := range segments {
		f.put(br.Spec.S3.Prefix+"/wal_005/"+segName(1, uint64(i))+".lz4", "x", t0)
	}
	return br
}

func e3Samples(t *testing.T, r *BackupRepositoryReconciler) []string {
	t.Helper()
	var jobs batchv1.JobList
	if err := r.List(t.Context(), &jobs, client.MatchingLabels{labelLevel: labelLevelE3}); err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) == 0 {
		return nil
	}
	script := strings.Join(jobs.Items[0].Spec.Template.Spec.Containers[0].Args, " ")
	loop := regexp.MustCompile(`for s in ([0-9A-F ]+); do`).FindStringSubmatch(script)
	if loop == nil {
		t.Fatalf("no segments in the script of the E3 Job:\n%s", script)
	}
	return strings.Fields(loop[1])
}

func TestReconcile_E3TakesPartInTheLimit(t *testing.T) {
	f := newFakeS3(t)
	br := e3Repository(f, "sampled", 30)
	br.Status.ObservedInventory = inventoryOf(time.Now().Add(-time.Minute), 42)
	r := startController(t, br)

	r.listings.start(someoneElse)
	probe(t.Context(), t, r, br.Name)
	if f.walks() != 0 || e3Samples(t, r) != nil {
		t.Fatalf("E3 listed the repository (%d) while another one was being listed", f.walks())
	}
	if got := waitingSeries(t, br.Name, labelLevelE3); len(got) != 1 || got[waitListingPending] == 0 {
		t.Errorf("the wait for the listing is not visible: %v", got)
	}
	if len(r.queue.starting) != 0 {
		t.Error("a validation slot is reserved while E3 waits for a listing")
	}

	r.listings.leave(someoneElse)
	wantWoken(t, r, br.Name)
	got := probe(t.Context(), t, r, br.Name)
	if n := len(e3Samples(t, r)); n != 10 {
		t.Errorf("the E3 Job retrieves %d segments, want 10", n)
	}
	// The walk was made anyway, so the inventory uses it.
	if objectCount(got) != 31 {
		t.Errorf("inventory = %d objects, want 31", objectCount(got))
	}
	if got := waitingSeries(t, br.Name, labelLevelE3); len(got) != 0 {
		t.Errorf("E3 runs and is still reported as waiting: %v", got)
	}
}

// The listing is the expensive part of starting E3. It is not made for a Job
// that may not start, and the place in the line goes to the next repository.
func TestReconcile_E3DoesNotListWithoutASlot(t *testing.T) {
	f := newFakeS3(t)
	br := e3Repository(f, "no-slot", 30)
	br.Status.ObservedInventory = inventoryOf(time.Now().Add(-time.Minute), 42)
	other := namedRepository("other", time.Hour)
	r := startController(t, br, other, runningJobOf(other))
	r.MaxConcurrentValidations = 1

	probe(t.Context(), t, r, br.Name)
	if f.walks() != 0 || r.listings.running != "" || len(r.listings.waiting) != 0 {
		t.Errorf("%d full listings, running %q, waiting %v", f.walks(), r.listings.running, r.listings.waiting)
	}
	if got := waitingSeries(t, br.Name, labelLevelE3); len(got) != 1 || got[waitLimitReached] == 0 {
		t.Errorf("waiting series: %v, want %s", got, waitLimitReached)
	}
}

func TestReconcile_OneWalkServesInventoryAndE3(t *testing.T) {
	f := newFakeS3(t)
	br := e3Repository(f, "both-due", 30)
	r := startController(t, br)

	got := probe(t.Context(), t, r, br.Name)
	if objectCount(got) != 31 || len(e3Samples(t, r)) != 10 {
		t.Errorf("inventory %d objects, sample %d segments", objectCount(got), len(e3Samples(t, r)))
	}
	if f.walks() != 1 {
		t.Errorf("%d full listings, want one for both", f.walks())
	}
}

func TestReconcile_E3DoesNotAnnounceAnEmptyRepository(t *testing.T) {
	f := newFakeS3(t)
	br := e3Repository(f, "emptied", 3)
	br.Status.ObservedInventory = inventoryOf(time.Now().Add(-time.Minute), 42)
	r := startController(t, br)
	// Everything disappears while E3's listing is under way.
	f.setOnWalk(func(*http.Request) { f.deleteAll() })

	got := probe(t.Context(), t, r, br.Name)
	if objectCount(got) != 42 || deriveBRState(got) == brStateEmpty {
		t.Errorf("objects=%d state=%s: only the inventory's own schedule may find a repository empty",
			objectCount(got), deriveBRState(got))
	}
	if e3Samples(t, r) != nil {
		t.Error("an E3 Job without anything to sample")
	}
	if f.walks() != 1 {
		t.Errorf("%d full listings; the test must reach the listing made for E3", f.walks())
	}
}

// E3 stays due while there is no WAL. Asking for one object is enough to see
// that; the repository itself can be large.
func TestReconcile_E3WithoutWALDoesNotWalk(t *testing.T) {
	f := newFakeS3(t)
	br := e3Repository(f, "no-wal", 0)
	br.Status.ObservedInventory = inventoryOf(time.Now().Add(-time.Minute), 42)
	r := startController(t, br)

	got := probe(t.Context(), t, r, br.Name)
	if f.walks() != 0 {
		t.Errorf("%d full listings for a repository without WAL", f.walks())
	}
	if objectCount(got) != 42 || e3Samples(t, r) != nil {
		t.Errorf("objects=%d samples=%v: nothing was learned, nothing may change", objectCount(got), e3Samples(t, r))
	}
}

func TestE3Command_ErrorsReachTheCaller(t *testing.T) {
	br := e3Repository(newFakeS3(t), "x", 0)
	_, _, _, err := e3CommandArgsEnv(br, func() (*fullListing, error) { return nil, errListingQueued })
	if !errors.Is(err, errNoSample) || !errors.Is(err, errListingQueued) {
		t.Errorf("the caller must be able to tell waiting from failing, got %v", err)
	}
	_, _, _, err = e3CommandArgsEnv(br, func() (*fullListing, error) { return &fullListing{}, nil })
	if err == nil || errors.Is(err, errNoSample) {
		t.Error("a repository without WAL segments has nothing to verify; that is an error, not a success")
	}
}

// ----- the metric -----

func TestPublishMetrics_InventoryTimestamp(t *testing.T) {
	br := testRepository(nil)
	br.Name = "metrics-inventory-timestamp"
	value := func() float64 {
		if n := len(seriesFor(t, aretemetrics.InventoryTimestamp, br.Name)); n != 1 {
			t.Fatalf("%d series; a listing that never happened must be visible, not absent", n)
		}
		return gaugeValue(t, aretemetrics.InventoryTimestamp.WithLabelValues(br.Name, "restic"))
	}

	publishMetrics(br)
	if got := value(); got != 0 {
		t.Errorf("never listed: %v, want 0", got)
	}
	br.Status.ObservedInventory = &aretev1alpha1.InventoryStatus{ObjectCount: 3, ObservedAt: mtime(t1)}
	publishMetrics(br)
	if got := value(); got != float64(t1.Unix()) {
		t.Errorf("listed: %v, want %v", got, t1.Unix())
	}
	br.Status.ObservedInventory = nil
	publishMetrics(br)
	if got := value(); got != 0 {
		t.Errorf("after the location changed: %v, want 0", got)
	}
}
