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
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
	aretemetrics "github.com/TobiasHofmaenner/arete/internal/metrics"
)

// lifecycle runs whole reconciles of one repository against the in-memory S3
// server and a fake API client.
type lifecycle struct {
	t        *testing.T
	s3       *fakeS3
	r        *BackupRepositoryReconciler
	recorder *events.FakeRecorder
	name     string

	refuseJobs error  // returned for every Job creation when set
	logs       string // output of every validator pod
}

// startLifecycle stores br together with its credentials and puts a restic
// repository with a recent snapshot at its location.
func startLifecycle(t *testing.T, br *aretev1alpha1.BackupRepository, objs ...client.Object) *lifecycle {
	t.Helper()
	l := &lifecycle{t: t, s3: newFakeS3TLS(t), recorder: events.NewFakeRecorder(100), name: br.Name}
	l.addRepository(br.Spec.S3.Prefix)

	same := br.Status.ObservedLocation == repositoryLocation(br.Spec)
	br.Spec.S3.Endpoint, br.Spec.S3.Bucket = l.s3.srv.URL, fakeS3Bucket
	if same {
		br.Status.ObservedLocation = repositoryLocation(br.Spec)
	}
	creds := &corev1.Secret{Data: map[string][]byte{
		"AWS_ACCESS_KEY_ID": []byte("test"), "AWS_SECRET_ACCESS_KEY": []byte("test-secret-key"),
		"RESTIC_PASSWORD": []byte("restic-password"),
	}}
	creds.Name, creds.Namespace = br.Spec.S3.CredentialsSecret.Name, br.Spec.S3.CredentialsSecret.Namespace

	l.r = jobTestReconciler(t)
	l.r.Recorder = l.recorder
	l.r.PodLogs = func(context.Context, string, string, int64) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(l.logs)), nil
	}
	l.r.Client = fake.NewClientBuilder().WithScheme(l.r.Scheme).
		WithStatusSubresource(&aretev1alpha1.BackupRepository{}, &aretev1alpha1.BackupRepositoryConditional{}).
		WithObjects(append(objs, br, creds)...).
		WithIndex(&corev1.Event{}, "involvedObject.uid", func(o client.Object) []string {
			return []string{string(o.(*corev1.Event).InvolvedObject.UID)}
		}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if isJob(obj) {
					if l.refuseJobs != nil {
						return l.refuseJobs
					}
					obj.SetCreationTimestamp(metav1.Now())
					obj.SetUID(types.UID(obj.GetName()))
				}
				return c.Create(ctx, obj, opts...)
			},
		}).Build()
	t.Cleanup(func() { aretemetrics.DeleteRepository(br.Name) })
	return l
}

// addRepository puts a restic repository with a snapshot from an hour ago
// under the given prefix.
func (l *lifecycle) addRepository(prefix string) {
	l.s3.put(prefix+"/config", "x", time.Now().Add(-time.Hour))
	l.s3.put(prefix+"/snapshots/aaa", "x", time.Now().Add(-time.Hour))
}

func (l *lifecycle) get() *aretev1alpha1.BackupRepository {
	l.t.Helper()
	br := &aretev1alpha1.BackupRepository{}
	if err := l.r.Get(context.Background(), client.ObjectKey{Name: l.name}, br); err != nil {
		l.t.Fatal(err)
	}
	return br
}

func (l *lifecycle) reconcile() *aretev1alpha1.BackupRepository {
	l.t.Helper()
	if _, err := l.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKey{Name: l.name}}); err != nil {
		l.t.Fatal(err)
	}
	return l.get()
}

func (l *lifecycle) update(change func(*aretev1alpha1.BackupRepository)) {
	l.t.Helper()
	br := l.get()
	before := br.DeepCopy()
	change(br)
	if !reflect.DeepEqual(before.Spec, br.Spec) {
		br.Generation++ // the API server does this
	}
	if err := l.r.Update(context.Background(), br); err != nil {
		l.t.Fatal(err)
	}
}

// job returns the only Job of a level.
func (l *lifecycle) job(level string) *batchv1.Job {
	l.t.Helper()
	var jobs batchv1.JobList
	if err := l.r.List(context.Background(), &jobs, client.MatchingLabels{labelLevel: level}); err != nil {
		l.t.Fatal(err)
	}
	if len(jobs.Items) != 1 {
		l.t.Fatalf("%d %s Jobs, want 1", len(jobs.Items), level)
	}
	return &jobs.Items[0]
}

// finish ends a level's Job: its validator exits with the given code and
// prints logs.
func (l *lifecycle) finish(level string, exitCode int32, logs string) {
	l.t.Helper()
	ctx := context.Background()
	l.logs = logs
	j := l.job(level)
	pod := failedPod(corev1.ContainerStateTerminated{ExitCode: exitCode, Reason: "Error"})
	pod.Name, pod.Labels = j.Name, map[string]string{"job-name": j.Name}
	if err := l.r.Create(ctx, pod); err != nil {
		l.t.Fatal(err)
	}
	if exitCode == 0 {
		done := metav1.Now()
		j.Status.CompletionTime = &done
		j.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	} else {
		j.Status.Conditions = []batchv1.JobCondition{{
			Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: batchv1.JobReasonBackoffLimitExceeded,
		}}
	}
	if err := l.r.Status().Update(ctx, j); err != nil {
		l.t.Fatal(err)
	}
}

func (l *lifecycle) deleteJobs() {
	l.t.Helper()
	if err := l.r.DeleteAllOf(context.Background(), &batchv1.Job{}, client.InNamespace(jobTestNamespace)); err != nil {
		l.t.Fatal(err)
	}
	if err := l.r.DeleteAllOf(context.Background(), &corev1.Pod{}, client.InNamespace(jobTestNamespace)); err != nil {
		l.t.Fatal(err)
	}
}

// events returns the reasons of the events emitted since the last call.
func (l *lifecycle) events() []string {
	var reasons []string
	for {
		select {
		case e := <-l.recorder.Events:
			reasons = append(reasons, strings.Fields(e)[1])
		default:
			return reasons
		}
	}
}

func (l *lifecycle) wantEvents(want ...string) {
	l.t.Helper()
	if got := l.events(); strings.Join(got, " ") != strings.Join(want, " ") {
		l.t.Errorf("events = %v, want %v", got, want)
	}
}

func find(br *aretev1alpha1.BackupRepository, condType string) *metav1.Condition {
	return apimeta.FindStatusCondition(br.Status.Conditions, condType)
}

// e2Only is a repository that is validated at E2 every 6h, last proven good
// at the given time.
func e2Only(name string, at time.Time) *aretev1alpha1.BackupRepository {
	br := provenAt(at)
	br.Name = name
	br.Spec.SampledRetrievalInterval, br.Spec.SampledRetrievalObjects = nil, nil
	st := &br.Status
	st.VerifiedLastSampledRetrievalAt, st.VerifiedLastSuccessfulSampledRetrievalAt = nil, nil
	st.LastFullRetrieval, st.VerifiedLastSuccessfulFullRetrievalAt = nil, nil
	removeCondition(&st.Conditions, aretev1alpha1.ConditionSampledIntegrityValid)
	removeCondition(&st.Conditions, aretev1alpha1.ConditionFullRetrievalCompleted)
	return br
}

var quotaExceeded = apierrors.NewForbidden(
	schema.GroupResource{Group: "batch", Resource: "jobs"}, "x", errors.New("exceeded quota: small"))

func TestReconcile_HealthIsLostAndRegained(t *testing.T) {
	l := startLifecycle(t, e2Only("lifecycle", time.Now().Add(-9*time.Hour))) // expired

	l.refuseJobs = quotaExceeded
	br := l.reconcile()
	wantCond(t, find(br, aretev1alpha1.ConditionMetadataValid), metav1.ConditionUnknown, aretev1alpha1.ReasonValidationJobRefused)
	wantCond(t, find(br, aretev1alpha1.ConditionHealthy), metav1.ConditionUnknown, aretev1alpha1.ReasonValidationJobRefused)
	l.wantEvents(eventValidationNoResult, eventHealthUnknown)

	// The state lasts: no new events, and the message does not change.
	message := find(br, aretev1alpha1.ConditionHealthy).Message
	for range 3 {
		br = l.reconcile()
	}
	l.wantEvents()
	if got := find(br, aretev1alpha1.ConditionHealthy).Message; got != message {
		t.Errorf("the message changes on every probe:\n%s\n%s", message, got)
	}

	// The quota is raised. Not healthy before the validator has answered.
	l.refuseJobs = nil
	br = l.reconcile()
	wantCond(t, find(br, aretev1alpha1.ConditionMetadataValid), metav1.ConditionUnknown, aretev1alpha1.ReasonValidationPending)
	lastGood := br.Status.VerifiedLastSuccessfulValidationAt
	l.finish(labelLevelE2, 1, "pack 1234: ciphertext verification failed for restic-password")
	br = l.reconcile()
	c := find(br, aretev1alpha1.ConditionMetadataValid)
	wantCond(t, c, metav1.ConditionFalse, aretev1alpha1.ReasonMetadataValidationFailed)
	if !strings.Contains(c.Message, "ciphertext verification failed") || strings.Contains(c.Message, "restic-password") {
		t.Errorf("message = %q", c.Message)
	}
	if !br.Status.VerifiedLastSuccessfulValidationAt.Equal(lastGood) || !br.Status.VerifiedLastValidationAt.After(lastGood.Time) {
		t.Errorf("after a failed run: last run %v, last success %v (was %v)",
			br.Status.VerifiedLastValidationAt, br.Status.VerifiedLastSuccessfulValidationAt, lastGood)
	}
	l.wantEvents(eventValidationFailed, eventUnhealthy)
	l.reconcile() // the same Job is not read twice
	l.wantEvents()

	// The next run accepts the repository.
	l.deleteJobs()
	l.update(func(br *aretev1alpha1.BackupRepository) {
		br.Annotations = map[string]string{
			aretev1alpha1.AnnotationForceRevalidate: time.Now().Add(time.Second).Format(time.RFC3339Nano),
		}
	})
	l.reconcile()
	time.Sleep(1100 * time.Millisecond) // a run counts for the annotation when it finishes after it
	l.finish(labelLevelE2, 0, "[]")
	br = l.reconcile()
	wantCond(t, find(br, aretev1alpha1.ConditionHealthy), metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
	if !br.Status.VerifiedLastSuccessfulValidationAt.Equal(br.Status.VerifiedLastValidationAt) {
		t.Error("a successful run must be recorded as proof")
	}
	l.wantEvents(eventHealthy)
}

func TestReconcile_ExpiredResultIsNotHealthy(t *testing.T) {
	// An hour-long E4 occupies the only slot, so E2 cannot run although it is
	// far overdue. Nothing failed; the result is just too old.
	proven := time.Now().Add(-9 * time.Hour)
	br := e2Only("expired", proven)
	running := activeJob(br, time.Now().Add(-50*time.Minute))
	running.Labels[labelLevel], running.Labels[labelOwnerName] = labelLevelE4, br.Name
	l := startLifecycle(t, br, running)
	running = l.job(labelLevelE4)
	running.Annotations = map[string]string{annotationLocation: repositoryLocation(br.Spec)}
	if err := l.r.Update(context.Background(), running); err != nil {
		t.Fatal(err)
	}

	got := l.reconcile()
	c := find(got, aretev1alpha1.ConditionMetadataValid)
	wantCond(t, c, metav1.ConditionUnknown, aretev1alpha1.ReasonValidationOverdue)
	if !strings.Contains(c.Message, stamp(proven)) {
		t.Errorf("the message does not say since when: %q", c.Message)
	}
	h := find(got, aretev1alpha1.ConditionHealthy)
	if h.Status != metav1.ConditionUnknown || !strings.Contains(h.Message, stamp(proven)) {
		t.Errorf("Healthy = %+v", h)
	}
}

func TestReconcile_MissingCredentialsReachMetrics(t *testing.T) {
	proven := time.Now().Add(-3 * 24 * time.Hour)
	l := startLifecycle(t, e2Only("no-credentials", proven))
	if err := l.r.DeleteAllOf(context.Background(), &corev1.Secret{}, client.InNamespace(jobTestNamespace)); err != nil {
		t.Fatal(err)
	}
	// Longer than the tolerance for a Secret that is being recreated.
	l.r.credsTransient.Store(client.ObjectKey{Name: l.name}, time.Now().Add(-time.Hour))

	br := l.reconcile()
	wantCond(t, find(br, aretev1alpha1.ConditionReachable), metav1.ConditionFalse, aretev1alpha1.ReasonCredentialsUnavailable)
	wantCond(t, find(br, aretev1alpha1.ConditionMetadataValid), metav1.ConditionUnknown, aretev1alpha1.ReasonValidationOverdue)
	if v := gauge(t, l.name, aretev1alpha1.ConditionHealthy); v != 0 {
		t.Errorf("arete_condition_state for Healthy = %v, want 0: alerts read the metric", v)
	}
	l.wantEvents(eventValidationNoResult, eventUnhealthy)
}

// gauge returns the value of arete_condition_state for a condition.
func gauge(t *testing.T, name, condType string) float64 {
	t.Helper()
	var d dto.Metric
	if err := aretemetrics.ConditionState.WithLabelValues(name, "restic", condType).Write(&d); err != nil {
		t.Fatal(err)
	}
	return d.GetGauge().GetValue()
}

func TestReconcile_ChangedLocation(t *testing.T) {
	const newPrefix = "tenant/data-v2"

	t.Run("results of the old location are dropped, also those still to come", func(t *testing.T) {
		l := startLifecycle(t, e2Only("moved", time.Now().Add(-7*time.Hour)))
		l.addRepository(newPrefix)
		l.reconcile()
		l.job(labelLevelE2) // started for the old location
		l.events()

		l.update(func(br *aretev1alpha1.BackupRepository) { br.Spec.S3.Prefix = newPrefix })
		br := l.reconcile()
		wantCond(t, find(br, aretev1alpha1.ConditionMetadataValid), metav1.ConditionUnknown, aretev1alpha1.ReasonLocationChanged)
		wantCond(t, find(br, aretev1alpha1.ConditionHealthy), metav1.ConditionUnknown, aretev1alpha1.ReasonLocationChanged)
		wantCond(t, find(br, aretev1alpha1.ConditionBackupCurrent), metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
		if br.Status.VerifiedLastValidationAt != nil || br.Status.VerifiedLastSuccessfulValidationAt != nil {
			t.Error("the old location's validation times are left")
		}
		l.wantEvents(eventHealthUnknown, eventLocationChanged)

		// The Job of the old location finishes well. It proves nothing here,
		// and the new location is validated next.
		l.finish(labelLevelE2, 0, "[]")
		br = l.reconcile()
		wantCond(t, find(br, aretev1alpha1.ConditionMetadataValid), metav1.ConditionUnknown, aretev1alpha1.ReasonLocationChanged)
		var jobs batchv1.JobList
		if err := l.r.List(context.Background(), &jobs, client.MatchingLabels{labelLevel: labelLevelE2}); err != nil {
			t.Fatal(err)
		}
		marks := map[string]bool{}
		for _, j := range jobs.Items {
			marks[j.Annotations[annotationLocation]] = true
		}
		if len(jobs.Items) != 2 || !marks[repositoryLocation(br.Spec)] {
			t.Errorf("no validation of the new location was started: %v", marks)
		}
		l.reconcile()
		l.wantEvents()
	})

	t.Run("the metrics of the old format are removed", func(t *testing.T) {
		l := startLifecycle(t, e2Only("moved-format", time.Now().Add(-time.Hour)))
		l.reconcile()
		l.update(func(br *aretev1alpha1.BackupRepository) { br.Spec.Format = aretev1alpha1.BackupFormatWalg })
		l.reconcile()
		for _, labels := range seriesFor(t, aretemetrics.ConditionState, l.name) {
			if labels["format"] != string(aretev1alpha1.BackupFormatWalg) {
				t.Errorf("series left: %v", labels)
			}
		}
	})

	t.Run("an unreadable new location never looks empty", func(t *testing.T) {
		br := e2Only("moved-unreadable", time.Now().Add(-time.Hour))
		br.Status.ClaimedLastSuccessfulBackup = mtime(time.Now().Add(-2 * time.Hour))
		br.Status.ObservedInventory = &aretev1alpha1.InventoryStatus{ObjectCount: 2}
		l := startLifecycle(t, br)
		// The new prefix is listable and holds nothing, but the lookup of
		// snapshots fails: arete cannot tell whether there is a backup.
		l.s3.listErr[newPrefix+"/snapshots/"] = "AccessDenied"

		l.update(func(br *aretev1alpha1.BackupRepository) { br.Spec.S3.Prefix = newPrefix })
		got := l.reconcile()
		if s := deriveBRState(got); s != brStateDegraded {
			t.Fatalf("state = %s, want degraded: %+v", s, got.Status)
		}
	})
}

func TestReconcile_UpgradeKeepsResults(t *testing.T) {
	proven := time.Now().Add(-2 * time.Hour)
	br := e2Only("upgraded", proven)
	br.Status.ObservedLocation = "" // fields the old version did not know
	br.Status.VerifiedLastSuccessfulValidationAt = nil
	l := startLifecycle(t, br)

	got := l.reconcile()
	wantCond(t, find(got, aretev1alpha1.ConditionHealthy), metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
	st := got.Status
	if st.ObservedLocation != repositoryLocation(got.Spec) || st.LocationChangedAt != nil {
		t.Errorf("location = %q, changed at %v", st.ObservedLocation, st.LocationChangedAt)
	}
	if st.VerifiedLastSuccessfulValidationAt == nil || !st.VerifiedLastSuccessfulValidationAt.Equal(st.VerifiedLastValidationAt) {
		t.Errorf("the time of the last success was not stored: %v", st.VerifiedLastSuccessfulValidationAt)
	}
	l.wantEvents()
}

func TestReconcile_ForcedE4KeepsStatusChangesOfTheSameReconcile(t *testing.T) {
	br := provenAt(time.Now().Add(-time.Hour))
	br.Name = "forced-e4"
	br.Status.VerifiedLastSuccessfulValidationAt = nil // stored in the reconcile that starts the Job
	class, size := "fast", resource.MustParse("10Gi")
	br.Spec.FullRetrievalStorageClass, br.Spec.FullRetrievalPVCSize = &class, &size
	br.Annotations = map[string]string{aretev1alpha1.AnnotationForceE4: time.Now().Format(time.RFC3339)}
	l := startLifecycle(t, br)

	got := l.reconcile()
	if _, ok := got.Annotations[aretev1alpha1.AnnotationForceE4]; ok {
		t.Error("the annotation must be removed once the Job exists")
	}
	l.job(labelLevelE4)
	if got.Status.VerifiedLastSuccessfulValidationAt == nil || got.Status.ObservedLocation == "" {
		t.Errorf("removing the annotation undid status changes: %+v", got.Status)
	}
}

func TestPublishMetrics_ValidUntil(t *testing.T) {
	br := provenAt(t0)
	br.Name = "metrics-valid-until"
	t.Cleanup(func() { aretemetrics.DeleteRepository(br.Name) })
	publishMetrics(br)

	levels := map[string]bool{}
	for _, labels := range seriesFor(t, aretemetrics.ValidationValidUntil, br.Name) {
		levels[labels["level"]] = true
	}
	if !levels["e2"] || !levels["e3"] || levels["e4"] {
		t.Errorf("levels with an expiry = %v, want e2 and e3 (E4 has no interval)", levels)
	}
	var d dto.Metric
	if err := aretemetrics.ValidationValidUntil.WithLabelValues(br.Name, "restic", "e2").Write(&d); err != nil {
		t.Fatal(err)
	}
	if want := float64(t0.Add(8*time.Hour + 40*time.Minute).Unix()); d.GetGauge().GetValue() != want {
		t.Errorf("e2 = %v, want %v", d.GetGauge().GetValue(), want)
	}

	br.Status.VerifiedLastSuccessfulValidationAt = nil
	br.Spec.SampledRetrievalInterval = nil
	publishMetrics(br)
	if n := len(seriesFor(t, aretemetrics.ValidationValidUntil, br.Name)); n != 0 {
		t.Errorf("%d series left without a result that could expire", n)
	}
}

// The decision between restoring and initialising a database is taken once
// and cannot be undone, so a lapsed validation must not change it.
func TestConditional_LapsedResultMakesNoDecision(t *testing.T) {
	manifest := func(name string) *corev1.ConfigMap {
		cm := &corev1.ConfigMap{Data: map[string]string{"m": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: applied-" + name + "\n"}}
		cm.Name, cm.Namespace = name, jobTestNamespace
		return cm
	}
	variant := func(name string) *aretev1alpha1.VariantSpec {
		return &aretev1alpha1.VariantSpec{ManifestRef: aretev1alpha1.ManifestRef{
			ConfigMap: &aretev1alpha1.KeyedConfigMapReference{Name: name, Key: "m"},
		}}
	}
	decide := func(t *testing.T, br *aretev1alpha1.BackupRepository, decided string) *aretev1alpha1.BackupRepositoryConditional {
		t.Helper()
		brc := &aretev1alpha1.BackupRepositoryConditional{}
		brc.Name, brc.Namespace, brc.UID = "bootstrap", jobTestNamespace, "brc-uid"
		brc.Spec.RepositoryRef.Name = br.Name
		brc.Spec.WhenHealthy, brc.Spec.WhenEmpty, brc.Spec.WhenDegraded = variant("healthy"), variant("empty"), variant("degraded")
		brc.Status.Decided = decided
		s := jobTestScheme(t)
		r := &BackupRepositoryConditionalReconciler{Scheme: s, Client: fake.NewClientBuilder().WithScheme(s).
			WithStatusSubresource(brc).WithObjects(br, brc, manifest("healthy"), manifest("empty"), manifest("degraded")).Build()}
		key := client.ObjectKeyFromObject(brc)
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
		if err := r.Get(context.Background(), key, brc); err != nil {
			t.Fatal(err)
		}
		return brc
	}
	unknown := func(br *aretev1alpha1.BackupRepository, reason string) *aretev1alpha1.BackupRepository {
		br.Status.ObservedInventory = &aretev1alpha1.InventoryStatus{ObjectCount: 5}
		br.Status.ClaimedLastSuccessfulBackup = mtime(t0)
		setCond(br, aretev1alpha1.ConditionMetadataValid, condUnknown(reason, "x"))
		setCond(br, aretev1alpha1.ConditionHealthy, condUnknown(reason, "x"))
		return br
	}
	moved := e2Only("moved", t0)
	moved.Spec.S3.Prefix = "tenant/data-v2"
	discardObsoleteResults(moved, t1)
	// The newest base backup of a wal-g repository waits for its last segment.
	pending := unknown(e2Only("pending", t0), aretev1alpha1.ReasonWALNotYetArchived)
	setCond(pending, aretev1alpha1.ConditionMetadataValid, condTrue(aretev1alpha1.ReasonProbeSucceeded, "x"))
	setCond(pending, aretev1alpha1.ConditionBackupComplete, condUnknown(aretev1alpha1.ReasonWALNotYetArchived, "x"))

	// The run that should have renewed the result was stopped.
	interrupted := unknown(e2Only("interrupted", t0), aretev1alpha1.ReasonValidationOverdue)
	interrupted.Status.VerifiedLastValidationAt = mtime(t1)

	// The API server does not store when that was: its CRD is older.
	unrecorded := unknown(e2Only("unrecorded", t0), aretev1alpha1.ReasonValidationOverdue)
	unrecorded.Status.VerifiedLastSuccessfulValidationAt = nil

	// The first validator at the new location never started.
	movedTried := unknown(moved.DeepCopy(), aretev1alpha1.ReasonValidatorImagePullFailed)
	movedTried.Name = "moved-tried"
	movedTried.Status.VerifiedLastValidationAt = mtime(t1)

	// A full retrieval, the first one, may have rejected the repository.
	lost := unknown(e2Only("lost", t0), aretev1alpha1.ReasonValidationResultLost)
	setCond(lost, aretev1alpha1.ConditionMetadataValid, condTrue(aretev1alpha1.ReasonProbeSucceeded, "x"))
	setCond(lost, aretev1alpha1.ConditionFullRetrievalCompleted, condUnknown(aretev1alpha1.ReasonValidationResultLost, "x"))
	lost.Status.LastFullRetrieval = &aretev1alpha1.FullRetrievalStatus{CompletedAt: *mtime(t1)}

	for name, br := range map[string]*aretev1alpha1.BackupRepository{
		"expired":     unknown(e2Only("expired", t0), aretev1alpha1.ReasonValidationOverdue),
		"unrecorded":  unrecorded,
		"moved tried": movedTried,
		"interrupted": interrupted,
		"not started": unknown(e2Only("blocked", t0), aretev1alpha1.ReasonValidationJobRefused),
		"moved":       unknown(moved, aretev1alpha1.ReasonLocationChanged),
		"pending":     pending,
		"result lost": lost,
	} {
		t.Run(name+", no decision yet", func(t *testing.T) {
			brc := decide(t, br.DeepCopy(), "")
			if brc.Status.Decided != "" {
				t.Fatalf("decided %q", brc.Status.Decided)
			}
			c := apimeta.FindStatusCondition(brc.Status.Conditions, aretev1alpha1.BRConditionalDecided)
			wantCond(t, c, metav1.ConditionFalse, aretev1alpha1.BRConditionalReasonRepositoryUnproven)
		})
		t.Run(name+", decided before", func(t *testing.T) {
			if brc := decide(t, br.DeepCopy(), "whenHealthy"); brc.Status.Decided != "whenHealthy" {
				t.Fatalf("decided %q", brc.Status.Decided)
			}
		})
	}

	t.Run("never validated: as before", func(t *testing.T) {
		br := unknown(e2Only("fresh", t0), aretev1alpha1.ReasonLayerTwoNotYetAvailable)
		br.Status.VerifiedLastValidationAt, br.Status.VerifiedLastSuccessfulValidationAt = nil, nil
		if brc := decide(t, br, ""); brc.Status.Decided != "whenDegraded" {
			t.Fatalf("decided %q", brc.Status.Decided)
		}
	})
}
