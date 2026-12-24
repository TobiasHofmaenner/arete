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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
	aretemetrics "github.com/TobiasHofmaenner/arete/internal/metrics"
)

// These specs cover what depends on a real API server: quota admission, the
// merge patch that has to remove status fields, the field selector on Events
// and the events API.
var _ = Describe("Validation status against an API server", Ordered, func() {
	const namespace = "validation-status"
	var (
		r  *BackupRepositoryReconciler
		br *aretev1alpha1.BackupRepository
	)
	key := client.ObjectKey{Name: "validation-status"}

	reconcile := func() *aretev1alpha1.BackupRepository {
		GinkgoHelper()
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		got := &aretev1alpha1.BackupRepository{}
		Expect(k8sClient.Get(ctx, key, got)).To(Succeed())
		return got
	}
	expectCondition := func(got *aretev1alpha1.BackupRepository, condType string, status metav1.ConditionStatus, reason string) {
		GinkgoHelper()
		c := apimeta.FindStatusCondition(got.Status.Conditions, condType)
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(status), c.Message)
		Expect(c.Reason).To(Equal(reason), c.Message)
	}

	BeforeAll(func() {
		s3 := newFakeS3TLS(GinkgoTB())
		for _, prefix := range []string{"tenant/data", "tenant/data-v2"} {
			s3.put(prefix+"/config", "x", time.Now().Add(-time.Hour))
			s3.put(prefix+"/snapshots/aaa", "x", time.Now().Add(-time.Hour))
		}

		ns := &corev1.Namespace{}
		ns.Name = namespace
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		creds := &corev1.Secret{StringData: map[string]string{
			"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test-secret-key", "RESTIC_PASSWORD": "restic-password",
		}}
		creds.Name, creds.Namespace = "creds", namespace
		Expect(k8sClient.Create(ctx, creds)).To(Succeed())

		// No Job may be created. The quota controller does not run here, so
		// the test fills in the status that admission reads.
		quota := &corev1.ResourceQuota{Spec: corev1.ResourceQuotaSpec{
			Hard: corev1.ResourceList{"count/jobs.batch": resource.MustParse("0")},
		}}
		quota.Name, quota.Namespace = "no-jobs", namespace
		Expect(k8sClient.Create(ctx, quota)).To(Succeed())
		quota.Status = corev1.ResourceQuotaStatus{
			Hard: quota.Spec.Hard, Used: corev1.ResourceList{"count/jobs.batch": resource.MustParse("0")},
		}
		Expect(k8sClient.Status().Update(ctx, quota)).To(Succeed())

		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme: k8sClient.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"},
		})
		Expect(err).NotTo(HaveOccurred())
		r = &BackupRepositoryReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			ValidatorImages: ValidatorImages{Restic: "restic:test", Walg: "walg:test"},
			APIReader:       mgr.GetAPIReader(),
			Recorder:        mgr.GetEventRecorder("arete"),
		}

		// Validated two hours ago; the next run is not due for four hours.
		br = provenAt(time.Now().Add(-2 * time.Hour))
		br.Generation = 0
		br.Name = key.Name
		br.Spec.S3.Endpoint, br.Spec.S3.Bucket, br.Spec.S3.Prefix = s3.srv.URL, fakeS3Bucket, "tenant/data"
		br.Spec.S3.CredentialsSecret = aretev1alpha1.SecretReference{Name: "creds", Namespace: namespace}
		status := br.Status.DeepCopy()
		Expect(k8sClient.Create(ctx, br)).To(Succeed())
		br.Status = *status
		br.Status.ObservedGeneration = br.Generation
		br.Status.ObservedLocation = repositoryLocation(br.Spec)
		for i := range br.Status.Conditions {
			br.Status.Conditions[i].LastTransitionTime = metav1.Now()
		}
		Expect(k8sClient.Status().Update(ctx, br)).To(Succeed())
	})
	AfterAll(func() {
		Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, br))).To(Succeed())
		aretemetrics.DeleteRepository(key.Name)
	})

	It("is healthy while the last result is current", func() {
		got := reconcile()
		expectCondition(got, aretev1alpha1.ConditionHealthy, metav1.ConditionTrue, aretev1alpha1.ReasonProbeSucceeded)
	})

	It("removes every result of the old location, and says which quota stops the new validation", func() {
		got := &aretev1alpha1.BackupRepository{}
		Expect(k8sClient.Get(ctx, key, got)).To(Succeed())
		got.Spec.S3.Prefix = "tenant/data-v2"
		Expect(k8sClient.Update(ctx, got)).To(Succeed())

		got = reconcile()
		st := got.Status
		Expect(st.VerifiedLastValidationAt).To(BeNil())
		Expect(st.VerifiedLastSuccessfulValidationAt).To(BeNil())
		Expect(st.VerifiedLastSampledRetrievalAt).To(BeNil())
		Expect(st.VerifiedLastSuccessfulSampledRetrievalAt).To(BeNil())
		Expect(st.LastFullRetrieval).To(BeNil())
		Expect(st.VerifiedLastSuccessfulFullRetrievalAt).To(BeNil())
		Expect(st.ObservedLocation).To(Equal(repositoryLocation(got.Spec)))
		Expect(st.LocationChangedAt).NotTo(BeNil())

		expectCondition(got, aretev1alpha1.ConditionMetadataValid, metav1.ConditionUnknown, aretev1alpha1.ReasonValidationJobRefused)
		expectCondition(got, aretev1alpha1.ConditionHealthy, metav1.ConditionUnknown, aretev1alpha1.ReasonValidationJobRefused)
		c := apimeta.FindStatusCondition(st.Conditions, aretev1alpha1.ConditionMetadataValid)
		Expect(c.Message).To(ContainSubstring("exceeded quota: no-jobs"))
	})

	It("reports both changes once as Events", func() {
		reconcile()
		reconcile()
		seen := func() []string {
			var list eventsv1.EventList
			Expect(k8sClient.List(ctx, &list, client.InNamespace(metav1.NamespaceDefault))).To(Succeed())
			var found []string
			for _, e := range list.Items {
				if e.Regarding.Kind == "BackupRepository" && e.Regarding.Name == key.Name {
					Expect(e.Series).To(BeNil(), "%s was repeated", e.Reason)
					found = append(found, e.Reason+" "+e.Action)
				}
			}
			return found
		}
		want := ConsistOf(
			"LocationChanged DropResults",
			"HealthUnknown Assess",
			// E3 is refused as well, and its event must not vanish behind E2's.
			"ValidationWithoutResult ValidateE2",
			"ValidationWithoutResult ValidateE3",
		)
		Eventually(seen, 10*time.Second, 100*time.Millisecond).Should(want)
		Consistently(seen, time.Second, 200*time.Millisecond).Should(want)
	})

	It("finds the warning about one object among the Events of its namespace", func() {
		for name, uid := range map[string]types.UID{"wanted": "uid-1", "other": "uid-2"} {
			e := warningEvent(uid, "FailedMount", name+" volume is missing", time.Now())
			e.Name, e.Namespace = name, namespace
			e.InvolvedObject.Namespace = namespace
			Expect(k8sClient.Create(ctx, e)).To(Succeed())
		}
		reason, message := r.latestWarning(ctx, namespace, "uid-1")
		Expect(reason).To(Equal("FailedMount"))
		Expect(message).To(Equal("wanted volume is missing"))
	})
})
