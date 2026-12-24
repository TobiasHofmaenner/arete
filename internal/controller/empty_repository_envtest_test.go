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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
	aretemetrics "github.com/TobiasHofmaenner/arete/internal/metrics"
)

// These specs cover what depends on a real API server: its timestamps and
// generations, and a status patch that hits an object of the same name.
var _ = Describe("The first decision against an API server", Ordered, func() {
	const (
		namespace = "first-decision"
		restored  = "restored"
	)
	var (
		s3           *fakeS3
		repositories *BackupRepositoryReconciler
		conditionals *BackupRepositoryConditionalReconciler
	)
	key := client.ObjectKey{Name: "first-decision"}
	meta := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Name: name, Namespace: namespace} }

	createRepository := func(prefix string) *aretev1alpha1.BackupRepository {
		GinkgoHelper()
		br := &aretev1alpha1.BackupRepository{ObjectMeta: metav1.ObjectMeta{Name: key.Name}}
		br.Spec = s3.spec(prefix, aretev1alpha1.BackupFormatRestic)
		br.Spec.S3.CredentialsSecret = aretev1alpha1.SecretReference{Name: "creds", Namespace: namespace}
		br.Spec.ProbeInterval = metav1.Duration{Duration: time.Minute}
		br.Spec.MetadataValidationInterval = metav1.Duration{Duration: 6 * time.Hour}
		br.Spec.MaxBackupLag = metav1.Duration{Duration: 25 * time.Hour}
		Expect(k8sClient.Create(ctx, br)).To(Succeed())
		return br
	}
	probe := func() *aretev1alpha1.BackupRepository {
		GinkgoHelper()
		_, err := repositories.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		br := &aretev1alpha1.BackupRepository{}
		Expect(k8sClient.Get(ctx, key, br)).To(Succeed())
		return br
	}
	declare := func(name string) {
		GinkgoHelper()
		brc := &aretev1alpha1.BackupRepositoryConditional{ObjectMeta: meta(name)}
		brc.Spec.RepositoryRef.Name = key.Name
		brc.Spec.WhenEmpty = &aretev1alpha1.VariantSpec{ManifestRef: aretev1alpha1.ManifestRef{
			ConfigMap: &aretev1alpha1.KeyedConfigMapReference{Name: "manifest", Key: name}}}
		Expect(k8sClient.Create(ctx, brc)).To(Succeed())
	}
	decide := func(name string) (*aretev1alpha1.BackupRepositoryConditional, *metav1.Condition) {
		GinkgoHelper()
		brc := &aretev1alpha1.BackupRepositoryConditional{ObjectMeta: meta(name)}
		_, err := conditionals.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(brc)})
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(brc), brc)).To(Succeed())
		return brc, apimeta.FindStatusCondition(brc.Status.Conditions, aretev1alpha1.BRConditionalDecided)
	}
	child := func(name string) error {
		return k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "child-of-" + name}, &corev1.ConfigMap{})
	}

	BeforeAll(func() {
		s3 = newFakeS3TLS(GinkgoTB())
		s3.put("tenant/with-backups/snapshots/aaa", "x", time.Now().Add(-time.Hour))

		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}})).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.Secret{ObjectMeta: meta("creds"), StringData: map[string]string{
			"AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s", "RESTIC_PASSWORD": "p",
		}})).To(Succeed())
		manifest := func(name string) string {
			return "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: child-of-" + name + "\n"
		}
		Expect(k8sClient.Create(ctx, &corev1.ConfigMap{ObjectMeta: meta("manifest"), Data: map[string]string{
			"new": manifest("new"), restored: manifest(restored),
		}})).To(Succeed())

		// Without validator images no Job is started, which nobody would finish.
		repositories = &BackupRepositoryReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		conditionals = &BackupRepositoryConditionalReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
	})
	AfterAll(func() {
		br := &aretev1alpha1.BackupRepository{ObjectMeta: metav1.ObjectMeta{Name: key.Name}}
		Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, br))).To(Succeed())
		aretemetrics.DeleteRepository(key.Name)
	})

	It("starts a new repository after the first probe", func() {
		createRepository("tenant/new")
		declare("new")
		probe()
		brc, cond := decide("new")
		Expect(brc.Status.Decided).To(Equal("whenEmpty"), cond.Message)
		Expect(child("new")).To(Succeed())
	})

	It("does not take over the state of a deleted repository with the same name", func() {
		By("replacing the empty repository with one that holds backups")
		declare(restored)
		old := probe()
		Expect(k8sClient.Delete(ctx, old.DeepCopy())).To(Succeed())
		again := createRepository("tenant/with-backups")

		By("finishing a probe that began before that")
		started := old.DeepCopy()
		started.Status = aretev1alpha1.BackupRepositoryStatus{}
		Expect(k8sClient.Status().Patch(ctx, old, client.MergeFrom(started))).To(Succeed())
		Expect(k8sClient.Get(ctx, key, again)).To(Succeed())
		Expect(deriveBRState(again)).To(Equal(brStateEmpty))
		Expect(again.Status.ObservedGeneration).To(Equal(again.Generation))

		_, cond := decide(restored)
		Expect(cond.Reason).To(Equal(aretev1alpha1.BRConditionalReasonRepositoryUnproven), cond.Message)
		Expect(apierrors.IsNotFound(child(restored))).To(BeTrue())

		By("remembering the backup once it was read")
		br := probe()
		brc, _ := decide(restored)
		Expect(brc.Status.ObservedBackupLocation).To(Equal(repositoryLocation(br.Spec)))
		Expect(apierrors.IsNotFound(child(restored))).To(BeTrue())
	})
})
