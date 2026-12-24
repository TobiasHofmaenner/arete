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
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/yaml"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

const (
	generatedRole      = "../../config/rbac/role.yaml"
	leaderElectionRole = "../../config/rbac/leader_election_role.yaml"
	chartRole          = "../../dist/chart/templates/rbac/role.yaml"
)

// TestChartRole_MatchesGeneratedRole: the chart's role is a copy, because
// controller-gen cannot write Helm templates. Without this check a permission
// added in the code would be missing in every Helm installation.
func TestChartRole_MatchesGeneratedRole(t *testing.T) {
	read := func(path string) string {
		b, err := os.ReadFile(filepath.FromSlash(path))
		if err != nil {
			t.Fatal(err)
		}
		_, rules, found := strings.Cut(string(b), "\nrules:\n")
		if !found {
			t.Fatalf("%s has no rules", path)
		}
		return rules
	}
	want := read(generatedRole)
	got, _, _ := strings.Cut(read(chartRole), "{{- /*")
	if got != want {
		t.Errorf("the rules in %s differ from %s; copy them over.\nchart:\n%s\ngenerated:\n%s",
			chartRole, generatedRole, got, want)
	}
}

func rulesOf(path string) []rbacv1.PolicyRule {
	GinkgoHelper()
	b, err := os.ReadFile(filepath.FromSlash(path))
	Expect(err).NotTo(HaveOccurred())
	var role rbacv1.ClusterRole
	Expect(yaml.Unmarshal(b, &role)).To(Succeed())
	Expect(role.Rules).NotTo(BeEmpty())
	return role.Rules
}

// apiRecorder notes which permissions the requests passing through it need,
// and which requests the API server refused.
type apiRecorder struct {
	mu        sync.Mutex
	used      map[string]bool // "verb resource.group"
	forbidden []string
}

func (a *apiRecorder) record(next http.RoundTripper, req *http.Request) (*http.Response, error) {
	resp, err := next.RoundTrip(req)
	a.mu.Lock()
	defer a.mu.Unlock()
	if p := permissionFor(req); p != "" {
		a.used[p] = true
	}
	if err == nil && resp.StatusCode == http.StatusForbidden {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		resp.Body = io.NopCloser(bytes.NewReader(body))
		a.forbidden = append(a.forbidden, req.Method+" "+req.URL.Path+": "+string(body))
	}
	return resp, err
}

func (a *apiRecorder) snapshot() (used map[string]bool, forbidden []string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	used = map[string]bool{}
	for p := range a.used {
		used[p] = true
	}
	return used, slices.Clone(a.forbidden)
}

// permissionFor returns the permission a request needs, or "" for a request
// that is not about a resource (discovery).
func permissionFor(req *http.Request) string {
	seg := strings.Split(strings.Trim(req.URL.Path, "/"), "/")
	group := ""
	switch {
	case len(seg) > 2 && seg[0] == "api":
		seg = seg[2:]
	case len(seg) > 3 && seg[0] == "apis":
		group, seg = seg[1], seg[3:]
	default:
		return ""
	}
	if seg[0] == "namespaces" && len(seg) > 2 {
		seg = seg[2:]
	}
	target := seg[0]
	if len(seg) > 2 {
		target += "/" + seg[2]
	}
	verb := map[string]string{
		http.MethodPost: "create", http.MethodPut: "update", http.MethodPatch: "patch", http.MethodDelete: "delete",
	}[req.Method]
	if req.Method == http.MethodGet {
		switch {
		case req.URL.Query().Get("watch") == "true":
			verb = "watch"
		case len(seg) == 1:
			verb = "list"
		default:
			verb = "get"
		}
	}
	return permission(verb, group, target)
}

func permission(verb, group, target string) string {
	return fmt.Sprintf("%s %s.%s", verb, target, group)
}

var _ = Describe("The manager under its generated role", func() {
	const (
		user      = "arete-manager"
		namespace = "rbac-tenant"
	)

	It("can do everything it needs and holds nothing it does not use", func() {
		ctx, stop := context.WithCancel(context.Background())
		defer stop()

		By("granting a user the generated role, the leader election role and a target for conditional manifests")
		must := func(o client.Object) {
			GinkgoHelper()
			Expect(k8sClient.Create(ctx, o)).To(Succeed())
		}
		subjects := []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: user}}
		bind := func(name string, rules []rbacv1.PolicyRule) {
			GinkgoHelper()
			must(&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: rules})
			must(&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name}, Subjects: subjects,
				RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: name}})
		}
		managerRules := rulesOf(generatedRole)
		bind("arete-manager", managerRules)
		// What the chart adds per entry of childResourceTargets.
		bind("arete-child-target", []rbacv1.PolicyRule{{
			APIGroups: []string{""}, Resources: []string{"services"}, Verbs: []string{"create", "patch"}}})
		leaderRules := rulesOf(leaderElectionRole)
		must(&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "arete-leader", Namespace: "default"}, Rules: leaderRules})
		must(&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "arete-leader", Namespace: "default"},
			Subjects: subjects, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "arete-leader"}})

		By("serving two repositories, one of them empty, over TLS")
		s3 := newFakeS3TLS(GinkgoTB())
		s3.put("full/snapshots/abc", "x", time.Now().Add(-time.Hour))

		must(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}})
		creds := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "creds", Namespace: namespace,
				Annotations: map[string]string{corev1.LastAppliedConfigAnnotation: `{"stringData":{"key":"plain text"}}`}},
			StringData: map[string]string{"AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s"},
		}
		must(creds)
		repository := func(name string) *aretev1alpha1.BackupRepository {
			br := &aretev1alpha1.BackupRepository{ObjectMeta: metav1.ObjectMeta{Name: "rbac-" + name}}
			br.Spec = s3.spec(name, aretev1alpha1.BackupFormatRestic)
			br.Spec.S3.CredentialsSecret = aretev1alpha1.SecretReference{Name: creds.Name, Namespace: namespace}
			// The longest interval: what happens within the test is caused by
			// events, not by the periodic probe.
			br.Spec.ProbeInterval = metav1.Duration{Duration: time.Hour}
			br.Spec.MetadataValidationInterval = metav1.Duration{Duration: 6 * time.Hour}
			br.Spec.SampledRetrievalInterval = &metav1.Duration{Duration: 6 * time.Hour}
			br.Spec.SampledRetrievalObjects = new(int32(10))
			br.Spec.FullRetrievalStorageClass = new("fast")
			br.Spec.FullRetrievalPVCSize = new(resource.MustParse("1Gi"))
			br.Spec.MaxBackupLag = metav1.Duration{Duration: 25 * time.Hour}
			return br
		}
		full, empty := repository("full"), repository("empty")
		must(full)
		must(empty)
		defer func() {
			for _, br := range []*aretev1alpha1.BackupRepository{full, empty} {
				Expect(k8sClient.Delete(context.Background(), br)).To(Succeed())
			}
		}()

		By("leaving the volume of an earlier version behind")
		legacy := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name: legacyE4ClaimName(full), Namespace: namespace,
				Labels: map[string]string{labelOwnerName: full.Name, labelLevel: labelLevelE4},
				OwnerReferences: []metav1.OwnerReference{
					*metav1.NewControllerRef(full, aretev1alpha1.GroupVersion.WithKind("BackupRepository"))},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
			},
		}
		must(legacy)

		By("declaring one conditional per repository, one manifest in a Secret and one in a ConfigMap")
		service := func(name string) string {
			return "apiVersion: v1\nkind: Service\nmetadata:\n  name: " + name + "\nspec:\n  ports:\n  - port: 80\n"
		}
		must(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "manifest", Namespace: namespace},
			StringData: map[string]string{"m.yaml": service("restored")}})
		must(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "manifest", Namespace: namespace},
			Data: map[string]string{"m.yaml": service("initialised")}})
		for _, br := range []*aretev1alpha1.BackupRepository{full, empty} {
			brc := &aretev1alpha1.BackupRepositoryConditional{
				ObjectMeta: metav1.ObjectMeta{Name: br.Name, Namespace: namespace}}
			brc.Spec.RepositoryRef.Name = br.Name
			brc.Spec.WhenHealthy = &aretev1alpha1.VariantSpec{ManifestRef: aretev1alpha1.ManifestRef{
				Secret: &aretev1alpha1.KeyedSecretReference{Name: "manifest", Key: "m.yaml"}}}
			brc.Spec.WhenEmpty = &aretev1alpha1.VariantSpec{ManifestRef: aretev1alpha1.ManifestRef{
				ConfigMap: &aretev1alpha1.KeyedConfigMapReference{Name: "manifest", Key: "m.yaml"}}}
			must(brc)
		}

		By("starting the manager as that user, with one validation slot")
		authenticated, err := testEnv.AddUser(envtest.User{Name: user}, nil)
		Expect(err).NotTo(HaveOccurred())
		recorder := &apiRecorder{used: map[string]bool{}}
		userCfg := authenticated.Config()
		userCfg.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return &recordingTransport{recorder: recorder, next: rt}
		})
		mgr, err := ctrl.NewManager(userCfg, ctrl.Options{
			Scheme:                  scheme.Scheme,
			Cache:                   CacheOptions(),
			Client:                  ClientOptions(),
			Metrics:                 metricsserver.Options{BindAddress: "0"},
			Controller:              config.Controller{SkipNameValidation: new(true)},
			LeaderElection:          true,
			LeaderElectionID:        "rbac-test",
			LeaderElectionNamespace: "default",
			LeaseDuration:           new(3 * time.Second),
			RenewDeadline:           new(2 * time.Second),
			RetryPeriod:             new(200 * time.Millisecond),
		})
		Expect(err).NotTo(HaveOccurred())
		clientset, err := kubernetes.NewForConfig(mgr.GetConfig())
		Expect(err).NotTo(HaveOccurred())
		repositories := &BackupRepositoryReconciler{
			Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Scheme: mgr.GetScheme(),
			Recorder:                 mgr.GetEventRecorder("arete"),
			ValidatorImages:          ValidatorImages{Restic: "restic:test"},
			MaxConcurrentValidations: 1,
			PodLogs: func(ctx context.Context, ns, name string, lines int64) (io.ReadCloser, error) {
				return clientset.CoreV1().Pods(ns).GetLogs(name, &corev1.PodLogOptions{TailLines: &lines}).Stream(ctx)
			},
		}
		Expect(repositories.SetupWithManager(mgr)).To(Succeed())
		Expect((&BackupRepositoryConditionalReconciler{
			Client: mgr.GetClient(), Scheme: mgr.GetScheme(),
		}).SetupWithManager(mgr)).To(Succeed())
		stopped := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(stopped)
			Expect(mgr.Start(ctx)).To(Succeed())
		}()
		defer func() { stop(); <-stopped }()

		conditionTrue := func(br *aretev1alpha1.BackupRepository, condType string) bool {
			var got aretev1alpha1.BackupRepository
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(br), &got)).To(Succeed())
			return apimeta.IsStatusConditionTrue(got.Status.Conditions, condType)
		}

		By("finishing each Job it starts, one at a time")
		// There is no Job controller in envtest. The probe interval is an hour,
		// so the second repository only proceeds because the queue wakes it.
		seen := map[string]bool{}
		Eventually(func(g Gomega) {
			g.Expect(finishValidationJobs(ctx, namespace, seen)).To(BeNumerically("<=", 1))
			for _, br := range []*aretev1alpha1.BackupRepository{full, empty} {
				g.Expect(conditionTrue(br, aretev1alpha1.ConditionMetadataValid)).To(BeTrue(), br.Name)
				g.Expect(conditionTrue(br, aretev1alpha1.ConditionSampledIntegrityValid)).To(BeTrue(), br.Name)
			}
		}, 30*time.Second, 100*time.Millisecond).Should(Succeed())
		Expect(seen).To(HaveLen(4))

		By("running a full retrieval on demand")
		patch := client.MergeFrom(full.DeepCopy())
		full.Annotations = map[string]string{aretev1alpha1.AnnotationForceE4: time.Now().UTC().Format(time.RFC3339Nano)}
		Expect(k8sClient.Patch(ctx, full, patch)).To(Succeed())
		Eventually(func(g Gomega) {
			_ = finishValidationJobs(ctx, namespace, seen)
			g.Expect(conditionTrue(full, aretev1alpha1.ConditionFullRetrievalCompleted)).To(BeTrue())
			g.Expect(conditionTrue(full, aretev1alpha1.ConditionHealthy)).To(BeTrue())
		}, 30*time.Second, 100*time.Millisecond).Should(Succeed())
		var after aretev1alpha1.BackupRepository
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(full), &after)).To(Succeed())
		Expect(after.Annotations).NotTo(HaveKey(aretev1alpha1.AnnotationForceE4))

		By("checking the volume of the earlier version is gone")
		var claim corev1.PersistentVolumeClaim
		err = k8sClient.Get(ctx, client.ObjectKeyFromObject(legacy), &claim)
		// The API server's storage protection may keep it in "terminating".
		Expect(apierrors.IsNotFound(err) || !claim.DeletionTimestamp.IsZero()).To(BeTrue())

		By("checking the conditionals applied the right manifest")
		for _, name := range []string{"restored", "initialised"} {
			Eventually(func() error {
				return k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &corev1.Service{})
			}, 10*time.Second, 100*time.Millisecond).Should(Succeed(), name)
		}

		By("rotating the credentials")
		// Wait until the full retrieval causes no more probes. A late one would
		// look like the reaction to the rotation.
		var before aretev1alpha1.BackupRepository
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(full), &before)).To(Succeed())
			g.Expect(time.Since(before.Status.LastProbedAt.Time)).To(BeNumerically(">", 3*time.Second))
		}, 30*time.Second, 200*time.Millisecond).Should(Succeed())
		creds.StringData = map[string]string{"AWS_ACCESS_KEY_ID": "rotated"}
		Expect(k8sClient.Update(ctx, creds)).To(Succeed())
		Eventually(func(g Gomega) {
			var got aretev1alpha1.BackupRepository
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(full), &got)).To(Succeed())
			g.Expect(got.Status.LastProbedAt.After(before.Status.LastProbedAt.Time)).To(BeTrue())
		}, 10*time.Second, 100*time.Millisecond).Should(Succeed())

		By("checking what the manager holds in memory")
		must(&batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "foreign", Namespace: namespace},
			Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever, Containers: []corev1.Container{{Name: "c", Image: "i"}}}}},
		})
		var cached batchv1.JobList
		Expect(mgr.GetCache().List(ctx, &cached)).To(Succeed())
		Expect(cached.Items).NotTo(BeEmpty())
		for _, j := range cached.Items {
			Expect(j.Labels).To(HaveKey(labelOwnerName), "Job %s is cached", j.Name)
		}
		secrets := &metav1.PartialObjectMetadataList{}
		secrets.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("SecretList"))
		Expect(mgr.GetCache().List(ctx, secrets)).To(Succeed())
		Expect(secrets.Items).NotTo(BeEmpty())
		for _, s := range secrets.Items {
			Expect(s.Annotations).To(BeEmpty(), "annotations can hold the content of Secret %s", s.Name)
		}

		By("reading events, which it does when a validator does not start for ten minutes")
		_, _ = repositories.latestWarning(ctx, namespace, "none")

		By("comparing the requests with the roles")
		unusedOnPurpose := []string{
			// Served by the cache. "list" grants the same access.
			permission("get", aretev1alpha1.GroupVersion.Group, "backuprepositories"),
			permission("get", aretev1alpha1.GroupVersion.Group, "backuprepositoryconditionals"),
			// Watches start with a streaming list ("watch"). Older API servers
			// do not offer it, and the client falls back to "list".
			permission("list", "", "configmaps"),
			permission("list", "", "secrets"),
			permission("list", aretev1alpha1.GroupVersion.Group, "backuprepositories"),
			permission("list", aretev1alpha1.GroupVersion.Group, "backuprepositoryconditionals"),
			// Checked by OwnerReferencesPermissionEnforcement, not by a request.
			permission("update", aretev1alpha1.GroupVersion.Group, "backuprepositories/finalizers"),
			permission("update", aretev1alpha1.GroupVersion.Group, "backuprepositoryconditionals/finalizers"),
			// Only when the same event repeats.
			permission("patch", "", "events"),
			permission("patch", "events.k8s.io", "events"),
		}
		Eventually(func(g Gomega) {
			used, forbidden := recorder.snapshot()
			g.Expect(forbidden).To(BeEmpty())
			unused := []string{}
			for _, rule := range append(slices.Clone(managerRules), leaderRules...) {
				for _, verb := range rule.Verbs {
					for _, res := range rule.Resources {
						p := permission(verb, rule.APIGroups[0], res)
						if !used[p] && !slices.Contains(unusedOnPurpose, p) {
							unused = append(unused, p)
						}
					}
				}
			}
			g.Expect(unused).To(BeEmpty(), "permissions nothing uses")
		}, 10*time.Second, 200*time.Millisecond).Should(Succeed())
	})
})

// recordingTransport is one wrapped connection of an apiRecorder. A client
// configuration is wrapped once per client built from it.
type recordingTransport struct {
	recorder *apiRecorder
	next     http.RoundTripper
}

func (t *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.recorder.record(t.next, req)
}

// finishValidationJobs does the Job controller's work: it adds a finished pod
// to every running validation Job in the namespace and completes it. It
// returns how many ran, and records their names in seen.
func finishValidationJobs(ctx context.Context, namespace string, seen map[string]bool) int {
	GinkgoHelper()
	var jobs batchv1.JobList
	Expect(k8sClient.List(ctx, &jobs, client.InNamespace(namespace), client.HasLabels{labelOwnerName})).To(Succeed())
	running := 0
	for i := range jobs.Items {
		job := &jobs.Items[i]
		if !jobInFlight(job) {
			continue
		}
		running++
		seen[job.Name] = true
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: job.Name + "-pod", Namespace: namespace,
				Labels: map[string]string{jobNameLabel: job.Name}},
			Spec: *job.Spec.Template.Spec.DeepCopy(),
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		now := metav1.Now()
		job.Status.StartTime, job.Status.CompletionTime, job.Status.Succeeded = &now, &now, 1
		for _, t := range []batchv1.JobConditionType{batchv1.JobSuccessCriteriaMet, batchv1.JobComplete} {
			job.Status.Conditions = append(job.Status.Conditions,
				batchv1.JobCondition{Type: t, Status: corev1.ConditionTrue, LastTransitionTime: now})
		}
		Expect(k8sClient.Status().Update(ctx, job)).To(Succeed())
	}
	return running
}
