//go:build e2e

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

// Package validators runs arete's controllers against the real restic, the
// real wal-g and a real S3 server, without a cluster: a fake API server holds
// the objects, and the test runs the validation Jobs as local processes, with
// the command and the environment that arete gave them. It shows whether arete
// tells a good repository from a damaged one, and whether a new version of a
// validator still behaves as arete expects.
//
// It needs restic, wal-g and versitygw in PATH, and the programs of a
// PostgreSQL server. The end-to-end test in test/e2e repeats the most important
// cases in a cluster, with the container images.
package validators

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
	"github.com/TobiasHofmaenner/arete/internal/controller"
	"github.com/TobiasHofmaenner/arete/test/utils"
)

const (
	bucket    = "backups"
	accessKey = "test-access"
	secretKey = "test-secret-key"
	namespace = "tenant"
)

// store is the S3 server all tests share. It keeps the objects as files.
var store struct{ dir, endpoint string }

func TestMain(m *testing.M) {
	code, err := withStore(m.Run)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		code = 1
	}
	os.Exit(code)
}

func withStore(run func() int) (int, error) {
	dir, err := os.MkdirTemp("", "arete-store-")
	if err != nil {
		return 0, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	store.dir = filepath.Join(dir, "objects")
	// PostgreSQL may run as another user, which has to read the certificate.
	if err := errors.Join(os.Chmod(dir, 0o755), os.MkdirAll(filepath.Join(store.dir, bucket), 0o755)); err != nil {
		return 0, err
	}
	cert, key, err := utils.WriteCertificate(dir, "127.0.0.1")
	if err != nil {
		return 0, err
	}
	// Go programs, this one included, then trust the certificate.
	if err := os.Setenv("SSL_CERT_FILE", cert); err != nil {
		return 0, err
	}

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	address := l.Addr().String()
	if err := l.Close(); err != nil {
		return 0, err
	}
	server := exec.Command("versitygw", "--port", address, "--cert", cert, "--key", key, "--quiet", "posix", store.dir)
	server.Env = append(os.Environ(), "ROOT_ACCESS_KEY="+accessKey, "ROOT_SECRET_KEY="+secretKey)
	server.Stderr = os.Stderr
	if err := server.Start(); err != nil {
		return 0, err
	}
	defer func() { _ = server.Process.Kill(); _ = server.Wait() }()
	store.endpoint = "https://" + address
	for range 100 {
		if c, err := net.Dial("tcp", address); err == nil {
			_ = c.Close()
			return run(), nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return 0, errors.New("the S3 server does not listen")
}

// harness is one repository and everything arete needs to guard it.
type harness struct {
	t          *testing.T
	client     client.Client
	br         *controller.BackupRepositoryReconciler
	brc        *controller.BackupRepositoryConditionalReconciler
	name       string
	format     aretev1alpha1.BackupFormat
	repository string            // the directory the store keeps it in
	secret     map[string]string // the credentials Secret
	logs       map[string]string // output per pod
	faults     []string          // every condition that was False at any time
}

// start declares a repository that holds nothing yet.
func start(t *testing.T, format aretev1alpha1.BackupFormat) *harness {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), aretev1alpha1.AddToScheme(scheme)); err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, format: format, name: strings.ToLower(strings.ReplaceAll(t.Name(), "_", "-")),
		secret: map[string]string{"AWS_ACCESS_KEY_ID": accessKey, "AWS_SECRET_ACCESS_KEY": secretKey},
		logs:   map[string]string{}}
	if format == restic {
		h.secret["RESTIC_PASSWORD"] = "test-password"
	}
	h.repository = filepath.Join(store.dir, bucket, h.name)

	repository := &aretev1alpha1.BackupRepository{ObjectMeta: metav1.ObjectMeta{Name: h.name, UID: "1"}}
	repository.Spec = aretev1alpha1.BackupRepositorySpec{
		Format: format,
		S3: aretev1alpha1.S3Source{
			Endpoint: store.endpoint, Region: "us-east-1", Bucket: bucket, Prefix: h.name,
			CredentialsSecret: aretev1alpha1.SecretReference{Name: "credentials", Namespace: namespace},
		},
		ProbeInterval:              metav1.Duration{Duration: time.Minute},
		MetadataValidationInterval: metav1.Duration{Duration: time.Hour},
		SampledRetrievalInterval:   &metav1.Duration{Duration: 6 * time.Hour},
		SampledRetrievalObjects:    new(int32(20)),
		FullRetrievalStorageClass:  new("standard"),
		FullRetrievalPVCSize:       new(resource.MustParse("1Gi")),
		MaxBackupLag:               metav1.Duration{Duration: time.Hour},
	}
	h.client = fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&aretev1alpha1.BackupRepository{}, &aretev1alpha1.BackupRepositoryConditional{}).
		WithIndex(&corev1.Event{}, "involvedObject.uid", func(client.Object) []string { return nil }).
		WithObjects(repository, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "credentials", Namespace: namespace}}).
		Build()
	h.br = &controller.BackupRepositoryReconciler{
		Client: h.client, Scheme: scheme,
		// The images have the validator as their entrypoint.
		ValidatorImages: controller.ValidatorImages{Restic: "restic", Walg: "wal-g"},
		PodLogs: func(_ context.Context, _, pod string, lines int64) (io.ReadCloser, error) {
			all := strings.Split(strings.TrimSuffix(h.logs[pod], "\n"), "\n")
			tail := all[max(0, len(all)-int(lines)):]
			return io.NopCloser(strings.NewReader(strings.Join(tail, "\n"))), nil
		},
	}
	h.brc = &controller.BackupRepositoryConditionalReconciler{Client: h.client, Scheme: scheme}
	return h
}

// extraEnv passes more variables to the validators.
func (h *harness) extraEnv(env map[string]string) {
	h.t.Helper()
	br := &aretev1alpha1.BackupRepository{}
	if err := h.client.Get(h.t.Context(), client.ObjectKey{Name: h.name}, br); err != nil {
		h.t.Fatal(err)
	}
	br.Spec.S3.ExtraEnv = env
	if err := h.client.Update(h.t.Context(), br); err != nil {
		h.t.Fatal(err)
	}
}

// declareAgain deletes the BackupRepository and creates it again.
func (h *harness) declareAgain() {
	h.t.Helper()
	br := &aretev1alpha1.BackupRepository{}
	if err := h.client.Get(h.t.Context(), client.ObjectKey{Name: h.name}, br); err != nil {
		h.t.Fatal(err)
	}
	again := &aretev1alpha1.BackupRepository{ObjectMeta: metav1.ObjectMeta{Name: br.Name, UID: "3"}, Spec: br.Spec}
	if err := errors.Join(h.client.Delete(h.t.Context(), br), h.client.Create(h.t.Context(), again)); err != nil {
		h.t.Fatal(err)
	}
}

// produce makes backups with the tool that writes the repository.
func (h *harness) produce() {
	h.t.Helper()
	dir := h.t.TempDir()
	script, env := utils.ResticProducer, []string{
		"RESTIC_REPOSITORY=s3:" + store.endpoint + "/" + bucket + "/" + h.name,
		"RESTIC_PASSWORD=" + h.secret["RESTIC_PASSWORD"], "RESTIC_CACHE_DIR=" + dir + "/cache",
	}
	if h.format == walg {
		script, env = utils.WalgProducer, []string{
			"WALG_S3_PREFIX=s3://" + bucket + "/" + h.name, "AWS_ENDPOINT=" + store.endpoint,
			"AWS_REGION=us-east-1", "AWS_S3_FORCE_PATH_STYLE=true", "HOME=" + dir, "PATH=" + postgresPath(h.t),
		}
	}
	cmd := exec.Command("sh", "-c", script)
	cmd.Dir = dir
	cmd.Env = append(append(os.Environ(), "AWS_ACCESS_KEY_ID="+accessKey, "AWS_SECRET_ACCESS_KEY="+secretKey), env...)
	if h.format == walg && os.Geteuid() == 0 { // PostgreSQL refuses to run as root
		const nobody = 65534
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: nobody, Gid: nobody}}
		if err := errors.Join(os.Chmod(filepath.Dir(dir), 0o755), os.Chown(dir, nobody, nobody)); err != nil {
			h.t.Fatal(err)
		}
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		h.t.Fatalf("producer: %v\n%s", err, out)
	}
}

// postgresPath returns PATH with the programs of the newest installed
// PostgreSQL server. Debian does not put them there.
func postgresPath(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("initdb"); err == nil {
		return os.Getenv("PATH")
	}
	found, _ := filepath.Glob("/usr/lib/postgresql/*/bin/initdb")
	if len(found) == 0 {
		t.Fatal("this test needs the programs of a PostgreSQL server")
	}
	return filepath.Dir(found[len(found)-1]) + ":" + os.Getenv("PATH")
}

// lock keeps a lock on a restic repository, as a running backup does, until
// the returned function is called.
func (h *harness) lock() (unlock func()) {
	h.t.Helper()
	cmd := exec.Command("restic", "backup", "--stdin")
	cmd.Env = append(os.Environ(), "AWS_ACCESS_KEY_ID="+accessKey, "AWS_SECRET_ACCESS_KEY="+secretKey,
		"RESTIC_REPOSITORY=s3:"+store.endpoint+"/"+bucket+"/"+h.name,
		"RESTIC_PASSWORD="+h.secret["RESTIC_PASSWORD"], "RESTIC_CACHE_DIR="+h.t.TempDir())
	stdin, err := cmd.StdinPipe()
	if err != nil {
		h.t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		h.t.Fatal(err)
	}
	unlock = func() { _, _ = stdin.Write([]byte("released")); _ = stdin.Close(); _ = cmd.Wait() }
	h.t.Cleanup(unlock)
	for range 100 {
		if locks, _ := os.ReadDir(filepath.Join(h.repository, "locks")); len(locks) > 0 {
			return unlock
		}
		time.Sleep(100 * time.Millisecond)
	}
	h.t.Fatal("restic did not lock the repository")
	return nil
}

// validate lets arete work until no validation is due, and returns what it
// reports. The annotation asks for a run now.
func (h *harness) validate(annotation string) *aretev1alpha1.BackupRepository {
	h.t.Helper()
	ctx := h.t.Context()
	key := client.ObjectKey{Name: h.name}
	secret, br := &corev1.Secret{}, &aretev1alpha1.BackupRepository{}
	if err := errors.Join(h.client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "credentials"}, secret),
		h.client.Get(ctx, key, br)); err != nil {
		h.t.Fatal(err)
	}
	secret.Data = map[string][]byte{}
	for name, value := range h.secret {
		secret.Data[name] = []byte(value)
	}
	if annotation != "" {
		nextSecond() // or an earlier run would count for the annotation
		br.Annotations = map[string]string{annotation: time.Now().UTC().Format(time.RFC3339)}
	}
	// Kubernetes deletes a finished Job after ten minutes. Here it goes at once,
	// because two runs of a level in the same minute have the same Job name.
	if err := errors.Join(h.client.Update(ctx, secret), h.client.Update(ctx, br),
		h.client.DeleteAllOf(ctx, &batchv1.Job{}, client.InNamespace(namespace)),
		h.client.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(namespace))); err != nil {
		h.t.Fatal(err)
	}
	for range 10 {
		if _, err := h.br.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			h.t.Fatal(err)
		}
		if err := h.client.Get(ctx, key, br); err != nil {
			h.t.Fatal(err)
		}
		for _, c := range br.Status.Conditions {
			if c.Status == metav1.ConditionFalse {
				h.faults = append(h.faults, c.Type+": "+c.Reason+": "+c.Message)
			}
		}
		if !h.runJobs() {
			return br
		}
	}
	h.t.Fatal("arete does not stop starting validations")
	return nil
}

// nextSecond waits for the next full second, because Kubernetes stores times
// without fractions.
func nextSecond() {
	now := time.Now()
	time.Sleep(time.Until(now.Truncate(time.Second).Add(time.Second)))
}

// runJobs runs every Job that has not finished. It reports whether there was
// one.
func (h *harness) runJobs() bool {
	h.t.Helper()
	var jobs batchv1.JobList
	if err := h.client.List(h.t.Context(), &jobs, client.InNamespace(namespace)); err != nil {
		h.t.Fatal(err)
	}
	ran := false
	for i := range jobs.Items {
		if job := &jobs.Items[i]; len(job.Status.Conditions) == 0 {
			h.run(job)
			ran = true
		}
	}
	return ran
}

// run does for a Job what the kubelet and the Job controller do.
func (h *harness) run(job *batchv1.Job) {
	h.t.Helper()
	container := job.Spec.Template.Spec.Containers[0]
	// The volumes of the pod. The wait for a lock is shortened, nothing else.
	replace := strings.NewReplacer("/tmp", h.t.TempDir(), "/work", h.t.TempDir(),
		"--retry-lock 15m", "--retry-lock 2s").Replace
	argv := slices.Concat(container.Command, container.Args)
	if len(container.Command) == 0 {
		argv = append([]string{container.Image}, argv...)
	}
	for i := range argv {
		argv[i] = replace(argv[i])
	}
	cmd := exec.CommandContext(h.t.Context(), argv[0], argv[1:]...)
	cmd.Env = os.Environ()
	for _, e := range container.Env {
		if ref := e.ValueFrom; ref != nil {
			value, ok := h.secret[ref.SecretKeyRef.Key]
			if !ok && !*ref.SecretKeyRef.Optional {
				h.t.Fatalf("the Secret has no %s", ref.SecretKeyRef.Key)
			} else if !ok {
				continue
			}
			e.Value = value
		}
		cmd.Env = append(cmd.Env, e.Name+"="+e.Value)
	}
	out, err := cmd.CombinedOutput()
	if exit := (*exec.ExitError)(nil); err != nil && !errors.As(err, &exit) {
		h.t.Fatal(err)
	}
	h.logs[job.Name] = string(out)
	h.t.Logf("%s ended with exit code %d:\n%s", job.Name, cmd.ProcessState.ExitCode(), out)

	nextSecond()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: job.Name, Namespace: namespace, Labels: map[string]string{"job-name": job.Name},
	}}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: container.Name, State: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{ExitCode: int32(cmd.ProcessState.ExitCode())},
	}}}
	now := metav1.Now()
	finished := batchv1.JobCondition{Type: batchv1.JobComplete, Status: corev1.ConditionTrue, LastTransitionTime: now}
	if cmd.ProcessState.Success() {
		job.Status.CompletionTime = &now
	} else {
		finished.Type, finished.Reason = batchv1.JobFailed, batchv1.JobReasonBackoffLimitExceeded
	}
	job.Status.Conditions = []batchv1.JobCondition{finished}
	if err := errors.Join(h.client.Create(h.t.Context(), pod), h.client.Status().Update(h.t.Context(), job)); err != nil {
		h.t.Fatal(err)
	}
}

// want checks a condition. An empty reason matches any.
func (h *harness) want(
	br *aretev1alpha1.BackupRepository, condition string, status metav1.ConditionStatus, reason string,
) {
	h.t.Helper()
	c := apimeta.FindStatusCondition(br.Status.Conditions, condition)
	if c == nil {
		h.t.Errorf("there is no condition %s", condition)
		return
	}
	h.t.Logf("%s=%s (%s): %s", c.Type, c.Status, c.Reason, c.Message)
	if c.Status != status || reason != "" && c.Reason != reason {
		h.t.Errorf("%s is %s (%s), want %s (%s): %s", c.Type, c.Status, c.Reason, status, reason, c.Message)
	}
}

// wantDecision checks what a BackupRepositoryConditional has applied and
// returns its condition Decided. The first call creates it.
func (h *harness) wantDecision(name, slot string) *metav1.Condition {
	h.t.Helper()
	ctx := h.t.Context()
	key := client.ObjectKey{Namespace: namespace, Name: name}
	brc := &aretev1alpha1.BackupRepositoryConditional{}
	if err := h.client.Get(ctx, key, brc); client.IgnoreNotFound(err) != nil {
		h.t.Fatal(err)
	} else if err != nil {
		variant := func(slot string) *aretev1alpha1.VariantSpec {
			v := &aretev1alpha1.VariantSpec{}
			v.ManifestRef.ConfigMap = &aretev1alpha1.KeyedConfigMapReference{Name: name + "-manifests", Key: slot}
			return v
		}
		manifests := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name + "-manifests", Namespace: namespace},
			Data: map[string]string{}}
		for _, slot := range []string{"whenHealthy", "whenEmpty"} {
			manifests.Data[slot] = fmt.Sprintf(
				`{"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "%s-child"}, "data": {"from": "%s"}}`, name, slot)
		}
		brc.Name, brc.Namespace, brc.UID = name, namespace, "2"
		brc.Spec.RepositoryRef.Name = h.name
		brc.Spec.WhenHealthy, brc.Spec.WhenEmpty = variant("whenHealthy"), variant("whenEmpty")
		if err := errors.Join(h.client.Create(ctx, manifests), h.client.Create(ctx, brc)); err != nil {
			h.t.Fatal(err)
		}
	}
	if _, err := h.brc.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		h.t.Fatal(err)
	}
	child := &corev1.ConfigMap{}
	if err := h.client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name + "-child"}, child); err != nil {
		h.t.Errorf("nothing was applied: %v", err)
	}
	if err := h.client.Get(ctx, key, brc); err != nil {
		h.t.Fatal(err)
	}
	if child.Data["from"] != slot {
		h.t.Errorf("%s applied %q, want %q: %+v", name, child.Data["from"], slot, brc.Status.Conditions)
	}
	return apimeta.FindStatusCondition(brc.Status.Conditions, aretev1alpha1.BRConditionalDecided)
}
