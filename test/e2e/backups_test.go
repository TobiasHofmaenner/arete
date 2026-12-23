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

package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
	"github.com/TobiasHofmaenner/arete/test/utils"
)

// These tests answer the question arete exists for: does it tell a repository
// that can be restored from one that cannot? They install the chart, run an S3
// server in the cluster, make backups with restic and with wal-g, and then
// damage them in the store.
var _ = Describe("Backups", Ordered, func() {
	const long = 4 * time.Minute

	BeforeAll(func() {
		dir := GinkgoT().TempDir()
		_, _, err := utils.WriteCertificate(dir, storeHost)
		Expect(err).NotTo(HaveOccurred())

		By("building the validator image of wal-g")
		run("docker", "build", "--tag", imageOf("walg-built"), "validators/walg")

		By("adding the certificate of the S3 server to the images")
		// arete accepts only https:// endpoints, and neither the manager nor a
		// validation Job can be given a certificate authority of its own. So
		// this test puts one into the images. Nothing else in them changes.
		for name, base := range map[string]string{
			"manager": managerImage, "walg": imageOf("walg-built"), "restic": resticImage(),
		} {
			build := exec.Command("docker", "build", "--tag", imageOf(name), "--file", "-", dir)
			build.Stdin = strings.NewReader("FROM " + base + "\nCOPY tls.crt /etc/ssl/certs/ca-certificates.crt\n")
			_, err := utils.Run(build)
			Expect(err).NotTo(HaveOccurred())
			Expect(utils.LoadImageToKindClusterWithName(imageOf(name))).To(Succeed())
		}

		By("installing the chart")
		run("helm", "install", "arete", "dist/chart", "--namespace", chartNamespace, "--create-namespace",
			"--wait", "--timeout", "3m",
			"--set", "controllerManager.container.image.repository="+imageRepository+"manager",
			"--set", "controllerManager.container.image.tag="+imageTag,
			"--set", "validatorImages.restic.repository="+imageRepository+"restic",
			"--set", "validatorImages.restic.tag="+imageTag,
			"--set", "validatorImages.walg.repository="+imageRepository+"walg",
			"--set", "validatorImages.walg.tag="+imageTag,
			"--set-json", `backupRepositoryConditional.childResourceTargets=[{"apiGroups":[""],"resources":["configmaps"]}]`)

		By("starting the S3 server")
		// Validation Jobs run in this namespace, so it also shows that they
		// meet the strictest Pod Security Standard.
		apply(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name: backupNamespace, Labels: map[string]string{"pod-security.kubernetes.io/enforce": "restricted"},
		}})
		run("kubectl", "create", "secret", "tls", "store-tls", "--namespace", backupNamespace,
			"--cert", filepath.Join(dir, "tls.crt"), "--key", filepath.Join(dir, "tls.key"))
		apply(credentials(), storePod(), storeService())
		run("kubectl", "wait", "--namespace", backupNamespace, "--for=condition=Ready", "--timeout=3m", "pod/store")

		By("making backups with restic and wal-g")
		apply(resticProducer(), walgProducer())
		run("kubectl", "wait", "--namespace", backupNamespace, "--for=condition=Complete", "--timeout=5m",
			"job/restic-producer", "job/walg-producer")
	})

	AfterEach(func() {
		if CurrentSpecReport().Failed() {
			for _, args := range diagnostics {
				cmd := exec.Command("kubectl", args...)
				out, err := cmd.CombinedOutput()
				_, _ = fmt.Fprintf(GinkgoWriter, "\n===== kubectl %s (error: %v)\n%s", strings.Join(args, " "), err, out)
			}
		}
	})

	AfterAll(func() {
		for _, args := range [][]string{
			{"kubectl", "delete", "backuprepositories", "--all"},
			{"kubectl", "delete", "namespace", backupNamespace},
			{"helm", "uninstall", "arete", "--namespace", chartNamespace, "--wait"},
			{"kubectl", "delete", "namespace", chartNamespace},
			// The chart leaves its CRDs behind on purpose.
			{"kubectl", "delete", "crd", "backuprepositories.arete.arete.io", "backuprepositoryconditionals.arete.arete.io"},
		} {
			_, _ = utils.Run(exec.Command(args[0], args[1:]...))
		}
	})

	It("accepts sound repositories, also in a full retrieval", func() {
		for name, format := range map[string]aretev1alpha1.BackupFormat{
			"restic": aretev1alpha1.BackupFormatRestic, "walg": aretev1alpha1.BackupFormatWalg,
		} {
			br := repository(name, format)
			br.Annotations = map[string]string{aretev1alpha1.AnnotationForceE4: now()}
			apply(br)
		}
		// In the first minutes no probe or validation may have called a sound
		// repository bad, not even for a moment.
		healthy := func(g Gomega) {
			for _, name := range []string{"restic", "walg"} {
				br := getRepository(g, name)
				for _, c := range br.Status.Conditions {
					if c.Status == metav1.ConditionFalse {
						StopTrying(fmt.Sprintf("%s: %s is False: %s", name, c.Type, c.Message)).Now()
					}
				}
				expectCondition(g, br, aretev1alpha1.ConditionMetadataValid, metav1.ConditionTrue, "")
				expectCondition(g, br, aretev1alpha1.ConditionSampledIntegrityValid, metav1.ConditionTrue, "")
				expectCondition(g, br, aretev1alpha1.ConditionFullRetrievalCompleted, metav1.ConditionTrue, "")
				expectCondition(g, br, aretev1alpha1.ConditionHealthy, metav1.ConditionTrue, "")
			}
			expectCondition(g, getRepository(g, "walg"), aretev1alpha1.ConditionBackupComplete, metav1.ConditionTrue, "")
		}
		Eventually(healthy, 6*time.Minute, 2*time.Second).Should(Succeed())
	})

	It("does not report a lock as a fault", func() {
		apply(lockPod())
		Eventually(func(g Gomega) {
			g.Expect(inStore("ls /data/backups/restic/locks 2>/dev/null || true")).NotTo(BeEmpty())
		}, long, time.Second).Should(Succeed())

		request := annotate("restic", aretev1alpha1.AnnotationForceRevalidate)
		By("waiting until a validator waits for the lock")
		Eventually(func(g Gomega) {
			logs, err := utils.Run(exec.Command("kubectl", "logs", "--namespace", backupNamespace, "--tail=-1",
				"--selector", "arete.arete.io/backup-repository=restic,arete.arete.io/level=e2"))
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(logs).To(ContainSubstring("repo already locked"))
		}, long, time.Second).Should(Succeed())
		stillGood := func(g Gomega) {
			br := getRepository(g, "restic")
			expectCondition(g, br, aretev1alpha1.ConditionMetadataValid, metav1.ConditionTrue, "")
			expectCondition(g, br, aretev1alpha1.ConditionHealthy, metav1.ConditionTrue, "")
		}
		Consistently(stillGood, 15*time.Second, 2*time.Second).Should(Succeed())

		By("releasing the lock")
		run("kubectl", "exec", "--namespace", backupNamespace, "lock", "--", "touch", "/work/release")
		Eventually(func(g Gomega) {
			stillGood(g)
			honored := getRepository(g, "restic").Status.LastForceRevalidatedAt
			g.Expect(honored).NotTo(BeNil(), "the forced validation has not finished")
			g.Expect(honored.UTC().Format(time.RFC3339)).To(Equal(request))
		}, long, 2*time.Second).Should(Succeed())
	})

	It("initialises on an unused prefix and restores where backups are", func() {
		apply(repository("unused", aretev1alpha1.BackupFormatRestic))
		for _, name := range []string{"unused", "restic"} {
			apply(manifests(name), conditional(name))
		}
		Eventually(expectApplied("unused", "whenEmpty"), long, 2*time.Second).Should(Succeed())
		Eventually(expectApplied("restic", "whenHealthy"), long, 2*time.Second).Should(Succeed())
	})

	It("rejects a restic repository with a damaged data pack", func() {
		// Changes 16 bytes in the middle of the largest pack.
		inStore(`cd /data/backups/restic/data
			pack=$(find . -type f -exec du -k {} + | sort -n | tail -n 1 | cut -f 2)
			head -c 16 /dev/urandom |
				dd of="$pack" bs=1 seek=$(($(wc -c < "$pack") / 2)) conv=notrunc`)
		annotate("restic", aretev1alpha1.AnnotationForceE4)
		Eventually(func(g Gomega) {
			br := getRepository(g, "restic")
			expectCondition(g, br, aretev1alpha1.ConditionFullRetrievalCompleted, metav1.ConditionFalse,
				aretev1alpha1.ReasonFullRetrievalFailed)
			expectCondition(g, br, aretev1alpha1.ConditionHealthy, metav1.ConditionFalse, "")
		}, long, 2*time.Second).Should(Succeed())
	})

	It("rejects a wal-g repository with a missing WAL segment", func() {
		// A gap counts once the segment behind it has been there for an hour.
		inStore(`cd /data/backups/walg/wal_005
			rm "$(ls | grep -E '^[0-9A-F]{24}\.[a-z0-9]+$' | tail -n 2 | head -n 1)"
			touch -d "@$(($(date +%s) - 7200))" *`)
		annotate("walg", aretev1alpha1.AnnotationForceRevalidate)
		Eventually(func(g Gomega) {
			br := getRepository(g, "walg")
			expectCondition(g, br, aretev1alpha1.ConditionBackupComplete, metav1.ConditionFalse,
				aretev1alpha1.ReasonWALSegmentsMissing)
			expectCondition(g, br, aretev1alpha1.ConditionHealthy, metav1.ConditionFalse, "")
		}, long, 2*time.Second).Should(Succeed())
	})

	It("never initialises where backups were deleted", func() {
		inStore("rm -rf /data/backups/restic")
		// The repository is only counted again after half an hour or more. A new
		// BackupRepository counts at once, and knows nothing of the backups.
		run("kubectl", "delete", "backuprepository", "restic")
		apply(repository("restic", aretev1alpha1.BackupFormatRestic))
		Eventually(func(g Gomega) {
			brc := getConditional(g, "restic")
			decided := apimeta.FindStatusCondition(brc.Status.Conditions, aretev1alpha1.BRConditionalDecided)
			g.Expect(decided).NotTo(BeNil())
			g.Expect(decided.Reason).To(Equal(aretev1alpha1.BRConditionalReasonRepositoryNotNew), decided.Message)
		}, long, 2*time.Second).Should(Succeed())
		Consistently(expectApplied("restic", "whenHealthy"), 15*time.Second, 2*time.Second).Should(Succeed())
	})
})

// diagnostics are the kubectl calls whose output explains a failure.
var diagnostics = [][]string{
	{"get", "pods,jobs,persistentvolumeclaims", "--all-namespaces", "--output=wide"},
	{"get", "backuprepositories,backuprepositoryconditionals", "--all-namespaces", "--output=yaml"},
	{"get", "events", "--all-namespaces", "--sort-by=.lastTimestamp"},
	{"logs", "--namespace", chartNamespace, "deployment/arete-controller-manager", "--tail=200"},
	{"logs", "--namespace", backupNamespace, "--selector=job-name", "--all-containers", "--prefix", "--tail=40",
		"--max-log-requests=50"},
	{"logs", "--namespace", backupNamespace, "store", "--tail=50"},
}

func run(name string, args ...string) string {
	GinkgoHelper()
	out, err := utils.Run(exec.Command(name, args...))
	Expect(err).NotTo(HaveOccurred())
	return out
}

// inStore runs a shell script in the S3 server's pod. The server keeps every
// object in a file of its own: /data/<bucket>/<key>.
func inStore(script string) string {
	GinkgoHelper()
	return run("kubectl", "exec", "--namespace", backupNamespace, "store", "--", "sh", "-euc", script)
}

func apply(objects ...any) {
	GinkgoHelper()
	for _, object := range objects {
		manifest, err := json.Marshal(object)
		Expect(err).NotTo(HaveOccurred())
		cmd := exec.Command("kubectl", "apply", "--filename", "-")
		cmd.Stdin = strings.NewReader(string(manifest))
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred())
	}
}

func get(g Gomega, into any, args ...string) {
	GinkgoHelper()
	out, err := utils.Run(exec.Command("kubectl", append([]string{"get", "--output=json"}, args...)...))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(json.Unmarshal([]byte(out), into)).To(Succeed())
}

func getRepository(g Gomega, name string) *aretev1alpha1.BackupRepository {
	GinkgoHelper()
	br := &aretev1alpha1.BackupRepository{}
	get(g, br, "backuprepository", name)
	return br
}

func getConditional(g Gomega, name string) *aretev1alpha1.BackupRepositoryConditional {
	GinkgoHelper()
	brc := &aretev1alpha1.BackupRepositoryConditional{}
	get(g, brc, "backuprepositoryconditional", name, "--namespace", backupNamespace)
	return brc
}

// expectCondition checks a condition. An empty reason matches any.
func expectCondition(
	g Gomega, br *aretev1alpha1.BackupRepository, name string, status metav1.ConditionStatus, reason string,
) {
	GinkgoHelper()
	c := apimeta.FindStatusCondition(br.Status.Conditions, name)
	g.Expect(c).NotTo(BeNil(), "%s has no condition %s", br.Name, name)
	g.Expect(c.Status).To(Equal(status), "%s: %s: %s: %s", br.Name, name, c.Reason, c.Message)
	if reason != "" {
		g.Expect(c.Reason).To(Equal(reason), "%s: %s: %s", br.Name, name, c.Message)
	}
}

// expectApplied checks which manifest a BackupRepositoryConditional applied.
func expectApplied(name, slot string) func(Gomega) {
	return func(g Gomega) {
		brc := getConditional(g, name)
		child := &corev1.ConfigMap{}
		get(g, child, "configmap", name+"-child", "--namespace", backupNamespace, "--ignore-not-found")
		g.Expect(child.Data["from"]).To(Equal(slot), "%+v", brc.Status.Conditions)
	}
}

func now() string { return time.Now().UTC().Format(time.RFC3339) }

// annotate asks for a validation of a repository and returns the time it used.
func annotate(name, annotation string) string {
	GinkgoHelper()
	last := getRepository(Default, name).Status.LastFullRetrieval
	if last != nil && annotation == aretev1alpha1.AnnotationForceE4 {
		// The name of a Job contains the minute in which it was created. A
		// second full retrieval in the same minute would not start.
		time.Sleep(time.Until(last.CompletedAt.Truncate(time.Minute).Add(time.Minute)))
	}
	at := now()
	run("kubectl", "annotate", "--overwrite", "backuprepository", name, annotation+"="+at)
	return at
}

// resticImage is the image the chart installs.
func resticImage() string {
	GinkgoHelper()
	dir, err := utils.GetProjectDir()
	Expect(err).NotTo(HaveOccurred())
	content, err := os.ReadFile(filepath.Join(dir, "dist/chart/values.yaml"))
	Expect(err).NotTo(HaveOccurred())
	var values struct {
		ValidatorImages struct {
			Restic struct{ Repository, Tag string } `json:"restic"`
		} `json:"validatorImages"`
	}
	Expect(yaml.Unmarshal(content, &values)).To(Succeed())
	return values.ValidatorImages.Restic.Repository + ":" + values.ValidatorImages.Restic.Tag
}
