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
	"fmt"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
	"github.com/TobiasHofmaenner/arete/test/utils"
)

// The objects of the backup tests.

const (
	chartNamespace  = "arete-chart"
	backupNamespace = "backups"

	storeHost     = "store." + backupNamespace + ".svc"
	storePort     = 7070
	storeEndpoint = "https://" + storeHost + ":7070"
	bucket        = "backups"
)

// storeImage is the S3 server. It keeps the objects as plain files, so a test
// can damage one.
// renovate: datasource=docker depName=versity/versitygw
const storeImage = "versity/versitygw:v1.12.0@sha256:6c597c8e9f7aa4ea25ebc1c414349949d1b385a08eac84705e1ec2a876bb8158"

// postgresImage runs the wal-g binary of the validator image, so its C library
// must not be older than the one of that image.
// renovate: datasource=docker depName=postgres
const postgresImage = "postgres:17.12-trixie@sha256:00bac32e99d4924150fa2a55aa5ae7ef0cea493b04f9484af55219ca20152a57"

// imageRepository and imageTag name the images that the test builds.
const (
	imageRepository = "example.com/arete-e2e-"
	imageTag        = "v0.0.1"
)

func imageOf(name string) string { return imageRepository + name + ":" + imageTag }

func credentials() *corev1.Secret {
	return &corev1.Secret{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
		ObjectMeta: metav1.ObjectMeta{Name: "credentials", Namespace: backupNamespace},
		StringData: map[string]string{
			"AWS_ACCESS_KEY_ID":     "test-access",
			"AWS_SECRET_ACCESS_KEY": "test-secret-key",
			"RESTIC_PASSWORD":       "test-password",
			"WALG_LIBSODIUM_KEY":    "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
		},
	}
}

func secretEnv(name, key string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: "credentials"}, Key: key,
	}}}
}

// producerEnv is what restic and wal-g need to write to the store.
func producerEnv() []corev1.EnvVar {
	return []corev1.EnvVar{
		secretEnv("AWS_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"), secretEnv("AWS_SECRET_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY"),
		secretEnv("RESTIC_PASSWORD", "RESTIC_PASSWORD"), secretEnv("WALG_LIBSODIUM_KEY", "WALG_LIBSODIUM_KEY"),
		{Name: "RESTIC_REPOSITORY", Value: "s3:" + storeEndpoint + "/" + bucket + "/restic"},
		{Name: "RESTIC_CACHE_DIR", Value: "/work/cache"},
		{Name: "WALG_S3_PREFIX", Value: "s3://" + bucket + "/walg"},
		{Name: "WALG_LIBSODIUM_KEY_TRANSFORM", Value: "hex"},
		{Name: "AWS_ENDPOINT", Value: storeEndpoint},
		{Name: "AWS_REGION", Value: "us-east-1"},
		{Name: "AWS_S3_FORCE_PATH_STYLE", Value: "true"},
		{Name: "SSL_CERT_FILE", Value: "/tls/tls.crt"},
		{Name: "HOME", Value: "/work"},
	}
}

// podSpec returns a pod that meets the restricted Pod Security Standard. It
// has an empty volume at /work and the store's certificate at /tls.
func podSpec(user int64, containers ...corev1.Container) corev1.PodSpec {
	for i := range containers {
		containers[i].SecurityContext = &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		}
		containers[i].WorkingDir = "/work"
		containers[i].VolumeMounts = append(containers[i].VolumeMounts,
			corev1.VolumeMount{Name: "work", MountPath: "/work"}, corev1.VolumeMount{Name: "tls", MountPath: "/tls"})
	}
	return corev1.PodSpec{
		Containers:                   containers,
		RestartPolicy:                corev1.RestartPolicyNever,
		AutomountServiceAccountToken: new(false),
		// Nothing here has to shut down cleanly.
		TerminationGracePeriodSeconds: new(int64(1)),
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot: new(true), RunAsUser: new(user), RunAsGroup: new(user), FSGroup: new(user),
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		Volumes: []corev1.Volume{
			{Name: "work", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			{Name: "tls", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "store-tls"}}},
		},
	}
}

func pod(name string, spec corev1.PodSpec) *corev1.Pod {
	return &corev1.Pod{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: backupNamespace, Labels: map[string]string{"app": name}},
		Spec:       spec,
	}
}

func job(name string, spec corev1.PodSpec) *batchv1.Job {
	return &batchv1.Job{
		TypeMeta:   metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: backupNamespace},
		Spec:       batchv1.JobSpec{BackoffLimit: new(int32(0)), Template: corev1.PodTemplateSpec{Spec: spec}},
	}
}

func storePod() *corev1.Pod {
	spec := podSpec(65532, corev1.Container{
		Name: "store", Image: storeImage,
		Command: []string{"sh", "-c", fmt.Sprintf("mkdir -p /data/%s && "+
			"exec versitygw --port :%d --cert /tls/tls.crt --key /tls/tls.key posix /data", bucket, storePort)},
		Env: []corev1.EnvVar{
			secretEnv("ROOT_ACCESS_KEY", "AWS_ACCESS_KEY_ID"), secretEnv("ROOT_SECRET_KEY", "AWS_SECRET_ACCESS_KEY"),
		},
		VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}},
		ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
			TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(storePort)},
		}},
	})
	spec.Volumes = append(spec.Volumes, corev1.Volume{
		Name: "data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})
	return pod("store", spec)
}

func storeService() *corev1.Service {
	return &corev1.Service{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
		ObjectMeta: metav1.ObjectMeta{Name: "store", Namespace: backupNamespace},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "store"}, Ports: []corev1.ServicePort{{Port: storePort}},
		},
	}
}

func resticProducer() *batchv1.Job {
	return job("restic-producer", podSpec(65532, corev1.Container{
		Name: "producer", Image: imageOf("restic"), Command: []string{"sh", "-c", utils.ResticProducer}, Env: producerEnv(),
	}))
}

// lockPod keeps a lock on the restic repository, as a running backup does,
// until the file /work/release exists.
func lockPod() *corev1.Pod {
	return pod("lock", podSpec(65532, corev1.Container{
		Name: "lock", Image: imageOf("restic"), Env: producerEnv(),
		Command: []string{"sh", "-c", "(until [ -e release ]; do sleep 1; done; echo released) | restic backup --stdin"},
	}))
}

// walgProducer runs PostgreSQL together with the wal-g of the validator image.
func walgProducer() *batchv1.Job {
	const postgres = 999 // the user the image has for it
	spec := podSpec(postgres,
		corev1.Container{
			Name: "copy-walg", Image: imageOf("walg"), Command: []string{"cp", "/usr/local/bin/wal-g", "/work/"},
		},
		corev1.Container{
			Name: "producer", Image: postgresImage, Env: producerEnv(),
			Command: []string{"sh", "-c", "PATH=/work:$PATH\n" + utils.WalgProducer},
		})
	spec.InitContainers, spec.Containers = spec.Containers[:1], spec.Containers[1:]
	return job("walg-producer", spec)
}

// repository guards the backups under the prefix that has its name.
func repository(name string, format aretev1alpha1.BackupFormat) *aretev1alpha1.BackupRepository {
	br := &aretev1alpha1.BackupRepository{
		TypeMeta:   metav1.TypeMeta{APIVersion: aretev1alpha1.GroupVersion.String(), Kind: "BackupRepository"},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: aretev1alpha1.BackupRepositorySpec{
			Format: format,
			S3: aretev1alpha1.S3Source{
				Endpoint: storeEndpoint, Region: "us-east-1", Bucket: bucket, Prefix: name,
				CredentialsSecret: aretev1alpha1.SecretReference{Name: "credentials", Namespace: backupNamespace},
			},
			ProbeInterval:              metav1.Duration{Duration: time.Minute},
			MetadataValidationInterval: metav1.Duration{Duration: time.Hour},
			SampledRetrievalInterval:   &metav1.Duration{Duration: 6 * time.Hour},
			SampledRetrievalObjects:    new(int32(10)),
			FullRetrievalStorageClass:  new("standard"), // the one kind has
			FullRetrievalPVCSize:       new(resource.MustParse("1Gi")),
			MaxBackupLag:               metav1.Duration{Duration: time.Hour},
		},
	}
	if format == aretev1alpha1.BackupFormatWalg {
		br.Spec.S3.ExtraEnv = map[string]string{"WALG_LIBSODIUM_KEY_TRANSFORM": "hex"}
	}
	return br
}

// conditional applies a ConfigMap that says which variant it came from.
func conditional(name string) *aretev1alpha1.BackupRepositoryConditional {
	variant := func(key string) *aretev1alpha1.VariantSpec {
		return &aretev1alpha1.VariantSpec{ManifestRef: aretev1alpha1.ManifestRef{
			ConfigMap: &aretev1alpha1.KeyedConfigMapReference{Name: name + "-manifests", Key: key},
		}}
	}
	return &aretev1alpha1.BackupRepositoryConditional{
		TypeMeta:   metav1.TypeMeta{APIVersion: aretev1alpha1.GroupVersion.String(), Kind: "BackupRepositoryConditional"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: backupNamespace},
		Spec: aretev1alpha1.BackupRepositoryConditionalSpec{
			RepositoryRef: aretev1alpha1.BackupRepositoryReference{Name: name},
			WhenHealthy:   variant("whenHealthy"),
			WhenEmpty:     variant("whenEmpty"),
		},
	}
}

func manifests(name string) *corev1.ConfigMap {
	data := map[string]string{}
	for _, slot := range []string{"whenHealthy", "whenEmpty"} {
		data[slot] = fmt.Sprintf(
			`{"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "%s-child"}, "data": {"from": "%s"}}`, name, slot)
	}
	return &corev1.ConfigMap{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Name: name + "-manifests", Namespace: backupNamespace},
		Data:       data,
	}
}
