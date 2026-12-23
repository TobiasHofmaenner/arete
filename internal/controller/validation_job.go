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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/yaml"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// DefaultValidationJobResources are the resources of a validator container,
// as JSON. The Helm chart carries the same values.
//
//   - Memory limit 2Gi. restic keeps the index of the whole repository in
//     memory during a check. With restic 0.18.1 that measured about 0.4 KiB
//     per blob on top of 55 MiB, so 2Gi is enough for more than four million
//     blobs: four million small files, or several TiB in large ones. The limit
//     confines a repository that needs more to its own Job, instead of
//     letting it push other workloads off the node.
//   - Memory request 256Mi, enough for about half a million blobs.
//   - CPU request 100m, so the scheduler does not treat the Job as free.
//   - No CPU limit. CPU is compressible: without a limit a validation uses
//     what is idle and yields under load. A limit would only make it slower
//     and hold the repository lock for longer.
const DefaultValidationJobResources = `{"requests":{"cpu":"100m","memory":"256Mi"},"limits":{"memory":"2Gi"}}`

// minValidationJobMemory is the smallest accepted memory limit. Below it not
// even a check of a small repository completes.
var minValidationJobMemory = resource.MustParse("128Mi")

// ParseValidationJobResources reads the resources of the validator containers
// from JSON in the form of a container's "resources" field. It refuses what
// would only show later as Jobs that cannot be created or never complete.
func ParseValidationJobResources(raw string) (corev1.ResourceRequirements, error) {
	var res corev1.ResourceRequirements
	if err := yaml.UnmarshalStrict([]byte(raw), &res); err != nil {
		return corev1.ResourceRequirements{}, fmt.Errorf("parse validation Job resources: %w", err)
	}
	fail := func(format string, args ...any) (corev1.ResourceRequirements, error) {
		return corev1.ResourceRequirements{}, fmt.Errorf("validation Job resources: "+format, args...)
	}
	if len(res.Claims) > 0 {
		return fail("claims are not supported")
	}
	allowed := []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory, corev1.ResourceEphemeralStorage}
	for _, list := range []corev1.ResourceList{res.Requests, res.Limits} {
		for name, quantity := range list {
			if !slices.Contains(allowed, name) {
				return fail("%s is not supported, use one of %v", name, allowed)
			}
			if quantity.Sign() <= 0 {
				return fail("%s must be greater than zero, is %s", name, quantity.String())
			}
		}
	}
	for name, request := range res.Requests {
		if limit, ok := res.Limits[name]; ok && request.Cmp(limit) > 0 {
			return fail("%s request %s is larger than its limit %s", name, request.String(), limit.String())
		}
	}
	if limit, ok := res.Limits[corev1.ResourceMemory]; ok && limit.Cmp(minValidationJobMemory) < 0 {
		return fail("memory limit %s is below the minimum of %s", limit.String(), minValidationJobMemory.String())
	}
	return res, nil
}

// validatorRun is what differs between the validation Jobs of the levels.
type validatorRun struct {
	level         string
	command, args []string
	env           []corev1.EnvVar
	deadline      time.Duration
}

// tmpVolumeName is the scratch space every validator gets at /tmp. The root
// file system is read-only. restic puts its temporary index cache there and
// wal-g the segments of a sampled retrieval. The volume goes with the pod.
const tmpVolumeName = "tmp"

// validationJobTTL is how long a finished Job stays before Kubernetes deletes
// it. The result has to be read within that time.
const validationJobTTL = 10 * time.Minute

// validationJobName names the next Job of a level. The name depends on the
// object, its spec, the current minute and the force annotations: a reconcile
// that does not see yet that the Job was created gets the same name again, and
// a new annotation is a new request, even within the same minute.
func validationJobName(br *aretev1alpha1.BackupRepository, level string) string {
	hash := sha256.Sum256(fmt.Appendf(nil, "%s %s %d %s %s %s", br.UID, level, br.Generation,
		time.Now().UTC().Format("20060102-1504"),
		br.Annotations[aretev1alpha1.AnnotationForceRevalidate], br.Annotations[aretev1alpha1.AnnotationForceE4]))
	// At most 52 characters, which leaves room for the suffix of the pod.
	base := fmt.Sprintf("arete-%s-%s", level, br.Name)
	return fmt.Sprintf("%s-%s", base[:min(len(base), 40)], hex.EncodeToString(hash[:4]))
}

// newValidationJob builds the Job for one validation run. It runs in the
// namespace of the credentials Secret, so that it can use the Secret, and is
// controlled by the BackupRepository, so that Kubernetes deletes it, its pod
// and the pod's volumes together with that object.
func (r *BackupRepositoryReconciler) newValidationJob(
	br *aretev1alpha1.BackupRepository, run validatorRun,
) (*batchv1.Job, error) {
	image, err := r.validatorImageFor(br.Spec.Format)
	if err != nil {
		return nil, err
	}
	labels := func() map[string]string {
		return map[string]string{labelOwnerName: br.Name, labelLevel: run.level}
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        validationJobName(br, run.level),
			Namespace:   br.Spec.S3.CredentialsSecret.Namespace,
			Labels:      labels(),
			Annotations: map[string]string{annotationLocation: repositoryLocation(br.Spec)},
		},
		Spec: batchv1.JobSpec{
			TTLSecondsAfterFinished: new(int32(validationJobTTL.Seconds())),
			BackoffLimit:            new(int32(0)), // don't retry; the next run is a fresh Job
			ActiveDeadlineSeconds:   new(int64(run.deadline.Seconds())),
			// A pod that is evicted, preempted or drained from its node says
			// nothing about the repository. Kubernetes replaces it, within the
			// Job's deadline, instead of failing the Job.
			PodFailurePolicy: &batchv1.PodFailurePolicy{
				Rules: []batchv1.PodFailurePolicyRule{{
					Action: batchv1.PodFailurePolicyActionIgnore,
					OnPodConditions: []batchv1.PodFailurePolicyOnPodConditionsPattern{{
						Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue,
					}},
				}},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels()},
				Spec: corev1.PodSpec{
					RestartPolicy:   corev1.RestartPolicyNever,
					SecurityContext: restrictedPodSecurityContext(),
					// A validator talks to the object store, never to the
					// Kubernetes API.
					AutomountServiceAccountToken: new(false),
					EnableServiceLinks:           new(false),
					Containers: []corev1.Container{{
						Name:            validatorContainerName,
						Image:           image,
						Command:         run.command,
						Args:            run.args,
						SecurityContext: restrictedContainerSecurityContext(),
						Env:             append(goMemoryLimit(r.JobResources), run.env...),
						Resources:       *r.JobResources.DeepCopy(),
						VolumeMounts:    []corev1.VolumeMount{{Name: tmpVolumeName, MountPath: "/tmp"}},
					}},
					Volumes: []corev1.Volume{{
						Name:         tmpVolumeName,
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
				},
			},
		},
	}
	if err := controllerutil.SetControllerReference(br, job, r.Scheme); err != nil {
		return nil, fmt.Errorf("set owner reference: %w", err)
	}
	return job, nil
}

// goMemoryLimit tells the validator's Go runtime about the memory limit.
// restic and wal-g are Go programs: they let the heap grow to a multiple of
// the live data before collecting garbage and do not look at the container's
// limit. With GOMEMLIMIT set just below it they collect earlier instead of
// being killed.
func goMemoryLimit(res corev1.ResourceRequirements) []corev1.EnvVar {
	limit, ok := res.Limits[corev1.ResourceMemory]
	if !ok {
		return nil
	}
	return []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: strconv.FormatInt(limit.Value()/10*9, 10)}}
}

// submitValidationJob creates the Job. That it exists already is a success:
// an earlier reconcile created it and its status had not propagated yet.
func (r *BackupRepositoryReconciler) submitValidationJob(ctx context.Context, job *batchv1.Job) error {
	if err := r.Create(ctx, job); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create job: %w", err)
	}
	return nil
}

// jobNameLabel is set by Kubernetes on the pods of a Job.
const jobNameLabel = "job-name"

// validatorPods returns the pods of a validation Job, the newest first. There
// is more than one when a pod was evicted and replaced.
//
// Pods are read from the API server (see ClientOptions). A finished Job is read
// only once, so a moment without an answer is bridged here: it would lose the
// result, or the reason why the validator was killed.
func (r *BackupRepositoryReconciler) validatorPods(ctx context.Context, job *batchv1.Job) ([]corev1.Pod, error) {
	var pods corev1.PodList
	backoff := wait.Backoff{Steps: 4, Duration: 500 * time.Millisecond, Factor: 2}
	if err := retry.OnError(backoff, func(error) bool { return ctx.Err() == nil }, func() error {
		return r.List(ctx, &pods,
			client.InNamespace(job.Namespace), client.MatchingLabels{jobNameLabel: job.Name})
	}); err != nil {
		return nil, err
	}
	slices.SortStableFunc(pods.Items, func(a, b corev1.Pod) int {
		return b.CreationTimestamp.Compare(a.CreationTimestamp.Time)
	})
	return pods.Items, nil
}

// newestOf returns the first of the pods of a Job, nil if there is none.
func newestOf(pods []corev1.Pod) *corev1.Pod {
	if len(pods) == 0 {
		return nil
	}
	return &pods[0]
}
