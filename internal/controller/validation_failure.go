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
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// This file finds out why a validation gave no answer, and keeps that apart
// from "the validator rejected the repository". The answer always comes from
// what Kubernetes reports about the Job and its pod, never from a guess: if
// the evidence is gone, the message says so.

// podStartGrace is how long a validator pod may take to start before the
// level is reported as Unknown. Waiting for a free node, a volume or an image
// is normal for a few minutes; the condition must not flap because of it. A
// pod that replaces an evicted one gets the same time.
const podStartGrace = 10 * time.Minute

// validatorStatus returns the status of the pod's validator container.
func validatorStatus(pod *corev1.Pod) *corev1.ContainerStatus {
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == validatorContainerName {
			return &pod.Status.ContainerStatuses[i]
		}
	}
	return nil
}

// noAnswer is the reason and message of a run that gave no answer.
type noAnswer struct{ reason, message string }

// validatorStarted reports whether the validator process of a pod runs or
// ran.
func validatorStarted(pod *corev1.Pod) bool {
	cs := validatorStatus(pod)
	if cs == nil {
		return false
	}
	return cs.State.Running != nil || cs.LastTerminationState.Terminated != nil ||
		(cs.State.Terminated != nil && !failedToStart(cs.State.Terminated))
}

// failedToStart reports whether a container ended because its command could
// not be executed: the runtime failed to start it, or the shell did not find
// the validator (126, 127).
func failedToStart(t *corev1.ContainerStateTerminated) bool {
	switch t.Reason {
	case "StartError", "ContainerCannotRun":
		return true
	}
	return t.ExitCode == 126 || t.ExitCode == 127
}

// whyNotStarted explains, from the pod alone, why a validator has not
// started.
func whyNotStarted(pod *corev1.Pod) noAnswer {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
			return noAnswer{aretev1alpha1.ReasonValidatorPodUnschedulable,
				"the validator pod cannot be scheduled: " + c.Message}
		}
	}
	if cs := validatorStatus(pod); cs != nil && cs.State.Waiting != nil {
		w := cs.State.Waiting
		detail := w.Reason
		if w.Message != "" {
			detail += ": " + w.Message
		}
		switch w.Reason {
		case "ErrImagePull", "ImagePullBackOff", "ErrImageNeverPull", "InvalidImageName",
			"ImageInspectError", "RegistryUnavailable", "SignatureValidationFailed":
			return noAnswer{aretev1alpha1.ReasonValidatorImagePullFailed,
				"the validator image cannot be pulled: " + detail}
		case "CreateContainerConfigError", "CreateContainerError", "RunContainerError":
			return noAnswer{aretev1alpha1.ReasonValidatorConfigError,
				"the validator container cannot be created: " + detail}
		}
	}
	return noAnswer{aretev1alpha1.ReasonValidatorPodNotStarted, "the validator pod is scheduled but has not started"}
}

// eventPodCreated is the reason of the event the Job controller emits when it
// has created a pod.
const eventPodCreated = "SuccessfulCreate"

// latestWarning returns reason and message of the most recent warning event
// about an object, or "" if there is none. Some causes appear nowhere else: a
// Job whose pod is refused by a quota or by admission, a volume that cannot
// be mounted. For a Job, eventPodCreated is returned when its latest news is
// that a pod was created.
func (r *BackupRepositoryReconciler) latestWarning(
	ctx context.Context, namespace string, uid types.UID,
) (reason, message string) {
	var events corev1.EventList
	if err := r.liveReader().List(ctx, &events, client.InNamespace(namespace),
		client.MatchingFields{"involvedObject.uid": string(uid)}); err != nil {
		// The caller reports the problem without this detail.
		logf.FromContext(ctx).Info("cannot read events", "namespace", namespace, "error", err.Error())
		return "", ""
	}
	var newest time.Time
	for i := range events.Items {
		e := &events.Items[i]
		if e.Type != corev1.EventTypeWarning && e.Reason != eventPodCreated {
			continue
		}
		at := e.LastTimestamp.Time
		if at.IsZero() {
			at = e.EventTime.Time
		}
		if e.Series != nil && e.Series.LastObservedTime.After(at) {
			at = e.Series.LastObservedTime.Time
		}
		if message == "" || at.After(newest) {
			newest, reason, message = at, e.Reason, e.Message
		}
	}
	return reason, message
}

// inspectActiveJob looks at a Job in progress and fills out: whether its
// validator runs, and if it has not started within podStartGrace, why.
func (r *BackupRepositoryReconciler) inspectActiveJob(
	ctx context.Context, br *aretev1alpha1.BackupRepository, l validationLevel,
	job *batchv1.Job, now time.Time, out *levelOutcome,
) {
	pods, err := r.validatorPods(ctx, job)
	if err != nil {
		logf.FromContext(ctx).Error(err, "inspect validation job")
		return
	}
	pod, from := newestOf(pods), job.CreationTimestamp.Time
	if pod != nil {
		if validatorStarted(pod) {
			out.running = true
			return
		}
		from = pod.CreationTimestamp.Time
	}
	if wait := podStartGrace - now.Sub(from); wait > 0 {
		out.recheckAfter = min(wait+time.Second, podStartGrace)
		return
	}

	var why noAnswer
	uid := job.UID
	if pod == nil {
		why = noAnswer{aretev1alpha1.ReasonValidatorPodMissing, "the validation Job has not created a pod"}
	} else {
		why = whyNotStarted(pod)
		uid = pod.UID
	}
	if why.reason == aretev1alpha1.ReasonValidatorPodMissing || why.reason == aretev1alpha1.ReasonValidatorPodNotStarted {
		reason, message := r.latestWarning(ctx, job.Namespace, uid)
		switch reason {
		case eventPodCreated:
			// There was a pod. It was evicted and is about to be replaced. If
			// the replacement is refused, a warning says so.
			out.recheckAfter = time.Minute
			return
		case "FailedMount", "FailedAttachVolume", "FailedMapVolume":
			why.reason = aretev1alpha1.ReasonValidatorVolumeUnavailable
		}
		if message != "" {
			why.message += ": " + reason + ": " + message
		}
	}
	out.notRun = r.noAnswerCondition(ctx, br, l, why)
}

// noAnswerCondition turns a reason into the level's condition. The message
// ends with when the repository was last proven good.
func (r *BackupRepositoryReconciler) noAnswerCondition(
	ctx context.Context, br *aretev1alpha1.BackupRepository, l validationLevel, why noAnswer,
) *metav1.Condition {
	proven := "; " + l.proven()
	// The message of an earlier condition has the end already.
	return condUnknown(why.reason, r.cleanMessage(ctx, br, strings.TrimSuffix(why.message, proven))+proven)
}

// setupError is a reason inside arete or the spec for which no validation Job
// can be built.
type setupError struct{ reason, message string }

func (e *setupError) Error() string { return e.message }

// whyNoJob explains why no Job could be created.
func whyNoJob(err error) noAnswer {
	if setup, ok := errors.AsType[*setupError](err); ok {
		return noAnswer{setup.reason, "arete cannot start a validation: " + setup.message}
	}
	if apierrors.ReasonForError(err) != metav1.StatusReasonUnknown {
		return noAnswer{aretev1alpha1.ReasonValidationJobRefused,
			"the API server did not accept the validation Job: " + err.Error()}
	}
	return noAnswer{aretev1alpha1.ReasonValidationSetupFailed,
		"arete could not prepare the validation: " + err.Error()}
}

// resticLockFailed is the exit code of restic when another process holds a
// lock on the repository.
const resticLockFailed = 11

// explainFailedJob reads from a failed Job and its pod why the run gave no
// answer. It returns nil if the validator ran to its end and rejected the
// repository. pod is nil when it is gone. previous is the level's condition
// before this reconcile.
//
// Both validators exit with 1 for a damaged repository and for a store that
// does not answer, so an exit code without a meaning of its own is a
// rejection. See explainRejection for what arete checks itself.
func explainFailedJob(
	format aretev1alpha1.BackupFormat, job *batchv1.Job, pod *corev1.Pod, previous *metav1.Condition,
) *noAnswer {
	why := func(reason, format string, args ...any) *noAnswer {
		return &noAnswer{reason, fmt.Sprintf(format, args...)}
	}

	if jobFailedReason(job) == batchv1.JobReasonDeadlineExceeded {
		// Kubernetes deletes the pod at the deadline, so why the validator never
		// ran is known from the condition arete set while it waited.
		if reason, message := latestAttempt(previous); notStartedReasons[reason] &&
			(pod == nil || !validatorStarted(pod)) {
			return &noAnswer{reason, message}
		}
		return why(aretev1alpha1.ReasonValidationDeadlineExceeded,
			"the validator was still running at the Job's deadline (%s) and was stopped", jobDeadline(job))
	}
	if pod == nil {
		return why(aretev1alpha1.ReasonValidationResultLost,
			"the validation Job failed and its pod is gone, so it is not known whether the validator rejected "+
				"the repository")
	}

	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue {
			return why(aretev1alpha1.ReasonValidationInterrupted,
				"the validator pod was evicted: %s: %s", c.Reason, c.Message)
		}
	}
	var ended *corev1.ContainerStateTerminated
	if cs := validatorStatus(pod); cs != nil {
		ended = cs.State.Terminated
	}
	switch {
	case ended == nil:
		return why(aretev1alpha1.ReasonValidationInterrupted,
			"the validator pod failed: %s: %s", pod.Status.Reason, pod.Status.Message)
	case ended.Reason == "OOMKilled":
		return why(aretev1alpha1.ReasonValidatorOutOfMemory,
			"the validator was killed because it ran out of memory (%s), which does not mean that the backups "+
				"are damaged; raise the memory limit of the validation Jobs", memoryLimit(job))
	case failedToStart(ended):
		return why(aretev1alpha1.ReasonValidatorConfigError,
			"the validator could not be executed (exit code %d): %s", ended.ExitCode, ended.Message)
	case ended.ExitCode == 137 || ended.ExitCode == 143:
		return why(aretev1alpha1.ReasonValidationInterrupted,
			"the validator was killed by a signal (exit code %d) before it finished", ended.ExitCode)
	case ended.ExitCode == resticLockFailed && format == aretev1alpha1.BackupFormatRestic:
		return why(aretev1alpha1.ReasonRepositoryLocked,
			"restic could not lock the repository, because another process held a lock until restic gave up "+
				"(exit code %d)", ended.ExitCode)
	case ended.ExitCode == e4VolumeFull && job.Labels[labelLevel] == labelLevelE4:
		return why(aretev1alpha1.ReasonValidatorVolumeFull,
			"the volume of the full retrieval was full when the validator failed, which does not mean that the "+
				"backups are damaged; raise spec.fullRetrievalPVCSize")
	}
	return nil
}

// explainRejection replaces the rejection in out by "no answer" when what
// arete itself saw of the store explains why the validator failed: a probe
// during the run could not read from it either (br.Status.LastUnreachableAt).
//
// If the store cannot be asked right now whether it deleted a sampled segment,
// the result is not recorded yet and the Job is read again. The Job stays for
// ten minutes. Half of them are left for that, then the rejection counts.
func (r *BackupRepositoryReconciler) explainRejection(
	ctx context.Context, br *aretev1alpha1.BackupRepository, creds S3Credentials, l validationLevel, out *levelOutcome,
) {
	if out.completedResult == nil || out.completedResult.Status != metav1.ConditionFalse {
		return
	}
	job := out.finishedJob
	if at := br.Status.LastUnreachableAt; at != nil && !at.Before(&job.CreationTimestamp) {
		out.completedResult = condUnknown(aretev1alpha1.ReasonS3Unreachable, fmt.Sprintf(
			"the validator failed, and arete could not read from the store either (last at %s), so it is not known "+
				"whether the repository is the reason; %s; %s", stamp(at.Time), out.completedResult.Message, l.proven()))
		return
	}

	// The sample of E3 is chosen before the Job runs, and retention can delete
	// a segment in between.
	name := e3FailedSegment.FindStringSubmatch(out.completedResult.Message)
	if l.name != labelLevelE3 || br.Spec.Format != aretev1alpha1.BackupFormatWalg || name == nil {
		return
	}
	segment, _ := parseWalgSegment(name[1])
	s3Client, err := buildS3Client(br.Spec.S3, creds)
	if err != nil {
		return // the probe built the same client a moment ago
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	deleted, err := newWalgStore(s3Client, br.Spec).deletedByRetention(ctx, segment)
	switch {
	case err != nil && time.Since(jobCompletionTime(job)).Abs() < validationJobTTL/2:
		logf.FromContext(ctx).Error(err, "could not check whether retention deleted a sampled WAL segment")
		out.completedResult, out.completedAt, out.finishedJob = nil, nil, nil
		out.recheckAfter = time.Minute
	case err != nil:
		out.completedResult.Message += "; arete could not check whether retention deleted the segment: " +
			r.cleanMessage(ctx, br, err.Error())
	case deleted:
		out.completedResult = condUnknown(aretev1alpha1.ReasonSampledSegmentDeleted, fmt.Sprintf(
			"WAL segment %s was deleted after it had been chosen for the sample, and no base backup needs it; "+
				"the next run draws a new sample; %s", segment, l.proven()))
	}
}

// memoryLimit describes the memory limit of a Job's validator.
func memoryLimit(job *batchv1.Job) string {
	for _, c := range job.Spec.Template.Spec.Containers {
		if limit, ok := c.Resources.Limits[corev1.ResourceMemory]; ok && c.Name == validatorContainerName {
			return "its limit is " + limit.String()
		}
	}
	return "it has no limit, so the node ran out"
}

// jobFailedReason returns the reason of the Job's Failed condition.
func jobFailedReason(job *batchv1.Job) string {
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobFailed && c.Status == corev1.ConditionTrue {
			return c.Reason
		}
	}
	return ""
}

func jobDeadline(job *batchv1.Job) time.Duration {
	if job.Spec.ActiveDeadlineSeconds == nil {
		return 0
	}
	return time.Duration(*job.Spec.ActiveDeadlineSeconds) * time.Second
}
