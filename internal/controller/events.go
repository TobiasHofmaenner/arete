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
	"strings"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// Events report changes, not states: each is derived by comparing the
// conditions before and after a status update that was written, so a state
// that lasts produces one event, also across restarts of the controller.
// BackupRepository is cluster-scoped, so its events are in the namespace
// "default".

// Event reasons.
const (
	eventHealthy             = "Healthy"
	eventUnhealthy           = "Unhealthy"
	eventHealthUnknown       = "HealthUnknown"
	eventValidationFailed    = "ValidationFailed"
	eventValidationNoResult  = "ValidationWithoutResult"
	eventLocationChanged     = "LocationChanged"
	eventActionAssess        = "Assess"
	eventActionCheckBackup   = "CheckBackup"
	eventActionDropOldResult = "DropResults"
)

// validateAction is the action of an event about one level, for example
// "ValidateE2". It has to name the level: events that agree in object,
// reason and action are merged into one, and only the first note is kept.
func validateAction(l validationLevel) string { return "Validate" + strings.ToUpper(l.name) }

// eventNoteLimit keeps a note below the 1024 bytes the events API accepts.
const eventNoteLimit = 900

func (r *BackupRepositoryReconciler) event(
	br *aretev1alpha1.BackupRepository, eventType, reason, action, note string,
) {
	if r.Recorder == nil {
		return
	}
	// Most of the note was cleaned already; the S3 errors of the probe were not.
	r.Recorder.Eventf(br, nil, eventType, reason, action, "%s", shorten(redact(note, nil), eventNoteLimit))
}

// recordChanges emits the events for the difference between the conditions
// before a status update and those in br. rejected lists the levels whose
// validator rejected the repository in this reconcile: that is one event per
// run, also when the run before it was rejected too.
func (r *BackupRepositoryReconciler) recordChanges(
	br *aretev1alpha1.BackupRepository, before []metav1.Condition, rejected []validationLevel,
) {
	after := br.Status.Conditions
	for _, l := range rejected {
		if c := apimeta.FindStatusCondition(after, l.condition); c != nil {
			r.event(br, corev1.EventTypeWarning, eventValidationFailed, validateAction(l),
				l.condition+": "+c.Message)
		}
	}

	// A failing check of the newest wal-g base backup is repeated on every
	// probe, so only the change is reported.
	const complete = aretev1alpha1.ConditionBackupComplete
	if c := apimeta.FindStatusCondition(after, complete); c != nil && c.Status == metav1.ConditionFalse &&
		!apimeta.IsStatusConditionFalse(before, complete) {
		r.event(br, corev1.EventTypeWarning, eventValidationFailed, eventActionCheckBackup, complete+": "+c.Message)
	}

	for _, l := range validationLevels(br) {
		was := attemptReason(apimeta.FindStatusCondition(before, l.condition))
		c := apimeta.FindStatusCondition(after, l.condition)
		is := attemptReason(c)
		switch is {
		case was, "",
			aretev1alpha1.ReasonLayerTwoNotYetAvailable, // the first run is pending
			aretev1alpha1.ReasonValidationPending,       // already reported, being retried
			aretev1alpha1.ReasonLocationChanged:         // has its own event
			continue
		}
		r.event(br, corev1.EventTypeWarning, eventValidationNoResult, validateAction(l),
			l.condition+": "+is+": "+c.Message)
	}

	was := apimeta.FindStatusCondition(before, aretev1alpha1.ConditionHealthy)
	is := apimeta.FindStatusCondition(after, aretev1alpha1.ConditionHealthy)
	if is == nil || (was != nil && was.Status == is.Status) {
		return
	}
	switch is.Status {
	case metav1.ConditionTrue:
		r.event(br, corev1.EventTypeNormal, eventHealthy, eventActionAssess, is.Message)
	case metav1.ConditionFalse:
		r.event(br, corev1.EventTypeWarning, eventUnhealthy, eventActionAssess, is.Message)
	case metav1.ConditionUnknown:
		if was != nil { // a new repository starts as Unknown
			r.event(br, corev1.EventTypeWarning, eventHealthUnknown, eventActionAssess, is.Message)
		}
	}
}
