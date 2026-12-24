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
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// schedule plays many repositories that share the validation slots, on a
// virtual clock (use it inside synctest.Test). It covers what happens between
// the probe, which always finds the store well, and the written status, and
// stands in for Kubernetes: Jobs end, wake their owner and the next in the
// queue, and are deleted ten minutes later.
//
// It is its own client, because the fake one takes a minute for the 20000
// reconciles of two days.
type schedule struct {
	client.Client
	t *testing.T
	r *BackupRepositoryReconciler
	// run says how long the validator of a Job runs, and whether it starts.
	run func(repository, level string) (duration time.Duration, starts bool)
	// seen is called with every status that was written.
	seen func(br *aretev1alpha1.BackupRepository)

	repositories map[string]*aretev1alpha1.BackupRepository
	next         map[string]time.Time // when a repository is reconciled
	jobs         []*batchv1.Job
	pods         []*corev1.Pod
	events       map[time.Time][]func()
	started      []string // "repository level" of every Job, in this order
}

func newSchedule(t *testing.T, limit, repositories int) *schedule {
	s := &schedule{t: t, seen: func(*aretev1alpha1.BackupRepository) {}, next: map[string]time.Time{},
		repositories: map[string]*aretev1alpha1.BackupRepository{}, events: map[time.Time][]func(){}}
	for i := range repositories {
		br := jobTestRepository()
		br.Name = fmt.Sprintf("r%02d", i)
		br.UID = types.UID(br.Name)
		br.Spec.ProbeInterval.Duration = 10 * time.Minute
		br.Spec.MaxBackupLag.Duration = 24 * time.Hour
		s.repositories[br.Name], s.next[br.Name] = br, time.Now()
	}
	s.r = jobTestReconciler(t)
	s.r.Client, s.r.MaxConcurrentValidations = s, limit
	wake := make(chan event.GenericEvent, 100)
	s.r.queue.wake, s.r.listings.wake = wake, wake
	return s
}

func (s *schedule) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	o := (&client.ListOptions{}).ApplyOptions(opts)
	selected := func(l map[string]string) bool {
		return o.LabelSelector == nil || o.LabelSelector.Matches(labels.Set(l))
	}
	switch list := list.(type) {
	case *aretev1alpha1.BackupRepositoryList:
		for _, br := range s.repositories {
			list.Items = append(list.Items, *br)
		}
	case *batchv1.JobList:
		for _, job := range s.jobs {
			if selected(job.Labels) {
				list.Items = append(list.Items, *job)
			}
		}
	case *corev1.PodList:
		for _, pod := range s.pods {
			if selected(pod.Labels) {
				list.Items = append(list.Items, *pod)
			}
		}
	}
	return nil
}

func (s *schedule) Get(_ context.Context, key client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
	return apierrors.NewNotFound(schema.GroupResource{}, key.Name)
}

func (s *schedule) Status() client.SubResourceWriter { return scheduleStatus{s: s} }

type scheduleStatus struct {
	client.SubResourceWriter
	s *schedule
}

func (w scheduleStatus) Patch(
	_ context.Context, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption,
) error {
	br := obj.DeepCopyObject().(*aretev1alpha1.BackupRepository)
	w.s.repositories[br.Name] = br
	w.s.seen(br)
	return nil
}

func (s *schedule) after(d time.Duration, f func()) {
	at := time.Now().Add(d)
	s.events[at] = append(s.events[at], f)
}

// Create takes a Job and plays what becomes of it.
func (s *schedule) Create(_ context.Context, obj client.Object, _ ...client.CreateOption) error {
	job := obj.(*batchv1.Job)
	repository, level := job.Labels[labelOwnerName], job.Labels[labelLevel]
	s.started = append(s.started, repository+" "+level)
	job.CreationTimestamp, job.UID = metav1.Now(), types.UID(fmt.Sprint(len(s.started)))
	s.jobs = append(s.jobs, job)

	duration, starts := s.run(repository, level)
	pod := &corev1.Pod{}
	pod.CreationTimestamp, pod.Labels = job.CreationTimestamp, map[string]string{jobNameLabel: job.Name}
	state := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	if !starts {
		state = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}
		duration = time.Duration(*job.Spec.ActiveDeadlineSeconds) * time.Second
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: validatorContainerName, State: state}}
	s.pods = append(s.pods, pod)

	s.after(duration, func() {
		ended := batchv1.JobCondition{
			Type: batchv1.JobComplete, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now(),
		}
		if starts {
			job.Status.CompletionTime = new(metav1.Now())
		} else {
			ended.Type, ended.Reason = batchv1.JobFailed, batchv1.JobReasonDeadlineExceeded
		}
		job.Status.Conditions = []batchv1.JobCondition{ended}
		s.pods = slices.DeleteFunc(s.pods, func(p *corev1.Pod) bool { return p == pod })
		s.next[repository] = time.Now()
		for _, request := range s.r.nextInQueue(s.t.Context(), job) {
			s.next[request.Name] = time.Now()
		}
	})
	s.after(duration+validationJobTTL, func() {
		s.jobs = slices.DeleteFunc(s.jobs, func(j *batchv1.Job) bool { return j == job })
	})
	return nil
}

func (s *schedule) reconcile(name string) {
	ctx := s.t.Context()
	before := s.repositories[name]
	br := before.DeepCopy()
	probe := probeResult{Reachable: true, BucketSecurityValid: true, LastSuccessfulBackup: new(metav1.Now())}
	e2, e3, e4 := s.r.runValidations(ctx, br, S3Credentials{}, probe, nil, time.Time{}, false, false, false)
	if err := s.r.applyStatus(ctx, before, br, probe, e2, e3, e4, nil, nil); err != nil {
		s.t.Fatal(err)
	}
	s.next[name] = time.Now().Add(requeueAfter(br, e2.levelOutcome, e3, e4.levelOutcome))
	for _, name := range wokenNow(s.r) {
		s.next[name] = time.Now()
	}
}

// play lets the given time pass.
func (s *schedule) play(d time.Duration) {
	names := slices.Sorted(maps.Keys(s.repositories))
	for end := time.Now().Add(d); ; {
		now := end
		for _, when := range []func(func(time.Time) bool){maps.Values(s.next), maps.Keys(s.events)} {
			for at := range when {
				if at.Before(now) {
					now = at
				}
			}
		}
		time.Sleep(time.Until(now))
		if !now.Before(end) {
			return
		}
		for _, f := range s.events[now] {
			f()
		}
		delete(s.events, now)
		for _, name := range names {
			if !s.next[name].After(now) {
				s.reconcile(name)
			}
		}
	}
}

// A validator that cannot start costs the other repositories nothing, and what
// cannot be validated is reported with the cause.
func TestSchedule_UnstartableValidatorsDoNotStarveOthers(t *testing.T) {
	const from, until = 5 * time.Hour, 48 * time.Hour
	for _, tc := range []struct{ limit, repositories, broken int }{{4, 30, 15}, {1, 30, 1}} {
		t.Run(fmt.Sprintf("limit %d, %d of %d", tc.limit, tc.broken, tc.repositories), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, begin := newSchedule(t, tc.limit, tc.repositories), time.Now()
				isBroken := func(name string) bool { return name < fmt.Sprintf("r%02d", tc.broken) }
				s.run = func(repository, level string) (time.Duration, bool) {
					age := time.Since(begin)
					return map[string]time.Duration{labelLevelE2: 2 * time.Minute, labelLevelE3: 4 * time.Minute}[level],
						!isBroken(repository) || age < from || age >= until
				}
				healthy := map[string]bool{}
				s.seen = func(br *aretev1alpha1.BackupRepository) {
					c := find(br, aretev1alpha1.ConditionHealthy)
					if c.Status != metav1.ConditionTrue && healthy[br.Name] && !isBroken(br.Name) {
						t.Fatalf("%s after %s: %s: %s", br.Name, time.Since(begin), c.Reason, c.Message)
					}
					healthy[br.Name] = c.Status == metav1.ConditionTrue
				}

				s.play(until)
				for name, br := range s.repositories {
					if healthy[name] == isBroken(name) {
						t.Errorf("%s: healthy = %v", name, healthy[name])
					}
					for _, l := range validationLevels(br)[:2] {
						if c := find(br, l.condition); isBroken(name) && (c.Status != metav1.ConditionUnknown ||
							c.Reason != aretev1alpha1.ReasonValidatorImagePullFailed) {
							t.Errorf("%s: %s = %s/%s: %s", name, l.condition, c.Status, c.Reason, c.Message)
						}
					}
				}

				s.play(8 * time.Hour)
				for name, ok := range healthy {
					if !ok {
						t.Errorf("%s did not recover", name)
					}
				}
			})
		})
	}
}

// After an installation everything is due at once. The first metadata checks go
// first, then the first sampled retrievals, then the first full retrievals.
// Those take long, and nothing that was proven good may expire meanwhile.
func TestSchedule_FirstRunsGoLevelByLevel(t *testing.T) {
	const repositories = 30
	synctest.Test(t, func(t *testing.T) {
		s := newSchedule(t, 1, repositories)
		for _, br := range s.repositories {
			br.Spec.FullRetrievalInterval = &metav1.Duration{Duration: 7 * 24 * time.Hour}
			br.Spec.FullRetrievalStorageClass = new("standard")
			br.Spec.FullRetrievalPVCSize = new(resource.MustParse("1Gi"))
		}
		s.run = func(_, level string) (time.Duration, bool) {
			return map[string]time.Duration{
				labelLevelE2: 2 * time.Minute, labelLevelE3: 4 * time.Minute, labelLevelE4: 40 * time.Minute,
			}[level], true
		}
		s.seen = func(br *aretev1alpha1.BackupRepository) {
			for _, l := range validationLevels(br) {
				if c := find(br, l.condition); c.Reason == aretev1alpha1.ReasonValidationOverdue {
					t.Fatalf("%s: %s: %s", br.Name, l.condition, c.Message)
				}
			}
		}
		s.play(48 * time.Hour)

		var order []string // the level of the first Job of each repository and level
		seen := map[string]bool{}
		for _, job := range s.started {
			if _, level, _ := strings.Cut(job, " "); !seen[job] {
				seen[job] = true
				order = append(order, level)
			}
		}
		if len(order) != 3*repositories || !slices.IsSorted(order) {
			t.Errorf("first runs = %v", order)
		}
	})
}

// A level with a short interval is due again at every turn of its repository
// when the queue is busy. The other levels get their turns all the same.
func TestSchedule_FrequentLevelDoesNotStarveOthers(t *testing.T) {
	for _, tc := range []struct {
		limit  int
		e2, e3 time.Duration // how long a run takes
	}{{1, 2 * time.Minute, 4 * time.Minute}, {4, 9 * time.Minute, 10 * time.Minute}} {
		t.Run(fmt.Sprintf("limit %d", tc.limit), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, begin := newSchedule(t, tc.limit, 30), time.Now()
				for _, br := range s.repositories {
					br.Spec.MetadataValidationInterval.Duration = time.Hour
				}
				s.run = func(_, level string) (time.Duration, bool) {
					return map[string]time.Duration{labelLevelE2: tc.e2, labelLevelE3: tc.e3}[level], true
				}
				healthy := map[string]bool{}
				s.seen = func(br *aretev1alpha1.BackupRepository) {
					c := find(br, aretev1alpha1.ConditionHealthy)
					if c.Status != metav1.ConditionTrue && healthy[br.Name] {
						t.Fatalf("%s after %s: %s: %s", br.Name, time.Since(begin), c.Reason, c.Message)
					}
					healthy[br.Name] = c.Status == metav1.ConditionTrue
				}
				s.play(72 * time.Hour)
				for name, ok := range healthy {
					if !ok {
						t.Errorf("%s was never healthy", name)
					}
				}
			})
		})
	}
}

func TestLevelOrder(t *testing.T) {
	now := time.Now()
	ago := func(d time.Duration) *metav1.Time { return &metav1.Time{Time: now.Add(-d)} }
	never := (*metav1.Time)(nil)
	for _, tc := range []struct {
		name       string
		e2, e3, e4 *metav1.Time // the last good run, each interval is six hours
		ended      string       // the level of a Job that ended an hour ago and is not in the status yet
		want       string
	}{
		{"nothing ran yet", never, never, never, "", "e2 e3 e4"},
		{"first E3 after the first E2", ago(7 * time.Hour), never, never, "", "e3 e2 e4"},
		{"first E4 goes last", ago(7 * time.Hour), ago(8 * time.Hour), never, "", "e3 e2 e4"},
		{"due longest", ago(7 * time.Hour), ago(8 * time.Hour), ago(9 * time.Hour), "", "e4 e3 e2"},
		{"due at the same time", ago(7 * time.Hour), ago(7 * time.Hour), ago(7 * time.Hour), "", "e2 e3 e4"},
		{"only E3 is due", ago(time.Hour), ago(7 * time.Hour), ago(time.Hour), "", "e3 e2 e4"},
		{"E3 has just run", ago(7 * time.Hour), ago(8 * time.Hour), ago(time.Hour), labelLevelE3, "e2 e3 e4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			br := jobTestRepository()
			six := metav1.Duration{Duration: 6 * time.Hour}
			br.Spec.MetadataValidationInterval, br.Spec.SampledRetrievalInterval, br.Spec.FullRetrievalInterval = six, &six, &six
			st := &br.Status
			st.VerifiedLastValidationAt, st.VerifiedLastSuccessfulValidationAt = tc.e2, tc.e2
			st.VerifiedLastSampledRetrievalAt, st.VerifiedLastSuccessfulSampledRetrievalAt = tc.e3, tc.e3
			if tc.e4 != nil {
				st.LastFullRetrieval = &aretev1alpha1.FullRetrievalStatus{CompletedAt: *tc.e4}
				st.VerifiedLastSuccessfulFullRetrievalAt = tc.e4
			}
			var jobs []batchv1.Job
			if tc.ended != "" {
				job := batchv1.Job{}
				job.Labels = map[string]string{labelLevel: tc.ended}
				job.Status.CompletionTime = ago(time.Hour)
				job.Status.Conditions = []batchv1.JobCondition{
					{Type: batchv1.JobComplete, Status: corev1.ConditionTrue, LastTransitionTime: *ago(time.Hour)}}
				jobs = append(jobs, job)
			}
			if got := strings.Join(levelOrder(br, jobs, now), " "); got != tc.want {
				t.Errorf("order = %s, want %s", got, tc.want)
			}
		})
	}
}
