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
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

func TestRepositoryLocation(t *testing.T) {
	base := jobTestRepository().Spec
	with := func(change func(*aretev1alpha1.BackupRepositorySpec)) aretev1alpha1.BackupRepositorySpec {
		s := *base.DeepCopy()
		change(&s)
		return s
	}
	const want = "restic:https://s3.example.com/backups/tenant/data"
	if got := repositoryLocation(base); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}

	same := map[string]aretev1alpha1.BackupRepositorySpec{
		"trailing slash": with(func(s *aretev1alpha1.BackupRepositorySpec) { s.S3.Endpoint = "https://s3.example.com/" }),
		"default port":   with(func(s *aretev1alpha1.BackupRepositorySpec) { s.S3.Endpoint = "https://s3.example.com:443" }),
		"upper case":     with(func(s *aretev1alpha1.BackupRepositorySpec) { s.S3.Endpoint = "HTTPS://S3.Example.com" }),
		"user info": with(func(s *aretev1alpha1.BackupRepositorySpec) {
			s.S3.Endpoint = "https://user:pass@s3.example.com"
		}),
		"another region":  with(func(s *aretev1alpha1.BackupRepositorySpec) { s.S3.Region = "eu-west-1" }),
		"rotated secret":  with(func(s *aretev1alpha1.BackupRepositorySpec) { s.S3.CredentialsSecret.Name = "creds-v2" }),
		"another cadence": with(func(s *aretev1alpha1.BackupRepositorySpec) { s.ProbeInterval.Duration = time.Hour }),
	}
	for name, spec := range same {
		if got := repositoryLocation(spec); got != want {
			t.Errorf("%s: got %q, want the same location %q", name, got, want)
		}
	}

	other := map[string]aretev1alpha1.BackupRepositorySpec{
		"endpoint": with(func(s *aretev1alpha1.BackupRepositorySpec) { s.S3.Endpoint = "https://s3.example.net" }),
		"port":     with(func(s *aretev1alpha1.BackupRepositorySpec) { s.S3.Endpoint = "https://s3.example.com:9000" }),
		"bucket":   with(func(s *aretev1alpha1.BackupRepositorySpec) { s.S3.Bucket = "backups-2" }),
		"prefix":   with(func(s *aretev1alpha1.BackupRepositorySpec) { s.S3.Prefix = "tenant/data-v2" }),
		"format":   with(func(s *aretev1alpha1.BackupRepositorySpec) { s.Format = aretev1alpha1.BackupFormatWalg }),
	}
	for name, spec := range other {
		if got := repositoryLocation(spec); got == want {
			t.Errorf("a different %s must be a different location", name)
		}
	}
}

func TestJobsAtCurrentLocation(t *testing.T) {
	br := jobTestRepository()
	job := func(name string, annotations map[string]string) batchv1.Job {
		j := batchv1.Job{}
		j.Name, j.Annotations = name, annotations
		return j
	}
	jobs := []batchv1.Job{
		job("current", map[string]string{annotationLocation: repositoryLocation(br.Spec)}),
		job("other", map[string]string{annotationLocation: "restic:https://s3.example.com/backups/old"}),
		job("unmarked", nil), // created before arete set the annotation
	}
	names := func(jobs []batchv1.Job) (out string) {
		for _, j := range jobs {
			out += j.Name + " "
		}
		return out
	}

	if got := names(jobsAtCurrentLocation(br, jobs)); got != "current unmarked " {
		t.Errorf("location never changed: got %q", got)
	}
	br.Status.LocationChangedAt = mtime(time.Now())
	if got := names(jobsAtCurrentLocation(br, jobs)); got != "current " {
		t.Errorf("an unmarked Job may have validated the old location; got %q", got)
	}
}

func TestSpawnedJobsNameTheirLocation(t *testing.T) {
	ctx := context.Background()
	br := jobTestRepository()
	class, size := "fast", resource.MustParse("10Gi")
	br.Spec.FullRetrievalStorageClass, br.Spec.FullRetrievalPVCSize = &class, &size
	r := jobTestReconciler(t)

	for level, spawn := range map[string]func() (*batchv1.Job, error){
		labelLevelE2: func() (*batchv1.Job, error) { return r.spawnE2Job(ctx, br) },
		labelLevelE3: func() (*batchv1.Job, error) { return r.spawnE3Job(ctx, br, nil) },
		labelLevelE4: func() (*batchv1.Job, error) { return r.spawnE4Job(ctx, br, true) },
	} {
		job, err := spawn()
		if err != nil {
			t.Fatalf("%s: %v", level, err)
		}
		if got := job.Annotations[annotationLocation]; got != repositoryLocation(br.Spec) {
			t.Errorf("%s: location = %q", level, got)
		}
	}
}
