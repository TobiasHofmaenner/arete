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
	"testing"
	"time"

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
