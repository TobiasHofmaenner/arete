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
	"net/url"
	"slices"
	"strings"

	batchv1 "k8s.io/api/batch/v1"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// repositoryLocation identifies the repository a spec points at: format,
// endpoint, bucket and prefix. Two specs with the same value describe the
// same repository, whatever else differs (intervals, credentials, region).
//
// Spellings of the endpoint that mean the same server (upper case, the
// default port, a trailing slash) give the same value. User information in
// the endpoint is left out: the value is written to status and to Jobs.
func repositoryLocation(spec aretev1alpha1.BackupRepositorySpec) string {
	endpoint := strings.TrimRight(spec.S3.Endpoint, "/")
	if u, err := url.Parse(spec.S3.Endpoint); err == nil && u.Host != "" {
		scheme, host := strings.ToLower(u.Scheme), strings.ToLower(u.Host)
		if scheme == "https" {
			host = strings.TrimSuffix(host, ":443")
		}
		endpoint = scheme + "://" + host + strings.TrimRight(u.EscapedPath(), "/")
	}
	return string(spec.Format) + ":" + endpoint + "/" + spec.S3.Bucket + "/" + spec.S3.Prefix
}

// annotationLocation records on a validation Job which repository it checks,
// so a Job that was started before the location changed is not read as a
// result for the new location.
const annotationLocation = "arete.arete.io/location"

// jobsAtCurrentLocation returns the Jobs that validate the repository br
// points at now, without those that ended in the future and have been read:
// their times would make them look new every time.
//
// Jobs from versions of arete that did not set the annotation count as long
// as the location never changed: they are still running, or not read yet,
// when arete is upgraded.
func jobsAtCurrentLocation(br *aretev1alpha1.BackupRepository, jobs []batchv1.Job) []batchv1.Job {
	want := repositoryLocation(br.Spec)
	current := make([]batchv1.Job, 0, len(jobs))
	for i := range jobs {
		got, recorded := jobs[i].Annotations[annotationLocation]
		if (got == want || (!recorded && br.Status.LocationChangedAt == nil)) &&
			!slices.Contains(br.Status.ReadFutureJobs, jobs[i].UID) {
			current = append(current, jobs[i])
		}
	}
	return current
}
