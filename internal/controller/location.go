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
	"strings"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// repositoryLocation identifies the repository a spec points at: format,
// endpoint, bucket and prefix. Two specs with the same value describe the
// same repository, whatever else differs (intervals, credentials, region).
//
// Spellings of the endpoint that mean the same server (upper case, the
// default port, a trailing slash) give the same value. User information in
// the endpoint is left out: the value is written to status.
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
