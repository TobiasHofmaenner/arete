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
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// Text that arete did not write itself (validator output, messages of the
// API server, the kubelet or an admission webhook) ends up in conditions,
// events and logs. All of it goes through this file first.

const redacted = "[redacted]"

var (
	// user:password@ in a URL.
	urlUserInfo = regexp.MustCompile(`(://)[^/@\s"']+@`)
	// The query of a URL can hold a signature or a token.
	urlQuery = regexp.MustCompile(`(://[^\s"'?]+\?)[^\s"']+`)
	// NAME=value and NAME: value for environment variables with a telling name.
	secretEnv = regexp.MustCompile(
		`\b([A-Z][A-Z0-9_]*(?:SECRET|PASSWORD|PASSPHRASE|TOKEN|KEY|CREDENTIALS?)(?:_[A-Z0-9_]+)?["']?\s*[=:]\s*)("[^"]*"|'[^']*'|[^\s,;]+)`)
	// password=value, token=value and so on in any case.
	secretAssignment = regexp.MustCompile(
		`(?i)\b((?:[a-z0-9_-]*(?:secret|password|passphrase|token))=)("[^"]*"|'[^']*'|[^\s,;&]+)`)
	bearerToken = regexp.MustCompile(`(?i)\b(bearer\s+)[a-z0-9+/=._~-]{8,}`)
)

// redact removes the given secret values from text, and anything that looks
// like a credential. It must run before the text is shortened: half a
// secret would no longer be recognised.
func redact(text string, secrets []string) string {
	// Longest first, so a value that contains another one is removed whole.
	values := slices.Clone(secrets)
	slices.SortFunc(values, func(a, b string) int { return len(b) - len(a) })
	for _, v := range values {
		for line := range strings.SplitSeq(v, "\n") {
			if line = strings.TrimSpace(line); line == "" {
				continue
			}
			text = strings.ReplaceAll(text, line, redacted)
			text = strings.ReplaceAll(text, url.QueryEscape(line), redacted)
		}
	}
	text = urlUserInfo.ReplaceAllString(text, "${1}"+redacted+"@")
	text = urlQuery.ReplaceAllString(text, "${1}"+redacted)
	text = secretEnv.ReplaceAllString(text, "${1}"+redacted)
	text = secretAssignment.ReplaceAllString(text, "${1}"+redacted)
	return bearerToken.ReplaceAllString(text, "${1}"+redacted)
}

// shorten puts text on one line and cuts it to at most limit bytes, without
// splitting a character.
func shorten(text string, limit int) string {
	text = strings.Join(strings.Fields(strings.ToValidUTF8(text, "?")), " ")
	if len(text) <= limit {
		return text
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit] + "..."
}

// foreignMessageLimit caps a message of the API server or the kubelet inside
// a condition.
const foreignMessageLimit = 400

// secretValues returns every value a validator of br receives from a Secret.
// On an error the values found so far are returned with it.
func (r *BackupRepositoryReconciler) secretValues(
	ctx context.Context, br *aretev1alpha1.BackupRepository,
) ([]string, error) {
	var values []string
	var firstErr error
	read := map[string]*corev1.Secret{}
	for _, env := range credentialEnvVars(br.Spec) {
		ref := env.ValueFrom.SecretKeyRef
		secret, seen := read[ref.Name]
		if !seen {
			secret = &corev1.Secret{}
			key := types.NamespacedName{Namespace: br.Spec.S3.CredentialsSecret.Namespace, Name: ref.Name}
			if err := r.Get(ctx, key, secret); err != nil {
				secret = nil
				optional := ref.Optional != nil && *ref.Optional
				if firstErr == nil && (!optional || !apierrors.IsNotFound(err)) {
					firstErr = fmt.Errorf("read secret %s: %w", key, err)
				}
			}
			read[ref.Name] = secret
		}
		if secret != nil && len(secret.Data[ref.Key]) > 0 {
			values = append(values, string(secret.Data[ref.Key]))
		}
	}
	return values, firstErr
}

// cleanMessage prepares a message of the API server or the kubelet for a
// condition: these name objects and settings, and do not contain Secret data
// except by accident, so a Secret that cannot be read does not hide them.
func (r *BackupRepositoryReconciler) cleanMessage(
	ctx context.Context, br *aretev1alpha1.BackupRepository, text string,
) string {
	secrets, _ := r.secretValues(ctx, br)
	return shorten(redact(text, secrets), foreignMessageLimit)
}

// lastLogLine returns the last line of a validator's output for a condition.
// The validator holds the credentials, so its output is only shown when
// arete can read them and take them out.
func (r *BackupRepositoryReconciler) lastLogLine(
	ctx context.Context, br *aretev1alpha1.BackupRepository, logs string,
) string {
	secrets, err := r.secretValues(ctx, br)
	if err != nil {
		return "(not shown: arete could not read the Secrets it has to remove from the output)"
	}
	return lastLine(redact(logs, secrets))
}
