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

package workflows

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// A version is published when its tag is set. Until then nobody gets an
// artifact that is not signed yet, and afterwards a rerun must not build
// another one for the same version.
func TestRelease_TagComesLastAndIsNotMoved(t *testing.T) {
	const onlyIfNew = "steps.published.outputs.digest == ''"
	for _, job := range []string{"image", "chart"} {
		all := steps(t, "release.yaml", job)
		index := func(what string, match func(step) bool) int {
			i := slices.IndexFunc(all, match)
			if i < 0 {
				t.Fatalf("%s: no step to %s", job, what)
			}
			return i
		}
		runs := func(command string) func(step) bool {
			return func(s step) bool { return strings.Contains(s.Run, command) }
		}
		order := []int{
			index("look for the version", runs("digest=$(hack/published-digest.sh")),
			index("sign", runs("cosign sign")),
			index("attest", func(s step) bool { return strings.HasPrefix(s.Uses, "actions/attest@") }),
			index("check the signature", runs("cosign verify")),
			index("set the version tag", runs("${REPOSITORY}:${VERSION}")),
		}
		if !slices.IsSorted(order) || order[4] != len(all)-1 {
			t.Errorf("%s: look up, sign, attest, check and tag are the steps %v of %d", job, order, len(all))
		}
		// helm cannot push without the tag.
		if i := slices.IndexFunc(all, runs("oci://${REPOSITORY")); i >= 0 {
			t.Errorf("%s: %q publishes the chart unsigned", job, all[i].Name)
		}
		for _, s := range all[order[0]+1 : order[3]] {
			if s.If != onlyIfNew && !strings.HasPrefix(s.Uses, "docker/metadata-action@") {
				t.Errorf("%s: %q also runs when the version is published", job, s.Name)
			}
		}
	}
}

// TestPublishedDigest: a registry that gives no clear answer must not count as
// "this version is free".
func TestPublishedDigest(t *testing.T) {
	const digest = "sha256:55fe65b3b2ed1a5a123121901329356b123a1f121c7f0784e6cdeef3d84f4d06"
	registry := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/token" && r.FormValue("scope") == "repository:owner/charts/name:pull":
			_, _ = w.Write([]byte(`{"token":"t"}`))
		case r.Header.Get("Authorization") != "Bearer t" || !strings.Contains(r.Header.Get("Accept"), "image.index"):
			w.WriteHeader(http.StatusUnauthorized)
		case r.URL.Path == "/v2/owner/charts/name/manifests/1.2.3":
			w.Header().Set("Docker-Content-Digest", digest)
		case r.URL.Path == "/v2/owner/charts/name/manifests/1.2.4":
			w.WriteHeader(http.StatusNotFound)
		case r.URL.Path == "/v2/owner/charts/name/manifests/no-digest":
		default:
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	defer registry.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(
		&pem.Block{Type: "CERTIFICATE", Bytes: registry.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name, version, want string
		fails               bool
	}{
		{"owner/charts/name", "1.2.3", digest, false},
		{"owner/charts/name", "1.2.4", "", false},
		{"owner/charts/name", "forbidden", "", true},
		{"owner/charts/name", "no-digest", "", true},
		{"owner/other", "1.2.4", "", true}, // no token
	} {
		cmd := exec.Command("../../hack/published-digest.sh",
			strings.TrimPrefix(registry.URL, "https://")+"/"+tc.name, tc.version)
		cmd.Env = append(os.Environ(), "CURL_CA_BUNDLE="+ca)
		out, err := cmd.Output()
		if got := strings.TrimSpace(string(out)); got != tc.want || (err != nil) != tc.fails {
			t.Errorf("%s:%s: got %q, error %v; want %q, failure %t", tc.name, tc.version, got, err, tc.want, tc.fails)
		}
	}
}
