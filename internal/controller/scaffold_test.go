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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

// customResource is the part of a CRD that the tests below compare with.
type customResource struct {
	Spec struct {
		Names struct{ Kind, Plural string }
		Scope string
	}
}

// customResources returns the CRDs that controller-gen wrote.
func customResources(t *testing.T) []customResource {
	t.Helper()
	files, err := filepath.Glob("../../config/crd/bases/*.yaml")
	if err != nil || len(files) == 0 {
		t.Fatalf("no CRDs found: %v", err)
	}
	crds := make([]customResource, len(files))
	for i, file := range files {
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if err := yaml.Unmarshal(b, &crds[i]); err != nil || crds[i].Spec.Names.Kind == "" {
			t.Fatalf("%s: %+v, %v", file, crds[i], err)
		}
	}
	return crds
}

// TestHelperRoles_CoverEveryKind: the roles for users are written by hand, so
// they do not follow a kind that is renamed, added or removed.
func TestHelperRoles_CoverEveryKind(t *testing.T) {
	crds := customResources(t)
	want := make([]string, 0, 3*len(crds))
	for _, crd := range crds {
		plural := crd.Spec.Names.Plural
		want = append(want, plural+" admin", plural+" editor", plural+" viewer")
	}
	slices.Sort(want)
	for _, dir := range []string{"../../config/rbac", "../../dist/chart/templates/rbac"} {
		var got []string
		for _, level := range []string{"admin", "editor", "viewer"} {
			files, err := filepath.Glob(filepath.Join(dir, "*_"+level+"_role.yaml"))
			if err != nil {
				t.Fatal(err)
			}
			for _, file := range files {
				b, err := os.ReadFile(file)
				if err != nil {
					t.Fatal(err)
				}
				_, text, _ := strings.Cut(string(b), "\nrules:\n")
				text, _, _ = strings.Cut(text, "{{-") // the end of the condition in the chart
				var rules []rbacv1.PolicyRule
				if err := yaml.Unmarshal([]byte(text), &rules); err != nil || len(rules) == 0 {
					t.Fatalf("%s: no rules: %v", file, err)
				}
				got = append(got, rules[0].Resources[0]+" "+level)
			}
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("%s has roles for %v, want %v", dir, got, want)
		}
	}
}

// TestProjectFile_ListsEveryKind: kubebuilder reads PROJECT when it scaffolds.
func TestProjectFile_ListsEveryKind(t *testing.T) {
	b, err := os.ReadFile("../../PROJECT")
	if err != nil {
		t.Fatal(err)
	}
	var project struct {
		Resources []struct {
			Kind string `json:"kind"`
			API  struct {
				Namespaced bool `json:"namespaced"`
			} `json:"api"`
		} `json:"resources"`
	}
	if err := yaml.Unmarshal(b, &project); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, r := range project.Resources {
		got[r.Kind] = r.API.Namespaced
	}
	crds := customResources(t)
	for _, crd := range crds {
		namespaced, found := got[crd.Spec.Names.Kind]
		if want := crd.Spec.Scope == "Namespaced"; !found || namespaced != want {
			t.Errorf("PROJECT lacks %s with namespaced: %t", crd.Spec.Names.Kind, want)
		}
	}
	if len(got) != len(crds) {
		t.Errorf("PROJECT lists %v, but there are %d CRDs", got, len(crds))
	}
}
