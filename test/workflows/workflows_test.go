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

// Package workflows tests the parts of the GitHub workflows that nobody would
// notice when they break: they decide what is published and what is checked.
package workflows

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"sigs.k8s.io/yaml"
)

type step struct {
	Name string `json:"name"`
	If   string `json:"if"`
	Uses string `json:"uses"`
	Run  string `json:"run"`
}

// steps returns the steps of a job.
func steps(t *testing.T, workflow, job string) []step {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", workflow))
	if err != nil {
		t.Fatal(err)
	}
	var content struct {
		Jobs map[string]struct {
			Steps []step `json:"steps"`
		} `json:"jobs"`
	}
	if err := yaml.Unmarshal(b, &content); err != nil {
		t.Fatal(err)
	}
	if len(content.Jobs[job].Steps) == 0 {
		t.Fatalf("%s has no job %s", workflow, job)
	}
	return content.Jobs[job].Steps
}

// TestGeneratedFilesCheck runs the check of the Tests workflow in a repository
// of its own. git diff alone says nothing about a file that git does not know.
func TestGeneratedFilesCheck(t *testing.T) {
	all := steps(t, "test.yml", "test")
	check := all[len(all)-1]
	if check.Name != "Check generated files are committed" {
		t.Fatalf("the last step is %q", check.Name)
	}
	for name, tc := range map[string]struct {
		file   string
		passes bool
	}{
		"committed":            {"", true},
		"changed":              {"old.yaml", false},
		"new, not added":       {"crd/new.yaml", false},
		"ignored build output": {"cover.out", true},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			run := func(script string) (string, error) {
				cmd := exec.Command("bash", "-e", "-c", script)
				cmd.Dir = dir
				out, err := cmd.CombinedOutput()
				return string(out), err
			}
			if out, err := run(`git init -q . && echo '*.out' > .gitignore && echo a > old.yaml && git add . &&
				git -c user.name=t -c user.email=t@example.com -c commit.gpgsign=false commit -qm t && mkdir crd`); err != nil {
				t.Fatal(out)
			}
			if tc.file != "" {
				if err := os.WriteFile(filepath.Join(dir, tc.file), []byte("b\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if out, err := run(check.Run); (err == nil) != tc.passes {
				t.Errorf("passes: %t, want %t\n%s", err == nil, tc.passes, out)
			}
		})
	}
}
