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
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestGuideNamesExistingTargets checks the commands in AGENTS.md: every make
// target exists, and none of them regenerates the hand-written Helm chart.
func TestGuideNamesExistingTargets(t *testing.T) {
	read := func(name string) string {
		b, err := os.ReadFile(filepath.Join("..", "..", name))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	guide, makefile := read("AGENTS.md"), read("Makefile")

	commands := regexp.MustCompile(`(?m)^make ([a-z0-9 -]+)`).FindAllStringSubmatch(guide, -1)
	if len(commands) == 0 {
		t.Fatal("no make command found")
	}
	for _, c := range commands {
		for target := range strings.FieldsSeq(c[1]) {
			if !strings.Contains(makefile, "\n"+target+":") {
				t.Errorf("AGENTS.md names the make target %q, which does not exist", target)
			}
		}
	}
	if regexp.MustCompile(`(?m)^kubebuilder edit --plugins=helm`).MatchString(guide) {
		t.Error("AGENTS.md tells to run the helm plugin, which overwrites the chart")
	}
}
