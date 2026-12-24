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
	"regexp"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// What a new user copies has to work: the examples in the README and the
// samples are sent to a real API server, which knows the validation rules.
var _ = Describe("The documented examples", func() {
	yamlBlock := regexp.MustCompile("(?ms)^```yaml\n(.*?)^```")

	// accepted returns the kinds among the documents that belong to arete, after
	// the API server has accepted each of them.
	accepted := func(documents ...string) []string {
		GinkgoHelper()
		var kinds []string
		for _, document := range documents {
			obj := &unstructured.Unstructured{}
			Expect(yaml.Unmarshal([]byte(document), &obj.Object)).To(Succeed(), document)
			if obj.GroupVersionKind().Group != aretev1alpha1.GroupVersion.Group {
				continue
			}
			if obj.GetNamespace() != "" {
				obj.SetNamespace("default") // the one of the example does not exist here
			}
			// Strict, like kubectl: an unknown or misspelt field is an error.
			Expect(k8sClient.Create(ctx, obj, client.DryRunAll, client.FieldValidation(metav1.FieldValidationStrict))).
				To(Succeed(), document)
			kinds = append(kinds, obj.GetKind())
		}
		return kinds
	}

	It("in the README are accepted by the API server", func() {
		readme, err := os.ReadFile(filepath.Join("..", "..", "README.md"))
		Expect(err).NotTo(HaveOccurred())
		blocks := yamlBlock.FindAllStringSubmatch(string(readme), -1)
		documents := make([]string, 0, len(blocks))
		for _, block := range blocks {
			documents = append(documents, strings.Split(block[1], "\n---\n")...)
		}
		Expect(accepted(documents...)).To(ConsistOf("BackupRepository", "BackupRepositoryConditional"))
	})

	It("in config/samples are accepted by the API server", func() {
		var kustomization struct{ Resources []string }
		read := func(name string) []byte {
			b, err := os.ReadFile(filepath.Join("..", "..", "config", "samples", name))
			Expect(err).NotTo(HaveOccurred())
			return b
		}
		Expect(yaml.Unmarshal(read("kustomization.yaml"), &kustomization)).To(Succeed())
		documents := make([]string, 0, len(kustomization.Resources))
		for _, name := range kustomization.Resources {
			documents = append(documents, string(read(name)))
		}
		Expect(accepted(documents...)).To(ConsistOf("BackupRepository", "BackupRepositoryConditional"))
	})

	// "7d" is the obvious thing to write, and the API server cannot convert it.
	// Its error quotes the message of the rule, so that one has to help.
	It("have intervals whose notation is explained when somebody writes days", func() {
		sample, err := os.ReadFile("../../config/samples/arete_v1alpha1_backuprepository.yaml")
		Expect(err).NotTo(HaveOccurred())
		for _, field := range []string{"sampledRetrievalInterval", "fullRetrievalInterval", "maxBackupLag"} {
			obj := &unstructured.Unstructured{}
			Expect(yaml.Unmarshal(sample, &obj.Object)).To(Succeed())
			Expect(unstructured.SetNestedField(obj.Object, "7d", "spec", field)).To(Succeed())
			err := k8sClient.Create(ctx, obj, client.DryRunAll)
			Expect(err).To(MatchError(ContainSubstring("there is no unit for days")), field)
		}
	})
})
