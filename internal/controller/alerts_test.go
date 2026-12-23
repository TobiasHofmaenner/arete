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
	"os"
	"path/filepath"
	"regexp"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/config"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

const chartAlerts = "../../dist/chart/templates/prometheus/rules.yaml"

// The alert AreteNotRunning looks for a metric of controller-runtime, whose
// name arete does not control. If a new version renamed it, or the controller
// got another name, the alert would fire on every healthy installation that
// has no BackupRepository.
var _ = Describe("The alert AreteNotRunning", func() {
	It("looks for a metric that the manager exports without any BackupRepository", func() {
		rules, err := os.ReadFile(filepath.FromSlash(chartAlerts))
		Expect(err).NotTo(HaveOccurred())
		selector := regexp.MustCompile(`absent\(\s*(\w+)\{controller="(\w+)"\}`).FindStringSubmatch(string(rules))
		Expect(selector).To(HaveLen(3))
		metric, controller := selector[1], selector[2]

		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:     scheme.Scheme,
			Cache:      CacheOptions(),
			Client:     ClientOptions(),
			Metrics:    metricsserver.Options{BindAddress: "0"},
			Controller: config.Controller{SkipNameValidation: new(true)},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect((&BackupRepositoryConditionalReconciler{
			Client: mgr.GetClient(), Scheme: mgr.GetScheme(),
		}).SetupWithManager(mgr)).To(Succeed())

		managerCtx, stop := context.WithCancel(ctx)
		stopped := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(stopped)
			Expect(mgr.Start(managerCtx)).To(Succeed())
		}()
		defer func() {
			stop()
			<-stopped
		}()

		Eventually(func() []string {
			families, err := ctrlmetrics.Registry.Gather()
			Expect(err).NotTo(HaveOccurred())
			var controllers []string
			for _, family := range families {
				if family.GetName() != metric {
					continue
				}
				for _, m := range family.GetMetric() {
					for _, label := range m.GetLabel() {
						if label.GetName() == "controller" {
							controllers = append(controllers, label.GetValue())
						}
					}
				}
			}
			return controllers
		}, 30*time.Second).Should(ContainElement(controller))
	})
})
