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
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
)

// CacheOptions limits what the manager keeps in memory. A watch without
// restrictions caches every object of its kind in the cluster.
//
//   - Jobs: only those labelled as arete's.
//   - Secrets and ConfigMaps: the controllers watch their metadata to react to
//     a change, and need no more than namespace and name for that.
func CacheOptions() cache.Options {
	return cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&batchv1.Job{}:      {Label: validationJobSelector()},
			&corev1.Secret{}:    {Transform: keepIdentityOnly},
			&corev1.ConfigMap{}: {Transform: keepIdentityOnly},
		},
	}
}

// ClientOptions makes the manager's client read these kinds from the API
// server whenever they are needed, instead of starting a cluster-wide watch on
// the first read. The content of Secrets is therefore never kept in memory
// beyond the reconcile that uses it.
func ClientOptions() client.Options {
	return client.Options{
		Cache: &client.CacheOptions{
			DisableFor: []client.Object{
				&corev1.Secret{}, &corev1.ConfigMap{}, &corev1.Pod{}, &corev1.PersistentVolumeClaim{},
			},
		},
	}
}

// defaultReconcileTimeout is ample for a reconcile that only talks to the API
// server, which by default ends a request after a minute.
const defaultReconcileTimeout = 5 * time.Minute

// ControllerOptions returns the defaults of all controllers. A reconcile
// without a time limit could occupy its worker for ever.
func ControllerOptions() config.Controller {
	return config.Controller{ReconciliationTimeout: defaultReconcileTimeout}
}

// validationJobSelector selects the Jobs that carry arete's repository label.
func validationJobSelector() labels.Selector {
	requirement, err := labels.NewRequirement(labelOwnerName, selection.Exists, nil)
	if err != nil {
		panic(err) // the label key is a constant
	}
	return labels.NewSelector().Add(*requirement)
}

// keepIdentityOnly drops labels, annotations and managed fields. The
// last-applied-configuration annotation can hold the whole Secret in plain
// text, so "metadata only" is not enough to keep secrets out of the cache.
func keepIdentityOnly(obj any) (any, error) {
	if o, ok := obj.(metav1.Object); ok {
		o.SetManagedFields(nil)
		o.SetAnnotations(nil)
		o.SetLabels(nil)
	}
	return obj, nil
}
