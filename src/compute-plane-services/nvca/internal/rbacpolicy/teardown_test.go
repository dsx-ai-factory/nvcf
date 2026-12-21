/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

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

package rbacpolicy

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/utils/ptr"
)

var storageRequests = schema.GroupVersionResource{Group: "nvca.nvcf.nvidia.io", Version: "v1", Resource: "storagerequests"}

// TestNamespaceTeardown covers a function namespace being deleted. The
// namespace controller removes the agent's RoleBinding before the agent
// clears the finalizer on its StorageRequest. The guard reads ownership from
// the namespace's mark, not RBAC, so the agent still finishes its own objects
// there, and only in namespaces NVCA marked.
func TestNamespaceTeardown(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx

	ext, err := apiextensionsclient.NewForConfig(b.cfg)
	b.must(err)
	_, err = ext.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, storageRequestCRD(), metav1.CreateOptions{})
	b.must(err)
	admin, err := dynamic.NewForConfig(b.cfg)
	b.must(err)
	agent, err := dynamic.NewForConfig(b.configAs(agentUser()))
	b.must(err)

	const (
		terminating = "sr-teardown"   // a function namespace being deleted
		live        = "sr-live"       // a function namespace the agent holds no binding in
		foreign     = "team-teardown" // someone else's namespace being deleted
	)
	for ns, labels := range map[string]map[string]string{
		terminating: {witKey: "miniservice"},
		live:        {witKey: "miniservice"},
		foreign:     nil,
	} {
		_, err := b.admin.CoreV1().Namespaces().Create(ctx,
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: labels}}, metav1.CreateOptions{})
		b.must(err)
		waitFor(t, func() error {
			_, err := admin.Resource(storageRequests).Namespace(ns).Create(ctx, storageRequest(), metav1.CreateOptions{})
			return err
		})
	}
	// envtest runs no namespace controller, so a deleted namespace stays in
	// Terminating with its content in place, as it does while the agent
	// still holds a finalizer.
	for _, ns := range []string{terminating, foreign} {
		b.must(b.admin.CoreV1().Namespaces().Delete(ctx, ns, metav1.DeleteOptions{}))
	}

	removeFinalizer := func(ns string) error {
		_, err := agent.Resource(storageRequests).Namespace(ns).Patch(ctx, "shared-storage", types.MergePatchType,
			[]byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{DryRun: []string{metav1.DryRunAll}})
		return err
	}
	t.Run("agent removes its finalizer in its terminating function namespace", func(t *testing.T) {
		allowed(t, removeFinalizer(terminating))
	})
	t.Run("agent deletes its StorageRequest in its terminating function namespace", func(t *testing.T) {
		allowed(t, agent.Resource(storageRequests).Namespace(terminating).Delete(ctx, "shared-storage", deleteDryRun))
	})
	t.Run("agent writes in a function namespace it marked, before binding itself", func(t *testing.T) {
		allowed(t, removeFinalizer(live))
	})
	t.Run("agent may not write in another terminating namespace", func(t *testing.T) {
		deniedByGuard(t, removeFinalizer(foreign))
	})
}

func storageRequestCRD() *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: storageRequests.Resource + "." + storageRequests.Group},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: storageRequests.Group,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Plural: storageRequests.Resource, Kind: "StorageRequest"},
			Scope: apiextensionsv1.NamespaceScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name: storageRequests.Version, Served: true, Storage: true,
				Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
					Type: "object", XPreserveUnknownFields: ptr.To(true)}},
			}},
		},
	}
}

// storageRequest mirrors the shared-storage request NVCA creates in a
// function namespace, with the finalizer its storage controller adds.
func storageRequest() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": storageRequests.GroupVersion().String(),
		"kind":       "StorageRequest",
		"metadata": map[string]any{
			"name":       "shared-storage",
			"finalizers": []any{"nvca.nvcf.nvidia.io/storage-request-finalizer"},
		},
		"spec": map[string]any{"type": "SMB"},
	}}
}
