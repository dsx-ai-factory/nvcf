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

package miniservice

import (
	"errors"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

const (
	// WorkerServiceAccountName is the fixed ServiceAccount that NVCF worker pods run as.
	// Each MiniService instance has its own namespace, so the name carries no instance suffix;
	// ICMS anchors worker identity to the namespace, the ServiceAccount UID, and the pod UID.
	WorkerServiceAccountName = "nvcf-worker"
	// WorkerServiceAccountPrefix is the legacy per-instance naming prefix. It is still reserved so
	// workload charts cannot use it.
	WorkerServiceAccountPrefix = "nvcf-worker-"
)

// WorkerSubject returns the Kubernetes subject of the worker ServiceAccount in namespace.
func WorkerSubject(namespace string) string {
	return fmt.Sprintf("system:serviceaccount:%s:%s", namespace, WorkerServiceAccountName)
}

// IsWorkerServiceAccountName reports whether name is reserved for worker identity.
func IsWorkerServiceAccountName(name string) bool {
	return name == WorkerServiceAccountName || strings.HasPrefix(name, WorkerServiceAccountPrefix)
}

// ValidateWorkloadObject rejects a workload (Helm chart) object that could assume or alter the
// worker identity: a pod template running as the worker ServiceAccount, an identity object that
// reuses its name, a RoleBinding that grants it permissions, or any object claiming to be NVCA
// infrastructure, in its own metadata or in a pod template. Kubernetes RBAC cannot express this
// restriction because it authorizes the creator of a Pod, not the ServiceAccount the Pod runs as.
func ValidateWorkloadObject(obj client.Object) error {
	if obj == nil {
		return nil
	}
	if nvcatypes.IsInfraOwnedObject(obj) {
		return fmt.Errorf("workload object %s/%s may not carry the %s annotation",
			obj.GetNamespace(), obj.GetName(), nvcatypes.InfraObjectAnnotationKey)
	}

	var ps *corev1.PodSpec
	// Template metadata is copied onto the objects the workload controllers create, so a template must not claim
	// to be NVCA infrastructure either.
	var templateMetas []metav1.ObjectMeta
	switch t := obj.(type) {
	case *corev1.Pod:
		// A server-side apply of a workload Pod with the utils pod's name would take over the utils pod, which can run
		// as the worker ServiceAccount, and replace its container images.
		if t.Name == common.UtilsPodName {
			return fmt.Errorf("workload Pod %s/%s uses the reserved utils pod name", t.Namespace, t.Name)
		}
		ps = &t.Spec
	case *corev1.ReplicationController:
		if t.Spec.Template == nil {
			return nil
		}
		ps, templateMetas = &t.Spec.Template.Spec, []metav1.ObjectMeta{t.Spec.Template.ObjectMeta}
	case *appsv1.Deployment:
		ps, templateMetas = &t.Spec.Template.Spec, []metav1.ObjectMeta{t.Spec.Template.ObjectMeta}
	case *appsv1.ReplicaSet:
		ps, templateMetas = &t.Spec.Template.Spec, []metav1.ObjectMeta{t.Spec.Template.ObjectMeta}
	case *appsv1.StatefulSet:
		ps, templateMetas = &t.Spec.Template.Spec, []metav1.ObjectMeta{t.Spec.Template.ObjectMeta}
	case *appsv1.DaemonSet:
		ps, templateMetas = &t.Spec.Template.Spec, []metav1.ObjectMeta{t.Spec.Template.ObjectMeta}
	case *batchv1.Job:
		ps, templateMetas = &t.Spec.Template.Spec, []metav1.ObjectMeta{t.Spec.Template.ObjectMeta}
	case *batchv1.CronJob:
		ps = &t.Spec.JobTemplate.Spec.Template.Spec
		templateMetas = []metav1.ObjectMeta{t.Spec.JobTemplate.ObjectMeta, t.Spec.JobTemplate.Spec.Template.ObjectMeta}
	case *corev1.ServiceAccount:
		if IsWorkerServiceAccountName(t.Name) {
			return fmt.Errorf("workload ServiceAccount %q uses a reserved worker identity name", t.Name)
		}
		return nil
	case *rbacv1.Role:
		if IsWorkerServiceAccountName(t.Name) {
			return fmt.Errorf("workload Role %q uses a reserved worker identity name", t.Name)
		}
		return nil
	case *rbacv1.RoleBinding:
		if IsWorkerServiceAccountName(t.Name) {
			return fmt.Errorf("workload RoleBinding %q uses a reserved worker identity name", t.Name)
		}
		for _, s := range t.Subjects {
			if bindsWorkerServiceAccount(s) {
				return fmt.Errorf("workload RoleBinding %q grants permissions to worker ServiceAccount %q",
					t.Name, s.Name)
			}
		}
		return nil
	case *unstructured.Unstructured:
		return validateUnstructuredWorkload(t)
	default:
		return nil
	}

	for _, m := range templateMetas {
		if m.Annotations[nvcatypes.InfraObjectAnnotationKey] != "" {
			return fmt.Errorf("workload object %s/%s may not carry the %s annotation in its template",
				obj.GetNamespace(), obj.GetName(), nvcatypes.InfraObjectAnnotationKey)
		}
	}
	// The API server copies the deprecated serviceAccount alias into serviceAccountName when that is empty.
	sa := ps.ServiceAccountName
	if sa == "" {
		sa = ps.DeprecatedServiceAccount
	}
	if IsWorkerServiceAccountName(sa) {
		return fmt.Errorf("workload pods may not use worker ServiceAccount %q", sa)
	}
	return nil
}

// validateUnstructuredWorkload checks an allowed extra kind, whose pod templates can sit at any path. It rejects
// any nested serviceAccountName or serviceAccount field that names a worker ServiceAccount and any nested
// annotations map that carries the NVCA infrastructure annotation.
func validateUnstructuredWorkload(u *unstructured.Unstructured) error {
	var walk func(v any) error
	walk = func(v any) error {
		switch t := v.(type) {
		case map[string]any:
			for k, val := range t {
				switch k {
				case "serviceAccountName", "serviceAccount":
					if sa, ok := val.(string); ok && IsWorkerServiceAccountName(sa) {
						return fmt.Errorf("workload object %s/%s may not use worker ServiceAccount %q",
							u.GetNamespace(), u.GetName(), sa)
					}
				case "annotations":
					if a, ok := val.(map[string]any); ok && a[nvcatypes.InfraObjectAnnotationKey] != nil {
						return fmt.Errorf("workload object %s/%s may not carry the %s annotation in its template",
							u.GetNamespace(), u.GetName(), nvcatypes.InfraObjectAnnotationKey)
					}
				}
				if err := walk(val); err != nil {
					return err
				}
			}
		case []any:
			for _, item := range t {
				if err := walk(item); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return walk(u.Object)
}

// bindsWorkerServiceAccount reports whether s names a worker ServiceAccount, as a ServiceAccount subject or as the
// User name Kubernetes gives that ServiceAccount (system:serviceaccount:<namespace>:<name>). Group subjects such as
// system:serviceaccounts:<namespace> are allowed: they grant the same permissions to every ServiceAccount of the
// namespace, so they give the worker nothing the chart's own ServiceAccounts lack.
func bindsWorkerServiceAccount(s rbacv1.Subject) bool {
	switch s.Kind {
	case rbacv1.ServiceAccountKind:
		return IsWorkerServiceAccountName(s.Name)
	case rbacv1.UserKind:
		rest, ok := strings.CutPrefix(s.Name, "system:serviceaccount:")
		if !ok {
			return false
		}
		_, name, ok := strings.Cut(rest, ":")
		return ok && IsWorkerServiceAccountName(name)
	default:
		return false
	}
}

// ValidateWorkloadObjects applies ValidateWorkloadObject to every object and joins the errors.
func ValidateWorkloadObjects(objs []client.Object) error {
	var errs []error
	for _, obj := range objs {
		if err := ValidateWorkloadObject(obj); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// BuildWorkerAuth builds the worker identity registration NVCA reports to ICMS for a MiniService
// instance. Only pods NVCA authored are included: they must carry the NVCA infra annotation, live
// in namespace, and run as the worker ServiceAccount. Selection is by ownership, never by
// ServiceAccount name or label alone, so a workload pod that binds the ServiceAccount is never
// registered. Returns nil when there is nothing to register.
func BuildWorkerAuth(namespace string, sa *corev1.ServiceAccount, pods ...*corev1.Pod) *nvcatypes.WorkerAuth {
	if sa == nil || sa.Name != WorkerServiceAccountName || sa.Namespace != namespace || sa.UID == "" {
		return nil
	}
	auth := &nvcatypes.WorkerAuth{
		Sub:       WorkerSubject(namespace),
		Namespace: namespace,
		SAuid:     string(sa.UID),
	}
	for _, p := range pods {
		if p == nil || p.Namespace != namespace || p.UID == "" ||
			p.Spec.ServiceAccountName != WorkerServiceAccountName || !nvcatypes.IsInfraOwnedObject(p) {
			continue
		}
		auth.WorkerIdentifiers = append(auth.WorkerIdentifiers, nvcatypes.WorkerIdentifier{
			Name: p.Name,
			UID:  string(p.UID),
		})
	}
	if len(auth.WorkerIdentifiers) == 0 {
		return nil
	}
	return auth
}
