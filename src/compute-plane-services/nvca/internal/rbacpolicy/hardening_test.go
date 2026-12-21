/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package rbacpolicy

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

var updateDryRunOpts = metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}}

// TestWebhookInfrastructure covers what serves NVCA's mutating webhooks. The
// webhooks change pods that controllers create, which the guard does not
// check, so the agent may not change their Deployment, Service, endpoints, or
// certificates, or put a pod behind their Service.
func TestWebhookInfrastructure(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	agent, operator := b.as(agentUser()), b.as(operatorUser())
	_, err := operator.AppsV1().Deployments(systemNS).Create(ctx, agentDeployment(false), metav1.CreateOptions{})
	allowed(t, err)
	_, err = b.admin.CoreV1().Services(systemNS).Create(ctx, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "nvca"},
		Spec: corev1.ServiceSpec{Selector: systemNSLabels(),
			Ports: []corev1.ServicePort{{Name: "webhook", Port: 8443}}},
	}, metav1.CreateOptions{})
	allowed(t, err)
	waitFor(t, func() error {
		_, err := agent.CoreV1().ConfigMaps(systemNS).Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "ready"}}, dryRun())
		return err
	})

	t.Run("the agent still writes its ordinary objects there", func(t *testing.T) {
		_, err := agent.CoreV1().Secrets(systemNS).Create(ctx, secret("registration"), dryRun())
		allowed(t, err)
		_, err = agent.BatchV1().CronJobs(systemNS).Create(ctx, credentialCronJob(), dryRun())
		allowed(t, err)
	})
	t.Run("may not change its Deployment", func(t *testing.T) {
		d, err := b.admin.AppsV1().Deployments(systemNS).Get(ctx, "nvca", metav1.GetOptions{})
		allowed(t, err)
		d.Spec.Template.Spec.Containers[0].Image = "example.invalid/other:1"
		_, err = agent.AppsV1().Deployments(systemNS).Update(ctx, d, updateDryRunOpts)
		deniedByGuard(t, err)
	})
	t.Run("may not change its Service", func(t *testing.T) {
		svc, err := b.admin.CoreV1().Services(systemNS).Get(ctx, "nvca", metav1.GetOptions{})
		allowed(t, err)
		svc.Spec.Selector = map[string]string{"app": "other"}
		_, err = agent.CoreV1().Services(systemNS).Update(ctx, svc, updateDryRunOpts)
		deniedByGuard(t, err)
	})
	t.Run("may not write endpoints", func(t *testing.T) {
		_, err := agent.DiscoveryV1().EndpointSlices(systemNS).Create(ctx, &discoveryv1.EndpointSlice{
			ObjectMeta:  metav1.ObjectMeta{Name: "nvca-extra", Labels: map[string]string{"kubernetes.io/service-name": "nvca"}},
			AddressType: discoveryv1.AddressTypeIPv4,
		}, dryRun())
		denied(t, err)
	})
	t.Run("may not write the serving certificate", func(t *testing.T) {
		s := secret("nvca-webhook-tls-server-certs")
		_, err := agent.CoreV1().Secrets(systemNS).Create(ctx, s, dryRun())
		deniedByGuard(t, err)
	})
	t.Run("may not put a pod behind the Service", func(t *testing.T) {
		job := credentialInitJob()
		job.Spec.Template.Labels = systemNSLabels()
		_, err := agent.BatchV1().Jobs(systemNS).Create(ctx, job, dryRun())
		deniedByGuard(t, err)
	})
	// The Service selects pods by its three labels whatever other labels they
	// carry, such as a workload type.
	withWorkloadType := func() map[string]string {
		l := systemNSLabels()
		l[witKey] = "miniservice"
		return l
	}
	t.Run("may not put a pod with extra labels behind the Service", func(t *testing.T) {
		job := credentialInitJob()
		job.Spec.Template.Labels = withWorkloadType()
		_, err := agent.BatchV1().Jobs(systemNS).Create(ctx, job, dryRun())
		deniedByGuard(t, err)
	})
	t.Run("may not relabel a pod with extra labels to join the Service", func(t *testing.T) {
		pod := containerFunctionPod(t)
		pod.Name, pod.Namespace = "cred-init-y", systemNS
		pod.Spec.ServiceAccountName = "nvca"
		_, err := b.admin.CoreV1().Pods(systemNS).Create(ctx, pod, metav1.CreateOptions{})
		allowed(t, err)
		live, err := b.admin.CoreV1().Pods(systemNS).Get(ctx, pod.Name, metav1.GetOptions{})
		allowed(t, err)
		live.Labels = withWorkloadType()
		_, err = agent.CoreV1().Pods(systemNS).Update(ctx, live, updateDryRunOpts)
		deniedByGuard(t, err)
	})
	// The endpoints of the Service follow the addresses in its pods' status,
	// so the agent may not write a selected pod's status. The kubelet, which
	// reports pod status, is not an NVCA identity.
	t.Run("pod status", func(t *testing.T) {
		serving := containerFunctionPod(t)
		serving.Name, serving.Namespace = "nvca-serving", systemNS
		serving.Labels = systemNSLabels()
		serving.Spec.ServiceAccountName = "nvca"
		serving.Spec.NodeName = "gpu-1"
		_, err := b.admin.CoreV1().Pods(systemNS).Create(ctx, serving, metav1.CreateOptions{})
		allowed(t, err)
		plain := containerFunctionPod(t)
		plain.Name, plain.Namespace = "plain", systemNS
		plain.Spec.ServiceAccountName = "nvca"
		_, err = b.admin.CoreV1().Pods(systemNS).Create(ctx, plain, metav1.CreateOptions{})
		allowed(t, err)
		withIP := func(name, ip string) *corev1.Pod {
			live, err := b.admin.CoreV1().Pods(systemNS).Get(ctx, name, metav1.GetOptions{})
			allowed(t, err)
			live.Status.PodIP = ip
			live.Status.PodIPs = []corev1.PodIP{{IP: ip}}
			return live
		}
		_, err = b.admin.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "test-nodes"},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "system:node"},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: "system:nodes"}},
		}, metav1.CreateOptions{})
		allowed(t, err)
		nodeCfg := rest.CopyConfig(b.cfg)
		nodeCfg.Impersonate = rest.ImpersonationConfig{UserName: "system:node:gpu-1",
			Groups: []string{"system:nodes", "system:authenticated"}}
		node, err := kubernetes.NewForConfig(nodeCfg)
		allowed(t, err)

		t.Run("the kubelet reports the serving pod's address", func(t *testing.T) {
			waitFor(t, func() error {
				_, err := node.CoreV1().Pods(systemNS).UpdateStatus(ctx, withIP("nvca-serving", "10.0.0.5"), updateDryRunOpts)
				return err
			})
		})
		t.Run("the agent may not change the serving pod's address", func(t *testing.T) {
			_, err := agent.CoreV1().Pods(systemNS).UpdateStatus(ctx, withIP("nvca-serving", "10.0.0.66"), updateDryRunOpts)
			deniedByGuard(t, err)
		})
		t.Run("the agent may still write another pod's status", func(t *testing.T) {
			_, err := agent.CoreV1().Pods(systemNS).UpdateStatus(ctx, withIP("plain", "10.0.0.7"), updateDryRunOpts)
			allowed(t, err)
		})
	})
	t.Run("may not relabel a pod to join the Service", func(t *testing.T) {
		pod := containerFunctionPod(t)
		pod.Name, pod.Namespace = "cred-init-x", systemNS
		pod.Spec.ServiceAccountName = "nvca"
		_, err := b.admin.CoreV1().Pods(systemNS).Create(ctx, pod, metav1.CreateOptions{})
		allowed(t, err)
		live, err := b.admin.CoreV1().Pods(systemNS).Get(ctx, pod.Name, metav1.GetOptions{})
		allowed(t, err)
		live.Labels = systemNSLabels()
		_, err = agent.CoreV1().Pods(systemNS).Update(ctx, live, updateDryRunOpts)
		deniedByGuard(t, err)
	})
}

// TestInstanceRoles covers the Roles the agent writes. They come from the
// instance Role template and may grant only its permissions on built-in
// resources, plus custom resources for allowed extra types. The agent may not
// change other Roles, and the operator writes none.
func TestInstanceRoles(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	agent, operator := b.as(agentUser()), b.as(operatorUser())
	const fn = "sr-roles"
	_, err := agent.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: fn, Labels: map[string]string{witKey: "miniservice"}}}, metav1.CreateOptions{})
	allowed(t, err)
	_, err = agent.RbacV1().RoleBindings(fn).Create(ctx, namespacedBinding(fn, agentSubject()), metav1.CreateOptions{})
	allowed(t, err)
	_, err = b.admin.RbacV1().Roles(requestsNS).Create(ctx, &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "team-role"},
		Rules:      []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get"}}},
	}, metav1.CreateOptions{})
	allowed(t, err)
	waitFor(t, func() error {
		_, err := agent.RbacV1().Roles(fn).Create(ctx, instanceRole(fn), dryRun())
		return err
	})

	t.Run("writes the instance Role", func(t *testing.T) {
		_, err := agent.RbacV1().Roles(fn).Create(ctx, instanceRole(fn), dryRun())
		allowed(t, err)
		r := instanceRole(requestsNS)
		r.Name = "mini-service-restrictions"
		_, err = agent.RbacV1().Roles(requestsNS).Create(ctx, r, dryRun())
		allowed(t, err)
	})
	// The instance Role as the template renders it with the chart's allowed
	// extra types, one in a built-in group and one in a custom group, written
	// by the agent. The agent holds those permissions, as the operator grants
	// them, so only the guard decides.
	extra := func(group, resource string) rbacv1.PolicyRule {
		return rbacv1.PolicyRule{APIGroups: []string{group}, Resources: []string{resource},
			Verbs: []string{"get", "list", "watch", "create", "update", "delete", "patch"}}
	}
	_, err = b.admin.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: "test-extra-types"},
		Rules: []rbacv1.PolicyRule{extra("policy", "poddisruptionbudgets"), extra("nvidia.com", "dynamographdeployments"),
			extra("networking.k8s.io", "ingresses"), extra("example.com", "widgets")},
	}, metav1.CreateOptions{})
	allowed(t, err)
	_, err = b.admin.RbacV1().RoleBindings(fn).Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "test-extra-types"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "test-extra-types"},
		Subjects:   []rbacv1.Subject{agentSubject()},
	}, metav1.CreateOptions{})
	allowed(t, err)
	withExtra := func(rules ...rbacv1.PolicyRule) *rbacv1.Role {
		r := instanceRole(fn)
		r.Rules = append(r.Rules, rules...)
		return r
	}
	t.Run("writes the instance Role with the allowed extra types", func(t *testing.T) {
		r := withExtra(extra("policy", "poddisruptionbudgets"), extra("nvidia.com", "dynamographdeployments"))
		waitFor(t, func() error {
			_, err := agent.RbacV1().Roles(fn).Create(ctx, r, dryRun())
			return err
		})
	})
	t.Run("may not add a built-in type that is not allowed", func(t *testing.T) {
		_, err := agent.RbacV1().Roles(fn).Create(ctx, withExtra(extra("networking.k8s.io", "ingresses")), dryRun())
		deniedByGuard(t, err)
	})
	t.Run("may not add a custom type that is not allowed", func(t *testing.T) {
		_, err := agent.RbacV1().Roles(fn).Create(ctx, withExtra(extra("example.com", "widgets")), dryRun())
		deniedByGuard(t, err)
	})
	for name, rule := range map[string]rbacv1.PolicyRule{
		"network policies": {APIGroups: []string{"networking.k8s.io"}, Resources: []string{"networkpolicies"},
			Verbs: []string{"create"}},
		"every resource": {APIGroups: []string{""}, Resources: []string{"*"}, Verbs: []string{"get"}},
		"another verb":   {APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"deletecollection"}},
	} {
		t.Run("may not add "+name, func(t *testing.T) {
			r := instanceRole(fn)
			r.Rules = append(r.Rules, rule)
			_, err := agent.RbacV1().Roles(fn).Create(ctx, r, dryRun())
			denied(t, err)
		})
	}
	t.Run("may not add a permission it holds to the instance Role", func(t *testing.T) {
		r := instanceRole(fn)
		r.Rules = append(r.Rules, rbacv1.PolicyRule{APIGroups: []string{"networking.k8s.io"},
			Resources: []string{"networkpolicies"}, Verbs: []string{"get"}})
		_, err := agent.RbacV1().Roles(fn).Create(ctx, r, dryRun())
		deniedByGuard(t, err)
	})
	t.Run("may not write another Role", func(t *testing.T) {
		r := instanceRole(fn)
		r.Name = "extra"
		_, err := agent.RbacV1().Roles(fn).Create(ctx, r, dryRun())
		deniedByGuard(t, err)
	})
	t.Run("may not widen a customer's Role", func(t *testing.T) {
		live, err := b.admin.RbacV1().Roles(requestsNS).Get(ctx, "team-role", metav1.GetOptions{})
		allowed(t, err)
		live.Rules = append(live.Rules, rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"secrets"},
			Verbs: []string{"get"}})
		_, err = agent.RbacV1().Roles(requestsNS).Update(ctx, live, updateDryRunOpts)
		deniedByGuard(t, err)
	})
	t.Run("the operator writes no Roles", func(t *testing.T) {
		_, err := operator.RbacV1().Roles(systemNS).Create(ctx, &rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: "mini-service-restrictions"},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"get"}}},
		}, dryRun())
		deniedByGuard(t, err)
	})
}

// TestVolumeClaimMoves covers updates to a volume's claim. The legacy model
// cache path renames the claim of an existing volume, and cleanup updates
// volumes whose namespace is gone; neither may bind a volume to a claim in a
// namespace the agent does not own, in one update or in two.
func TestVolumeClaimMoves(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	agent := b.as(agentUser())
	const fn, other = "sr-volumes", "team-volumes"
	_, err := agent.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: fn, Labels: map[string]string{witKey: "miniservice"}}}, metav1.CreateOptions{})
	allowed(t, err)
	_, err = agent.RbacV1().RoleBindings(fn).Create(ctx, namespacedBinding(fn, agentSubject()), metav1.CreateOptions{})
	allowed(t, err)
	_, err = b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: other}},
		metav1.CreateOptions{})
	allowed(t, err)
	waitFor(t, func() error {
		_, err := agent.CoreV1().PersistentVolumes().Create(ctx, smbPV("pv-ready", fn), dryRun())
		return err
	})
	pv := smbPV("pv-cache", fn)
	pv.Labels = map[string]string{storageNSLabel: fn}
	_, err = agent.CoreV1().PersistentVolumes().Create(ctx, pv, metav1.CreateOptions{})
	allowed(t, err)
	get := func() *corev1.PersistentVolume {
		live, err := b.admin.CoreV1().PersistentVolumes().Get(ctx, "pv-cache", metav1.GetOptions{})
		allowed(t, err)
		return live
	}

	t.Run("renames the claim, as the legacy reader switch does", func(t *testing.T) {
		live := get()
		live.Spec.ClaimRef.Name, live.Spec.ClaimRef.UID, live.Spec.ClaimRef.ResourceVersion = "ro", "", ""
		_, err := agent.CoreV1().PersistentVolumes().Update(ctx, live, updateDryRunOpts)
		allowed(t, err)
	})
	t.Run("may not move the claim to another namespace", func(t *testing.T) {
		live := get()
		live.Spec.ClaimRef.Namespace = other
		_, err := agent.CoreV1().PersistentVolumes().Update(ctx, live, updateDryRunOpts)
		deniedByGuard(t, err)
	})
	t.Run("may not clear the claim and then bind it elsewhere", func(t *testing.T) {
		live := get()
		live.Spec.ClaimRef = nil
		cleared, err := agent.CoreV1().PersistentVolumes().Update(ctx, live, metav1.UpdateOptions{})
		allowed(t, err)
		cleared.Spec.ClaimRef = &corev1.ObjectReference{Kind: "PersistentVolumeClaim", Namespace: other, Name: "data"}
		_, err = agent.CoreV1().PersistentVolumes().Update(ctx, cleared, updateDryRunOpts)
		deniedByGuard(t, err)
	})
	t.Run("may bind a cleared volume to a claim in its own namespace", func(t *testing.T) {
		live := get()
		live.Spec.ClaimRef = &corev1.ObjectReference{Kind: "PersistentVolumeClaim", Namespace: fn, Name: "rw"}
		_, err := agent.CoreV1().PersistentVolumes().Update(ctx, live, updateDryRunOpts)
		allowed(t, err)
	})
	t.Run("cleans up a volume whose namespace has gone", func(t *testing.T) {
		gone := smbPV("pv-orphan", fn)
		gone.Labels = map[string]string{storageNSLabel: "sr-gone"}
		gone.Spec.ClaimRef.Namespace = "sr-gone"
		_, err := b.admin.CoreV1().PersistentVolumes().Create(ctx, gone, metav1.CreateOptions{})
		allowed(t, err)
		live, err := b.admin.CoreV1().PersistentVolumes().Get(ctx, "pv-orphan", metav1.GetOptions{})
		allowed(t, err)
		live.Finalizers = nil
		live.Annotations = map[string]string{"example.com/cleanup": "yes"}
		_, err = agent.CoreV1().PersistentVolumes().Update(ctx, live, updateDryRunOpts)
		allowed(t, err)
		allowed(t, agent.CoreV1().PersistentVolumes().Delete(ctx, "pv-orphan",
			metav1.DeleteOptions{DryRun: []string{metav1.DryRunAll}}))
	})
}

// TestConfinementAnnotationUpdates covers updates that change only a pod
// template's annotations. AppArmor and seccomp annotations change how new
// pods run, so changing them is checked; other metadata updates are not.
func TestConfinementAnnotationUpdates(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	agent := b.as(agentUser())
	d := deploymentFromPod(containerFunctionPod(t))
	_, err := b.admin.AppsV1().Deployments(requestsNS).Create(ctx, d, metav1.CreateOptions{})
	allowed(t, err)
	get := func() *appsv1.Deployment {
		live, err := b.admin.AppsV1().Deployments(requestsNS).Get(ctx, d.Name, metav1.GetOptions{})
		allowed(t, err)
		return live
	}
	waitFor(t, func() error {
		_, err := agent.AppsV1().Deployments(requestsNS).Update(ctx, get(), updateDryRunOpts)
		return err
	})

	t.Run("an ordinary template annotation is allowed", func(t *testing.T) {
		live := get()
		live.Spec.Template.Annotations = map[string]string{"example.com/restartedAt": "now"}
		_, err := agent.AppsV1().Deployments(requestsNS).Update(ctx, live, updateDryRunOpts)
		allowed(t, err)
	})
	t.Run("a label on the Deployment is allowed", func(t *testing.T) {
		live := get()
		live.Labels = map[string]string{"example.com/team": "a"}
		_, err := agent.AppsV1().Deployments(requestsNS).Update(ctx, live, updateDryRunOpts)
		allowed(t, err)
	})
	t.Run("an unconfined AppArmor template annotation is denied", func(t *testing.T) {
		live := get()
		live.Spec.Template.Annotations = map[string]string{
			"container.apparmor.security.beta.kubernetes.io/" + live.Spec.Template.Spec.Containers[0].Name: "unconfined"}
		_, err := agent.AppsV1().Deployments(requestsNS).Update(ctx, live, updateDryRunOpts)
		deniedByGuard(t, err)
	})
	t.Run("an unconfined seccomp template annotation is denied", func(t *testing.T) {
		live := get()
		live.Spec.Template.Annotations = map[string]string{"seccomp.security.alpha.kubernetes.io/pod": "unconfined"}
		_, err := agent.AppsV1().Deployments(requestsNS).Update(ctx, live, updateDryRunOpts)
		deniedByGuard(t, err)
	})
}

// instanceRole is the instance Role as the template renders it with no extra
// types.
func instanceRole(ns string) *rbacv1.Role {
	all := []string{"get", "list", "watch", "create", "update", "delete", "patch"}
	return &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: instanceSA, Namespace: ns},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{""}, Resources: []string{"configmaps", "persistentvolumeclaims", "pods", "pods/status",
				"pods/log", "secrets", "serviceaccounts", "services"}, Verbs: all},
			{APIGroups: []string{"apps"}, Resources: []string{"deployments", "replicasets", "statefulsets"}, Verbs: all},
			{APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"roles", "rolebindings"}, Verbs: all},
			{APIGroups: []string{"batch"}, Resources: []string{"jobs", "cronjobs"}, Verbs: all},
		},
	}
}
