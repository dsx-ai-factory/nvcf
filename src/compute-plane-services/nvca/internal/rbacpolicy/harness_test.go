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

// Package rbacpolicy tests the operator chart's RBAC and namespace guard
// against a real API server. Each rule has an allowed case built from the
// objects NVCA itself writes and a denied case that changes one field to
// cross the boundary.
package rbacpolicy

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"

	nvcaenvtest "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/envtest"
)

const (
	operatorNS   = "nvca-operator"
	systemNS     = "nvca-system"
	requestsNS   = "nvcf-backend"
	modelCacheNS = "nvca-modelcache-init"
	operatorSA   = "nvca-operator-helm-nvca-operator"
	guardName    = "nvca-operator-helm-nvca-operator-namespace-guard"
	namespaced   = "nvca-namespaced"
	legacyRole   = "nvca"
	agentRole    = "nvca-operator-helm-nvca-operator-agent"
	witKey       = "nvca.nvcf.nvidia.io/workload-instance-type"
	instanceSA   = "miniservice-instance-permissions"
)

// renderEnv overrides the chart render, for running the suite against
// another revision of the chart.
const renderEnv = "NVCA_POLICY_CHART_RENDER"

// testdata returns the path of a testdata file under go test (the package
// directory) or Bazel (rundir ".", the workspace root). It fails, rather than
// skips, when the file is missing.
func testdata(t *testing.T, name string) string {
	t.Helper()
	for _, p := range []string{
		filepath.Join("testdata", name),
		filepath.Join("src/compute-plane-services/nvca/internal/rbacpolicy/testdata", name),
	} {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	t.Fatalf("testdata %s not found", name)
	return ""
}

// boundary is a started API server with the chart RBAC, the agent bound to
// the cluster-wide ClusterRole the operator creates for it, and the namespace
// guard installed and enforcing.
type boundary struct {
	t     *testing.T
	ctx   context.Context
	cfg   *rest.Config
	admin kubernetes.Interface
}

func newBoundary(t *testing.T) *boundary {
	t.Helper()
	env := nvcaenvtest.StartPolicyEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	b := &boundary{t: t, ctx: ctx, cfg: env.Config, admin: env.Client}

	for _, ns := range []*corev1.Namespace{
		{ObjectMeta: metav1.ObjectMeta{Name: operatorNS}},
		{ObjectMeta: metav1.ObjectMeta{Name: systemNS, Labels: systemLabels()}},
		{ObjectMeta: metav1.ObjectMeta{Name: requestsNS, Labels: map[string]string{witKey: "pod_spec"}}},
	} {
		_, err := b.admin.CoreV1().Namespaces().Create(ctx, ns, metav1.CreateOptions{})
		b.must(err)
	}
	_, err := b.admin.CoreV1().ServiceAccounts(systemNS).Create(ctx,
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "nvca"}}, metav1.CreateOptions{})
	b.must(err)

	render := os.Getenv(renderEnv)
	if render == "" {
		render = testdata(t, "chart-rbac.yaml")
	}
	b.apply(render)
	// The operator of this release creates the agent's ClusterRole at run
	// time, for a Kubernetes backend with dynamic GPU discovery, and binds it
	// cluster-wide. The guard must hold while the agent holds all of it.
	_, err = b.admin.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: legacyRole}, Rules: legacyAgentRules(),
	}, metav1.CreateOptions{})
	b.must(err)
	_, err = b.admin.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: legacyRole},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: legacyRole},
		Subjects:   []rbacv1.Subject{agentSubject()},
	}, metav1.CreateOptions{})
	b.must(err)
	// The operator also binds the agent to the chart's agent ClusterRoles,
	// which grant nothing beyond that role.
	for _, suffix := range []string{"", "-node-labels", "-k8s"} {
		crb, err := b.admin.RbacV1().ClusterRoleBindings().Get(ctx, agentRole+suffix, metav1.GetOptions{})
		b.must(err)
		crb.Subjects = []rbacv1.Subject{agentSubject()}
		_, err = b.admin.RbacV1().ClusterRoleBindings().Update(ctx, crb, metav1.UpdateOptions{})
		b.must(err)
	}
	b.waitForGuard()
	return b
}

// legacyAgentRules are the rules the operator grants the agent cluster-wide
// for a Kubernetes backend with dynamic GPU discovery (setupNVCARBAC).
func legacyAgentRules() []rbacv1.PolicyRule {
	read := []string{"get", "list", "watch"}
	crud := []string{"get", "list", "watch", "create", "update", "delete", "patch"}
	crudCollection := append(slices.Clone(crud), "deletecollection")
	return []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"secrets", "configmaps"}, Verbs: crud},
		{APIGroups: []string{""}, Resources: []string{"persistentvolumes"}, Verbs: crudCollection},
		{APIGroups: []string{"nvca.nvcf.nvidia.io"}, Resources: []string{"icmsrequests"}, Verbs: crud},
		{APIGroups: []string{"nvca.nvcf.nvidia.io"}, Resources: []string{"icmsrequests/status"}, Verbs: []string{"get", "update", "patch"}},
		{APIGroups: []string{"nvca.nvcf.nvidia.io"}, Resources: []string{"modelcachebindings", "modelcachebindings/status",
			"storagerequests", "storagerequests/status"}, Verbs: crud},
		{APIGroups: []string{"storage.k8s.io"}, Resources: []string{"storageclasses", "volumeattachments"}, Verbs: crudCollection},
		{APIGroups: []string{"storage.k8s.io"}, Resources: []string{"csidrivers"}, Verbs: read},
		{APIGroups: []string{"security.openshift.io"}, Resources: []string{"securitycontextconstraints"},
			ResourceNames: []string{"nonroot"}, Verbs: []string{"use"}},
		{APIGroups: []string{"admissionregistration.k8s.io"}, Resources: []string{"mutatingwebhookconfigurations",
			"validatingwebhookconfigurations"}, ResourceNames: []string{legacyRole}, Verbs: read},
		{APIGroups: []string{"nvsnap.nvcf.nvidia.io"}, Resources: []string{"nvsnapfunctionstates", "nvsnapfunctionstates/status"}, Verbs: crud},
		{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"get", "list", "watch", "update", "patch"}},
		{APIGroups: []string{""}, Resources: []string{"serviceaccounts", "namespaces", "pods", "pods/log", "pods/status",
			"events", "services", "persistentvolumes", "persistentvolumes/status", "persistentvolumeclaims",
			"persistentvolumeclaims/status", "resourcequotas"}, Verbs: crud},
		{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"impersonate"}},
		{APIGroups: []string{"batch"}, Resources: []string{"jobs", "cronjobs"}, Verbs: crud},
		{APIGroups: []string{"apps"}, Resources: []string{"replicasets", "deployments", "statefulsets"}, Verbs: crud},
		{APIGroups: []string{"networking.k8s.io"}, Resources: []string{"networkpolicies"}, Verbs: crudCollection},
		{APIGroups: []string{rbacv1.GroupName}, Resources: []string{"roles", "rolebindings"}, Verbs: crud},
		{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: crud},
		{APIGroups: []string{"nvca.nvcf.nvidia.io"}, Resources: []string{"miniservices", "miniservices/status"}, Verbs: crud},
	}
}

// systemLabels are the labels the operator puts on the agent's system
// namespace, which mark it as an NVCA system namespace.
func systemLabels() map[string]string {
	return map[string]string{
		"app.kubernetes.io/managed-by": "nvca-operator",
		"app.kubernetes.io/name":       "nvca",
		"app.kubernetes.io/instance":   "nvca",
	}
}

func (b *boundary) must(err error) {
	b.t.Helper()
	if err != nil {
		b.t.Fatal(err)
	}
}

// apply creates every RBAC, ServiceAccount, and admission policy object in a
// multi-document YAML file as the cluster administrator.
func (b *boundary) apply(path string) {
	b.t.Helper()
	data, err := os.ReadFile(path)
	b.must(err)
	reader := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(data)))
	decode := scheme.Codecs.UniversalDeserializer().Decode
	for {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return
		}
		b.must(err)
		if len(bytes.TrimSpace(stripComments(doc))) == 0 {
			continue
		}
		obj, _, err := decode(doc, nil, nil)
		b.must(err)
		b.must(b.create(obj))
	}
}

func (b *boundary) create(obj runtime.Object) error {
	ctx, rbac, core := b.ctx, b.admin.RbacV1(), b.admin.CoreV1()
	adm := b.admin.AdmissionregistrationV1()
	var err error
	switch o := obj.(type) {
	case *corev1.ServiceAccount:
		_, err = core.ServiceAccounts(o.Namespace).Create(ctx, o, metav1.CreateOptions{})
	case *rbacv1.ClusterRole:
		_, err = rbac.ClusterRoles().Create(ctx, o, metav1.CreateOptions{})
	case *rbacv1.ClusterRoleBinding:
		_, err = rbac.ClusterRoleBindings().Create(ctx, o, metav1.CreateOptions{})
	case *rbacv1.Role:
		_, err = rbac.Roles(o.Namespace).Create(ctx, o, metav1.CreateOptions{})
	case *rbacv1.RoleBinding:
		_, err = rbac.RoleBindings(o.Namespace).Create(ctx, o, metav1.CreateOptions{})
	case *admissionregistrationv1.ValidatingAdmissionPolicy:
		_, err = adm.ValidatingAdmissionPolicies().Create(ctx, o, metav1.CreateOptions{})
	case *admissionregistrationv1.ValidatingAdmissionPolicyBinding:
		_, err = adm.ValidatingAdmissionPolicyBindings().Create(ctx, o, metav1.CreateOptions{})
	default:
		b.t.Fatalf("unexpected object %T in policy testdata", obj)
	}
	return err
}

// waitForGuard polls until the guard rejects a namespace the agent may not
// create. A policy that never takes effect fails the test.
func (b *boundary) waitForGuard() {
	b.t.Helper()
	agent := b.as(agentUser())
	deadline := time.Now().Add(time.Minute)
	var last error
	for time.Now().Before(deadline) {
		_, last = agent.CoreV1().Namespaces().Create(b.ctx,
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "guard-readiness-probe"}}, dryRun())
		if guardDenied(last) {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	policy, err := b.admin.AdmissionregistrationV1().ValidatingAdmissionPolicies().Get(b.ctx, guardName, metav1.GetOptions{})
	if err != nil {
		b.t.Fatalf("namespace guard never took effect (last result: %v); reading the policy: %v", last, err)
	}
	b.t.Fatalf("namespace guard never took effect; last result: %v; policy status: %+v", last, policy.Status)
}

// as returns a client that impersonates a ServiceAccount.
func (b *boundary) as(user string) kubernetes.Interface {
	b.t.Helper()
	c, err := kubernetes.NewForConfig(b.configAs(user))
	b.must(err)
	return c
}

// configAs returns a REST config that impersonates a ServiceAccount, with
// the groups the API server gives every ServiceAccount.
func (b *boundary) configAs(user string) *rest.Config {
	parts := strings.Split(user, ":")
	cfg := rest.CopyConfig(b.cfg)
	cfg.Impersonate = rest.ImpersonationConfig{
		UserName: user,
		Groups:   []string{"system:serviceaccounts", "system:serviceaccounts:" + parts[2], "system:authenticated"},
	}
	return cfg
}

func saUser(ns, name string) string { return "system:serviceaccount:" + ns + ":" + name }
func agentUser() string             { return saUser(systemNS, "nvca") }
func operatorUser() string          { return saUser(operatorNS, operatorSA) }

func agentSubject() rbacv1.Subject {
	return rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: systemNS, Name: "nvca"}
}

func operatorSubject() rbacv1.Subject {
	return rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: operatorNS, Name: operatorSA}
}

func dryRun() metav1.CreateOptions { return metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}} }

// guardDenied reports whether err is a rejection by the namespace guard, as
// opposed to RBAC or any other error.
func guardDenied(err error) bool {
	return err != nil && apierrors.IsForbidden(err) && strings.Contains(err.Error(), guardName)
}

func allowed(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("want allowed, got: %v", err)
	}
}

// deniedByGuard requires the namespace guard itself to reject the request.
// A request RBAC already denies does not satisfy it, so the case fails if
// the guard rule it covers is removed.
func deniedByGuard(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("want denied by the namespace guard, but the request was allowed")
	}
	if !guardDenied(err) {
		t.Fatalf("want denied by the namespace guard, got: %v", err)
	}
}

// denied requires a Forbidden rejection from RBAC or the guard.
func denied(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("want denied, but the request was allowed")
	}
	if !apierrors.IsForbidden(err) {
		t.Fatalf("want Forbidden, got: %v", err)
	}
}

func stripComments(doc []byte) []byte {
	var out [][]byte
	for _, line := range bytes.Split(doc, []byte("\n")) {
		if !bytes.HasPrefix(bytes.TrimSpace(line), []byte("#")) {
			out = append(out, line)
		}
	}
	return bytes.Join(out, []byte("\n"))
}
