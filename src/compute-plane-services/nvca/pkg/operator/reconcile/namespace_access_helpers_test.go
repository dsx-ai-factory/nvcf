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

package operator

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	nvidiaiov1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvcf/v1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/internal/kubeclients"
)

// Test fixtures shared by the operator's RBAC tests: the namespace guard and
// the agent ClusterRoleBindings the chart installs, as the fake clientsets
// hold them.

const (
	testNamespaceGuardName = "nvca-operator-namespace-guard"
	testOperatorUsername   = "system:serviceaccount:nvca-operator:nvca-operator"
	testAgentRoleBase      = "nvca-operator-agent"
)

// TestMain points every BackendK8sCache the tests build at the guard policy
// the fake clientsets hold, and at the agent ClusterRoles, as the chart does
// for the real operator.
func TestMain(m *testing.M) {
	for name, value := range map[string]string{
		NamespaceGuardEnvVar: testNamespaceGuardName,
		AgentRoleNameEnvVar:  testAgentRoleBase,
	} {
		if os.Getenv(name) == "" {
			_ = os.Setenv(name, value)
		}
	}
	os.Exit(m.Run())
}

func testNamespaceGuardPolicy() *admissionregistrationv1.ValidatingAdmissionPolicy {
	fail := admissionregistrationv1.Fail
	return &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: testNamespaceGuardName},
		Spec:       admissionregistrationv1.ValidatingAdmissionPolicySpec{FailurePolicy: &fail},
	}
}

func testNamespaceGuardBinding() *admissionregistrationv1.ValidatingAdmissionPolicyBinding {
	return &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: testNamespaceGuardName},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        testNamespaceGuardName,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}
}

// allowAccessReviews answers the identity and access reviews the fake
// clientset otherwise returns empty: the caller is the operator
// ServiceAccount, and every access check is allowed.
func allowAccessReviews(c *fake.Clientset) {
	c.PrependReactor("create", "selfsubjectreviews", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &authenticationv1.SelfSubjectReview{
			Status: authenticationv1.SelfSubjectReviewStatus{
				UserInfo: authenticationv1.UserInfo{Username: testOperatorUsername},
			},
		}, nil
	})
	c.PrependReactor("create", "selfsubjectaccessreviews", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &authorizationv1.SelfSubjectAccessReview{
			Status: authorizationv1.SubjectAccessReviewStatus{Allowed: true},
		}, nil
	})
}

func k8sBackend() *nvidiaiov1.NVCFBackend {
	return &nvidiaiov1.NVCFBackend{
		Spec: nvidiaiov1.NVCFBackendSpec{
			NVCFBackendSpecT: nvidiaiov1.NVCFBackendSpecT{
				AccountConfig: nvidiaiov1.AccountConfig{NCAID: "1234-5678"},
				ClusterConfig: nvidiaiov1.ClusterConfig{ClusterName: "my-cluster"},
			},
		},
	}
}

func newGuardCache(t *testing.T, objects ...runtime.Object) (*BackendK8sCache, *fake.Clientset) {
	t.Helper()
	clientset := fake.NewSimpleClientset(append(chartAgentBindings(), objects...)...)
	allowAccessReviews(clientset)
	return &BackendK8sCache{
		clients:            &kubeclients.KubeClients{K8s: clientset},
		namespaceGuardName: testNamespaceGuardName,
	}, clientset
}

// chartAgentBindings returns the agent ClusterRoleBindings the chart
// installs: one per agent ClusterRole, without subjects.
func chartAgentBindings() []runtime.Object {
	var objs []runtime.Object
	for _, suffix := range agentClusterRoleBindings {
		name := testAgentRoleBase
		if suffix != "" {
			name += "-" + suffix
		}
		objs = append(objs, &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: name},
		})
	}
	return objs
}

// boundAgentRoles returns the suffixes of the agent ClusterRoleBindings that
// bind the agent of systemNS, and fails if any binds someone else.
func boundAgentRoles(t *testing.T, c *fake.Clientset, systemNS string) []string {
	t.Helper()
	var bound []string
	for _, suffix := range agentClusterRoleBindings {
		name := testAgentRoleBase
		if suffix != "" {
			name += "-" + suffix
		}
		crb, err := c.RbacV1().ClusterRoleBindings().Get(context.Background(), name, metav1.GetOptions{})
		require.NoError(t, err)
		switch len(crb.Subjects) {
		case 0:
		case 1:
			require.Equal(t, k8sutil.AgentSubject(systemNS), crb.Subjects[0], "binding %s", name)
			bound = append(bound, suffix)
		default:
			t.Fatalf("binding %s has subjects %v, want the agent alone", name, crb.Subjects)
		}
	}
	return bound
}
