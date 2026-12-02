// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"testing"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestSameRestoreTenant(t *testing.T) {
	ns := func(name string, labels map[string]string) *corev1.Namespace {
		return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	}
	kube := fake.NewSimpleClientset(
		ns("rs-team-a", map[string]string{"org": "acme"}),
		ns("rs-team-b", map[string]string{"org": "acme"}),
		ns("rs-other", map[string]string{"org": "globex"}),
		ns("rs-fn-1", map[string]string{"function-version-id": "fv-1"}),
		ns("rs-fn-2", map[string]string{"function-version-id": "fv-1"}),
		ns("rs-fn-3", map[string]string{"function-version-id": "fv-2"}),
		ns("rs-plain-1", nil),
		ns("rs-plain-2", nil),
	)
	a := &Agent{log: logrus.New(), kubeClient: kube, config: Config{TenantLabel: "org"}}
	a.bindTenants(kube)
	for _, tc := range []struct {
		podNS, captureNS string
		want             bool
	}{
		{"rs-plain-1", "rs-plain-1", true},
		{"rs-plain-1", "rs-plain-2", false},
		{"rs-team-a", "rs-team-b", true},
		{"rs-team-a", "rs-other", false},
		{"rs-fn-1", "rs-fn-2", true},
		{"rs-fn-1", "rs-fn-3", false},
		{"rs-fn-1", "rs-plain-1", false},
		{"rs-plain-1", "", false},
		{"", "rs-plain-1", false},
	} {
		got, err := a.sameRestoreTenant(context.Background(), tc.podNS, tc.captureNS)
		if err != nil {
			t.Fatalf("%s <- %s: %v", tc.podNS, tc.captureNS, err)
		}
		if got != tc.want {
			t.Errorf("%s <- %s: same tenant = %v, want %v", tc.podNS, tc.captureNS, got, tc.want)
		}
	}
}

// A namespace that cannot be read is not known to share a tenant.
func TestSameRestoreTenantFailsClosedOnUnreadableNamespace(t *testing.T) {
	kube := fake.NewSimpleClientset()
	a := &Agent{log: logrus.New(), kubeClient: kube}
	got, err := a.sameRestoreTenant(context.Background(), "rs-missing-1", "rs-missing-2")
	if err == nil && got {
		t.Fatal("unreadable namespaces must not be treated as one tenant")
	}
}
