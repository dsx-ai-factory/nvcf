// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
)

// A namespace capture records its namespace's Services
// (Record.Services); its restore into another namespace judges the
// registrations by them, as a group record's kubeServices does. A name
// of another namespace's Service then moves, and a pod name of a Service
// of the captured namespace is refused. Without them every name of two
// to four labels would be refused (fail closed).
func TestNamespaceRestoreJudgesRegistrationsByTheRecordedServices(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		host     string
		recorded bool
		pass     bool
	}{
		{"nats.dynamo-system:4222", true, true},
		{"etcd-0.etcd:2379", true, false},
		{"web-0.web:8000", true, false},
		{"x-0.ext:80", true, true},                // an ExternalName Service answers no pod names
		{"nats.dynamo-system:4222", false, false}, // not recorded: fail closed
	} {
		regs := captureWithEtcd(t, func(s map[string]any) {
			s["data"].(map[string]any)["bootstrap"] = map[string]any{"bootstrap_host": tc.host}
		})["kubeRegistrations.0"]
		rec := nscapture.Record{Namespace: "a", GPU: []bool{true}, Registrations: []string{regs}}
		if tc.recorded {
			rec.Services, rec.ServicesRecorded = []string{"etcd=None", "ext=" + nscapture.ExternalNameService, "web=10.96.0.5"}, true
		}
		dst := &Agent{dynClient: fakeDyn(), kubeClient: k8sfake.NewSimpleClientset()}
		_, err := dst.writeNamespaceRegistrations(ctx, rec, []*corev1.Pod{kubeRank("b", "w-new", "u-new", "10.0.0.2", "kubernetes")})
		if (err == nil) != tc.pass {
			t.Errorf("%s (Services recorded %v): err %v, want pass %v", tc.host, tc.recorded, err, tc.pass)
		}
	}
}
