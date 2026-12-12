// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// A capture keeps the names of its namespace's headless Services: a pod
// of one (<hostname>.<service>, etcd-0.etcd) resolves through that
// namespace, so a restore into another refuses it. Another two-label
// name (nats.dynamo-system) passes. When the list fails, every two-label
// name is refused across namespaces.
func TestCaptureKeepsHeadlessServicesForCrossNamespaceRestore(t *testing.T) {
	ctx := context.Background()
	headless := func(ns, name, clusterIP string) *corev1.Service {
		return &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: corev1.ServiceSpec{ClusterIP: clusterIP}}
	}
	services := []runtime.Object{headless("a", "etcd", "None"), headless("a", "web", "10.96.0.5"), headless("x", "other", "None")}
	spec := func(host string) map[string]any {
		s := workerSpec("10.0.0.1")
		s["data"].(map[string]any)["bootstrap"] = map[string]any{"bootstrap_host": host}
		return s
	}
	capture := func(t *testing.T, host string, kube *k8sfake.Clientset) map[string]string {
		t.Helper()
		src := &Agent{dynClient: fakeDyn(workerCR("a", "w-old", "w-old", "u-old", true, spec(host))), log: logrus.New()}
		if kube != nil {
			src.kubeClient = kube
		}
		record, err := src.recordRegistrations(ctx, []*corev1.Pod{kubeRank("a", "w-old", "u-old", "10.0.0.1", "kubernetes")})
		if err != nil {
			t.Fatalf("%s: capture: %v", host, err)
		}
		return record
	}
	restore := func(record map[string]string, ns string) error {
		dst := &Agent{dynClient: fakeDyn(), kubeClient: k8sfake.NewSimpleClientset(), log: logrus.New()}
		_, err := dst.writeRegistrations(ctx, record, []*corev1.Pod{kubeRank(ns, "w-new", "u-new", "10.0.0.2", "kubernetes")})
		return err
	}
	kept := func(record map[string]string) map[string]any {
		var r map[string]any
		_ = json.Unmarshal([]byte(record["kubeRegistrations.0"]), &r)
		return r
	}

	t.Run("a pod of a headless Service of the capture namespace", func(t *testing.T) {
		for _, host := range []string{"etcd-0.etcd:2379", "etcd-0.ETCD"} {
			record := capture(t, host, k8sfake.NewSimpleClientset(services...))
			if r := kept(record); r["servicesListed"] != true || len(r["services"].([]any)) != 1 || r["services"].([]any)[0] != "etcd" {
				t.Errorf("%s: kept services %v (listed %v), want [etcd]", host, r["services"], r["servicesListed"])
			}
			if err := restore(record, "a"); err != nil {
				t.Errorf("%s: same-namespace restore refused: %v", host, err)
			}
			if err := restore(record, "b"); err == nil {
				t.Errorf("%s: restored into another namespace", host)
			}
		}
	})
	t.Run("a name that resolves alike everywhere", func(t *testing.T) {
		for _, host := range []string{"nats.dynamo-system:4222", "web-0.web", "other-0.other"} {
			record := capture(t, host, k8sfake.NewSimpleClientset(services...))
			if err := restore(record, "b"); err != nil {
				t.Errorf("%s: restore into another namespace refused: %v", host, err)
			}
		}
	})
	t.Run("ranks of one namespace share one list", func(t *testing.T) {
		kube := k8sfake.NewSimpleClientset(services...)
		src := &Agent{kubeClient: kube, log: logrus.New(), dynClient: fakeDyn(
			workerCR("a", "w-0", "w-0", "u-0", true, spec("etcd-0.etcd")),
			workerCR("a", "w-1", "w-1", "u-1", true, spec("etcd-0.etcd")))}
		record, err := src.recordRegistrations(ctx, []*corev1.Pod{
			kubeRank("a", "w-0", "u-0", "10.0.0.1", "kubernetes"), kubeRank("a", "w-1", "u-1", "10.0.0.1", "kubernetes")})
		if err != nil {
			t.Fatalf("capture: %v", err)
		}
		lists := 0
		for _, act := range kube.Actions() {
			if act.Matches("list", "services") {
				lists++
			}
		}
		if lists != 1 {
			t.Errorf("listed Services %d times, want once", lists)
		}
		for _, k := range []string{"kubeRegistrations.0", "kubeRegistrations.1"} {
			var r map[string]any
			_ = json.Unmarshal([]byte(record[k]), &r)
			if r["servicesListed"] != true || len(r["services"].([]any)) != 1 {
				t.Errorf("%s: kept services %v (listed %v), want [etcd]", k, r["services"], r["servicesListed"])
			}
		}
	})
	t.Run("the Service list failed", func(t *testing.T) {
		failing := k8sfake.NewSimpleClientset(services...)
		failing.PrependReactor("list", "services", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("forbidden")
		})
		for name, kube := range map[string]*k8sfake.Clientset{"list error": failing, "no client": nil} {
			record := capture(t, "nats.dynamo-system:4222", kube)
			if r := kept(record); r["servicesListed"] == true {
				t.Errorf("%s: services kept as listed", name)
			}
			if err := restore(record, "a"); err != nil {
				t.Errorf("%s: same-namespace restore refused: %v", name, err)
			}
			if err := restore(record, "b"); err == nil {
				t.Errorf("%s: two-label host restored into another namespace without the Service list", name)
			}
		}
	})
}
