// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// service is a Service of ns: headless for clusterIP "None", ClusterIP
// for an address, ExternalName for "external".
func service(ns, name, clusterIP string) *corev1.Service {
	s := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: corev1.ServiceSpec{ClusterIP: clusterIP}}
	if clusterIP == "external" {
		s.Spec = corev1.ServiceSpec{Type: corev1.ServiceTypeExternalName, ExternalName: "db.example.com"}
	}
	return s
}

// bootstrapSpec is a worker's registration that names host as its
// bootstrap host.
func bootstrapSpec(host string) map[string]any {
	s := workerSpec("10.0.0.1")
	s["data"].(map[string]any)["bootstrap"] = map[string]any{"bootstrap_host": host}
	return s
}

// restoreInto writes record's registrations for one placeholder in ns.
func restoreInto(ctx context.Context, record map[string]string, ns string) error {
	dst := &Agent{dynClient: fakeDyn(), kubeClient: k8sfake.NewSimpleClientset(), log: logrus.New()}
	_, err := dst.writeRegistrations(ctx, record, []*corev1.Pod{kubeRank(ns, "w-new", "u-new", "10.0.0.2", "kubernetes")})
	return err
}

// A capture keeps the names of its namespace's Services, ExternalName
// aside, once per namespace (kubeServicesKey). CoreDNS answers
// <hostname>.<service> for a headless Service and a ClusterIP one alike,
// for a pod whose subdomain is the Service, so a pod name of one
// (etcd-0.etcd, web-0.web) resolves through the capture namespace and a
// restore into another refuses it. Another two-label name
// (nats.dynamo-system, a pod name of a Service of another namespace)
// passes. When the list fails, every two-label name is refused across
// namespaces.
func TestCaptureKeepsNamespaceServicesForCrossNamespaceRestore(t *testing.T) {
	ctx := context.Background()
	services := []runtime.Object{service("a", "etcd", "None"), service("a", "web", "10.96.0.5"), service("a", "ext", "external"), service("x", "other", "None")}
	capture := func(t *testing.T, host string, kube *k8sfake.Clientset) map[string]string {
		t.Helper()
		src := &Agent{dynClient: fakeDyn(workerCR("a", "w-old", "w-old", "u-old", true, bootstrapSpec(host))), log: logrus.New()}
		if kube != nil {
			src.kubeClient = kube
		}
		record, err := src.recordRegistrations(ctx, []*corev1.Pod{kubeRank("a", "w-old", "u-old", "10.0.0.1", "kubernetes")})
		if err != nil {
			t.Fatalf("%s: capture: %v", host, err)
		}
		return record
	}

	t.Run("a pod name of a Service of the capture namespace", func(t *testing.T) {
		for _, host := range []string{"etcd-0.etcd:2379", "etcd-0.ETCD", "web-0.web", "web-0.web:8000"} {
			record := capture(t, host, k8sfake.NewSimpleClientset(services...))
			if got := record["kubeServices.a"]; got != `["etcd","web"]` {
				t.Errorf("%s: kept services %q, want [etcd web] (ExternalName ext aside)", host, got)
			}
			if strings.Contains(record["kubeRegistrations.0"], "etcd\"") {
				t.Errorf("%s: the rank's registrations carry the Services: %s", host, record["kubeRegistrations.0"])
			}
			if err := restoreInto(ctx, record, "a"); err != nil {
				t.Errorf("%s: same-namespace restore refused: %v", host, err)
			}
			if err := restoreInto(ctx, record, "b"); err == nil {
				t.Errorf("%s: restored into another namespace", host)
			}
		}
	})
	t.Run("a name that resolves alike everywhere", func(t *testing.T) {
		for _, host := range []string{"nats.dynamo-system:4222", "other-0.other", "ext-0.ext"} {
			record := capture(t, host, k8sfake.NewSimpleClientset(services...))
			if err := restoreInto(ctx, record, "b"); err != nil {
				t.Errorf("%s: restore into another namespace refused: %v", host, err)
			}
		}
	})
	t.Run("ranks of one namespace share one list", func(t *testing.T) {
		kube := k8sfake.NewSimpleClientset(services...)
		src := &Agent{kubeClient: kube, log: logrus.New(), dynClient: fakeDyn(
			workerCR("a", "w-0", "w-0", "u-0", true, bootstrapSpec("etcd-0.etcd")),
			workerCR("a", "w-1", "w-1", "u-1", true, bootstrapSpec("etcd-0.etcd")))}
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
		if len(record) != 3 || record["kubeServices.a"] != `["etcd","web"]` {
			t.Errorf("record %v, want two ranks' registrations and one Service list", record)
		}
	})
	t.Run("the Service list failed", func(t *testing.T) {
		failing := k8sfake.NewSimpleClientset(services...)
		failing.PrependReactor("list", "services", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("forbidden")
		})
		for name, kube := range map[string]*k8sfake.Clientset{"list error": failing, "no client": nil} {
			record := capture(t, "nats.dynamo-system:4222", kube)
			if v, ok := record["kubeServices.a"]; ok {
				t.Errorf("%s: services kept as listed: %s", name, v)
			}
			if err := restoreInto(ctx, record, "a"); err != nil {
				t.Errorf("%s: same-namespace restore refused: %v", name, err)
			}
			if err := restoreInto(ctx, record, "b"); err == nil {
				t.Errorf("%s: two-label host restored into another namespace without the Service list", name)
			}
		}
	})
	t.Run("a Service list that does not parse", func(t *testing.T) {
		record := capture(t, "nats.dynamo-system:4222", k8sfake.NewSimpleClientset(services...))
		record["kubeServices.a"] = "{"
		if err := restoreInto(ctx, record, "b"); err == nil {
			t.Errorf("two-label host restored into another namespace with an unreadable Service list")
		}
	})
}

// CoreDNS answers <endpoint>.<svc>.<ns>.svc for a ClusterIP Service too
// (findServices: svc.Headless() || r.endpoint != ""); the endpoint name is
// the pod's spec.hostname when spec.subdomain == svc name (EndpointSlice
// controller ShouldSetHostname, no headless check). StatefulSet etcd with
// serviceName etcd and a ClusterIP Service etcd: etcd-0.etcd resolves in ns a.
func TestReviewClusterIPServiceEndpointNameCrossNamespace(t *testing.T) {
	ctx := context.Background()
	kube := k8sfake.NewSimpleClientset(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: "etcd"},
		Spec:       corev1.ServiceSpec{ClusterIP: "10.96.0.9"},
	})
	s := workerSpec("10.0.0.1")
	s["data"].(map[string]any)["bootstrap"] = map[string]any{"bootstrap_host": "etcd-0.etcd:2379"}
	src := &Agent{kubeClient: kube, log: logrus.New(), dynClient: fakeDyn(workerCR("a", "w-old", "w-old", "u-old", true, s))}
	record, err := src.recordRegistrations(ctx, []*corev1.Pod{kubeRank("a", "w-old", "u-old", "10.0.0.1", "kubernetes")})
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	dst := &Agent{dynClient: fakeDyn(), kubeClient: k8sfake.NewSimpleClientset(), log: logrus.New()}
	if _, err := dst.writeRegistrations(ctx, record, []*corev1.Pod{kubeRank("b", "w-new", "u-new", "10.0.0.2", "kubernetes")}); err == nil {
		t.Errorf("etcd-0.etcd:2379 (endpoint of ClusterIP Service etcd in capture ns a) restored unchanged into ns b")
	}
}

// The Service names are kept once per namespace, not per rank, so many
// ranks of a namespace with many Services stay within
// kubeRegistrationBudget. Services that do not fit what the
// registrations leave are not kept: the capture succeeds, and a restore
// into another namespace refuses every two-label host (fail closed).
func TestServiceListFitsTheRegistrationBudget(t *testing.T) {
	ctx := context.Background()
	const ranks = 32
	setup := func(services int) (*Agent, []*corev1.Pod) {
		var objs []runtime.Object
		for i := 0; i < services; i++ {
			// 63 characters, the longest Service name.
			objs = append(objs, service("a", fmt.Sprintf("svc-%059d", i), "None"))
		}
		var crs []runtime.Object
		var pods []*corev1.Pod
		for i := 0; i < ranks; i++ {
			name, uid := fmt.Sprintf("w-%d", i), fmt.Sprintf("u-%d", i)
			crs = append(crs, workerCR("a", name, name, uid, true, bootstrapSpec("nats.dynamo-system:4222")))
			pods = append(pods, kubeRank("a", name, uid, "10.0.0.1", "kubernetes"))
		}
		return &Agent{kubeClient: k8sfake.NewSimpleClientset(objs...), log: logrus.New(), dynClient: fakeDyn(crs...)}, pods
	}
	size := func(record map[string]string) int {
		n := 0
		for _, v := range record {
			n += len(v)
		}
		return n
	}
	// 2000 names of 63 characters: ~130 KiB once, ~4 MiB copied per rank.
	t.Run("many Services, many ranks", func(t *testing.T) {
		a, pods := setup(2000)
		record, err := a.recordRegistrations(ctx, pods)
		if err != nil {
			t.Fatalf("capture: %v", err)
		}
		var names []string
		if err := json.Unmarshal([]byte(record["kubeServices.a"]), &names); err != nil || len(names) != 2000 {
			t.Fatalf("kept %d Services (%v), want 2000", len(names), err)
		}
		if n := size(record); n > kubeRegistrationBudget {
			t.Errorf("record takes %d bytes, more than %d", n, kubeRegistrationBudget)
		}
	})
	// 5000 names: ~330 KiB, more than the budget even once.
	t.Run("Services that do not fit", func(t *testing.T) {
		a, pods := setup(5000)
		record, err := a.recordRegistrations(ctx, pods)
		if err != nil {
			t.Fatalf("capture failed instead of keeping no Services: %v", err)
		}
		if v, ok := record["kubeServices.a"]; ok {
			t.Errorf("kept %d bytes of Services past the budget", len(v))
		}
		if n := size(record); n > kubeRegistrationBudget {
			t.Errorf("record takes %d bytes, more than %d", n, kubeRegistrationBudget)
		}
		if err := restoreInto(ctx, record, "b"); err == nil {
			t.Errorf("two-label host restored into another namespace without the Service list")
		}
	})
}

// A restore into another namespace also lists that namespace's Services
// (ExternalName aside), once: a two-label name whose second label is one
// of them resolves there to a pod of that Service, not to what it named
// at capture. nats.dynamo-system:4222 captured in a, where it is the
// Service nats of namespace dynamo-system, is refused in b when b has a
// Service dynamo-system (a pod named nats behind it shadows the name),
// and when b's Services cannot be listed.
func TestRestoreRefusesANameTheTargetNamespaceShadows(t *testing.T) {
	ctx := context.Background()
	src := &Agent{kubeClient: k8sfake.NewSimpleClientset(service("a", "etcd", "None")), log: logrus.New(),
		dynClient: fakeDyn(workerCR("a", "w-old", "w-old", "u-old", true, bootstrapSpec("nats.dynamo-system:4222")))}
	record, err := src.recordRegistrations(ctx, []*corev1.Pod{kubeRank("a", "w-old", "u-old", "10.0.0.1", "kubernetes")})
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	restore := func(ns string, kube *k8sfake.Clientset) error {
		dst := &Agent{dynClient: fakeDyn(), log: logrus.New()}
		if kube != nil {
			dst.kubeClient = kube
		}
		_, err := dst.writeRegistrations(ctx, record, []*corev1.Pod{kubeRank(ns, "w-new", "u-new", "10.0.0.2", "kubernetes")})
		return err
	}
	failing := k8sfake.NewSimpleClientset()
	failing.PrependReactor("list", "services", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("forbidden")
	})
	for _, c := range []struct {
		name string
		ns   string
		kube *k8sfake.Clientset
		ok   bool
	}{
		{"b has a ClusterIP Service dynamo-system", "b", k8sfake.NewSimpleClientset(service("b", "dynamo-system", "10.96.0.7")), false},
		{"b has a headless Service dynamo-system", "b", k8sfake.NewSimpleClientset(service("b", "dynamo-system", "None")), false},
		{"b's Services cannot be listed", "b", failing, false},
		{"no client for b's Services", "b", nil, false},
		{"b has other Services", "b", k8sfake.NewSimpleClientset(service("b", "web", "None"), service("x", "dynamo-system", "None")), true},
		{"b has an ExternalName Service dynamo-system", "b", k8sfake.NewSimpleClientset(service("b", "dynamo-system", "external")), true},
		{"the same namespace", "a", failing, true},
	} {
		err := restore(c.ns, c.kube)
		if c.ok && err != nil {
			t.Errorf("%s: restore refused: %v", c.name, err)
		}
		if !c.ok && err == nil {
			t.Errorf("%s: nats.dynamo-system:4222 restored unchanged", c.name)
		}
	}
	// Two ranks restored into b: b's Services are listed once.
	two := map[string]string{"kubeRegistrations.0": record["kubeRegistrations.0"], "kubeRegistrations.1": record["kubeRegistrations.0"], "kubeServices.a": record["kubeServices.a"]}
	kube := k8sfake.NewSimpleClientset(service("b", "web", "None"))
	dst := &Agent{dynClient: fakeDyn(), kubeClient: kube, log: logrus.New()}
	if _, err := dst.writeRegistrations(ctx, two, []*corev1.Pod{kubeRank("b", "w-0", "u-0", "10.0.0.2", "kubernetes"), kubeRank("b", "w-1", "u-1", "10.0.0.3", "kubernetes")}); err != nil {
		t.Fatalf("two ranks into b: %v", err)
	}
	lists := 0
	for _, act := range kube.Actions() {
		if act.Matches("list", "services") {
			lists++
		}
	}
	if lists != 1 {
		t.Errorf("listed b's Services %d times for two ranks, want once", lists)
	}
}

// noServices is a client of a cluster with no Services: a capture keeps
// an empty list, and a restore into another namespace lists one, so a
// test's cross-namespace restore does not fail closed for unknown
// Services (errServicesUnknown).
func noServices() *k8sfake.Clientset { return k8sfake.NewSimpleClientset() }

// A restore into another namespace needs both namespaces' Services:
// without the capture's list, or when the target's cannot be listed, the
// whole restore is refused (errServicesUnknown) and the pod cold starts,
// whatever its registrations name. A restore into the capture's own
// namespace needs neither.
func TestCrossNamespaceRestoreWithoutServicesIsRefused(t *testing.T) {
	ctx := context.Background()
	capture := func(t *testing.T, kube *k8sfake.Clientset) map[string]string {
		t.Helper()
		src := &Agent{dynClient: fakeDyn(workerCR("a", "w-old", "w-old", "u-old", true, workerSpec("10.0.0.1"))), log: logrus.New()}
		if kube != nil {
			src.kubeClient = kube
		}
		record, err := src.recordRegistrations(ctx, []*corev1.Pod{kubeRank("a", "w-old", "u-old", "10.0.0.1", "kubernetes")})
		if err != nil {
			t.Fatalf("capture: %v", err)
		}
		return record
	}
	restore := func(record map[string]string, ns string, kube *k8sfake.Clientset) error {
		dst := &Agent{dynClient: fakeDyn(), log: logrus.New()}
		if kube != nil {
			dst.kubeClient = kube
		}
		_, err := dst.writeRegistrations(ctx, record, []*corev1.Pod{kubeRank(ns, "w-new", "u-new", "10.0.0.2", "kubernetes")})
		return err
	}
	failing := k8sfake.NewSimpleClientset()
	failing.PrependReactor("list", "services", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("forbidden")
	})

	unlisted := capture(t, nil)
	if _, ok := unlisted["kubeServices.a"]; ok {
		t.Fatalf("a capture without a client kept a Service list: %v", unlisted)
	}
	listed := capture(t, noServices())
	for _, c := range []struct {
		name   string
		record map[string]string
		kube   *k8sfake.Clientset
	}{
		{"the capture kept no Service list", unlisted, noServices()},
		{"the target's Services cannot be listed", listed, failing},
		{"no client to list the target's Services", listed, nil},
	} {
		if err := restore(c.record, "b", c.kube); !errors.Is(err, errServicesUnknown) {
			t.Errorf("%s: restore into b = %v, want errServicesUnknown", c.name, err)
		}
	}
	if err := restore(listed, "b", noServices()); err != nil {
		t.Errorf("both lists known: restore into b = %v", err)
	}
	if err := restore(unlisted, "a", failing); err != nil {
		t.Errorf("same namespace, no lists: restore into a = %v", err)
	}
}
