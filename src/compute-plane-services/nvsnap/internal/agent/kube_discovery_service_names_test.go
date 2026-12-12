// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// captureBootstrap captures one rank of namespace a whose registration
// names host as its bootstrap host, with objs as the cluster.
func captureBootstrap(t *testing.T, host string, objs ...runtime.Object) map[string]string {
	t.Helper()
	src := &Agent{dynClient: fakeDyn(workerCR("a", "w-old", "w-old", "u-old", true, bootstrapSpec(host))), kubeClient: k8sfake.NewSimpleClientset(objs...), log: logrus.New()}
	r, err := src.recordRegistrations(context.Background(), []*corev1.Pod{kubeRank("a", "w-old", "u-old", "10.0.0.1", "kubernetes")})
	if err != nil {
		t.Fatalf("%s: capture: %v", host, err)
	}
	return r
}

// Hosts that resolve through the capture namespace a (Service web,
// ClusterIP, port "http"/TCP; headless etcd) are never restored into b.
// With ndots:5 the resolver first tries <name>.a.svc.<zone>, and CoreDNS
// reads up to three labels before a Service as an endpoint, a port and a
// protocol (http.tcp.web, _http._tcp.web, x.pin._zone.web): each resolves
// to web's addresses in a. A list of hosts in one peer string is judged
// host by host. Names whose last label is no Service of either namespace
// still pass.
func TestNamespaceLocalServiceNameShapes(t *testing.T) {
	web := service("a", "web", "10.96.0.5")
	web.Spec.Ports = []corev1.ServicePort{{Name: "http", Protocol: corev1.ProtocolTCP, Port: 8000}}
	objs := []runtime.Object{web, service("a", "etcd", "None")}
	for _, host := range []string{
		"http.tcp.web",
		"http.tcp.web:8000",
		"_http._tcp.web",
		"_http._tcp.web:8000",
		"x.pin._zone.web",
		"etcd-0.etcd:2379,etcd-1.etcd:2379",
		"etcd:2379,nats:4222",
		"nats.nats:4222, etcd-0.etcd:2379",
		"nats.nats:4222 etcd:2379",
		"nats.nats:4222,x:y:z", // a part whose host cannot be told
		"nats.nats:4222 a@b",
	} {
		r := captureBootstrap(t, host, objs...)
		if err := restoreInto(context.Background(), r, "b"); err == nil {
			t.Errorf("%q: restored into namespace b (resolves through a at capture)", host)
		}
	}
	for _, host := range []string{
		"api.example.com:443",
		"a.b.nats:4222",
		"nats.nats:4222,etcd.dynamo-system:2379",
	} {
		r := captureBootstrap(t, host, objs...)
		if err := restoreInto(context.Background(), r, "b"); err != nil {
			t.Errorf("%q: refused across namespaces (%v), though it resolves alike everywhere", host, err)
		}
	}
	// Services not known at capture (the list failed): a name of up to
	// four labels may be a Service's, and is refused across namespaces.
	broken := k8sfake.NewSimpleClientset()
	failServiceList(broken)
	for _, host := range []string{"http.tcp.web:8000", "x.pin._zone.web"} {
		src := &Agent{dynClient: fakeDyn(workerCR("a", "w-old", "w-old", "u-old", true, bootstrapSpec(host))), kubeClient: broken, log: logrus.New()}
		r, err := src.recordRegistrations(context.Background(), []*corev1.Pod{kubeRank("a", "w-old", "u-old", "10.0.0.1", "kubernetes")})
		if err != nil {
			t.Fatal(err)
		}
		if err := restoreInto(context.Background(), r, "b"); err == nil {
			t.Errorf("%q: restored into b with the capture namespace's Services unknown", host)
		}
	}
	// The same namespace: every shape resolves as at capture.
	for _, host := range []string{"http.tcp.web:8000", "etcd-0.etcd:2379,etcd-1.etcd:2379"} {
		r := captureBootstrap(t, host, objs...)
		if err := restoreInto(context.Background(), r, "a"); err != nil {
			t.Errorf("%q: refused in its own namespace: %v", host, err)
		}
	}
}

// The placeholder's own two-label name <hostname>.<subdomain>, and the
// FQDN it moves to, resolve only when the target namespace has a Service
// named after the subdomain, headless: without one, the restore is
// refused; with one, the name moves.
func TestOwnSubdomainNeedsItsServiceInTheTargetNamespace(t *testing.T) {
	ctx := context.Background()
	for _, host := range []string{"w-0.sub:5000", "w-0.sub.a.svc.cluster.local:5000"} {
		old := kubeRank("a", "w-0", "u-old", "10.0.0.1", "kubernetes")
		old.Spec.Hostname, old.Spec.Subdomain = "w-0", "sub"
		src := &Agent{dynClient: fakeDyn(workerCR("a", "w-0", "w-0", "u-old", true, bootstrapSpec(host))), kubeClient: k8sfake.NewSimpleClientset(service("a", "sub", "None")), log: logrus.New()}
		r, err := src.recordRegistrations(ctx, []*corev1.Pod{old})
		if err != nil {
			t.Fatal(err)
		}
		place := func() *corev1.Pod {
			p := kubeRank("b", "w-0", "u-new", "10.0.0.2", "kubernetes")
			p.Spec.Hostname, p.Spec.Subdomain = "w-0", "sub"
			return p
		}
		dst := &Agent{dynClient: fakeDyn(), kubeClient: k8sfake.NewSimpleClientset(), log: logrus.New()} // b has no Service sub
		if later, err := dst.writeRegistrations(ctx, r, []*corev1.Pod{place()}); err == nil {
			t.Errorf("%s: restored into b with no Service sub; would publish %v", host, later[0].spec["data"].(map[string]any)["bootstrap"])
		}
		broken := k8sfake.NewSimpleClientset()
		failServiceList(broken)
		dst = &Agent{dynClient: fakeDyn(), kubeClient: broken, log: logrus.New()}
		if _, err := dst.writeRegistrations(ctx, r, []*corev1.Pod{place()}); err == nil {
			t.Errorf("%s: restored into b whose Services could not be listed", host)
		}
		// Only a headless Service is sure to give a pod of the subdomain
		// a DNS name: a ClusterIP one of that name is refused too.
		dst = &Agent{dynClient: fakeDyn(), kubeClient: k8sfake.NewSimpleClientset(service("b", "sub", "10.96.0.7")), log: logrus.New()}
		if _, err := dst.writeRegistrations(ctx, r, []*corev1.Pod{place()}); err == nil {
			t.Errorf("%s: restored into b whose Service sub is not headless", host)
		}
		dst = &Agent{dynClient: fakeDyn(), kubeClient: k8sfake.NewSimpleClientset(service("b", "sub", "None")), log: logrus.New()}
		later, err := dst.writeRegistrations(ctx, r, []*corev1.Pod{place()})
		if err != nil {
			t.Fatalf("%s: refused though b has Service sub: %v", host, err)
		}
		got := later[0].spec["data"].(map[string]any)["bootstrap"].(map[string]any)["bootstrap_host"].(string)
		if strings.Contains(got, ".a.") {
			t.Errorf("%s: published %q, still naming namespace a", host, got)
		}
	}
}

// failServiceList makes cs fail every Service list.
func failServiceList(cs *k8sfake.Clientset) {
	cs.PrependReactor("list", "services", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("services unavailable")
	})
}

// A dotted hostname with no subdomain (spec.hostname worker.v1) is the
// pod's bare hostname, which /etc/hosts gives it in any namespace: it
// moves across namespaces with no Service.
func TestDottedBareHostnameMovesAcrossNamespaces(t *testing.T) {
	old := podIdentity{IPs: []string{"10.0.0.5"}, Hostname: "worker.v1", Namespace: "a"}
	to := podIdentity{IPs: []string{"10.0.1.5"}, Hostname: "worker.v2", Namespace: "b"}
	got, err := movePod(json.RawMessage(`{"bootstrap_host":"worker.v1:5000"}`), old, to)
	if err != nil {
		t.Fatalf("refused: %v", err)
	}
	if h := got["bootstrap_host"]; h != "worker.v2:5000" {
		t.Errorf("bootstrap_host = %v, want worker.v2:5000", h)
	}
}
