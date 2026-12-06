// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// miniMaxWorker is a Dynamo TensorRT-LLM worker shaped like MiniMax's: it
// names no Dynamo namespace (no DYN_NAMESPACE, --namespace or --endpoint)
// and registers in its namespace's etcd.
func miniMaxWorker(ns string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "dynamo-worker-trt-0", Namespace: ns},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name:    "main",
			Command: []string{"sh", "-c"},
			Args:    []string{"exec python3 -m dynamo.trtllm --model /config/models/m --request-plane tcp"},
			Env: []corev1.EnvVar{
				{Name: "NATS_SERVER", Value: "nats://mini-service-nats:4222"},
				{Name: "ETCD_ENDPOINTS", Value: "mini-service-etcd:2379"},
			},
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("2")}},
		}}},
	}
}

// The Dynamo namespace is resolved as Dynamo resolves it: an endpoint,
// else --namespace, else a literal DYN_NAMESPACE, else, for a Dynamo
// module, the pod's own namespace. A namespace nvsnap cannot read (by
// reference, empty, malformed) is no namespace, as before.
func TestDynamoNamespace(t *testing.T) {
	ref := &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}
	dynamo := []string{"python3", "-m", "dynamo.trtllm"}
	for _, tc := range []struct {
		name     string
		argv     []string
		env      []corev1.EnvVar
		ns       string
		implicit bool
		ok       bool
	}{
		{"MiniMax: Dynamo module, nothing named", dynamo, nil, "fn", true, true},
		{"module inside sh -c", []string{"sh", "-c", "exec python3 -m dynamo.vllm --model m"}, nil, "fn", true, true},
		{"frontend module", []string{"python3", "-m", "dynamo.frontend"}, nil, "fn", true, true},
		{"literal DYN_NAMESPACE", dynamo, []corev1.EnvVar{{Name: "DYN_NAMESPACE", Value: "pool"}}, "pool", false, true},
		{"DYN_NAMESPACE without a Dynamo module (a launcher script)", []string{"/start.sh"}, []corev1.EnvVar{{Name: "DYN_NAMESPACE", Value: "pool"}}, "pool", false, true},
		{"--namespace wins over DYN_NAMESPACE", append(dynamo, "--namespace", "cli"), []corev1.EnvVar{{Name: "DYN_NAMESPACE", Value: "pool"}}, "cli", false, true},
		{"--namespace=", append(dynamo, "--namespace=cli"), nil, "cli", false, true},
		{"--endpoint wins over --namespace", append(dynamo, "--namespace", "cli", "--endpoint", "dyn://ep.backend.generate"), nil, "ep", false, true},
		{"DYN_ENDPOINT", dynamo, []corev1.EnvVar{{Name: "DYN_ENDPOINT", Value: "dyn://ep.backend.generate"}}, "ep", false, true},
		{"DYN_NAMESPACE from the pod's namespace: implicit", dynamo, []corev1.EnvVar{{Name: "DYN_NAMESPACE", ValueFrom: ref}}, "fn", true, true},
		{"DYN_NAMESPACE from a ConfigMap: unknown", dynamo, []corev1.EnvVar{{Name: "DYN_NAMESPACE", ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{Key: "ns"}}}}, "", false, false},
		{"DYN_ENDPOINT by reference: unknown", dynamo, []corev1.EnvVar{{Name: "DYN_ENDPOINT", ValueFrom: ref}}, "", false, false},
		{"empty DYN_NAMESPACE: unknown", dynamo, []corev1.EnvVar{{Name: "DYN_NAMESPACE", Value: ""}}, "", false, false},
		{"malformed endpoint: unknown", append(dynamo, "--endpoint", "backend.generate"), nil, "", false, false},
		// Kubernetes expands $(VAR) in args and env values from the
		// container's env: one from the pod's namespace is the pod's
		// namespace (implicit), a literal one is that value, anything else
		// is unknown.
		{"--namespace $(POD_NAMESPACE): the pod's namespace", append(dynamo, "--namespace", "$(POD_NAMESPACE)"), []corev1.EnvVar{{Name: "POD_NAMESPACE", ValueFrom: ref}}, "fn", true, true},
		{"--namespace=$(POD_NAMESPACE)", append(dynamo, "--namespace=$(POD_NAMESPACE)"), []corev1.EnvVar{{Name: "POD_NAMESPACE", ValueFrom: ref}}, "fn", true, true},
		{"--namespace prefixed with $(POD_NAMESPACE)", append(dynamo, "--namespace", "$(POD_NAMESPACE)-dyn"), []corev1.EnvVar{{Name: "POD_NAMESPACE", ValueFrom: ref}}, "fn-dyn", true, true},
		{"DYN_NAMESPACE $(POD_NAMESPACE)", dynamo, []corev1.EnvVar{{Name: "POD_NAMESPACE", ValueFrom: ref}, {Name: "DYN_NAMESPACE", Value: "$(POD_NAMESPACE)"}}, "fn", true, true},
		{"endpoint in $(POD_NAMESPACE)", append(dynamo, "--endpoint", "dyn://$(POD_NAMESPACE).backend.generate"), []corev1.EnvVar{{Name: "POD_NAMESPACE", ValueFrom: ref}}, "fn", true, true},
		{"--namespace $(NS), NS literal", append(dynamo, "--namespace", "$(NS)"), []corev1.EnvVar{{Name: "NS", Value: "pool"}}, "pool", false, true},
		{"--namespace $(NS), NS from a ConfigMap: unknown", append(dynamo, "--namespace", "$(NS)"), []corev1.EnvVar{{Name: "NS", ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{Key: "ns"}}}}, "", false, false},
		{"--namespace $(UNSET): unknown", append(dynamo, "--namespace", "$(UNSET)"), nil, "", false, false},
		{"--namespace $$(POD_NAMESPACE): escaped, literal", append(dynamo, "--namespace", "$$(POD_NAMESPACE)"), []corev1.EnvVar{{Name: "POD_NAMESPACE", ValueFrom: ref}}, "$(POD_NAMESPACE)", false, true},
		{"not Dynamo (vllm serve)", []string{"vllm", "serve", "m"}, nil, "", false, false},
		{"not Dynamo (a module named like it)", []string{"python3", "-m", "dynamox.trtllm"}, nil, "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "fn"}}
			c := &corev1.Container{Command: tc.argv, Env: tc.env}
			ns, implicit, ok := dynamoNamespace(pod, c)
			if ns != tc.ns || implicit != tc.implicit || ok != tc.ok {
				t.Fatalf("got (%q, implicit %v, ok %v); want (%q, %v, %v)", ns, implicit, ok, tc.ns, tc.implicit, tc.ok)
			}
			if pns, pok := DynamoNamespace(pod, c); pns != ns || pok != ok {
				t.Fatalf("DynamoNamespace (%q, %v) disagrees with dynamoNamespace", pns, pok)
			}
		})
	}
}

// A MiniMax-shaped worker is now a Dynamo component, with instance-local
// endpoints, and its namespace is implicit; one naming DYN_NAMESPACE is
// not implicit; a non-Dynamo pod is neither.
func TestMiniMaxWorkerIsDynamo(t *testing.T) {
	w := miniMaxWorker("fn")
	if !dynamoComponent(w) || !DynamoComponent(w) {
		t.Fatal("a MiniMax-shaped worker is not seen as a Dynamo component")
	}
	if !instanceLocalEndpoints(w) {
		t.Fatal("its dotless etcd and NATS are not seen as instance-local")
	}
	if !ImplicitDynamoNamespace(w) {
		t.Fatal("its Dynamo namespace is not reported as implicit")
	}
	if NamesOwnInstance(w) != "" {
		t.Fatalf("NamesOwnInstance = %q: a whole-instance restore of it must stay allowed", NamesOwnInstance(w))
	}
	shared := miniMaxWorker("fn")
	shared.Spec.Containers[0].Env[1].Value = "etcd.reg.svc.cluster.local:2379"
	if instanceLocalEndpoints(shared) {
		t.Fatal("an etcd of another namespace is seen as instance-local")
	}
	named := miniMaxWorker("fn")
	named.Spec.Containers[0].Env = append(named.Spec.Containers[0].Env, corev1.EnvVar{Name: "DYN_NAMESPACE", Value: "pool"})
	if ImplicitDynamoNamespace(named) {
		t.Fatal("a worker naming DYN_NAMESPACE is reported implicit")
	}
	plain := lwsRank("0")
	if dynamoComponent(plain) || ImplicitDynamoNamespace(plain) {
		t.Fatal("a vllm serve pod is seen as Dynamo")
	}
	frontend := miniMaxWorker("fn")
	frontend.Spec.Containers[0].Args = []string{"exec python3 -m dynamo.frontend --http-port 8000"}
	frontend.Spec.Containers[0].Resources = corev1.ResourceRequirements{}
	if !dynamoComponent(frontend) || ImplicitDynamoNamespace(frontend) {
		t.Fatal("frontend: want a Dynamo component, and not a GPU worker with an implicit namespace")
	}
}

// An identity capture of a worker whose Dynamo namespace is its pod's
// restores only in the namespace it was taken in: elsewhere the restored
// process would register under the captured name, which the new frontend
// does not route to. With no identity (a whole-instance restore: its
// etcd, NATS and frontend come from the same capture) it is admitted as
// before.
func TestCRIUGroupRestore_ImplicitDynamoNamespaceIdentityOnlyThere(t *testing.T) {
	for _, tc := range []struct {
		name, identityNS string
		admitted         bool
	}{
		{"no identity (whole-instance restore)", "", true},
		{"identity captured in the pod's namespace", "fn", true},
		{"identity captured in another namespace", "fn-other", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := CRIUGroup{Checkpoints: []string{"r0__1", "r1__1"}, Nodes: []string{"n0", "n1"}, IdentityNamespace: tc.identityNS}
			m, _ := groupMutator(t, g, "")
			pod := lwsRank("0")
			w := miniMaxWorker("fn")
			c := &pod.Spec.Containers[0]
			c.Command, c.Args, c.Env = w.Spec.Containers[0].Command, w.Spec.Containers[0].Args, w.Spec.Containers[0].Env
			patches, err := m.Mutate(context.Background(), pod)
			if err != nil {
				t.Fatal(err)
			}
			got := applyPatches(t, pod, patches)
			if admitted := got.Annotations[CRIURestoreAnnotation] != ""; admitted != tc.admitted {
				t.Fatalf("admitted %v; want %v", admitted, tc.admitted)
			}
		})
	}
}

// A worker started with --namespace $(POD_NAMESPACE) holds its pod's
// namespace in memory as one that names none does: an identity capture of
// it restores only in the namespace it was taken in.
func TestCRIUGroupRestore_PodNamespaceReferenceIdentityOnlyThere(t *testing.T) {
	ref := &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}
	for _, tc := range []struct {
		name, identityNS string
		admitted         bool
	}{
		{"identity captured in the pod's namespace", "fn", true},
		{"identity captured in another namespace", "fn-other", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := CRIUGroup{Checkpoints: []string{"r0__1", "r1__1"}, Nodes: []string{"n0", "n1"}, IdentityNamespace: tc.identityNS}
			m, _ := groupMutator(t, g, "")
			pod := lwsRank("0")
			c := &pod.Spec.Containers[0]
			c.Command = []string{"python3", "-m", "dynamo.trtllm"}
			c.Args = []string{"--namespace", "$(POD_NAMESPACE)", "--model", "/m"}
			c.Env = []corev1.EnvVar{{Name: "POD_NAMESPACE", ValueFrom: ref},
				{Name: "NATS_SERVER", Value: "nats://mini-service-nats:4222"}, {Name: "ETCD_ENDPOINTS", Value: "mini-service-etcd:2379"}}
			patches, err := m.Mutate(context.Background(), pod)
			if err != nil {
				t.Fatal(err)
			}
			got := applyPatches(t, pod, patches)
			if admitted := got.Annotations[CRIURestoreAnnotation] != ""; admitted != tc.admitted {
				t.Fatalf("admitted %v; want %v", admitted, tc.admitted)
			}
		})
	}
}

// With a fixed Dynamo namespace configured, admission lets an identity
// capture restore into another namespace only when the profile rewrites
// the worker's Dynamo namespace: a literal DYN_NAMESPACE, the worker not
// keeping its own. A namespace from --namespace (literal or by reference),
// from a DYN_NAMESPACE by reference, or kept, is not rewritten: the
// restored worker would register under its source namespace, so it is
// refused.
func TestCRIUGroupRestore_FixedNamespaceShortcutOnlyWhenRewritten(t *testing.T) {
	ref := &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}
	plane := []corev1.EnvVar{{Name: "NATS_SERVER", Value: "nats://mini-service-nats:4222"}, {Name: "ETCD_ENDPOINTS", Value: "mini-service-etcd:2379"},
		{Name: "DYN_DISCOVERY_BACKEND", Value: "etcd"}}
	for _, tc := range []struct {
		name     string
		args     []string
		env      []corev1.EnvVar
		keeps    bool
		admitted bool
	}{
		{"--namespace $(POD_NAMESPACE)", []string{"--namespace", "$(POD_NAMESPACE)"}, []corev1.EnvVar{{Name: "POD_NAMESPACE", ValueFrom: ref}}, false, false},
		{"--namespace naming the pod's namespace", []string{"--namespace", "fn"}, nil, false, false},
		{"--namespace over a literal DYN_NAMESPACE", []string{"--namespace", "fn"}, []corev1.EnvVar{{Name: "DYN_NAMESPACE", Value: "fn"}}, false, false},
		{"DYN_NAMESPACE from the pod's namespace", nil, []corev1.EnvVar{{Name: "DYN_NAMESPACE", ValueFrom: ref}}, false, false},
		{"literal DYN_NAMESPACE the worker keeps", nil, []corev1.EnvVar{{Name: "DYN_NAMESPACE", Value: "fn"}}, true, false},
		{"literal DYN_NAMESPACE, rewritten", nil, []corev1.EnvVar{{Name: "DYN_NAMESPACE", Value: "fn"}}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := CRIUGroup{Checkpoints: []string{"r0__1", "r1__1"}, Nodes: []string{"n0", "n1"}, IdentityNamespace: "fn-other"}
			m, _ := groupMutator(t, g, "")
			m.DynamoNamespace, m.CaptureCandidate = "nvcf-nvsnap", criuCandidates
			m.KeepsDynamoNamespace = func(*corev1.Pod) bool { return tc.keeps }
			pod := lwsRank("0")
			c := &pod.Spec.Containers[0]
			c.Command = []string{"python3", "-m", "dynamo.trtllm"}
			c.Args = append(append([]string{}, tc.args...), "--model", "/m")
			c.Env = append(append([]corev1.EnvVar{}, tc.env...), plane...)
			patches, err := m.Mutate(context.Background(), pod)
			if err != nil {
				t.Fatal(err)
			}
			got := applyPatches(t, pod, patches)
			if admitted := got.Annotations[CRIURestoreAnnotation] != ""; admitted != tc.admitted {
				t.Fatalf("admitted %v; want %v", admitted, tc.admitted)
			}
		})
	}
}

// A Dynamo worker that names no Dynamo namespace gets the lease that
// outlasts a capture too: a 10 s lease expiring while the capture freezes
// the worker deregisters it. A pod that does not run Dynamo gets none.
func TestDynamoLeaseTTL_ImplicitDynamoNamespace(t *testing.T) {
	ctx := context.Background()
	m := &Mutator{DynamoNamespace: "nvcf-nvsnap", DynamoLeaseTTL: 60, CaptureCandidate: criuCandidates}
	ttl := func(p *corev1.Pod) string {
		got := applyPatches(t, p, m.dynamoNamespacePatches(ctx, p))
		for _, e := range got.Spec.Containers[0].Env {
			if e.Name == "ETCD_LEASE_TTL" {
				return e.Value
			}
		}
		return ""
	}
	if got := ttl(miniMaxWorker("sr-1")); got != "60" {
		t.Errorf("worker running only -m dynamo.trtllm: ETCD_LEASE_TTL = %q, want 60", got)
	}
	plain := miniMaxWorker("sr-1")
	plain.Spec.Containers[0].Args = []string{"exec vllm serve m"}
	if got := ttl(plain); got != "" {
		t.Errorf("a pod that does not run Dynamo got ETCD_LEASE_TTL = %q", got)
	}
}
