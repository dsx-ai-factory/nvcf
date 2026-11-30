// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// withoutDynNamespace makes p a MiniMax-shaped worker: it runs the Dynamo
// TensorRT-LLM module and names no Dynamo namespace.
func withoutDynNamespace(p *corev1.Pod) *corev1.Pod {
	c := &p.Spec.Containers[0]
	c.Command = []string{"sh", "-c"}
	c.Args = []string{"exec python3 -m dynamo.trtllm --model /config/models/m --request-plane tcp"}
	var env []corev1.EnvVar
	for _, e := range c.Env {
		if e.Name != "DYN_NAMESPACE" {
			env = append(env, e)
		}
	}
	c.Env = env
	return p
}

// A worker that names no Dynamo namespace is seen by the identity restore
// as one that does: same etcd, same candidacy, and agent and webhook
// agree that it is Dynamo. A pod that is not Dynamo stays out.
func TestIdentity_WorkerWithoutDynNamespace(t *testing.T) {
	a := idAgent(fake.NewSimpleClientset(), true)
	named := idWorker("w-named", idOldIP)
	bare := withoutDynNamespace(idWorker("w-bare", idOldIP))
	if !webhook.DynamoComponent(bare) {
		t.Fatal("the webhook does not see the worker as Dynamo")
	}
	if got, want := dynamoEtcdEndpoints(bare), dynamoEtcdEndpoints(named); got != want || got == "" {
		t.Fatalf("etcd endpoints %q; want %q, as for a worker naming DYN_NAMESPACE", got, want)
	}
	if b, why := identityRestoreCandidate(bare); b != identityBackendEtcd {
		t.Fatalf("not an identity candidate: %q", why)
	}
	if !a.keepsDynamoIdentity(bare) || !a.keepsDynamoNamespace(bare) {
		t.Fatal("identity on: the worker is not kept as itself")
	}
	if idAgent(fake.NewSimpleClientset(), false).keepsDynamoIdentity(bare) {
		t.Fatal("identity off: the worker is kept as itself")
	}
	plain := withoutDynNamespace(idWorker("w-plain", idOldIP))
	plain.Spec.Containers[0].Args = []string{"exec vllm serve m"}
	if webhook.DynamoComponent(plain) || dynamoEtcdEndpoints(plain) != "" {
		t.Fatal("a pod that does not run Dynamo is seen as Dynamo")
	}
	if b, _ := identityRestoreCandidate(plain); b != "" {
		t.Fatal("a pod that does not run Dynamo is an identity candidate")
	}
}

// Its Dynamo namespace is its pod's, held in memory: an identity captured
// in one namespace restores only there, as for a worker naming its
// namespace (TestLoneRestore_OwnNamespaceIdentityOnlyThere).
func TestLoneRestore_ImplicitDynamoNamespaceIdentityOnlyThere(t *testing.T) {
	fastIdentity(t)
	ctx := context.Background()
	f := newFakeEtcd(t)
	base := idRecord(t, f.dynamoWorkerKeys(idLease, idOldIP), f)
	useFakeEtcd(t, f)
	for _, tc := range []struct {
		capturedIn string
		restored   bool
	}{{"shared", true}, {"elsewhere", false}} {
		t.Run("captured in "+tc.capturedIn, func(t *testing.T) {
			rec := base.DeepCopy()
			rec.Data[identityNamespaceKey] = tc.capturedIn
			f.mu.Lock()
			f.kvs, f.leases = map[string]etcdKV{}, map[int64]*fakeLease{}
			f.mu.Unlock()
			pod := withoutDynNamespace(idPlaceholder("w-new", idNewIP))
			if webhook.NamesOwnInstance(pod) != "" {
				t.Fatalf("setup: the pod names its instance through %s, so this would not test the implicit namespace", webhook.NamesOwnInstance(pod))
			}
			kc := fake.NewSimpleClientset(rec, pod)
			c := idAgent(kc, true).criuRestorer()
			saved := restoreForRequest
			t.Cleanup(func() { restoreForRequest = saved })
			restored := false
			restoreForRequest = func(*Agent, context.Context, RestoreRequest) (*RestoreResult, error) {
				restored = true
				return nil, errors.New("stop here")
			}
			c.restore(ctx, "shared", "w-new", pod.UID, "ck", "main", idKey, false)
			if restored != tc.restored {
				t.Fatalf("restored %v; want %v", restored, tc.restored)
			}
		})
	}
}
