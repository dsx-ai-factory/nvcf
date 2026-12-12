// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/modelvolume"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// gangRank is rank ord of a two-pod gang on Kubernetes discovery under
// gpushare, Ready, on node n0.
func gangRank(name, ip, ord string) *corev1.Pod {
	p := idWorker(name, ip)
	p.Annotations[modelvolume.CacheOrdinalAnnotation] = ord
	p.Annotations[modelvolume.CacheGroupSizeAnnotation] = "2"
	p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "DYN_NAMESPACE", Value: "qwen"}, {Name: "DYN_DISCOVERY_BACKEND", Value: "kubernetes"},
		{Name: "LD_PRELOAD", Value: webhook.GPUShareLibPath}}
	return p
}

// A multi-node engine's follower serves nothing of its own: only the
// leader registers. A gang whose leader serves through its readiness
// probe and registered is captured with a follower that owns no
// registration; the follower's capture keeps none.
func TestCaptureGroup_FollowerWithoutARegistration(t *testing.T) {
	for _, tc := range []struct {
		name         string
		probed       bool
		leaderDWM    bool
		wantCaptured bool
	}{
		{"probed leader registered", true, true, true},
		{"unprobed leader", false, true, false},
		{"leader not registered", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saved := groupWarmupWait
			groupWarmupWait = 0
			t.Cleanup(func() { groupWarmupWait = saved })
			leader := gangRank("w-0", "10.0.0.5", "0")
			if tc.probed {
				leader.Spec.Containers[0].ReadinessProbe = &corev1.Probe{}
			}
			follower := gangRank("w-1", "10.0.0.6", "1")
			agentPod := ready(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "nvsnap-agent-x", Namespace: "nvsnap-system",
				Labels: map[string]string{"app": "nvsnap-agent"}}, Spec: corev1.PodSpec{NodeName: "n0"}})
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n0"},
				Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "127.0.0.1"}}}}
			kc := fake.NewSimpleClientset(leader, follower, agentPod, node, sharedNamespace())
			a := idAgent(kc, false)
			if tc.leaderDWM {
				a.dynClient = fakeDyn(workerCR("shared", "w-0", "w-0", string(leader.UID), true, workerSpec("10.0.0.5")))
			} else {
				a.dynClient = fakeDyn()
			}
			// The ranks' agents: no connections to companions, and no
			// dump (the capture ends there).
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _ = json.NewEncoder(w).Encode([]string{}) }))
			defer srv.Close()
			_, port, err := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
			if err != nil {
				t.Fatal(err)
			}
			a.config.ListenAddr = ":" + port
			a.seedDrivers()
			var logs strings.Builder
			a.log = logrus.New()
			a.log.SetOutput(&logs)
			a.criuRestorer().captureGroup(context.Background(), leader, "", 2)
			captured := strings.Contains(logs.String(), "instance ready; checkpointing it")
			refused := strings.Contains(logs.String(), "cannot keep a rank's Kubernetes registration")
			if captured != tc.wantCaptured || refused == tc.wantCaptured {
				t.Errorf("checkpointed %v, refused for a registration %v; want checkpointed %v\n%s", captured, refused, tc.wantCaptured, logs.String())
			}
		})
	}
}

// What such a capture keeps: the follower's registration is recorded
// empty, and its restore writes none, while the leader's is written. A
// leader recorded without one is refused.
func TestWriteRegistrationsFollowerWithoutARegistration(t *testing.T) {
	ctx := context.Background()
	leader := gangRank("w-0", "10.0.0.5", "0")
	leader.Spec.Containers[0].ReadinessProbe = &corev1.Probe{}
	src := &Agent{dynClient: fakeDyn(workerCR("shared", "w-0", "w-0", string(leader.UID), true, workerSpec("10.0.0.5")))}
	data, err := src.recordRegistrations(ctx, []*corev1.Pod{leader, gangRank("w-1", "10.0.0.6", "1")})
	if err != nil {
		t.Fatal(err)
	}
	var r1 rankRegistrations
	if uerr := json.Unmarshal([]byte(data[fmt.Sprintf(kubeRegistrationKey, 1)]), &r1); uerr != nil || len(r1.Objects) != 0 {
		t.Fatalf("follower's record %q (%v); want one with no object", data[fmt.Sprintf(kubeRegistrationKey, 1)], uerr)
	}
	dyn := fakeDyn()
	dst := &Agent{dynClient: dyn, kubeClient: fake.NewSimpleClientset(), log: logrus.New()}
	ph := []*corev1.Pod{gangRank("n-0", "10.0.1.5", "0"), gangRank("n-1", "10.0.1.6", "1")}
	ph[0].UID, ph[1].UID = types.UID("n-0-uid"), types.UID("n-1-uid")
	later, err := dst.writeRegistrations(ctx, data, ph)
	if err == nil {
		err = dst.writeRestoredRegistrations(ctx, later, nil)
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dyn.Resource(dynamoWorkerMetadata).Namespace("shared").Get(ctx, "n-0", metav1.GetOptions{}); err != nil {
		t.Errorf("the leader's registration: %v", err)
	}
	if _, err := dyn.Resource(dynamoWorkerMetadata).Namespace("shared").Get(ctx, "n-1", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("a registration was written for the follower (err %v)", err)
	}
	// Rank 0 recorded with no registration: refused.
	swapped := map[string]string{fmt.Sprintf(kubeRegistrationKey, 0): data[fmt.Sprintf(kubeRegistrationKey, 1)],
		fmt.Sprintf(kubeRegistrationKey, 1): data[fmt.Sprintf(kubeRegistrationKey, 0)]}
	if _, err := (&Agent{dynClient: fakeDyn(), kubeClient: fake.NewSimpleClientset(), log: logrus.New()}).writeRegistrations(ctx, swapped, ph); err == nil {
		t.Error("a leader recorded with no registration was restored")
	}
	// An unprobed leader does not vouch for its follower: refused at capture.
	unprobed := gangRank("w-0", "10.0.0.5", "0")
	if _, err := src.recordRegistrations(ctx, []*corev1.Pod{unprobed, gangRank("w-1", "10.0.0.6", "1")}); err == nil {
		t.Error("an unregistered follower of an unprobed leader was captured")
	}
	// A probe on a sidecar does not say the engine serves.
	sidecar := gangRank("w-0", "10.0.0.5", "0")
	sidecar.Spec.Containers = append(sidecar.Spec.Containers, corev1.Container{Name: "proxy", ReadinessProbe: &corev1.Probe{}})
	if _, err := src.recordRegistrations(ctx, []*corev1.Pod{sidecar, gangRank("w-1", "10.0.0.6", "1")}); err == nil {
		t.Error("an unregistered follower was captured on a sidecar's probe")
	}
	// A follower whose engine has its own readiness probe serves on its
	// own: one that has not registered has not registered yet.
	probedFollower := gangRank("w-1", "10.0.0.6", "1")
	probedFollower.Spec.Containers[0].ReadinessProbe = &corev1.Probe{}
	if _, err := src.recordRegistrations(ctx, []*corev1.Pod{leader, probedFollower}); err == nil {
		t.Error("an unregistered follower with its own readiness probe was captured")
	}
}
