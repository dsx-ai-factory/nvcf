// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// A group restore whose group record cannot be written never leaves a
// rank marked restored and unwatched: the restored-pod watch finds a
// group rank only through that record, so a rank marked without it keeps
// its route after its engine dies. Here the follower's engine dies after
// the restore; its registration must not outlive it.
func TestRestoreGroup_NoRankMarkedRestoredUnwatched(t *testing.T) {
	c, kc, leader, dyn := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restored := false
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		restored = true
		return &GroupRestoreResult{}, nil
	}
	// Once the instance is restored, the group record cannot be written.
	kc.PrependReactor("update", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if restored && act.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap).Name == criuGroupConfigMapName("k1") {
			return true, nil, errors.New("apiserver unavailable")
		}
		return false, nil, nil
	})
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	c.restoreGroup(rctx, leader, "k1", 2)

	if !restored {
		t.Fatal("the group restore did not run")
	}
	follower, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{})
	if err == nil && follower.Annotations[webhook.CRIURestoredAnnotation] != "" {
		// Marked restored: the watch must own it. Its engine dies (the
		// container restarted after the restore).
		if _, ok, rerr := c.restoredBy(ctx, follower); rerr != nil || !ok {
			t.Errorf("the follower is marked restored and the restored-pod watch does not own it (%v): a dead engine stays routed", rerr)
		}
		at := restoredAt(follower).Add(time.Second)
		follower.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "engine", RestartCount: 1,
			LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(at)}}}}
		watched(t, c, follower)
	}
	if _, gerr := dyn.Resource(dynamoWorkerMetadata).Namespace("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); !apierrors.IsNotFound(gerr) {
		t.Errorf("the follower's registration outlives its engine (get: %v): a frontend keeps routing to it", gerr)
	}
}

// A newer capture took the group record while the restore ran: the
// restore no longer owns it. It changes nothing of the newer capture's
// record (no restored pods, no stall), marks no rank, and ends its own
// instance, whose ranks the watch could not find.
func TestRestoreGroup_RecordTakenByANewerCapture(t *testing.T) {
	c, kc, leader, dyn := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	var newer map[string]string
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		cm.Data["checkpoint.0"], cm.Data["checkpoint.1"] = "n0", "n1"
		if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		newer = cm.Data
		return &GroupRestoreResult{}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	c.restoreGroup(rctx, leader, "k1", 2)

	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	for _, k := range []string{groupRestoredPodsKey, "stalls", "replacements"} {
		if cm.Data[k] != newer[k] {
			t.Errorf("the newer capture's record changed: %s = %q, was %q", k, cm.Data[k], newer[k])
		}
	}
	for _, name := range []string{"kimi-0", "kimi-1"} {
		p, err := kc.CoreV1().Pods("fn").Get(ctx, name, metav1.GetOptions{})
		if err == nil && p.Annotations[webhook.CRIURestoredAnnotation] != "" {
			t.Errorf("%s was marked restored with no record naming it: its engine is not watched", name)
		}
		if _, gerr := dyn.Resource(dynamoWorkerMetadata).Namespace("fn").Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(gerr) {
			t.Errorf("%s keeps its registration (get: %v)", name, gerr)
		}
	}
}

// kubeGroupRestoreFixture is groupFixture with both ranks registering
// through Kubernetes in container mode (the leader probed), their
// capture's registrations in the record, and a fast group record retry.
func kubeGroupRestoreFixture(t *testing.T) (*criuAutoRestorer, *k8sfake.Clientset, *corev1.Pod, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	noServiceAccount(t)
	oldR := groupRecordRetry
	groupRecordRetry.first, groupRecordRetry.most, groupRecordRetry.total = time.Millisecond, time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() { groupRecordRetry = oldR })
	c, kc, leader := groupFixture(t)
	ctx := context.Background()
	dynEnv := []corev1.EnvVar{{Name: "DYN_NAMESPACE", Value: "qwen"}, {Name: "DYN_DISCOVERY_BACKEND", Value: "kubernetes"}, {Name: "DYN_KUBE_DISCOVERY_MODE", Value: "container"}}
	ips := []string{"10.0.1.5", "10.0.1.6"}
	srcDyn := fakeDyn()
	sources := make([]*corev1.Pod, 0, 2)
	for i, name := range []string{"kimi-0", "kimi-1"} {
		p, err := kc.CoreV1().Pods("fn").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		p.Spec.Containers[1].Env = dynEnv
		if i == 0 {
			p.Spec.Containers[1].ReadinessProbe = &corev1.Probe{}
		}
		p.Annotations[webhook.CRIURestoreContainerAnnotation] = "engine"
		p.Annotations[webhook.CRIUGroupOrdinalAnnotation] = strconv.Itoa(i)
		p.Annotations[webhook.CRIUGroupSizeAnnotation] = "2"
		p.Spec.NodeName = "node-" + name
		p.Status.Phase, p.Status.PodIP = corev1.PodRunning, ips[i]
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "engine", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
		if p, err = kc.CoreV1().Pods("fn").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			leader = p
		}
		src := p.DeepCopy()
		src.Namespace, src.UID, src.Status.PodIP = "src", types.UID("src-"+name), "10.0.0."+strconv.Itoa(i+5)
		sources = append(sources, src)
		if _, err := srcDyn.Resource(dynamoWorkerMetadata).Namespace("src").Create(ctx,
			workerCR("src", name, name, string(src.UID), true, workerSpecID(src.Status.PodIP, int64(1000+i))), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	data, err := (&Agent{dynClient: srcDyn}).recordRegistrations(ctx, sources)
	if err != nil {
		t.Fatal(err)
	}
	setRecord(t, kc, data)
	dyn := fakeDyn()
	c.a.dynClient = dyn
	return c, kc, leader, dyn
}

// writeRestoreMarker leaves the marker of a restore an earlier run of the
// agent did not finish, for pod uid.
func writeRestoreMarker(t *testing.T, a *Agent, ns, pod string, uid types.UID) {
	t.Helper()
	p := a.recordPaths(captureMarkers, string(uid)+".json")[0]
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		t.Fatal(err)
	}
	b := fmt.Sprintf(`{"namespace":%q,"pod":%q,"uid":%q,"state":"capturing","boot":"b","epoch":"earlier"}`, ns, pod, uid)
	if err := os.WriteFile(p, []byte(b), 0o600); err != nil {
		t.Fatal(err)
	}
}

// After an agent restart, a pod whose restore an earlier run did not
// finish (its restore marker is still there) runs a GPU process: the
// retry's restore refuses it as not a placeholder. That is no proof the
// restore succeeded; no route is published to it, and it is not marked
// restored, until the marker is settled (capture_marker.go).
func TestCRIUAutoRestore_NoRouteToAnUnfinishedRestore(t *testing.T) {
	ctx := context.Background()
	src := &Agent{dynClient: fakeDyn(workerCR("a", "w-old", "w-old", "u-old", true, workerSpec("10.0.0.5")))}
	data, err := src.recordRegistrations(ctx, []*corev1.Pod{containerModeRank("a", "w-old", "u-old", "10.0.0.5")})
	if err != nil {
		t.Fatal(err)
	}
	data["state"], data["size"], data["checkpoint.0"] = "complete", "1", "abc__20261008-101010"
	pod := containerModeRank("sr-1", "fn-0", "u1", "10.0.1.5")
	pod.Annotations = map[string]string{webhook.CRIURestoreAnnotation: "abc__20261008-101010", webhook.CRIURestoreContainerAnnotation: "main", webhook.CRIUGroupAnnotation: "k1"}
	pod.Status.Phase = corev1.PodRunning
	kc := k8sfake.NewSimpleClientset(pod, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName("k1"), Namespace: "nvsnap-system"}, Data: data})
	dyn := fakeDyn()
	a := &Agent{kubeClient: kc, dynClient: dyn, log: logrus.New()}
	a.config.CheckpointDir = t.TempDir()
	writeRestoreMarker(t, a, "sr-1", "fn-0", "u1")
	prev := restoreForRequest
	ran := 0
	restoreForRequest = func(*Agent, context.Context, RestoreRequest) (*RestoreResult, error) {
		ran++
		return nil, fmt.Errorf("criu-v2: target pod is running a GPU workload (pid 7): %w", errNotPlaceholder)
	}
	t.Cleanup(func() { restoreForRequest = prev })
	c := a.criuRestorer()
	c.attempted.Store(types.UID("u1"), struct{}{})

	c.restore(ctx, "sr-1", "fn-0", "u1", "abc__20261008-101010", "main", "k1", true)

	// Nothing of the restore runs (no identity keeper, no instance ID
	// claim, no restore) while the marker is unsettled.
	if ran != 0 {
		t.Errorf("the restore ran %d time(s) while the marker was unsettled", ran)
	}
	if cms, _ := kc.CoreV1().ConfigMaps("sr-1").List(ctx, metav1.ListOptions{}); len(cms.Items) != 0 {
		t.Errorf("%d instance ID claims made while the marker was unsettled", len(cms.Items))
	}

	if _, gerr := dyn.Resource(dynamoWorkerMetadata).Namespace("sr-1").Get(ctx, "fn-0", metav1.GetOptions{}); !apierrors.IsNotFound(gerr) {
		t.Errorf("a registration was written for a restore that may have failed (get: %v)", gerr)
	}
	p, _ := kc.CoreV1().Pods("sr-1").Get(ctx, "fn-0", metav1.GetOptions{})
	if p.Annotations[webhook.CRIURestoredAnnotation] != "" {
		t.Error("the pod was marked restored while its restore marker says the restore did not finish")
	}
	if _, ok := c.restoredRecordOf("u1"); ok {
		t.Error("the restore was recorded as this agent's while its marker says it did not finish")
	}
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if got := cm.Data[groupRestoredPodsKey]; got != "" {
		t.Errorf("group record names restored pods %q, want none", got)
	}
	if _, retry := c.attempted.Load(types.UID("u1")); retry {
		t.Error("the pod is not tried again once its marker is settled")
	}
	// The marker settled (recovery left the pod, which serves): the next
	// try finishes what the earlier run did not.
	if err := os.Remove(a.recordPaths(captureMarkers, "u1.json")[0]); err != nil {
		t.Fatal(err)
	}
	c.restore(ctx, "sr-1", "fn-0", "u1", "abc__20261008-101010", "main", "k1", true)
	if _, gerr := dyn.Resource(dynamoWorkerMetadata).Namespace("sr-1").Get(ctx, "fn-0", metav1.GetOptions{}); gerr != nil {
		t.Errorf("no registration once the marker settled: %v", gerr)
	}
	if p, _ := kc.CoreV1().Pods("sr-1").Get(ctx, "fn-0", metav1.GetOptions{}); p.Annotations[webhook.CRIURestoredAnnotation] == "" {
		t.Error("not marked restored once the marker settled")
	}
}

// A marker that recovery never settles does not hold the pod for ever:
// past recovery's own budget, the pod is deleted for its controller to
// replace, as a restore that did not run.
func TestCRIUAutoRestore_UnsettledMarkerExpires(t *testing.T) {
	ctx := context.Background()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "sr-1", Name: "fn-0", UID: "u1",
		Annotations: map[string]string{webhook.CRIURestoreAnnotation: "abc__20261008-101010", webhook.CRIURestoreContainerAnnotation: "main"}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	kc := k8sfake.NewSimpleClientset(pod)
	a := &Agent{kubeClient: kc, log: logrus.New()}
	a.config.CheckpointDir = t.TempDir()
	writeRestoreMarker(t, a, "sr-1", "fn-0", "u1")
	prev := restoreForRequest
	restoreForRequest = func(*Agent, context.Context, RestoreRequest) (*RestoreResult, error) {
		t.Error("the restore ran while the marker was unsettled")
		return nil, errNotPlaceholder
	}
	t.Cleanup(func() { restoreForRequest = prev })
	c := a.criuRestorer()
	c.restore(ctx, "sr-1", "fn-0", "u1", "abc__20261008-101010", "main", "", false)
	if _, err := kc.CoreV1().Pods("sr-1").Get(ctx, "fn-0", metav1.GetOptions{}); err != nil {
		t.Fatalf("deleted at once: %v", err)
	}
	// First seen longer ago than recovery tries.
	c.attempted.Store(unsettledKey("u1"), time.Now().Add(-recoverRetry.total-time.Minute))
	c.restore(ctx, "sr-1", "fn-0", "u1", "abc__20261008-101010", "main", "", false)
	if _, err := kc.CoreV1().Pods("sr-1").Get(ctx, "fn-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the pod is still held past recovery's budget (get: %v)", err)
	}
}

// Replicas of one configuration restore from one capture and share its
// group record: a later replica's restore keeps the earlier replica's
// ranks watched.
func TestRestoreGroup_AnotherReplicaKeepsRanksWatched(t *testing.T) {
	c, kc, leader, _ := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		return &GroupRestoreResult{}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	// Another replica's restore of the same capture.
	if err := c.updateGroupRecord(ctx, "k1", func(d map[string]string) bool {
		return recordRestored(d, "c0", "other-0/engine,other-1/engine")
	}); err != nil {
		t.Fatal(err)
	}
	follower, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{})
	if err != nil || follower.Annotations[webhook.CRIURestoredAnnotation] == "" {
		t.Fatalf("the follower is not marked restored (%v)", err)
	}
	if ref, ok, rerr := c.restoredBy(ctx, follower); rerr != nil || !ok || ref.container != "engine" {
		t.Errorf("restoredBy = %+v, %v, %v after another replica's restore; want the follower still watched", ref, ok, rerr)
	}
}
