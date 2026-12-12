// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// The restored condition lets a restored pod serve; it is set only once
// the pod carries the restored annotation, which says what the pod is
// (a restarted agent must not restore into it again, and the condition
// reconciler sets the condition only from it). The annotation's write is
// tried again while it may pass; one that never lands leaves the
// condition unset.
func TestMarkRestored_TheConditionFollowsTheAnnotation(t *testing.T) {
	for _, tc := range []struct {
		name string
		errs []error // the annotation patch's replies, in order
		want bool    // annotated and the condition set
	}{
		{name: "a transient failure, then the write", errs: []error{apierrors.NewServiceUnavailable("etcd leader changed")}, want: true},
		{name: "refused", errs: []error{errWriteRefused(), errWriteRefused(), errWriteRefused()}, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func(r struct{ first, most, total time.Duration }) { markRestoredRetry = r }(markRestoredRetry)
			markRestoredRetry = struct{ first, most, total time.Duration }{time.Millisecond, time.Millisecond, 50 * time.Millisecond}
			c, kc := trustFixture(t)
			ctx := context.Background()
			pod := gatedPlaceholder("p", false)
			if _, err := kc.CoreV1().Pods("tenant").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			errs := tc.errs
			refusing := !tc.want
			kc.PrependReactor("patch", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
				if act.GetSubresource() != "" {
					return false, nil, nil
				}
				if len(errs) > 0 {
					err := errs[0]
					errs = errs[1:]
					return true, nil, err
				}
				if refusing {
					return true, nil, errWriteRefused()
				}
				return false, nil, nil
			})
			err := c.a.markRestored(ctx, "tenant", "p", pod.UID, time.Now(), logrus.NewEntry(logrus.New()))
			got, gerr := kc.CoreV1().Pods("tenant").Get(ctx, "p", metav1.GetOptions{})
			if gerr != nil {
				t.Fatal(gerr)
			}
			annotated := got.Annotations[webhook.CRIURestoredAnnotation] != ""
			if annotated != tc.want || restoredConditionTrue(got) != tc.want || (err == nil) != tc.want {
				t.Fatalf("annotated %v, condition %v, err %v; want %v", annotated, restoredConditionTrue(got), err, tc.want)
			}
		})
	}
}

// A restore that failed after it ran ends only its own session's pods:
// a newer session of the same record (the namespace captured again and
// its session reset) keeps its placeholders and its session as they are.
func TestEndNamespaceRestoreLeavesANewerSessionAlone(t *testing.T) {
	const ns = "fn"
	ctx := context.Background()
	key := nscapture.RecordKeyPrefix + "rec"
	kc := fake.NewSimpleClientset()
	a := &Agent{kubeClient: kc, log: logrus.New()}
	a.config.CheckpointDir = t.TempDir()
	n := a.namespaceCapture()
	if n == nil {
		t.Fatal("no namespace capture")
	}
	if err := n.sessions.Reset(ctx, ns, key, "claim-older"); err != nil {
		t.Fatal(err)
	}
	older, err := n.sessions.Get(ctx, ns)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond)
	if err := n.sessions.Reset(ctx, ns, key, "claim-newer"); err != nil {
		t.Fatal(err)
	}
	newer, err := n.sessions.Get(ctx, ns)
	if err != nil {
		t.Fatal(err)
	}
	pod := func(name string, s *nscapture.Session, restored bool) *corev1.Pod {
		p := restoredPod(name, time.Now().Add(-time.Minute), time.Time{})
		p.Namespace = ns
		p.Annotations[nscapture.SessionAnnotation] = key
		p.Annotations[webhook.CRIUGroupAnnotation] = key
		p.Annotations[nscapture.SessionIDAnnotation] = nscapture.SessionID(s)
		if !restored {
			delete(p.Annotations, webhook.CRIURestoredAnnotation)
		}
		p.Status.Phase = corev1.PodRunning
		return &p
	}
	failed := pod("old-0", older, true)
	for _, p := range []*corev1.Pod{failed, pod("old-1", older, true), pod("new-0", newer, false), pod("new-1", newer, false)} {
		if _, err := kc.CoreV1().Pods(ns).Create(ctx, p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	before, err := kc.CoreV1().ConfigMaps(a.criuFailedNamespace()).Get(ctx, nscapture.SessionName(ns), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	a.criuRestorer().endNamespaceRestore(ctx, failed, key, errors.New("the restored engine is gone"), logrus.NewEntry(logrus.New()))
	left := remainingPods(t, kc)
	slices.Sort(left)
	if !slices.Equal(left, []string{"new-0", "new-1"}) {
		t.Errorf("pods left %v; want the newer session's placeholders, and only them", left)
	}
	after, err := kc.CoreV1().ConfigMaps(a.criuFailedNamespace()).Get(ctx, nscapture.SessionName(ns), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(before.Data, after.Data) {
		t.Errorf("the newer session changed: %v -> %v", before.Data, after.Data)
	}
}

// A restore's history entry is found by its leader, so the restore is
// counted once when both drivers record it.
func TestRestoreHistoryHas(t *testing.T) {
	d := map[string]string{"checkpoint.0": "ck"}
	if restoreHistoryHas(d, "uid-a") {
		t.Fatal("empty history has an entry")
	}
	recordRestoreHistory(d, "ck", time.Now(), time.Minute, "uid-a")
	if !restoreHistoryHas(d, "uid-a") || restoreHistoryHas(d, "uid-b") || restoreHistoryHas(d, "") {
		t.Fatalf("history %q", d[groupRestoresKey])
	}
}
