// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Pass-17 review: a group restore's end acts only on the pods it chose,
// by the UIDs it chose them under, never on a fresh list of the instance
// (finding 1); and a restore is declared restored only if it is still
// the instance's attempt after its last write, a superseded one
// withdrawing its routes and its own marks (finding 2).

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// replaceInTracker replaces the named pods of namespace fn with same-named
// pods of UID "b-"+name, as a rollout does, through the tracker (safe
// inside the clients' reactors). restored marks the replacements restored
// and gives each a route of its own, as their own restore would.
func replaceInTracker(t *testing.T, kc *k8sfake.Clientset, dyn *dynamicfake.FakeDynamicClient, restored bool, names ...string) {
	t.Helper()
	gvr := corev1.SchemeGroupVersion.WithResource("pods")
	for i, n := range names {
		o, err := kc.Tracker().Get(gvr, "fn", n)
		if err != nil {
			t.Fatal(err)
		}
		b := o.(*corev1.Pod).DeepCopy()
		if err := kc.Tracker().Delete(gvr, "fn", n); err != nil {
			t.Fatal(err)
		}
		b.UID, b.ResourceVersion = types.UID("b-"+n), ""
		delete(b.Annotations, webhook.CRIURestoredAnnotation)
		if restored {
			b.Annotations[webhook.CRIURestoredAnnotation] = "by-the-newer-restore"
		}
		if err := kc.Tracker().Add(b); err != nil {
			t.Fatal(err)
		}
		if restored {
			if err := dyn.Tracker().Create(dynamoWorkerMetadata, workerCR("fn", "route-b-"+n, n, string(b.UID), true, workerSpecID(b.Status.PodIP, int64(3000+i))), "fn"); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// recordNewerAttempt writes, straight to the record, the attempt entry of
// a newer restore driven by driver that restored ranks.
func recordNewerAttempt(t *testing.T, kc *k8sfake.Clientset, leader *corev1.Pod, driver types.UID, ranks ...types.UID) {
	t.Helper()
	gvr := corev1.SchemeGroupVersion.WithResource("configmaps")
	o, err := kc.Tracker().Get(gvr, "nvsnap-system", criuGroupConfigMapName("k1"))
	if err != nil {
		t.Fatal(err)
	}
	cm := o.(*corev1.ConfigMap).DeepCopy()
	rs := make([]string, len(ranks))
	for i, r := range ranks {
		rs[i] = string(r)
	}
	cm.Data[groupAttemptKey(leader)] = "fn/" + string(driver) + "@" + time.Now().UTC().Format(time.RFC3339) + ";" + strings.Join(rs, ",")
	if err := kc.Tracker().Update(gvr, cm, "nvsnap-system"); err != nil {
		t.Fatal(err)
	}
}

// assertReplacementsSurvive checks that each named pod is its
// replacement ("b-"+name), and, when routed, that its route is there.
func assertReplacementsSurvive(t *testing.T, kc *k8sfake.Clientset, dyn *dynamicfake.FakeDynamicClient, routed bool, names ...string) {
	t.Helper()
	ctx := context.Background()
	for _, n := range names {
		p, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{})
		if err != nil || p.UID != types.UID("b-"+n) {
			t.Errorf("%s: replacement deleted by the older restore's end (%v)", n, err)
			continue
		}
		if !routed {
			continue
		}
		if _, err := dyn.Resource(dynamoWorkerMetadata).Namespace("fn").Get(ctx, "route-b-"+n, metav1.GetOptions{}); err != nil {
			t.Errorf("%s: the replacement's route was removed by the older restore's end (%v)", n, err)
		}
		if p.Annotations[webhook.CRIURestoredAnnotation] != "by-the-newer-restore" {
			t.Errorf("%s: the replacement's restored mark was changed to %q", n, p.Annotations[webhook.CRIURestoredAnnotation])
		}
	}
}

// Finding 1, the reviewer's scenario: while the restore's watch entry
// write is in flight, every rank is replaced, and a newer restore
// restores, routes and marks the replacements. The write fails. The older
// restore's end touches none of them: not by a fresh list, not by UID.
func TestPass17_FailedWatchWriteSparesReplacedRanks(t *testing.T) {
	for _, unreadable := range []bool{false, true} {
		t.Run(map[bool]string{false: "newer attempt recorded", true: "record unreadable at the end"}[unreadable], func(t *testing.T) {
			c, kc, leader, dyn := kubeGroupRestoreFixture(t)
			uidDeleteKube(kc)
			saved := restoreInstance
			t.Cleanup(func() { restoreInstance = saved })
			restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
				return &GroupRestoreResult{}, nil
			}
			replaced := false
			broken := false
			kc.PrependReactor("create", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
				if !strings.HasPrefix(act.(k8stesting.CreateAction).GetObject().(metav1.Object).GetName(), restoredWatchPrefix) {
					return false, nil, nil
				}
				if !replaced {
					replaced = true
					replaceInTracker(t, kc, dyn, true, "kimi-0", "kimi-1")
					if unreadable {
						broken = true
					} else {
						recordNewerAttempt(t, kc, leader, "b-kimi-0", "b-kimi-0", "b-kimi-1")
					}
				}
				return true, nil, apierrors.NewServiceUnavailable("apiserver unavailable")
			})
			kc.PrependReactor("get", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
				if broken && act.(k8stesting.GetAction).GetName() == criuGroupConfigMapName("k1") {
					return true, nil, apierrors.NewServiceUnavailable("apiserver unavailable")
				}
				return false, nil, nil
			})
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			c.restoreGroup(ctx, leader, "k1", 2)
			if !replaced {
				t.Fatal("the watch entry was never written")
			}
			assertReplacementsSurvive(t, kc, dyn, true, "kimi-0", "kimi-1")
		})
	}
}

// Finding 1, the same class on the other ends of a restore that chose its
// ranks: the follower is replaced while the restore runs, and the restore
// fails (ran and failed, or an address collision). The end deletes only
// the pods the restore chose, by their UIDs: never the replacement.
func TestPass17_RestoreEndSparesARankReplacedDuringIt(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"restore ran and failed", &groupRestoreFailure{err: errors.New("restore: boom")}},
		{"restore did not run", errors.New("a pod has no IP")},
		{"address collision", &addressCollision{Pods: []string{"fn/kimi-1"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, kc, leader, dyn := kubeGroupRestoreFixture(t)
			uidDeleteKube(kc)
			saved := restoreInstance
			t.Cleanup(func() { restoreInstance = saved })
			restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
				replaceInTracker(t, kc, dyn, false, "kimi-1")
				return nil, tc.err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			c.restoreGroup(ctx, leader, "k1", 2)
			assertReplacementsSurvive(t, kc, dyn, false, "kimi-1")
		})
	}
}

// rvPatchKube applies pod patches as the API server does for what these
// tests need: each write gives the pod a new resourceVersion, and a patch
// whose body names another resourceVersion than the pod's is refused
// (Conflict). The fake clientset alone sets no resourceVersion.
func rvPatchKube(t *testing.T, kc *k8sfake.Clientset) {
	gvr := corev1.SchemeGroupVersion.WithResource("pods")
	n := 1000
	kc.PrependReactor("patch", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
		p := act.(k8stesting.PatchAction)
		o, err := kc.Tracker().Get(gvr, p.GetNamespace(), p.GetName())
		if err != nil {
			return true, nil, err
		}
		cur := o.(*corev1.Pod)
		var body struct {
			Metadata struct {
				ResourceVersion string `json:"resourceVersion"`
				UID             string `json:"uid"`
			} `json:"metadata"`
		}
		if err := json.Unmarshal(p.GetPatch(), &body); err != nil {
			return true, nil, err
		}
		if body.Metadata.UID != "" && body.Metadata.UID != string(cur.UID) {
			return true, nil, apierrors.NewConflict(corev1.Resource("pods"), p.GetName(), errors.New("Precondition failed: UID"))
		}
		if body.Metadata.ResourceVersion != "" && body.Metadata.ResourceVersion != cur.ResourceVersion {
			return true, nil, apierrors.NewConflict(corev1.Resource("pods"), p.GetName(), errors.New("the object has been modified"))
		}
		orig, err := json.Marshal(cur)
		if err != nil {
			return true, nil, err
		}
		merged, err := strategicpatch.StrategicMergePatch(orig, p.GetPatch(), corev1.Pod{})
		if err != nil {
			return true, nil, err
		}
		out := &corev1.Pod{}
		if err := json.Unmarshal(merged, out); err != nil {
			return true, nil, err
		}
		n++
		out.ResourceVersion = strconv.Itoa(n)
		if err := kc.Tracker().Update(gvr, out, p.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, out, nil
	})
	// Behind every reactor a test added before it (which count or act on
	// a patch, then let it through), just ahead of the tracker's own.
	chain := kc.ReactionChain
	last := len(chain) - 1
	kc.ReactionChain = append(append(append([]k8stesting.Reactor{}, chain[1:last]...), chain[0]), chain[last])
}

// Finding 2: a newer restore takes the instance over during the last
// rank's restored mark. The older restore is not declared restored: its
// routes are withdrawn, and so are the marks it wrote (the follower's
// too), the newer attempt keeps the instance, and no pod is deleted.
func TestPass17_SupersededDuringTheFinalMarkWithdrawsRoutesAndMarks(t *testing.T) {
	var f *publishFixture
	var b *corev1.Pod
	f = newPublishFixture(t, nil, func(n int) {
		if n == 2 {
			b = f.supersede(t, false)
		}
	})
	rvPatchKube(t, f.kc)
	before := groupData(t, f.kc)[groupRestoredPodsKey]
	f.run(t)
	// The fixture counts every patch naming the mark: the two marks, then
	// the withdrawals.
	if len(f.marks) < 2 || f.marks[0] != "kimi-0" || f.marks[1] != "kimi-1" {
		t.Fatalf("marks=%v: want the takeover during the follower's mark", f.marks)
	}
	if r := f.routesLeft(t); len(r) != 0 {
		t.Errorf("routes=%v: a superseded restore left its routes published", r)
	}
	for _, n := range []string{"kimi-0", "kimi-1"} {
		p, err := f.kc.CoreV1().Pods("fn").Get(context.Background(), n, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if p.DeletionTimestamp != nil {
			continue // written since its mark (its delete began): not this restore's to undo
		}
		if p.Annotations[webhook.CRIURestoredAnnotation] != "" || restoredConditionTrue(p) {
			t.Errorf("%s: still marked restored by a superseded restore", n)
		}
	}
	if len(f.deletes) != 0 {
		t.Errorf("deletes=%v: a superseded restore deleted pods", f.deletes)
	}
	if d := groupData(t, f.kc)[groupRestoredPodsKey]; d != before {
		t.Errorf("restoredPods=%q: a superseded restore was recorded restored", d)
	}
	if _, driver, _ := parseAttempt(groupData(t, f.kc)[groupAttemptKey(f.leader)]); b == nil || driver != b.UID {
		t.Errorf("attempt driver=%s: the newer attempt lost the instance", driver)
	}
}

// Finding 2, the fence on the withdrawal: a mark is withdrawn only from
// the pod as this restore's own write left it (UID and resourceVersion).
// The newer restore re-marks the follower after the older one's mark;
// the older one's withdrawal leaves that mark alone.
func TestPass17_WithdrawalSparesAMarkWrittenSince(t *testing.T) {
	var f *publishFixture
	superseded := false
	f = newPublishFixture(t, nil, func(n int) {
		if n == 2 {
			f.supersede(t, false)
			superseded = true
		}
	})
	rvPatchKube(t, f.kc)
	gvr := corev1.SchemeGroupVersion.WithResource("pods")
	remarked := false
	// The older restore's check after its last mark reads the record:
	// by then the newer restore has marked the follower itself.
	f.kc.PrependReactor("get", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if !superseded || remarked || act.(k8stesting.GetAction).GetName() != criuGroupConfigMapName("k1") || len(f.marks) < 2 {
			return false, nil, nil
		}
		o, err := f.kc.Tracker().Get(gvr, "fn", "kimi-1")
		if err != nil {
			return false, nil, nil
		}
		p := o.(*corev1.Pod).DeepCopy()
		if p.Annotations[webhook.CRIURestoredAnnotation] == "" {
			return false, nil, nil // the older mark has not landed yet
		}
		remarked = true
		p.Annotations[webhook.CRIURestoredAnnotation] = "by-the-newer-restore"
		p.ResourceVersion += "-newer"
		if err := f.kc.Tracker().Update(gvr, p, "fn"); err != nil {
			t.Fatal(err)
		}
		return false, nil, nil
	})
	f.run(t)
	if !remarked {
		t.Fatal("the newer restore never re-marked the follower")
	}
	p, err := f.kc.CoreV1().Pods("fn").Get(context.Background(), "kimi-1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if p.Annotations[webhook.CRIURestoredAnnotation] != "by-the-newer-restore" {
		t.Errorf("follower mark=%q: the older restore withdrew a mark written since its own", p.Annotations[webhook.CRIURestoredAnnotation])
	}
	if r := f.routesLeft(t); len(r) != 0 {
		t.Errorf("routes=%v: a superseded restore left its routes published", r)
	}
}

// Finding 1, the same class before the restore runs: the follower is
// replaced while the registrations are written, and the write fails. The
// restore's end deletes only the pods it chose, by their UIDs.
func TestPass17_RegistrationFailureSparesARankReplacedDuringIt(t *testing.T) {
	c, kc, leader, dyn := kubeGroupRestoreFixture(t)
	uidDeleteKube(kc)
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	ran := false
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		ran = true
		return &GroupRestoreResult{}, nil
	}
	replaced := false
	kc.PrependReactor("create", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if act.GetNamespace() != "fn" {
			return false, nil, nil
		}
		if !replaced {
			replaced = true
			replaceInTracker(t, kc, dyn, false, "kimi-1")
		}
		return true, nil, apierrors.NewForbidden(corev1.Resource("configmaps"), "claim", errors.New("denied"))
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c.restoreGroup(ctx, leader, "k1", 2)
	if !replaced || ran {
		t.Fatalf("replaced=%v ran=%v: want the registration write to fail before the restore", replaced, ran)
	}
	assertReplacementsSurvive(t, kc, dyn, false, "kimi-1")
}

// Finding 1, the same class on the exits between choosing the ranks and
// the restore: the driver check, the shared-companions check and the
// companion claim. The follower is replaced while each runs, and each
// refuses: the restore's end deletes only the pods it chose.
func TestPass17_ExitsBeforeTheRestoreSpareARankReplacedDuringThem(t *testing.T) {
	for _, exit := range []string{"driver mismatch", "shared companions", "companion claimed"} {
		t.Run(exit, func(t *testing.T) {
			c, kc, leader, dyn := kubeGroupRestoreFixture(t)
			uidDeleteKube(kc)
			saved, savedShared, savedClaim, savedDriver := restoreInstance, restoreSharedReason, claimInstanceCompanions, groupDriverCheck
			t.Cleanup(func() {
				restoreInstance, restoreSharedReason, claimInstanceCompanions, groupDriverCheck = saved, savedShared, savedClaim, savedDriver
			})
			ran := false
			restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
				ran = true
				return &GroupRestoreResult{}, nil
			}
			replaced := false
			replace := func() {
				if !replaced {
					replaced = true
					replaceInTracker(t, kc, dyn, false, "kimi-1")
				}
			}
			switch exit {
			case "driver mismatch":
				groupDriverCheck = func(*criuAutoRestorer, context.Context, string, []*corev1.Pod) string {
					replace()
					return "rank kimi-0 is on node node-kimi-0, which runs driver 580; the capture was taken under 570"
				}
			case "shared companions":
				calls := 0
				restoreSharedReason = func(*criuAutoRestorer, context.Context, *corev1.Pod, string) (string, error) {
					if calls++; calls == 1 {
						return "", nil // before the ranks are chosen
					}
					replace()
					return "the namespace runs several instances that share companions", nil
				}
			case "companion claimed":
				claimInstanceCompanions = func(context.Context, kubernetes.Interface, []*corev1.Pod, *corev1.Pod) error {
					replace()
					return errCompanionClaimed{pod: "etcd-0", by: "another-leader"}
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			c.restoreGroup(ctx, leader, "k1", 2)
			if !replaced || ran {
				t.Fatalf("replaced=%v ran=%v: want the %s exit before the restore", replaced, ran, exit)
			}
			assertReplacementsSurvive(t, kc, dyn, false, "kimi-1")
		})
	}
}
