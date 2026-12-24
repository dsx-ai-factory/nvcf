// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/modelvolume"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// Pause a delete outside the fake client's lock so that admission can
// see an old sibling while the API server processes its delete.
type retryDeleteClient struct {
	kubernetes.Interface
	before func(string)
}

func (c retryDeleteClient) CoreV1() typedcorev1.CoreV1Interface {
	return retryDeleteCore{c.Interface.CoreV1(), c.before}
}

type retryDeleteCore struct {
	typedcorev1.CoreV1Interface
	before func(string)
}

func (c retryDeleteCore) Pods(ns string) typedcorev1.PodInterface {
	return retryDeletePods{c.CoreV1Interface.Pods(ns), c.before}
}

type retryDeletePods struct {
	typedcorev1.PodInterface
	before func(string)
}

func (p retryDeletePods) Delete(ctx context.Context, name string, opts metav1.DeleteOptions) error {
	p.before(name)
	return p.PodInterface.Delete(ctx, name, opts)
}

func TestFailRestored_ReplacementBeforeSiblingDelete(t *testing.T) {
	for _, mode := range []string{"verified", "GPU fault", "blocked", "unlisted", "own claim", "foreign claim"} {
		t.Run(mode, func(t *testing.T) {
			c, kc, _ := rev4171Restored(t)
			ctx := t.Context()
			if _, err := kc.AppsV1().StatefulSets("fn").Create(ctx, parallelSTS(), metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			pods := kc.CoreV1().Pods("fn")
			if err := pods.Delete(ctx, "other-0", metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			// A different namespace retries the same capture. Its listing
			// keeps its own deadline and does not refresh an older one.
			previous := time.Now().Add(-30 * time.Second).UTC().Format(time.RFC3339)
			setRecord(t, kc, map[string]string{
				"retryLeaving.other": previous,
				"retryLeaving.stale": time.Now().Add(-2 * leavingWindow()).UTC().Format(time.RFC3339),
			})
			leader := namedPods(t, kc, "fn", "kimi-0")[0]
			ref, ok, err := c.restoredBy(ctx, leader)
			if err != nil || !ok {
				t.Fatalf("not watched: %v", err)
			}
			cause := errors.New("engine exited")
			switch mode {
			case "GPU fault":
				cause = &gpuFaultError{Faults: []gpuFault{{}}, cause: cause}
			case "blocked":
				setRecord(t, kc, map[string]string{groupRestoreFailuresKey: strconv.Itoa(criuGroupMaxRestoreFailures - 1)})
			case "own claim", "foreign claim":
				// Releasing the committed attempt's claim can fail. Only
				// a claim of this same attempt may be ignored at admission.
				token := attemptToken(groupData(t, kc)[groupAttemptKey(leader)])
				if mode == "foreign claim" {
					token = "fn/other@later"
				}
				leader.Annotations[restoreClaimAnnotation] = claimRestoring + " " + token
				if _, err := pods.Update(ctx, leader, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			case "unlisted":
				other := stsRank("kimi-2", "2", "3", "sts-a", true)
				if _, err := pods.Create(ctx, &other, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			// Hold the first rank's delete. Its sibling must be deleted
			// and admitted again before the first delete is accepted.
			waiting, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			c.a.kubeClient = retryDeleteClient{kc, func(name string) {
				if name == "kimi-0" {
					close(waiting)
					<-release
				}
			}}
			go func() {
				defer close(done)
				c.failRestored(ctx, leader, ref, cause)
			}()
			defer func() { close(release); <-done }()
			select {
			case <-waiting:
			case <-done:
				t.Fatal("never deleted the dead rank")
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for the first delete")
			}
			d := groupData(t, kc)
			if mode == "blocked" {
				if _, usable := c.a.lookupCRIUGroup(ctx, "k1"); usable || !c.Blocked(ctx, "c0") || d["retryLeaving.kimi-0"] != "" {
					t.Error("exhausted capture was not blocked")
				}
				return
			}
			if d["retryLeaving.other"] != previous || d["retryLeaving.stale"] != "" {
				t.Error("old listings were overwritten, extended or not pruned")
			}
			rank := stsRank("kimi-1", "1", "2", "sts-a", false)
			rank.UID = "replacement"
			deadline := time.Now().Add(time.Second)
			for {
				if _, err := pods.Get(ctx, rank.Name, metav1.GetOptions{}); apierrors.IsNotFound(err) {
					break
				}
				if time.Now().After(deadline) {
					t.Error("sibling delete waited for the dead rank's delete")
					break
				}
				time.Sleep(time.Millisecond)
			}
			// Another agent admits the replacements from the shared record.
			admitter := &Agent{kubeClient: kc, log: logrus.New()}
			want := mode != "unlisted" && mode != "foreign claim"
			if got, why := admitReplacement(t, admitter, &rank); got != want {
				t.Errorf("rank admitted = %v, want %v (%s)", got, want, why)
			}
			g, ok := admitter.lookupCRIUGroup(ctx, "k1")
			if !ok {
				t.Fatal("lost the capture")
			}
			if got, why := admitter.criuCompanionAdmits(ctx, companionPlaceholder("frontend", "k1", "2"), g); got != want {
				t.Errorf("companion admitted = %v, want %v (%s)", got, want, why)
			}
			if leavingNow, _ := leaving(g, leader, time.Now().Add(leavingWindow()+time.Second)); leavingNow {
				t.Error("a failed delete would exempt the pod forever")
			}
			leader.Annotations[restoreClaimAnnotation] = claimRestoring + " fn/other@takeover"
			if leavingNow, _ := leaving(g, leader, time.Now()); leavingNow {
				t.Error("a new claim must supersede the listing")
			}
		})
	}
}

// A companion in the rank's instance can hold up admission too. Its
// recent slot reservation must not force its own replacement cold.
func TestFailRestored_RetryCompanion(t *testing.T) {
	for _, mode := range []string{"first read", "transient", "missing", "out of time"} {
		t.Run(mode, func(t *testing.T) { retryCompanionClaims(t, mode) })
	}
}

func retryCompanionClaims(t *testing.T, mode string) {
	t.Helper()
	c, kc, leader := groupFixture(t)
	vouchCRIU(t, c, "fn", true, "cc", "dd")
	ctx := t.Context()
	comp := companionPlaceholder("frontend", "k1", "2")
	comp.UID, comp.OwnerReferences = "frontend", leader.OwnerReferences
	comp.Annotations[webhook.CRIURestoredAnnotation] = "ok"
	comp.Annotations[webhook.CRIURestoreAnnotation] = "cc"
	comp.Annotations[companionClaimAnnotation] = string(leader.UID)
	if _, err := kc.CoreV1().Pods("fn").Create(ctx, comp, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	other := comp.DeepCopy()
	other.UID, other.Name = "frontend2", "frontend2"
	// This companion's own controller does not drive the restore.
	// Its lingering claim still names the GPU leader's attempt.
	token := newAttemptHead(leader)
	other.OwnerReferences[0].Kind, other.OwnerReferences[0].UID = "ReplicaSet", "separate"
	other.Annotations[restoreClaimAnnotation] = claimRestoring + " " + token
	other.Annotations[webhook.CRIUGroupOrdinalAnnotation] = "3"
	other.Annotations[webhook.CRIURestoreAnnotation] = "dd"
	if _, err := kc.CoreV1().Pods("fn").Create(ctx, other, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	recent := time.Now().UTC().Format(time.RFC3339Nano)
	setRecord(t, kc, map[string]string{
		"size": "4", "checkpoint.2": "cc", "companion.2": "true", "checkpoint.3": "dd", "companion.3": "true",
		groupAttemptKey(leader): token + ";kimi-0,kimi-1,frontend,frontend2",
		claimKey("fn", 2):       recent, claimKey("fn", 3): recent, claimKey("other", 2): recent,
	})
	// The second slot is claimed again after the old members are read.
	newer := time.Now().Add(time.Second).UTC().Format(time.RFC3339Nano)
	saved := groupRecordRetry
	t.Cleanup(func() { groupRecordRetry = saved })
	groupRecordRetry.first = time.Millisecond
	if mode == "out of time" {
		groupRecordRetry.first = groupRecordWriteTimeout + time.Second
	}
	reads, listed := 0, false
	kc.PrependReactor("get", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if listed || a.(k8stesting.GetAction).GetName() != criuGroupConfigMapName("k1") {
			return false, nil, nil
		}
		reads++
		if reads == 1 {
			switch mode {
			case "transient", "out of time":
				return true, nil, apierrors.NewServiceUnavailable("temporary read failure")
			case "missing":
				return true, nil, apierrors.NewNotFound(corev1.Resource("configmaps"), criuGroupConfigMapName("k1"))
			}
		}
		return false, nil, nil
	})
	var once sync.Once
	kc.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		once.Do(func() {
			listed = true
			resource := corev1.SchemeGroupVersion.WithResource("configmaps")
			obj, err := kc.Tracker().Get(resource, "nvsnap-system", criuGroupConfigMapName("k1"))
			if err != nil {
				t.Fatal(err)
			}
			cm := obj.(*corev1.ConfigMap)
			cm.Data[claimKey("fn", 3)] = newer
			if err := kc.Tracker().Update(resource, cm, cm.Namespace); err != nil {
				t.Fatal(err)
			}
		})
		return false, nil, nil
	})
	c.failRestored(ctx, leader, restoredRef{group: "k1", instance: "kimi-0/engine,kimi-1/engine,frontend/main,frontend2/main"}, errors.New("exit"))
	g, ok := c.a.lookupCRIUGroup(ctx, "k1")
	if leavingNow, _ := leaving(g, comp, time.Now()); !ok || !leavingNow {
		t.Error("same-instance companion was not listed")
	}
	if leavingNow, _ := leaving(g, other, time.Now()); !leavingNow {
		t.Error("separate-controller companion lost its listing under its own restore claim")
	}
	wantReads := 1
	if mode == "transient" {
		wantReads++
	}
	if reads != wantReads {
		t.Errorf("record reads before listing = %d, want %d", reads, wantReads)
	}
	d := groupData(t, kc)
	if d[claimKey("fn", 3)] != newer || d[claimKey("other", 2)] != recent {
		t.Error("released another companion's claim")
	}
	if mode == "missing" || mode == "out of time" {
		if d[claimKey("fn", 2)] != recent {
			t.Error("released a slot without observing its claim before listing")
		}
		return
	}
	if slot, err := c.a.claimCompanionSlot(ctx, comp, g, []int{2, 3}); err != nil || slot != 2 {
		t.Errorf("companion slot = %d, want 2: %v", slot, err)
	}
}

func retryCompanionFixture(t *testing.T, foreign bool) (*criuAutoRestorer, *fake.Clientset, []*corev1.Pod) {
	t.Helper()
	c, kc, _ := groupFixture(t)
	ctx := t.Context()
	vouchCRIU(t, c, "fn", true, "cc")
	pods := kc.CoreV1().Pods("fn")
	ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1")
	for i, r := range ranks {
		r.Annotations[webhook.CRIUGroupOrdinalAnnotation] = strconv.Itoa(i)
		r.Annotations[webhook.CRIUGroupSizeAnnotation] = "3"
		r.Annotations[webhook.CRIURestoredAnnotation] = "ok"
		r.Annotations[webhook.CRIURestoreContainerAnnotation] = "engine"
		if _, err := pods.Update(ctx, r, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	comp := companionPlaceholder("frontend", "k1", "2")
	comp.UID, comp.ResourceVersion = "frontend", "1"
	comp.OwnerReferences = ranks[0].DeepCopy().OwnerReferences
	comp.OwnerReferences[0].Kind, comp.OwnerReferences[0].UID = "ReplicaSet", "separate"
	comp.Annotations[webhook.CRIUGroupSizeAnnotation] = "3"
	comp.Annotations[webhook.CRIURestoredAnnotation] = "ok"
	comp.Annotations[webhook.CRIURestoreAnnotation] = "cc"
	comp.Annotations[webhook.CRIURestoreContainerAnnotation] = "main"
	if _, err := pods.Create(ctx, comp, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	driver := ranks[0]
	if foreign {
		driver = namedPods(t, kc, "fn", "other-0")[0]
	}
	members := []*corev1.Pod{ranks[0], ranks[1], comp}
	if err := claimCompanions(ctx, kc, members, driver); err != nil {
		t.Fatal(err)
	}
	setRecord(t, kc, map[string]string{
		"size": "3", "checkpoint.2": "cc", "companion.2": "true",
		groupAttemptKey(ranks[0]): newAttemptHead(ranks[0]) + ";kimi-0,kimi-1,frontend",
		claimKey("fn", 2):         time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err := c.recordRestoredWatches(ctx, "k1", members); err != nil {
		t.Fatal(err)
	}
	return c, kc, namedPods(t, kc, "fn", "kimi-0", "kimi-1", "frontend")
}

// A single failed restore can notify several agents before any delete
// lands. Count one failure even if another watcher runs after cleanup.
func TestFailRestored_OneFailurePerAttempt(t *testing.T) {
	c, kc, members := retryCompanionFixture(t, false)
	casConfigMaps(kc)
	ctx := t.Context()
	report := func(p *corev1.Pod) {
		ref, ok, err := c.restoredBy(ctx, p)
		if !ok || err != nil {
			t.Errorf("missing watch: %v", err)
			return
		}
		c.failRestored(ctx, p, ref, errors.New("engine died"))
	}
	var wg sync.WaitGroup
	for _, p := range members {
		wg.Go(func() { report(p) })
	}
	wg.Wait()
	// The companion's own controller key may name an unrelated attempt.
	setRecord(t, kc, map[string]string{groupAttemptKey(members[2]): "fn/unrelated@later;unrelated"})
	report(members[2]) // the driver has now gone
	if d := groupData(t, kc); d["state"] != "complete" || d[groupRestoreFailuresKey] != "1" {
		t.Fatalf("one attempt left state=%q failures=%q", d["state"], d[groupRestoreFailuresKey])
	}
	// A replacement under the same controller has its own budget entry.
	next := members[0].DeepCopy()
	next.UID, next.ResourceVersion = "new-leader", ""
	if _, err := kc.CoreV1().Pods(next.Namespace).Create(ctx, next, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	setRecord(t, kc, map[string]string{
		groupAttemptKey(next):       newAttemptHead(next) + ";new-leader",
		groupAttemptKey(members[2]): "",
	})
	if err := c.recordRestoredWatches(ctx, "k1", []*corev1.Pod{next}); err != nil {
		t.Fatal(err)
	}
	report(members[2]) // a late report after takeover cannot charge the replacement
	report(next)
	report(members[2]) // or after its own failure
	if d := groupData(t, kc); d[groupRestoreFailuresKey] != "2" {
		t.Errorf("two attempts left state=%q failures=%q", d["state"], d[groupRestoreFailuresKey])
	}
}

// A follower's watch names the same driver as the companion's claim.
// A different leader can still take the companion between list and delete.
func TestFailRestored_FollowerEndsOwnCompanion(t *testing.T) {
	for _, mode := range []string{"own", "foreign", "takeover", "companion reports"} {
		t.Run(mode, func(t *testing.T) {
			c, kc, members := retryCompanionFixture(t, mode == "foreign")
			ctx := t.Context()
			pods := kc.CoreV1().Pods("fn")
			comp := members[2]
			reporter := members[1]
			if mode == "companion reports" {
				reporter = comp
			}
			ref, ok, err := c.restoredBy(ctx, reporter)
			if !ok || err != nil {
				t.Fatalf("missing watch: %v", err)
			}
			if mode == "takeover" {
				withDeletePreconditions(kc)
				var once sync.Once
				c.a.kubeClient = retryDeleteClient{kc, func(name string) {
					if name == comp.Name {
						once.Do(func() {
							next := comp.DeepCopy()
							next.ResourceVersion = "2"
							next.Annotations[companionClaimAnnotation] = "other-0"
							if _, updateErr := pods.Update(ctx, next, metav1.UpdateOptions{}); updateErr != nil {
								t.Error(updateErr)
							}
						})
					}
				}}
			}
			c.failRestored(ctx, reporter, ref, errors.New("restored process died"))
			d := groupData(t, kc)
			left, getErr := pods.Get(ctx, comp.Name, metav1.GetOptions{})
			if d["retryLeaving.kimi-0"] == "" || d["retryLeaving.kimi-1"] == "" {
				t.Fatal("failed restore left GPU ranks unlisted")
			}
			if mode == "own" || mode == "companion reports" {
				if !apierrors.IsNotFound(getErr) || d["retryLeaving.frontend"] == "" || d[claimKey("fn", 2)] != "" {
					t.Errorf("own companion was not listed, released and deleted: %v", getErr)
				}
				return
			}
			if getErr != nil || left.Annotations[companionClaimAnnotation] != "other-0" {
				t.Fatalf("lost the other leader's companion: %v", getErr)
			}
			if g, ok := c.a.lookupCRIUGroup(ctx, "k1"); !ok || c.a.leavingPod(g, left, time.Now()) {
				t.Error("foreign claim did not protect the companion")
			}
		})
	}
}

// A follower ends the instance while the driver's restoring claim is
// still live. A rank spared from deletion cannot be listed as leaving.
func TestFailRestored_SparesLiveClaimFromRetry(t *testing.T) {
	c, kc, _ := rev4171Restored(t)
	ctx := t.Context()
	ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1")
	ref, ok, err := c.restoredBy(ctx, ranks[1])
	if err != nil || !ok {
		t.Fatalf("no watch: %v", err)
	}
	token := attemptToken(groupData(t, kc)[groupAttemptKey(ranks[0])])
	ranks[0].Annotations[restoreClaimAnnotation] = claimRestoring + " " + token
	if _, updateErr := kc.CoreV1().Pods("fn").Update(ctx, ranks[0], metav1.UpdateOptions{}); updateErr != nil {
		t.Fatal(updateErr)
	}
	setRecord(t, kc, map[string]string{leaseKey(token): leaseValue()})
	c.failRestored(ctx, ranks[1], ref, errors.New("engine gone"))
	namedPods(t, kc, "fn", "kimi-0")
	if groupData(t, kc)["retryLeaving.kimi-0"] != "" {
		t.Error("listed a rank spared under its live claim")
	}
	// The driver also reports the same failure. Cleanup must continue.
	own, ok, err := c.restoredBy(ctx, ranks[0])
	if err != nil || !ok {
		t.Fatalf("no driver watch: %v", err)
	}
	c.failRestored(ctx, ranks[0], own, errors.New("engine gone"))
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("duplicate report skipped cleanup: %v", err)
	}
	if d := groupData(t, kc); d[groupRestoreFailuresKey] != "1" || d["retryLeaving.kimi-0"] == "" {
		t.Errorf("second report left count=%q driver=%q", d[groupRestoreFailuresKey], d["retryLeaving.kimi-0"])
	}
}

// Cleanup of a restore that never ran must also spare a placeholder
// that started cold in place after the list, even under the same UID.
func TestFailGroup_SparesRankStartedColdDuringDelete(t *testing.T) {
	for _, path := range []string{"failGroup", "failRanks"} {
		t.Run(path, func(t *testing.T) {
			c, kc, leader := groupFixture(t)
			ctx := t.Context()
			setDeleteRetry(t, time.Millisecond, 5*time.Millisecond, time.Second)
			pods := kc.CoreV1().Pods("fn")
			rank := namedPods(t, kc, "fn", "kimi-1")[0]
			rank.ResourceVersion = "11"
			if _, err := pods.Update(ctx, rank, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			deletes := 0
			kc.PrependReactor("delete", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
				d := a.(k8stesting.DeleteAction)
				if d.GetName() != rank.Name {
					return false, nil, nil
				}
				deletes++
				if deletes > 1 {
					return false, nil, nil
				}
				pre := d.GetDeleteOptions().Preconditions
				if pre == nil || pre.UID == nil || *pre.UID != rank.UID || pre.ResourceVersion == nil || *pre.ResourceVersion != rank.ResourceVersion {
					t.Error("delete did not require the listed UID and version")
				}
				cold := rank.DeepCopy()
				cold.ResourceVersion = "12"
				cold.Annotations[webhook.ColdStartedAnnotation] = "true"
				if err := kc.Tracker().Update(a.GetResource(), cold, cold.Namespace); err != nil {
					t.Fatal(err)
				}
				return true, nil, apierrors.NewConflict(corev1.Resource("pods"), rank.Name, errors.New("pod changed"))
			})
			cause, log := errors.New("placeholders not running"), logrus.NewEntry(c.a.log)
			if path == "failGroup" {
				c.failGroup(ctx, leader, "k1", false, cause, log)
			} else {
				c.failRanks(ctx, leader, "k1", []*corev1.Pod{leader, rank}, false, cause, log)
			}
			got, err := pods.Get(ctx, rank.Name, metav1.GetOptions{})
			if deletes != 1 || err != nil || got.UID != rank.UID || !coldStarted(got) {
				t.Fatalf("lost the cold-started rank: delete attempts=%d err=%v", deletes, err)
			}
			if _, err := pods.Get(ctx, leader.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Errorf("unchanged leader was not deleted: %v", err)
			}
		})
	}
}

// The old driver is gone, but its follower's delete has to retry. Another
// driver can take over the follower's dead chosen claim in that interval.
func TestFailRestored_RankTakenDuringDelete(t *testing.T) {
	for _, mode := range []string{"live", "unknown", "malformed", "status", "dead", "replaced", "restored"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			c, kc, _ := rev4171Restored(t)
			setDeleteRetry(t, time.Millisecond, 5*time.Millisecond, time.Second)
			pods := kc.CoreV1().Pods("fn")
			ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1")
			ref, ok, watchErr := c.restoredBy(ctx, ranks[0])
			if watchErr != nil || !ok {
				t.Fatalf("no restore watch: %v", watchErr)
			}
			p := ranks[1]
			delete(p.Annotations, webhook.CRIURestoredAnnotation)
			p.Annotations[restoreClaimAnnotation] = claimChosen + " fn/old@expired"
			p.ResourceVersion = "11"
			if _, err := pods.Update(ctx, p, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			const token = "fn/replacement@new"
			if mode == "live" {
				setRecord(t, kc, map[string]string{leaseKey(token): leaseValue()})
			}
			deletes := 0
			kc.PrependReactor("get", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if mode == "unknown" && deletes > 0 && a.(k8stesting.GetAction).GetName() == criuGroupConfigMapName("k1") {
					return true, nil, errors.New("cannot read the new lease")
				}
				return false, nil, nil
			})
			kc.PrependReactor("delete", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
				d := a.(k8stesting.DeleteAction)
				if d.GetName() != p.Name {
					return false, nil, nil
				}
				// The fake tracker does not enforce preconditions. Check
				// every attempt, including the one that loses its reply.
				pre := d.GetDeleteOptions().Preconditions
				if pre == nil || pre.UID == nil || *pre.UID != p.UID || pre.ResourceVersion == nil || *pre.ResourceVersion == "" {
					t.Error("rank delete requires the observed UID and resource version")
					return true, nil, apierrors.NewConflict(corev1.Resource("pods"), p.Name, errors.New("missing preconditions"))
				}
				current, getErr := kc.Tracker().Get(a.GetResource(), p.Namespace, p.Name)
				if getErr != nil {
					return true, nil, getErr
				}
				if _, err := kc.Tracker().Get(a.GetResource(), p.Namespace, ranks[0].Name); !apierrors.IsNotFound(err) {
					return true, nil, errors.New("delay until the restored rank leaves")
				}
				deletes++
				live := current.(*corev1.Pod)
				if *pre.UID != live.UID || *pre.ResourceVersion != live.ResourceVersion {
					return true, nil, apierrors.NewConflict(corev1.Resource("pods"), p.Name, errors.New("pod changed"))
				}
				if deletes == 1 {
					cur := p.DeepCopy()
					cur.ResourceVersion = "12"
					switch mode {
					case "replaced":
						cur.UID = "new-uid"
					case "restored":
						cur.Annotations[webhook.CRIURestoredAnnotation] = "new"
						delete(cur.Annotations, restoreClaimAnnotation)
					case "malformed":
						cur.Annotations[restoreClaimAnnotation] = claimChosen
					case "live", "unknown", "dead":
						cur.Annotations[restoreClaimAnnotation] = claimChosen + " " + token
					}
					if err := kc.Tracker().Update(a.GetResource(), cur, cur.Namespace); err != nil {
						t.Errorf("change follower: %v", err)
					}
					return true, nil, errors.New("temporary delete failure")
				}
				return false, nil, nil
			})
			c.failRestored(ctx, ranks[0], ref, errors.New("engine gone"))
			_, err := pods.Get(ctx, p.Name, metav1.GetOptions{})
			wantDeleted := mode == "status" || mode == "dead"
			if deletes < 2 || (wantDeleted && !apierrors.IsNotFound(err)) || (!wantDeleted && err != nil) {
				t.Fatalf("delete attempts=%d, want deleted=%v, get=%v", deletes, wantDeleted, err)
			}
		})
	}
}

// A controller with generated pod names can have a full set of fresh
// placeholders while a delete of the previous restore still hangs.
func TestRestoreGroup_RetryWaitsForTheOldRank(t *testing.T) {
	savedWait, savedRestore := groupPlaceholderWait, restoreInstance
	t.Cleanup(func() { groupPlaceholderWait, restoreInstance = savedWait, savedRestore })
	groupPlaceholderWait = 0
	for _, same := range []bool{true, false} {
		c, kc, leader, _ := kubeGroupRestoreFixture(t)
		old := namedPods(t, kc, "fn", "kimi-1")[0]
		old.Name, old.UID, old.ResourceVersion = "previous-1", "previous", ""
		old.Annotations[webhook.CRIURestoredAnnotation] = "true"
		if !same {
			old.OwnerReferences[0].UID = "other"
		}
		if _, err := kc.CoreV1().Pods("fn").Create(t.Context(), old, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		setRecord(t, kc, map[string]string{"retryLeaving.previous": time.Now().UTC().Format(time.RFC3339Nano)})
		called := false
		restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
			called = true
			return &GroupRestoreResult{}, nil
		}
		c.restoreGroup(t.Context(), leader, "k1", 2)
		if called == same {
			t.Errorf("same instance = %v, restore ran = %v", same, called)
		}
	}
}

// capturedInstance is an instance of two ranks just captured: its record
// verifying, its pods dumped and not yet deleted.
func capturedInstance(t *testing.T) (*criuAutoRestorer, *fake.Clientset, []*corev1.Pod) {
	t.Helper()
	ctx := context.Background()
	kc := fake.NewSimpleClientset(parallelSTS(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fn"}})
	a := &Agent{kubeClient: kc, log: logrus.New()}
	record := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName("k1"), Namespace: "nvsnap-system"},
		Data: map[string]string{"state": criuGroupStateVerifying, "sourceNamespace": "fn", "size": "2", "captures": "1",
			"startedAt": "t0", "checkpoint.0": "c0", "checkpoint.1": "c1"}}
	if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Create(ctx, record, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	var members []*corev1.Pod
	for i, name := range []string{"engine-0", "engine-1"} {
		// Dumped: its engine stopped, so the pod is not Ready.
		p := stsRank(name, []string{"0", "1"}[i], "2", "sts-a", false)
		created, err := kc.CoreV1().Pods("fn").Create(ctx, &p, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		members = append(members, created)
	}
	return a.criuRestorer(), kc, members
}

// parallelSTS is the StatefulSet stsRank's pods name as their controller,
// creating its pods together.
func parallelSTS() *appsv1.StatefulSet {
	p := stsRank("x", "0", "1", "sts-a", false)
	return &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: metav1.GetControllerOf(&p).Name, Namespace: "fn", UID: "sts-a"},
		Spec: appsv1.StatefulSetSpec{PodManagementPolicy: appsv1.ParallelPodManagement}}
}

// replacement is the pod a controller creates for a deleted rank: the
// same name, a new UID.
func replacement(t *testing.T, kc *fake.Clientset, old *corev1.Pod) *corev1.Pod {
	t.Helper()
	ordinal := old.Annotations[modelvolume.CacheOrdinalAnnotation]
	p := stsRank(old.Name, ordinal, "2", "sts-a", false)
	p.Annotations = map[string]string{}
	for k, v := range old.Annotations {
		p.Annotations[k] = v
	}
	p.UID = types.UID(old.Name + "-new")
	created, err := kc.CoreV1().Pods("fn").Create(context.Background(), &p, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return created
}

// The bad order: one rank's delete is accepted and its controller
// recreates it, and the replacement is admitted, before the API server
// accepts its sibling's delete (the sibling has no deletionTimestamp yet).
// The replacement must still be admitted as its rank's restore
// placeholder: admission must not depend on the order of the deletes.
func TestDeleteInstance_ReplacementAdmittedBeforeSiblingDelete(t *testing.T) {
	c, kc, members := capturedInstance(t)
	admitted := make(chan struct{})
	var got bool
	var why string
	prev := deleteMember
	deleteMember = func(a *Agent, ctx context.Context, ns, name string, uid types.UID) error {
		if name == "engine-1" {
			// Delivered only after rank 0's replacement was admitted.
			select {
			case <-admitted:
			case <-time.After(5 * time.Second):
				t.Error("rank 0's replacement was never admitted")
			}
			return prev(a, ctx, ns, name, uid)
		}
		if err := prev(a, ctx, ns, name, uid); err != nil {
			return err
		}
		defer close(admitted)
		r := replacement(t, kc, members[0])
		got, why = admitReplacement(t, c.a, r)
		return nil
	}
	t.Cleanup(func() { deleteMember = prev })

	c.deleteInstance(context.Background(), "k1", "t0", members, nil, c.a.log.WithField("t", 1))

	if !got {
		t.Errorf("rank 0's replacement, admitted before rank 1's delete was accepted, starts cold: %s", why)
	}
	cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(context.Background(), criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if cm.Data[groupLeavingKey] != "engine-0,engine-1" || cm.Data[groupLeavingAtKey] == "" {
		t.Errorf("record lists %q leaving at %q, want both captured pods", cm.Data[groupLeavingKey], cm.Data[groupLeavingAtKey])
	}
}

// The capture's own commit (captureGroup's last step) records the capture
// to verify and lists its pods as leaving on that record before the first
// delete reaches the API server.
func TestCommitCapture_ListsLeavingBeforeFirstDelete(t *testing.T) {
	c, kc, members := capturedInstance(t)
	ctx := context.Background()
	if err := c.updateGroupRecord(ctx, "k1", func(d map[string]string) bool {
		for k := range d {
			delete(d, k)
		}
		d["state"], d["startedAt"] = criuGroupStateCapturing, "t0"
		return true
	}); err != nil {
		t.Fatal(err)
	}
	data := map[string]string{"state": criuGroupStateVerifying, "sourceNamespace": "fn", "size": "2", "captures": "1",
		"startedAt": "t0", "checkpoint.0": "c0", "checkpoint.1": "c1"}
	var mu sync.Mutex
	var firstDelete map[string]string
	prev := deleteMember
	deleteMember = func(a *Agent, ctx context.Context, ns, name string, uid types.UID) error {
		mu.Lock()
		if firstDelete == nil {
			cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
			if err != nil {
				t.Error(err)
			} else {
				firstDelete = cm.Data
			}
		}
		mu.Unlock()
		return prev(a, ctx, ns, name, uid)
	}
	t.Cleanup(func() { deleteMember = prev })
	published := false

	c.commitCapture(ctx, "k1", "t0", data, members, nil, false, func() { published = true }, c.a.log.WithField("t", 1))

	if !published {
		t.Error("the capture to verify was not published")
	}
	if firstDelete[groupLeavingKey] != "engine-0,engine-1" || firstDelete["state"] != criuGroupStateVerifying {
		t.Errorf("at the first delete the record was %v; want it verifying and listing both captured pods", firstDelete)
	}
	if g, ok := c.a.lookupCRIUGroup(ctx, "k1"); !ok || len(g.Leaving) != 2 {
		t.Errorf("the webhook's view lists %v leaving (ok %v)", g.Leaving, ok)
	}
	if left := remainingPods(t, kc); len(left) != 0 {
		t.Errorf("pods left %v, want the captured pods deleted", left)
	}
}

// A failed capture that stopped its instance deletes its pods without
// reading the group record first: the record is not being verified, so
// nothing is listed, and a stalled read would only hold the stopped pods.
// The failure is then recorded and nothing is published.
func TestCommitCapture_StoppedFailureDeletesWithoutRecordRead(t *testing.T) {
	c, kc, members := capturedInstance(t)
	ctx := context.Background()
	if err := c.updateGroupRecord(ctx, "k1", func(d map[string]string) bool {
		d["state"], d["startedAt"] = criuGroupStateCapturing, "t0"
		return true
	}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	reads, readsBeforeDelete, deletes := 0, -1, 0
	kc.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		reads++
		mu.Unlock()
		return false, nil, nil
	})
	prev := deleteMember
	deleteMember = func(a *Agent, ctx context.Context, ns, name string, uid types.UID) error {
		mu.Lock()
		if deletes == 0 {
			readsBeforeDelete = reads
		}
		deletes++
		mu.Unlock()
		return prev(a, ctx, ns, name, uid)
	}
	t.Cleanup(func() { deleteMember = prev })
	data := map[string]string{"state": criuGroupStateFailed, "reason": "dump failed", "startedAt": "t0"}

	c.commitCapture(ctx, "k1", "t0", data, members, nil, true, func() { t.Error("a failed capture was published") }, c.a.log.WithField("t", 1))

	if readsBeforeDelete != 0 {
		t.Errorf("%d group record read(s) before the first delete, want none", readsBeforeDelete)
	}
	if left := remainingPods(t, kc); len(left) != 0 {
		t.Errorf("pods left %v, want the stopped instance's pods deleted", left)
	}
	cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if cm.Data["state"] != criuGroupStateFailed || cm.Data[groupLeavingKey] != "" {
		t.Errorf("record %v, want the failure recorded and nothing listed", cm.Data)
	}
}

// A capture whose commit is rejected (another capture took the record
// over since it claimed it) neither publishes nor touches the newer
// capture's leaving list. Its own pods were stopped by its dump, so they
// are still deleted, unlisted: their controllers replace them, cold.
func TestCommitCapture_StaleCommitKeepsNewerListing(t *testing.T) {
	c, kc, members := capturedInstance(t)
	ctx := context.Background()
	newerAt := time.Now().UTC().Format(time.RFC3339)
	if err := c.updateGroupRecord(ctx, "k1", func(d map[string]string) bool {
		d["startedAt"], d[groupLeavingKey], d[groupLeavingAtKey] = "t1", "newer-0,newer-1", newerAt
		return true
	}); err != nil {
		t.Fatal(err)
	}
	data := map[string]string{"state": criuGroupStateVerifying, "sourceNamespace": "fn", "size": "2", "captures": "1",
		"startedAt": "t0", "checkpoint.0": "old0", "checkpoint.1": "old1"}
	published := false

	c.commitCapture(ctx, "k1", "t0", data, members, nil, false, func() { published = true }, c.a.log.WithField("t", 1))

	if published {
		t.Error("a capture whose commit was rejected was published")
	}
	cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if cm.Data[groupLeavingKey] != "newer-0,newer-1" || cm.Data[groupLeavingAtKey] != newerAt || cm.Data["checkpoint.0"] != "c0" {
		t.Errorf("record %v, want the newer capture's record and leaving list intact", cm.Data)
	}
	if left := remainingPods(t, kc); len(left) != 0 {
		t.Errorf("pods left %v, want the stale capture's stopped pods deleted", left)
	}
}

// admitReplacement is the webhook's decision for a replacement rank: the
// record it restores from, then the group admission against it.
func admitReplacement(t *testing.T, a *Agent, pod *corev1.Pod) (bool, string) {
	t.Helper()
	g, ok := a.lookupCRIUGroup(context.Background(), "k1")
	if !ok {
		return false, "no usable group record"
	}
	return a.criuGroupAdmits(context.Background(), pod, g)
}

// Only a record being verified lists its members as leaving: a failed
// capture's record (its replacements start cold) is left as it is.
func TestDeleteInstance_ListsLeavingOnlyOnVerifyingRecord(t *testing.T) {
	c, kc, members := capturedInstance(t)
	ctx := context.Background()
	if err := c.updateGroupRecord(ctx, "k1", func(d map[string]string) bool {
		d["state"] = criuGroupStateFailed
		return true
	}); err != nil {
		t.Fatal(err)
	}
	c.deleteInstance(ctx, "k1", "t0", members, nil, c.a.log.WithField("t", 1))
	cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if cm.Data[groupLeavingKey] != "" || cm.Data[groupLeavingAtKey] != "" {
		t.Errorf("failed record lists %q leaving", cm.Data[groupLeavingKey])
	}
	if left := remainingPods(t, kc); len(left) != 0 {
		t.Errorf("pods left %v, want the captured pods deleted all the same", left)
	}
}

// The list is written only on the record generation the deleting capture
// claimed: a record verifying another capture (claimed at another time)
// keeps its own list.
func TestDeleteInstance_ListsLeavingOnlyOnOwnCapture(t *testing.T) {
	c, kc, members := capturedInstance(t)
	ctx := context.Background()
	c.deleteInstance(ctx, "k1", "t-other", members, nil, c.a.log.WithField("t", 1))
	cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if cm.Data[groupLeavingKey] != "" {
		t.Errorf("another capture's record lists %q leaving", cm.Data[groupLeavingKey])
	}
}

// A pod the record lists as leaving is not running; any other pod of the
// instance is, and a listing older than leavingWindow (a delete that never
// happened) or more than a minute ahead of the admitting agent's clock no
// longer vouches for it. Nor does it for a listed pod that became Ready,
// or whose container started, after the listing: it was restarted after
// its dump and may run an engine. A pod still Ready from before the
// listing (its status not yet updated after the dump) is leaving. Fail
// closed.
func TestCRIUGroupAdmits_Leaving(t *testing.T) {
	now := time.Now()
	readySince := func(at time.Time) func(*corev1.Pod) {
		return func(p *corev1.Pod) {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(at)}}
		}
	}
	startedAt := func(at time.Time) func(*corev1.Pod) {
		return func(p *corev1.Pod) {
			p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "engine",
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(at)}}}}
		}
	}
	// In restart backoff: no current start; the run that started after the
	// listing and ended is the last termination.
	backingOff := func(at time.Time) func(*corev1.Pod) {
		return func(p *corev1.Pod) {
			p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "engine", RestartCount: 1,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					StartedAt: metav1.NewTime(at), FinishedAt: metav1.NewTime(at.Add(time.Second))}}}}
		}
	}
	for _, tc := range []struct {
		name     string
		siblings []string // pods besides the replacement of rank 0
		leaving  []string
		at       time.Time
		sibling  func(*corev1.Pod)
		want     bool
		reason   string
	}{
		{"captured sibling listed, its delete not yet accepted", []string{"engine-1"}, []string{"engine-0", "engine-1"}, now, nil, true, ""},
		{"listed one second inside the window", []string{"engine-1"}, []string{"engine-1"}, now.Add(-leavingWindow() + time.Second), nil, true, ""},
		{"listed 30s ahead of this clock (skew tolerated)", []string{"engine-1"}, []string{"engine-1"}, now.Add(30 * time.Second), nil, true, ""},
		{"listed, its container started before the listing", []string{"engine-1"}, []string{"engine-1"}, now.Add(-time.Minute), startedAt(now.Add(-time.Hour)), true, ""},
		{"sibling not captured: not listed", []string{"engine-1"}, []string{"engine-0"}, now, nil, false, "engine-1 of the instance already runs"},
		{"no listing", []string{"engine-1"}, nil, now, nil, false, "already runs"},
		{"listing stale: the delete never happened", []string{"engine-1"}, []string{"engine-1"}, now.Add(-leavingWindow() - time.Second), nil, false, "already runs"},
		{"listing from the future", []string{"engine-1"}, []string{"engine-1"}, now.Add(2 * time.Minute), nil, false, "already runs"},
		{"listed, still Ready from before the listing (status not yet updated)", []string{"engine-1"}, []string{"engine-1"}, now.Add(-time.Minute), readySince(now.Add(-time.Hour)), true, ""},
		{"listed but became Ready after the listing", []string{"engine-1"}, []string{"engine-1"}, now.Add(-time.Minute), readySince(now.Add(-10 * time.Second)), false, "already runs"},
		{"listed but its container started after the listing", []string{"engine-1"}, []string{"engine-1"}, now.Add(-time.Minute), startedAt(now.Add(-10 * time.Second)), false, "already runs"},
		{"listed, in restart backoff after a run started after the listing", []string{"engine-1"}, []string{"engine-1"}, now.Add(-time.Minute), backingOff(now.Add(-10 * time.Second)), false, "already runs"},
		{"listed, in backoff after a run that started before the listing", []string{"engine-1"}, []string{"engine-1"}, now.Add(-time.Minute), backingOff(now.Add(-time.Hour)), true, ""},
		{"one sibling listed, another not", []string{"engine-1", "engine-2"}, []string{"engine-1"}, now, nil, false, "engine-2 of the instance already runs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kc := fake.NewSimpleClientset(parallelSTS())
			for i, name := range tc.siblings {
				p := stsRank(name, []string{"1", "2"}[i], "3", "sts-a", false)
				if tc.sibling != nil {
					tc.sibling(&p)
				}
				if _, err := kc.CoreV1().Pods("fn").Create(context.Background(), &p, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			r := stsRank("engine-0", "0", "3", "sts-a", false)
			r.UID = "engine-0-new"
			a := &Agent{kubeClient: kc, log: logrus.New()}
			g := webhook.CRIUGroup{Key: "k1", Leaving: tc.leaving}
			if tc.leaving != nil {
				g.LeavingAt = tc.at
			}
			got, why := a.criuGroupAdmits(context.Background(), &r, g)
			if got != tc.want || !strings.Contains(why, tc.reason) {
				t.Errorf("admits = %v (%q), want %v (%q)", got, why, tc.want, tc.reason)
			}
		})
	}
}

// A listing ignored for the clock (stale or ahead of this agent) is logged
// once per record, listing and reason, not on every admission: the skew
// between agents shows, without flooding the log.
func TestCRIUGroupAdmits_IgnoredListingLoggedOnce(t *testing.T) {
	kc := fake.NewSimpleClientset(parallelSTS())
	p := stsRank("engine-1", "1", "2", "sts-a", false)
	if _, err := kc.CoreV1().Pods("fn").Create(context.Background(), &p, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	var logs strings.Builder
	lg := logrus.New()
	lg.SetOutput(&logs)
	a := &Agent{kubeClient: kc, log: lg}
	g := webhook.CRIUGroup{Key: "k1", Leaving: []string{"engine-1"}, LeavingAt: time.Now().Add(5 * time.Minute)}
	for range 3 {
		r := stsRank("engine-0", "0", "2", "sts-a", false)
		if ok, _ := a.criuGroupAdmits(context.Background(), &r, g); ok {
			t.Fatal("admitted beside a pod listed from the future")
		}
	}
	if n := strings.Count(logs.String(), "listing ignored"); n != 1 {
		t.Errorf("ignored listing logged %d times, want once:\n%s", n, logs.String())
	}
	if !strings.Contains(logs.String(), "ahead") {
		t.Errorf("log does not say the listing is ahead of this clock:\n%s", logs.String())
	}
}

// A companion's replacement is admitted beside a captured GPU rank the
// record lists as leaving, not beside any other GPU pod.
func TestCRIUCompanionAdmits_Leaving(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name    string
		leaving []string
		at      time.Time
		readyAt time.Duration // Ready since now+readyAt; 0: not Ready
		want    bool
	}{
		{"captured rank listed", []string{"engine-0"}, now, 0, true},
		{"rank not listed", []string{"engine-9"}, now, 0, false},
		{"listing stale", []string{"engine-0"}, now.Add(-leavingWindow() - time.Second), 0, false},
		{"listing 30s ahead (skew tolerated)", []string{"engine-0"}, now.Add(30 * time.Second), 0, true},
		{"captured rank still Ready from before the listing", []string{"engine-0"}, now.Add(-time.Minute), -time.Hour, true},
		{"captured rank became Ready after the listing", []string{"engine-0"}, now.Add(-time.Minute), -10 * time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kc := fake.NewSimpleClientset()
			rank := stsRank("engine-0", "0", "1", "sts-a", tc.readyAt != 0)
			if tc.readyAt != 0 {
				rank.Status.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(tc.readyAt))
			}
			if _, err := kc.CoreV1().Pods("fn").Create(context.Background(), &rank, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			a := &Agent{kubeClient: kc, log: logrus.New(), groveReplicas: replicasOf(map[string]int{}, nil)}
			etcd := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "etcd-0", Namespace: "fn", UID: "etcd-new"}}
			got, why := a.criuCompanionAdmits(context.Background(), etcd, webhook.CRIUGroup{Key: "k1", Leaving: tc.leaving, LeavingAt: tc.at})
			if got != tc.want {
				t.Errorf("admits = %v (%q), want %v", got, why, tc.want)
			}
		})
	}
}

// The listing is read back from the record by the webhook's lookup.
func TestParseCRIUGroup_Leaving(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	data := map[string]string{"state": "complete", "size": "1", "checkpoint.0": "a",
		groupLeavingKey: "u0,u1", groupLeavingAtKey: at.Format(time.RFC3339)}
	g, ok := parseCRIUGroup("k1", data)
	if !ok || strings.Join(g.Leaving, ",") != "u0,u1" || !g.LeavingAt.Equal(at) {
		t.Errorf("parsed leaving %v at %v (ok %v)", g.Leaving, g.LeavingAt, ok)
	}
	data[groupLeavingAtKey] = "not a time"
	if g, _ := parseCRIUGroup("k1", data); len(g.Leaving) != 0 {
		t.Errorf("leaving %v parsed without a valid time", g.Leaving)
	}
}
