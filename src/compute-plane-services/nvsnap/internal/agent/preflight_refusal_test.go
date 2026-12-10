// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/modelvolume"
)

// Two deployments of one function version: namespaces pfr-old and pfr-new
// share a scope, so one group record key.
const (
	pfrOld = "pfr-old"
	pfrNew = "pfr-new"
)

// refusalAgent is fallbackAgent with namespaces pfrOld and pfrNew of one
// function version, and the key of configuration cache://cfg in their
// scope.
func refusalAgent(t *testing.T, objs ...corev1.ConfigMap) (*Agent, string) {
	t.Helper()
	a, cs := fallbackAgent(t)
	ctx := context.Background()
	for _, ns := range []string{pfrOld, pfrNew} {
		if _, err := cs.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns,
			Labels: map[string]string{"function-version-id": "pfr-version"}}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	scope, err := a.criuGroupScope(ctx, pfrOld)
	if err != nil {
		t.Fatal(err)
	}
	if other, _ := a.criuGroupScope(ctx, pfrNew); other != scope {
		t.Fatalf("the two deployments do not share a scope: %q, %q", scope, other)
	}
	key := criuGroupKeyDriver("cache://cfg", scope, a.keyDriver(ctx))
	for i := range objs {
		objs[i].Name = criuGroupConfigMapName(key)
		objs[i].Namespace = a.criuFailedNamespace()
		if _, err := cs.CoreV1().ConfigMaps(objs[i].Namespace).Create(ctx, &objs[i], metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	return a, key
}

func leaderIn(ns string) *corev1.Pod {
	p := ready(enginePod(0))
	p.Namespace = ns
	return p
}

// A record as recordRefusal wrote it before refusals were scoped to their
// namespace: state=failed, reason "preflight: ...". Such records exist on
// clusters today and must stop forcing every later deployment to fall back.
func legacyRefusal(captures string) corev1.ConfigMap {
	return record("", map[string]string{"state": criuGroupStateFailed, "reason": "preflight: kv-0: process 7 (nats-server) holds MPTCP sockets",
		"captures": captures, "source": pfrOld + "/engine-0", "startedAt": time.Now().UTC().Format(time.RFC3339), groupAgentBundleKey: fbBundle})
}

// The webhook's view: a preflight refusal falls back only in the namespace
// whose instance was refused. A later deployment of the configuration is
// admitted for CRIU, so its instance is preflighted (and captured) again.
func TestPreflightRefusalFallsBackOnlyInItsNamespace(t *testing.T) {
	a, _ := refusalAgent(t, legacyRefusal("1"))
	ctx := context.Background()
	if fb, ok := a.criuFallbackFor(ctx, pfrOld, "cache://cfg", 0, ""); !ok || fb.Reason != criuGroupStateFailed {
		t.Errorf("the refused namespace: fallback %v %v, want failed", fb, ok)
	}
	if fb, ok := a.criuFallbackFor(ctx, pfrNew, "cache://cfg", 0, ""); ok {
		t.Errorf("a later deployment falls back on another namespace's refusal: %v", fb)
	}
}

// A capture that froze the instance and failed is unchanged: every
// deployment of the configuration falls back under this bundle.
func TestCaptureFailureStillFallsBackEverywhere(t *testing.T) {
	failed := legacyRefusal("1")
	failed.Data["reason"] = "group pfr-old 1 of 1 members failed: engine-0: criu dump exited 1"
	a, _ := refusalAgent(t, failed)
	for _, ns := range []string{pfrOld, pfrNew} {
		if fb, ok := a.criuFallbackFor(context.Background(), ns, "cache://cfg", 0, ""); !ok || fb.Reason != criuGroupStateFailed {
			t.Errorf("%s: fallback %v %v, want failed", ns, fb, ok)
		}
	}
}

// A refusal is retried only by an instance of another namespace: in the
// refused namespace the record is not claimed again (no retry loop), in a
// later deployment it is, whatever attempts the refusals counted before.
func TestPreflightRefusalRetriedInANewNamespaceOnly(t *testing.T) {
	for _, captures := range []string{"1", "3"} {
		a, key := refusalAgent(t, legacyRefusal(captures))
		c := &criuAutoRestorer{a: a}
		ctx := context.Background()
		if rec, err := c.claimGroupRecord(ctx, key, 0, leaderIn(pfrOld), 2); err != nil || rec != nil {
			t.Errorf("captures %s: the refused namespace claims the record again: %v %v", captures, rec, err)
		}
		rec, err := c.claimGroupRecord(ctx, key, 0, leaderIn(pfrNew), 2)
		if err != nil || rec == nil {
			t.Fatalf("captures %s: a later deployment does not capture again: %v %v", captures, rec, err)
		}
		if rec.Data["state"] != criuGroupStateCapturing || rec.Data["source"] != pfrNew+"/engine-0" {
			t.Errorf("captures %s: claimed record %v", captures, rec.Data)
		}
	}
}

// A refusal froze nothing, so it spends none of the configuration's
// capture attempts, and a refusal in a later deployment moves the record
// to that namespace: only it falls back now, and it is not retried there.
func TestPreflightRefusalSpendsNoAttempt(t *testing.T) {
	a, key := refusalAgent(t, legacyRefusal("1"))
	c := &criuAutoRestorer{a: a}
	ctx := context.Background()
	log := logrus.NewEntry(logrus.New())
	c.recordRefusal(ctx, key, "", 0, []string{"cache://cfg"}, 1, leaderIn(pfrNew), "preflight: kv-0: MPTCP again", log)
	d := getRecord(t, a, criuGroupConfigMapName(key))
	if d["state"] != criuGroupStateFailed || d["reason"] != "preflight: kv-0: MPTCP again" || d["source"] != pfrNew+"/engine-0" || d["captures"] != "1" {
		t.Fatalf("record after the later deployment's refusal: %v", d)
	}
	if _, ok := a.criuFallbackFor(ctx, pfrNew, "cache://cfg", 0, ""); !ok {
		t.Error("the newly refused namespace does not fall back")
	}
	if fb, ok := a.criuFallbackFor(ctx, pfrOld, "cache://cfg", 0, ""); ok {
		t.Errorf("the namespace refused before still falls back: %v", fb)
	}
	// Bounded: the namespace just refused does not claim it again.
	c.recordRefusal(ctx, key, "", 0, []string{"cache://cfg"}, 1, leaderIn(pfrNew), "preflight: a third time", log)
	if again := getRecord(t, a, criuGroupConfigMapName(key)); again["reason"] != "preflight: kv-0: MPTCP again" {
		t.Errorf("refused twice in one namespace: %v", again)
	}
}

// A refusal leaves no claim behind when a write of the record fails
// (invariant 7): whichever API write fails, the record is the refusal it
// was or the new one, never a capture under way. A capture under way at
// the attempt limit is never taken over, so a claim left behind would keep
// the configuration from falling back, and every later deployment from
// being preflighted again, for good.
func TestRecordRefusalLeavesNoClaimWhenAWriteFails(t *testing.T) {
	for _, captures := range []string{"1", "3"} {
		for failAt := 0; failAt <= 3; failAt++ { // 0: no write fails
			a, key := refusalAgent(t, legacyRefusal(captures))
			c := &criuAutoRestorer{a: a}
			name := criuGroupConfigMapName(key)
			writes := 0
			a.kubeClient.(*fake.Clientset).PrependReactor("*", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
				if act.GetVerb() != "create" && act.GetVerb() != "update" {
					return false, nil, nil
				}
				writes++
				if writes == failAt {
					return true, nil, apierrors.NewInternalError(errors.New("injected"))
				}
				return false, nil, nil
			})
			c.recordRefusal(context.Background(), key, "", 0, []string{"cache://cfg"}, 1, leaderIn(pfrNew), "preflight: kv-0: MPTCP again",
				logrus.NewEntry(logrus.New()))
			d := getRecord(t, a, name)
			if d["state"] != criuGroupStateFailed {
				t.Errorf("captures %s, write %d fails: the refusal left a claim: %v", captures, failAt, d)
				continue
			}
			switch refusedNamespace(d) {
			case pfrNew:
				if d["captures"] != captures {
					t.Errorf("captures %s, write %d fails: the refusal spent an attempt: %v", captures, failAt, d)
				}
			case pfrOld:
				if failAt == 0 {
					t.Errorf("captures %s: the refusal was not recorded: %v", captures, d)
				}
			default:
				t.Errorf("captures %s, write %d fails: not a refusal record: %v", captures, failAt, d)
			}
		}
	}
}

// The pure rule, for records of every shape.
func TestCRIUFallbackReasonPreflightRefusal(t *testing.T) {
	now := time.Now()
	refusal := func(source, reason string) map[string]string {
		return map[string]string{"state": criuGroupStateFailed, "reason": reason, "captures": "1", "source": source, groupAgentBundleKey: fbBundle}
	}
	for name, c := range map[string]struct {
		d    map[string]string
		ns   string
		want string
	}{
		"refusal, its namespace":                 {refusal("a/p", "preflight: x"), "a", criuGroupStateFailed},
		"refusal, another namespace":             {refusal("a/p", "preflight: x"), "b", ""},
		"refusal, no source":                     {refusal("", "preflight: x"), "b", criuGroupStateFailed},
		"refusal, namespace unknown":             {refusal("a/p", "preflight: x"), "", criuGroupStateFailed},
		"capture failure, another namespace":     {refusal("a/p", "criu dump exited 1"), "b", criuGroupStateFailed},
		"reason only mentions preflight":         {refusal("a/p", "group: preflight: x"), "b", criuGroupStateFailed},
		"restore failed with a preflight reason": {map[string]string{"state": criuGroupStateRestoreFailed, "reason": "preflight: x", "captures": "3", "source": "a/p"}, "b", criuGroupStateRestoreFailed},
	} {
		if got := criuFallbackReason(c.d, now, fbBundle, c.ns); got != c.want {
			t.Errorf("%s: got %q, want %q", name, got, c.want)
		}
	}
}

// Through the capture entrypoint: a one-pod instance of the refused
// namespace is decided at once (not captured), while one of a later
// deployment goes on to its capture, which runs the preflight again.
func TestConsiderGroupCaptureRetriesARefusalInANewNamespaceOnly(t *testing.T) {
	a, _ := refusalAgent(t)
	ctx := context.Background()
	owner := metav1.OwnerReference{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "engine", UID: "rs", Controller: ptrTrue()}
	leader := func(ns string) *corev1.Pod {
		p := leaderIn(ns)
		p.UID = "uid-" + types.UID(ns)
		p.OwnerReferences = []metav1.OwnerReference{owner}
		p.Annotations[modelvolume.CacheGroupSizeAnnotation] = "1"
		return p
	}
	scope, err := a.criuGroupScope(ctx, pfrOld)
	if err != nil {
		t.Fatal(err)
	}
	refusal := legacyRefusal("1")
	refusal.Name = criuGroupConfigMapName(criuGroupKeyDriver(criuURI(leader(pfrOld)), scope, a.keyDriver(ctx)))
	refusal.Namespace = a.criuFailedNamespace()
	if _, err := a.kubeClient.CoreV1().ConfigMaps(refusal.Namespace).Create(ctx, &refusal, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	c := &criuAutoRestorer{a: a}
	if c.considerGroupCapture(ctx, leader(pfrOld)) {
		t.Error("the refused namespace's instance goes on to a capture again")
	}
	// The capture it starts stops at once on the cancelled context.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	next := leader(pfrNew)
	if !c.considerGroupCapture(cctx, next) {
		t.Fatal("a later deployment's instance is not captured again")
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, done := c.captureDecided.Load(next.UID); done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the capture did not end")
		}
	}
}
