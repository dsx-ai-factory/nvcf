// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// crossBed is an agent over two namespaces of one function version, "a"
// (captured) and "b", with a capture of a: a frontend that depends on its
// namespace (slot 0, cold elsewhere), etcd (slot 1) and a worker that
// registers through Kubernetes (slot 2, its registration kept). Into b
// the view (nscapture.Record.For) leaves the frontend out: etcd is slot 0
// and the worker slot 1 there.
type crossBed struct {
	kc  *fake.Clientset
	a   *Agent
	c   *criuAutoRestorer
	rec nscapture.Record
}

func newCrossBed(t *testing.T) *crossBed {
	t.Helper()
	ctx := context.Background()
	fv := map[string]string{"function-version-id": "fv-x"}
	kc := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "a", Labels: fv}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "b", Labels: fv}})
	src := &Agent{dynClient: fakeDyn(workerCR("a", "w-old", "w-old", "u-old", true, workerSpec("10.0.0.1")))}
	regs, err := src.registrationsOf(ctx, kubeRank("a", "w-old", "u-old", "10.0.0.1", "kubernetes"))
	if err != nil {
		t.Fatal(err)
	}
	rb, _ := json.Marshal(regs)
	scope := "function-version/fv-x"
	rec := nscapture.Record{Key: nscapture.RecordKey(scope, 0), State: nscapture.StateComplete, Scope: scope, Namespace: "a",
		Slots: []nscapture.Slot{
			{Group: "apps", Kind: "ReplicaSet", Name: "fe", Fingerprint: "f", Index: "0"},
			{Group: "apps", Kind: "StatefulSet", Name: "etcd", Fingerprint: "f", Index: "0"},
			{Group: "apps", Kind: "StatefulSet", Name: "w", Fingerprint: "f", Index: "0"}},
		Controllers:   map[string]int{"apps/ReplicaSet/fe": 1, "apps/StatefulSet/etcd": 1, "apps/StatefulSet/w": 1},
		Checkpoints:   []string{"ck-fe", "ck-etcd", "ck-w"},
		Nodes:         []string{"n", "n", "n"},
		Containers:    []string{"main", "main", "main"},
		GPU:           []bool{false, false, false},
		DependsOn:     []string{"main: POD_NAMESPACE (downward API metadata.namespace)", "", ""},
		Registrations: []string{"", "", string(rb)},
		ColdElsewhere: []nscapture.LeftOutMember{{Pod: "fe-0", Controller: "apps/ReplicaSet/fe", Why: "main: POD_NAMESPACE (downward API metadata.namespace)"}},
	}
	a := &Agent{kubeClient: kc, dynClient: fakeDyn(), log: logrus.New()}
	b := &crossBed{kc: kc, a: a, c: a.criuRestorer(), rec: rec}
	b.put(t, rec)
	return b
}

// put writes rec as the record the agents read.
func (b *crossBed) put(t *testing.T, rec nscapture.Record) {
	t.Helper()
	d := map[string]string{}
	rec.Encode(d)
	ctx := context.Background()
	cms := b.kc.CoreV1().ConfigMaps(b.a.criuFailedNamespace())
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName(rec.Key)}, Data: d}
	if _, err := cms.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		if _, err := cms.Create(ctx, cm, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	b.rec = rec
}

// placeholder is the running placeholder pod of slot in ns, restoring id.
func (b *crossBed) placeholder(ns, name string, slot, id string, kube bool) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(ns + "/" + name), Annotations: map[string]string{
			webhook.CRIURestoreAnnotation:          id,
			webhook.CRIURestoreContainerAnnotation: "main",
			webhook.CRIUGroupAnnotation:            b.rec.Key,
			nscapture.SessionAnnotation:            b.rec.Key,
			nscapture.SlotAnnotation:               slot,
		}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.2",
			ContainerStatuses: []corev1.ContainerStatus{{Name: "main", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}},
	}
	if kube {
		p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "DYN_NAMESPACE", Value: "qwen"}, {Name: "DYN_DISCOVERY_BACKEND", Value: "kubernetes"}}
	}
	return p
}

// holdInstance makes a live pod of ns hold the worker's captured instance
// ID, as another replica restored from the same capture would.
func (b *crossBed) holdInstance(t *testing.T, ns string) {
	t.Helper()
	ctx := context.Background()
	holder := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "w-other", UID: "u-other"}}
	if _, err := b.kc.CoreV1().Pods(ns).Create(ctx, holder, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.a.claimInstanceID(ctx, holder, "7965170713353809"); err != nil {
		t.Fatal(err)
	}
}

// The agent's trust check reads the capture as the restore into the
// placeholder's namespace does: into b the slots are renumbered, and a
// placeholder is trusted for the checkpoint its slot has in that view.
func TestNSRestoreTrustUsesTheRenumberedSlot(t *testing.T) {
	b := newCrossBed(t)
	ctx := context.Background()
	for _, tc := range []struct {
		ns, slot, id string
		trusted      bool
	}{
		{"b", "0", "ck-etcd", true},
		{"b", "1", "ck-w", true},
		{"b", "1", "ck-etcd", false}, // the full record's slot number
		{"b", "0", "ck-fe", false},   // left out in b
		{"a", "1", "ck-etcd", true},  // the captured namespace: every slot
		{"a", "0", "ck-fe", true},
	} {
		p := b.placeholder(tc.ns, "p-"+tc.slot+"-"+tc.id, tc.slot, tc.id, false)
		why, err := b.c.nsRestoreRefusal(ctx, p, b.rec.Key, tc.id)
		if err != nil {
			t.Fatal(err)
		}
		if (why == "") != tc.trusted {
			t.Errorf("%s slot %s %s: refusal %q, trusted want %v", tc.ns, tc.slot, tc.id, why, tc.trusted)
		}
	}
}

// A restore writes its workers' registrations before it restores
// anything; when that write fails (here the worker's captured instance is
// held by another live pod), the restore fails, and nothing is restored.
// It holds in the captured namespace too: the verify restore's worker
// keeps its instance and never registers again, and the registration its
// captured pod had went with that pod, so the restore writes it there as
// a restore elsewhere does.
func TestNSRestoreFailsWhenTheRegistrationWriteFails(t *testing.T) {
	for _, ns := range []string{"b", "a"} {
		t.Run(ns, func(t *testing.T) {
			b := newCrossBed(t)
			ctx := context.Background()
			rec := b.rec
			if ns == "a" {
				rec.State, rec.SourceNamespace = nscapture.StateVerifying, "a"
				b.put(t, rec)
			}
			view, ok, why := rec.For(ns)
			if !ok {
				t.Fatal(why)
			}
			var ph []*corev1.Pod
			for i, id := range view.Checkpoints {
				ph = append(ph, b.placeholder(ns, "ph-"+id, strconv.Itoa(i), id, id == "ck-w"))
			}
			b.holdInstance(t, ns)
			cfg := nscapture.DefaultConfig()
			n := &nsCapture{a: b.a, c: b.c, cfg: cfg}
			err := (&nsRestoreEngine{n: n, log: quietEntry()}).Restore(ctx, view, ph)
			if err == nil || !strings.Contains(err.Error(), "registrations:") || !strings.Contains(err.Error(), "held by pod w-other") {
				t.Fatalf("restore: %v", err)
			}
		})
	}
}

// The restore driver drives the capture as admission admitted it into
// the namespace (nscapture.Record.For): into b it waits only for the
// view's slots, and restores (here, fails at the registration write and
// ends cold) without waiting for the frontend's, which never comes.
func TestNSDriveUsesTheView(t *testing.T) {
	b := newCrossBed(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	view, _, _ := b.rec.For("b")
	for i, id := range view.Checkpoints {
		if _, err := b.kc.CoreV1().Pods("b").Create(ctx, b.placeholder("b", "ph-"+id, strconv.Itoa(i), id, id == "ck-w"), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	b.holdInstance(t, "b")
	cfg := nscapture.DefaultConfig()
	n := &nsCapture{a: b.a, c: b.c, cfg: cfg, sessions: &nscapture.Sessions{Client: b.kc, Namespace: b.a.criuFailedNamespace(), Config: cfg}}
	if err := n.sessions.Reset(ctx, "b", b.rec.Key); err != nil {
		t.Fatal(err)
	}
	n.drive(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "b", Name: "ph-ck-etcd"}}, b.rec.Key)
	s, err := n.sessions.Get(context.Background(), "b")
	if err != nil || s == nil || s.State != nscapture.SessionCold || !strings.Contains(s.Reason, "held by pod w-other") {
		t.Fatalf("session %+v %v: the driver did not restore the view's placeholders", s, err)
	}
}

// The verify restore, into the captured namespace, writes the worker's
// kept registration for its placeholder before it restores: the restored
// worker keeps its instance and does not register again.
func TestNSVerifyRestoreWritesTheRegistration(t *testing.T) {
	b := newCrossBed(t)
	ctx := context.Background()
	rec := b.rec
	rec.State, rec.SourceNamespace = nscapture.StateVerifying, "a"
	b.put(t, rec)
	view, ok, why := rec.For("a")
	if !ok {
		t.Fatal(why)
	}
	var ph []*corev1.Pod
	for i, id := range view.Checkpoints {
		ph = append(ph, b.placeholder("a", "ph-"+id, strconv.Itoa(i), id, id == "ck-w"))
	}
	n := &nsCapture{a: b.a, c: b.c, cfg: nscapture.DefaultConfig()}
	// No runtime here: the restore itself fails after the write.
	err := (&nsRestoreEngine{n: n, log: quietEntry()}).Restore(ctx, view, ph)
	if err != nil && strings.Contains(err.Error(), "registrations:") {
		t.Fatal(err)
	}
	got, gerr := b.a.dynClient.Resource(dynamoWorkerMetadata).Namespace("a").Get(ctx, "ph-ck-w", metav1.GetOptions{})
	if gerr != nil {
		t.Fatalf("the verify restore did not write the worker's registration: %v", gerr)
	}
	if refs := got.GetOwnerReferences(); len(refs) != 1 || refs[0].UID != "a/ph-ck-w" {
		t.Fatalf("owner %+v", refs)
	}
}
