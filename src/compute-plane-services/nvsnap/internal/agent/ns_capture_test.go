// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/vishvananda/netlink"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// RDMA a process holds outside the shim is a transport the capture cannot
// release: refused for the configuration. Anything else may clear.
func TestPreflightRefusalClasses(t *testing.T) {
	r := preflightRefusal([]PreflightFinding{{Pod: "ns/a", Check: "agents", Detail: "an agent is not settled"}})
	if r.Reason != nscapture.ReasonPreflight || r.Class() != nscapture.Transient || !strings.Contains(r.Detail, "ns/a: agents") {
		t.Fatalf("%+v", r)
	}
	r = preflightRefusal([]PreflightFinding{
		{Pod: "ns/a", Check: "agents", Detail: "x"},
		{Pod: "ns/b", Check: "rdma", Detail: "process 7 holds RDMA devices /dev/infiniband/uverbs0"},
	})
	if r.Reason != nscapture.ReasonTransport || r.Class() != nscapture.Structural || !strings.Contains(r.Detail, "uverbs0") {
		t.Fatalf("%+v", r)
	}
}

func diagConn(state uint8, src string, sport uint16, dst string, dport uint16, rq uint32, rx uint64) *netlink.InetDiagTCPInfoResp {
	s := &netlink.Socket{State: state, RQueue: rq}
	s.ID.Source, s.ID.SourcePort = net.ParseIP(src), sport
	s.ID.Destination, s.ID.DestinationPort = net.ParseIP(dst), dport
	return &netlink.InetDiagTCPInfoResp{InetDiagMsg: s, TCPInfo: &netlink.TCPInfo{Bytes_received: rx}}
}

// A connection is inbound when its local port is one the namespace
// listens on; listening sockets themselves are not connections.
func TestInboundConnsMarksListeningPorts(t *testing.T) {
	got := inboundConns([]*netlink.InetDiagTCPInfoResp{
		diagConn(tcpStateListen, "0.0.0.0", 8000, "0.0.0.0", 0, 0, 0),
		diagConn(tcpStateEstablished, "10.0.0.2", 8000, "10.9.9.9", 5555, 12, 300),
		diagConn(tcpStateEstablished, "10.0.0.2", 41000, "10.9.9.7", 443, 0, 900),
		{InetDiagMsg: nil},
	})
	if len(got) != 2 {
		t.Fatalf("conns %+v", got)
	}
	in, out := got[0], got[1]
	if !in.Inbound || in.Local != "10.0.0.2:8000" || in.Remote != "10.9.9.9:5555" || in.RecvQ != 12 || in.BytesReceived != 300 {
		t.Fatalf("inbound %+v", in)
	}
	if out.Inbound {
		t.Fatalf("outbound marked inbound: %+v", out)
	}
}

// Connections to members and loopback survive the dump; any other peer's
// is closed before it.
func TestKeepPeer(t *testing.T) {
	keep := keepPeer(map[string]bool{"10.0.0.5": true, "fd00::5": true})
	for ip, want := range map[string]bool{"10.0.0.5": true, "127.0.0.1": true, "::1": true, "fd00::5": true, "10.0.0.6": false, "172.20.0.1": false} {
		if got := keep(net.ParseIP(ip)); got != want {
			t.Errorf("%s: keep %v, want %v", ip, got, want)
		}
	}
}

// Namespace capture lets a namespace of one GPU member vote and restore
// alone; the group paths keep their two-member floor otherwise.
func TestGroupMinimumMembers(t *testing.T) {
	g := &GPUShareGroupInfo{Session: "s1", Index: 0, Size: 1}
	one := []groupRestoreEntry{{Name: "a", OldIP: "10.0.0.1", NewIP: "10.1.0.1", Group: g}}
	if _, err := planGroupRestore(one); err == nil || !strings.Contains(err.Error(), "at least 2") {
		t.Fatalf("v1 floor: %v", err)
	}
	if got, err := planGroupRestoreMin(one, 1); err != nil || got != "10.0.0.1=10.1.0.1" {
		t.Fatalf("one member: %q %v", got, err)
	}
	if _, err := planGroupRestoreMin(nil, 0); err == nil {
		t.Fatal("no member accepted")
	}
	a := &Agent{}
	log := logrus.NewEntry(logrus.New())
	m := []CheckpointRequest{{}}
	if _, err := a.groupCheckpoint(context.Background(), GroupCheckpointRequest{Members: m}, log); err == nil || !strings.Contains(err.Error(), "at least 2") {
		t.Fatalf("checkpoint v1 floor: %v", err)
	}
	if _, err := a.groupCheckpoint(context.Background(), GroupCheckpointRequest{Members: m, minMembers: 1}, log); err == nil || strings.Contains(err.Error(), "at least") {
		t.Fatalf("checkpoint one member: %v (want past the member count)", err)
	}
	rm := []GroupRestoreMember{{}}
	if _, err := a.groupRestore(context.Background(), GroupRestoreRequest{Members: rm}, log); err == nil || !strings.Contains(err.Error(), "at least 2") {
		t.Fatalf("restore v1 floor: %v", err)
	}
	if _, err := a.groupRestore(context.Background(), GroupRestoreRequest{Members: rm, minMembers: 1}, log); err == nil || strings.Contains(err.Error(), "at least") {
		t.Fatalf("restore one member: %v (want past the member count)", err)
	}
}

func TestSessionPods(t *testing.T) {
	now := metav1.NewTime(time.Now())
	pod := func(name, key string, mod func(*corev1.Pod)) corev1.Pod {
		p := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{}}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
		if key != "" {
			p.Annotations[nscapture.SessionAnnotation] = key
		}
		if mod != nil {
			mod(&p)
		}
		return p
	}
	got := sessionPods([]corev1.Pod{
		pod("restored", "ns2-a", func(p *corev1.Pod) { p.Annotations[webhook.CRIURestoredAnnotation] = "t" }),
		pod("placeholder", "ns2-a", nil),
		pod("other-record", "ns2-b", nil),
		pod("cold", "", nil),
		pod("deleting", "ns2-a", func(p *corev1.Pod) { p.DeletionTimestamp = &now }),
		pod("done", "ns2-a", func(p *corev1.Pod) { p.Status.Phase = corev1.PodFailed }),
	}, "ns2-a")
	var names []string
	for _, p := range got {
		names = append(names, p.Name)
	}
	if strings.Join(names, ",") != "restored,placeholder" {
		t.Fatalf("session pods %v", names)
	}
}

func TestNamespaceCaptureConfig(t *testing.T) {
	c := NamespaceCaptureConfig{}.nsConfig()
	d := nscapture.DefaultConfig()
	if c.WarmFor != d.WarmFor || c.RestoreWait != d.RestoreWait || len(c.IndexLabelKeys) != len(d.IndexLabelKeys) {
		t.Fatalf("defaults %+v", c)
	}
	if strings.Join(c.ScopeLabels, ",") != strings.Join(criuScopeLabels, ",") {
		t.Fatalf("scope labels %v, want v1's %v", c.ScopeLabels, criuScopeLabels)
	}
	c = NamespaceCaptureConfig{EdgeServiceSelector: "role=edge", ExcludeSelector: "app=x", IndexLabelKeys: []string{"idx"},
		WarmFor: time.Minute * 2, RestoreWait: time.Minute}.nsConfig()
	if c.EdgeServiceSelector != "role=edge" || c.Exclude.Selector != "app=x" || c.IndexLabelKeys[0] != "idx" || c.WarmFor != 2*time.Minute || c.RestoreWait != time.Minute {
		t.Fatalf("overrides %+v", c)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}

// Off, nothing changes: v1 handles every pod. On, a function namespace's
// pods are namespace capture's and any other namespace's stay v1's.
func TestNamespaceCaptureOwnsFunctionNamespacesOnly(t *testing.T) {
	kc := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sr-nscap-fn", Labels: map[string]string{"function-version-id": "fv-1"}}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "nscap-plain"}},
	)
	a := newTestAgent(t, t.TempDir())
	a.kubeClient = kc
	pod := func(ns string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "p"}}
	}
	if a.namespaceCapture() != nil || a.criuRestorer().considerNamespace(context.Background(), pod("sr-nscap-fn")) {
		t.Fatal("off: namespace capture acted")
	}
	b := newTestAgent(t, t.TempDir())
	b.kubeClient = kc
	b.config.NamespaceCapture.Enabled = true
	n := b.namespaceCapture()
	if n == nil {
		t.Fatal("on: no namespace capture")
	}
	if owned, ok := n.owns(context.Background(), pod("sr-nscap-fn")); !owned || !ok {
		t.Fatalf("function namespace: owned %v ok %v", owned, ok)
	}
	if owned, ok := n.owns(context.Background(), pod("nscap-plain")); owned || !ok {
		t.Fatalf("plain namespace: owned %v ok %v", owned, ok)
	}
	if owned, ok := n.owns(context.Background(), pod("nscap-missing")); owned || ok {
		t.Fatalf("unreadable namespace: owned %v ok %v (nothing may act)", owned, ok)
	}
	c := newTestAgent(t, t.TempDir())
	c.kubeClient = kc
	c.config.NamespaceCapture = NamespaceCaptureConfig{Enabled: true, EdgeServiceSelector: "a in (b"}
	if c.namespaceCapture() != nil {
		t.Fatal("an invalid configuration turned on")
	}
}

// The webhook finds the record the capture wrote, under the same key; off,
// admission gets no namespace capture.
func TestNamespaceCaptureAdmissionFindsTheRecord(t *testing.T) {
	kc := fake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sr-rec", Labels: map[string]string{"function-version-id": "fv-rec"}}})
	a := newTestAgent(t, t.TempDir())
	a.kubeClient = kc
	if a.namespaceCaptureAdmission() != nil {
		t.Fatal("off: admission got namespace capture")
	}
	b := newTestAgent(t, t.TempDir())
	b.kubeClient = kc
	b.config.NamespaceCapture.Enabled = true
	adm := b.namespaceCaptureAdmission()
	if adm == nil || adm.Sessions == nil {
		t.Fatal("on: no namespace capture admission")
	}
	ctx := context.Background()
	labels := map[string]string{"function-version-id": "fv-rec"}
	if _, ok, err := adm.Record(ctx, "sr-rec", labels); ok || err != nil {
		t.Fatalf("no record yet: ok %v err %v", ok, err)
	}
	scope, _ := adm.Config.Scope(labels)
	key := nscapture.RecordKey(scope, b.keyDriver(ctx))
	rec := nscapture.Record{Key: key, State: nscapture.StateComplete, Scope: scope, Checkpoints: []string{"ck-0"}, GPU: []bool{true},
		Slots: []nscapture.Slot{{Group: "apps", Kind: "StatefulSet", Name: "w", Fingerprint: "f", Index: "0"}}, Controllers: map[string]int{"apps/StatefulSet/w": 1}}
	d := map[string]string{}
	rec.Encode(d)
	if _, err := kc.CoreV1().ConfigMaps(b.criuFailedNamespace()).Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: criuGroupConfigMapName(key), Namespace: b.criuFailedNamespace()}, Data: d}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	got, ok, err := adm.Record(ctx, "sr-rec", labels)
	if !ok || err != nil || got.Key != key || got.Checkpoints[0] != "ck-0" {
		t.Fatalf("record %+v ok %v err %v", got, ok, err)
	}
	// A v1 record under the key is not a namespace capture.
	delete(d, nscapture.SchemaVersionKey)
	cm, _ := kc.CoreV1().ConfigMaps(b.criuFailedNamespace()).Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
	cm.Data = d
	if _, err := kc.CoreV1().ConfigMaps(b.criuFailedNamespace()).Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := adm.Record(ctx, "sr-rec", labels); ok {
		t.Fatal("a record without the v2 schema was read as one")
	}
}

// The capture mark is NVCA's routing gate (nvca pkg/nvca/nvsnap
// capture_in_progress.go EvaluateCaptureInProgress): its value must parse
// as RFC3339, be at most 2 minutes ahead and no older than NVCA's bound,
// or NVCA ignores it. It is removed when the capture ends.
func TestCaptureMarkIsWhatNVCAReads(t *testing.T) {
	kc := fake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sr-mark"}})
	a := newTestAgent(t, t.TempDir())
	a.kubeClient = kc
	e := &nsEngine{n: &nsCapture{a: a}, log: logrus.NewEntry(logrus.New())}
	ctx := context.Background()
	if err := e.MarkNamespace(ctx, "sr-mark", true); err != nil {
		t.Fatal(err)
	}
	ns, _ := kc.CoreV1().Namespaces().Get(ctx, "sr-mark", metav1.GetOptions{})
	v, ok := ns.Annotations[nscapture.CaptureInProgressAnnotation]
	started, err := time.Parse(time.RFC3339, strings.TrimSpace(v))
	if !ok || err != nil {
		t.Fatalf("mark %q: not RFC3339 (%v); NVCA treats it as invalid and ignores the gate", v, err)
	}
	age := time.Since(started)
	if age < -2*time.Minute || age > nvcaCaptureMarkMaxAge {
		t.Fatalf("mark %s is %s old: outside NVCA's window", v, age)
	}
	if err := e.MarkNamespace(ctx, "sr-mark", false); err != nil {
		t.Fatal(err)
	}
	ns, _ = kc.CoreV1().Namespaces().Get(ctx, "sr-mark", metav1.GetOptions{})
	if _, ok := ns.Annotations[nscapture.CaptureInProgressAnnotation]; ok {
		t.Fatalf("mark left after the capture: %v", ns.Annotations)
	}
}

// NVCA keeps a marked instance out of Running for at most
// criuGroupCaptureTimeout plus a 10 minute margin (70 minutes). A capture
// that may run longer would be routed to while frozen.
func TestCaptureTimeoutFitsNVCABound(t *testing.T) {
	if nsCaptureTimeout+10*time.Minute > nvcaCaptureMarkMaxAge {
		t.Fatalf("nsCaptureTimeout %s + 10m exceeds NVCA's marker bound %s: change both together", nsCaptureTimeout, nvcaCaptureMarkMaxAge)
	}
	if nvcaCaptureMarkMaxAge != 70*time.Minute {
		t.Fatalf("NVCA's bound is 70m (criuGroupCaptureTimeout 60m + 10m); here %s", nvcaCaptureMarkMaxAge)
	}
}

// A placeholder already running a GPU process (a CUDA sidecar sharing its
// pid namespace) refuses the restore. Namespace capture must not read that
// refusal as "already restored": nothing proves the restored tree runs.
func TestNamespaceRestoreRefusalIsAFailure(t *testing.T) {
	ph := []*corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Name: "p0", Namespace: "ns", Annotations: map[string]string{webhook.CRIURestoreAnnotation: "ck", webhook.CRIURestoreContainerAnnotation: "main"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "ns", Annotations: map[string]string{webhook.CRIURestoreAnnotation: "ck", webhook.CRIURestoreContainerAnnotation: "main"}}},
	}
	req := nsRestoreRequest(nscapture.Record{ServiceAddrs: "a=b"}, ph)
	if len(req.Members) != 2 || req.minMembers != 1 || !req.KeepFailedPods || req.ServiceAddrs != "a=b" || !req.Members[1].ReservePIDs {
		t.Fatalf("request = %+v", req)
	}
	refused := GroupRestoreMemberResult{Error: "restore: criu-v2: target pod is running a GPU workload (pid 7): " + errNotPlaceholder.Error()}
	all := []GroupRestoreMemberResult{refused, refused}
	if refusalCountsAsRestored(req, all) {
		t.Error("a namespace restore must fail when every placeholder refuses: a sidecar's GPU process is not the restored engine")
	}
	// The v1 path keeps its agent-restart recovery.
	if !refusalCountsAsRestored(GroupRestoreRequest{Members: req.Members}, all) {
		t.Error("v1 group restore: every member already restored reads as done")
	}
}

// Namespace restore keeps no /etc/hosts aliases (addresses are remapped at
// the IP layer), so a container restart cannot silently strip one. A
// restart of the restored container after the restore is read as the
// engine gone, at once, and ends the whole session: every pod it admitted
// is deleted so the controllers recreate them cold.
func TestNamespaceRestoreEndsOnAContainerRestart(t *testing.T) {
	key := nscapture.RecordKeyPrefix + "abc"
	restored := time.Now().Add(-time.Minute)
	pod := func(name string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "fn", UID: "u-" + types.UID(name),
			Annotations: map[string]string{nscapture.SessionAnnotation: key, webhook.CRIUGroupAnnotation: key,
				webhook.CRIURestoreAnnotation: "ck", webhook.CRIURestoredAnnotation: restored.UTC().Format(time.RFC3339)}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	}
	p0, p1 := pod("p0"), pod("p1")
	other := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: "fn"}}
	p0.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", RestartCount: 1,
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(time.Now())}}}}
	kc := fake.NewSimpleClientset(p0, p1, other)
	a := &Agent{kubeClient: kc, log: logrus.New()}
	c := a.criuRestorer()
	ctx := context.Background()

	reason, sure := c.restoredEngineGone(ctx, p0, "main")
	if reason == "" || !sure {
		t.Fatalf("restart after restore: reason %q sure %v; want an immediate failure", reason, sure)
	}
	// A restart before the restore is not this restore's failure.
	early := p1.DeepCopy()
	early.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", RestartCount: 1,
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(restored.Add(-time.Minute))}}}}
	a.runtime = pidRuntime{}
	if r, s := c.restoredEngineGone(ctx, early, "main"); s {
		t.Errorf("a restart before the restore read as sure: %q", r)
	}

	c.failRestored(ctx, p0, restoredRef{group: key, checkpoint: "ck"}, errors.New("the restored engine is gone: "+reason))
	left := remainingPods(t, kc)
	if len(left) != 1 || !strings.HasSuffix(left[0], "x") {
		t.Errorf("pods left = %v; the session's pods must all go, nothing else", left)
	}
}
