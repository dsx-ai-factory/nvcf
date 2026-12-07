// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Regression tests for the review of the verify by requests. Each of the
// first six failed on 27304c84a.

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// 1. An embedding or reranking service lists models none of which
// generates: not a failed restore, and not served either; verified by
// readiness with its own reason.
func TestConsiderVerify_NonGeneratingModelsAreReadinessOnly(t *testing.T) {
	f := serving(`{"object":"list","data":[{"id":"nvidia/nv-embedqa-e5-v5","object":"model"}]}`)
	f.complete = func(string, string) (int, string) { return http.StatusNotFound, `{"detail":"Not Found"}` }
	c, kc, leader := verifyWith(t, f, time.Now().Add(-restoredRequestDeadline-time.Second))
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateVerifying {
		t.Fatalf("record = %v, want it still being verified (Ready less than %s)", d, restoredReadyHeldFor)
	}
	c, kc, leader = verifyWith(t, f, time.Now().Add(-restoredReadyHeldFor-time.Second))
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete {
		t.Fatalf("record = %v, want it verified by readiness", d)
	}
	if by := verifiedBy(c); by != readinessNoGen {
		t.Errorf("verified by %q, want %s", by, readinessNoGen)
	}
}

// 1. Of the listed models only those that answered their first request
// carry the batch.
func TestConsiderVerify_BatchGoesOnlyToGeneratingModels(t *testing.T) {
	f := serving(`{"object":"list","data":[{"id":"embed"},{"id":"chat"}]}`)
	var mu sync.Mutex
	perModel := map[string]int{}
	f.complete = func(string, string) (int, string) { return http.StatusOK, chatOK }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/") && strings.Contains(r.URL.Path, "completions") {
			body := make([]byte, 4096)
			n, _ := r.Body.Read(body)
			model := "chat"
			if strings.Contains(string(body[:n]), `"model":"embed"`) {
				model = "embed"
			}
			mu.Lock()
			perModel[model]++
			mu.Unlock()
			if model == "embed" {
				http.Error(w, `{"detail":"Not Found"}`, http.StatusNotFound)
				return
			}
			_, _ = w.Write([]byte(chatOK))
			return
		}
		f.ServeHTTP(w, r)
	}))
	defer srv.Close()
	fastVerify(t)
	c, kc, leader := verifyFixture(t, time.Now().Add(-time.Second), time.Now())
	serveFrom(t, kc, srv)
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete {
		t.Fatalf("record = %v, want it verified by the generating model", d)
	}
	// Two edge pods: the embedding model is asked twice each (chat, then
	// completions) and never again.
	if perModel["embed"] != 4 || perModel["chat"] != 2*verifyBatch(2) {
		t.Errorf("requests per model = %v, want embed 4, chat %d", perModel, 2*verifyBatch(2))
	}
}

// 2. The agent stopping past the deadline decides nothing.
func TestConsiderVerify_ShutdownPastDeadlineDecidesNothing(t *testing.T) {
	release := make(chan struct{})
	f := serving(oneModel)
	f.complete = func(string, string) (int, string) { <-release; return http.StatusOK, chatOK }
	c, kc, leader := verifyWith(t, f, time.Now().Add(-restoredRequestDeadline-time.Minute))
	defer close(release)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	c.considerVerify(ctx, leader, restoredRef{container: "engine", group: "k1"})
	if d := groupRecord(t, kc); d["state"] != criuGroupStateVerifying {
		t.Errorf("record = %v, want it still being verified", d)
	}
	if got := remainingPods(t, kc); len(got) != 3 {
		t.Errorf("pods left = %v, want all", got)
	}
}

// 3. A frontend that accepts and never answers, on a TCP probe's port, is
// not one without an API: it fails the restore.
func TestConsiderVerify_HungFrontendOnTCPProbePortFails(t *testing.T) {
	old := verifyModelsTimeout
	verifyModelsTimeout = 100 * time.Millisecond
	t.Cleanup(func() { verifyModelsTimeout = old })
	release := make(chan struct{})
	hung := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			<-release
		}
	})
	c, kc, leader := verifyWith(t, hung, time.Now().Add(-restoredReadyHeldFor-time.Minute))
	defer close(release)
	ctx := context.Background()
	for _, n := range []string{"kimi-0", "kimi-1"} {
		p, _ := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{})
		pr := p.Spec.Containers[1].ReadinessProbe
		pr.TCPSocket, pr.HTTPGet = &corev1.TCPSocketAction{Port: pr.HTTPGet.Port}, nil
		if _, err := kc.CoreV1().Pods("fn").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateRestoreFailed || !strings.Contains(d["reason"], "no answer within") {
		t.Errorf("record = %v, want a failed restore: the frontend never answered", d)
	}
}

// 3. The probes the placeholder lost (the webhook's annotation) still name
// the API port.
func TestConsiderVerify_StrippedProbePortIsAsked(t *testing.T) {
	f := serving(oneModel)
	c, kc, leader := verifyWith(t, f, time.Now())
	ctx := context.Background()
	for _, n := range []string{"kimi-0", "kimi-1"} {
		p, _ := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{})
		port := p.Spec.Containers[1].ReadinessProbe.HTTPGet.Port.IntValue()
		p.Spec.Containers[1].ReadinessProbe = nil
		p.Annotations[webhook.CRIURestoreProbePortsAnnotation] = "http:" + strconv.Itoa(port)
		if _, err := kc.CoreV1().Pods("fn").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	considerOnce(c, leader, 10*time.Second)
	if by := verifiedBy(c); by != verifiedByRequests {
		t.Errorf("verified by %q, want requests on the stripped probe's port", by)
	}
}

// 4. With the edge known, its pods are asked whether the restore made them
// or not: a frontend left running that lists no model fails the restore.
func TestConsiderVerify_UnrestoredEdgeIsAsked(t *testing.T) {
	for _, tc := range []struct {
		name   string
		models string
		want   string
	}{
		{"lists no model", noModel, criuGroupStateRestoreFailed},
		{"serves", oneModel, criuGroupStateComplete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fastVerify(t)
			front := httptest.NewServer(serving(tc.models))
			defer front.Close()
			ready := time.Now().Add(-restoredReadyHeldFor - time.Minute)
			c, kc, leader := verifyFixture(t, ready.Add(-time.Second), ready) // workers: no API
			addFrontend(t, kc, "frontend-0", portOf(t, front.URL))
			considerOnce(c, leader, 10*time.Second)
			d := groupRecord(t, kc)
			if d["state"] != tc.want {
				t.Fatalf("record = %v, want %s", d, tc.want)
			}
			if tc.want == criuGroupStateRestoreFailed && !strings.Contains(d["reason"], "frontend-0 lists no model") {
				t.Errorf("reason %q, want the frontend named", d["reason"])
			}
		})
	}
}

// addFrontend adds a frontend pod that the namespace's NVCF worker
// health-checks through a Service, with its API on port.
func addFrontend(t *testing.T, kc *fake.Clientset, name string, port int) {
	t.Helper()
	ctx := context.Background()
	fe := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "fn", UID: types.UID("uid-" + name), Labels: map[string]string{"app": "frontend"}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "fe",
			Ports:          []corev1.ContainerPort{{Name: "http", ContainerPort: int32(port)}},
			ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/health", Port: intstr.FromString("http")}}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "127.0.0.1"}}
	worker := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "utils", Namespace: "fn"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "utils",
			Env: []corev1.EnvVar{{Name: "INSTANCE_ID", Value: "i"}, {Name: "INFERENCE_SERVICE_NAME", Value: "frontend"}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	for _, p := range []*corev1.Pod{&fe, &worker} {
		if _, err := kc.CoreV1().Pods("fn").Create(ctx, p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	svc := corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "frontend", Namespace: "fn"},
		Spec: corev1.ServiceSpec{Selector: map[string]string{"app": "frontend"}}}
	if _, err := kc.CoreV1().Services("fn").Create(ctx, &svc, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

// 5. A first request slower than the request timeout is not a client
// error: it is not retried by plain completions, and an agent that comes
// late keeps asking past one slow attempt.
func TestConsiderVerify_SlowFirstRequestIsAskedAgain(t *testing.T) {
	oldT, oldM := verifyRequestTimeout, restoredRequestMinTrying
	verifyRequestTimeout = 300 * time.Millisecond
	t.Cleanup(func() { verifyRequestTimeout, restoredRequestMinTrying = oldT, oldM })
	start := time.Now()
	f := serving(oneModel)
	var paths sync.Map
	f.complete = func(path, _ string) (int, string) {
		paths.Store(path, true)
		if d := time.Until(start.Add(time.Second)); d > 0 { // lazy first-request setup: 1 s
			time.Sleep(d)
		}
		return http.StatusOK, chatOK
	}
	c, kc, leader := verifyWith(t, f, time.Now().Add(-restoredRequestDeadline-time.Minute))
	restoredRequestMinTrying = 400 * time.Millisecond // scaled: 1 min against a 30 s request timeout
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete {
		t.Fatalf("record = %v, want it verified once the slow setup is done", d)
	}
	if _, ok := paths.Load("/v1/completions"); ok {
		t.Error("a chat request that timed out was retried by plain completions")
	}
}

// 6. An edge that asks for credentials is verified by readiness, reason
// auth, not failed.
func TestConsiderVerify_AuthRequiredIsReadinessOnly(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			return
		}
		http.Error(w, `{"error":"Unauthorized"}`, http.StatusUnauthorized)
	})
	c, kc, leader := verifyWith(t, h, time.Now().Add(-restoredRequestDeadline-time.Second))
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateVerifying {
		t.Fatalf("record = %v, want it still being verified", d)
	}
	c, kc, leader = verifyWith(t, h, time.Now().Add(-restoredReadyHeldFor-time.Second))
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete {
		t.Fatalf("record = %v, want it verified by readiness", d)
	}
	if by := verifiedBy(c); by != readinessAuth {
		t.Errorf("verified by %q, want %s", by, readinessAuth)
	}
}

// 7. The requests leave from the edge pod itself when it is on this node,
// else from the NVCF worker pod on this node, else from the agent: never
// from another member.
func TestVerifySource(t *testing.T) {
	cfg := nscapture.DefaultConfig()
	edge := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "fe"}, Spec: corev1.PodSpec{NodeName: "n1", Containers: []corev1.Container{{Name: "fe"}}}}
	etcd := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "etcd"}, Spec: corev1.PodSpec{NodeName: "n2", Containers: []corev1.Container{{Name: "etcd"}}}}
	worker := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "utils"}, Spec: corev1.PodSpec{NodeName: "n2",
		Containers: []corev1.Container{{Name: "utils", Env: []corev1.EnvVar{{Name: "INSTANCE_ID", Value: "i"}}}}}}
	if p, c := verifySource(edge, []corev1.Pod{etcd, worker}, "n1", cfg); p != edge || c != "fe" {
		t.Errorf("edge on this node: from %v/%s, want the edge pod itself", p, c)
	}
	if p, c := verifySource(edge, []corev1.Pod{etcd, worker}, "n2", cfg); p == nil || p.Name != "utils" || c != "utils" {
		t.Errorf("edge elsewhere: from %v/%s, want the worker pod", p, c)
	}
	if p, _ := verifySource(edge, []corev1.Pod{etcd}, "n2", cfg); p != nil {
		t.Errorf("no worker here: from %s, want the agent's network", p.Name)
	}
}

// 8. A restore that served is asked again verifyReaskAfter later; one that
// stopped serving then fails, and the capture, on probation, fails with
// it.
func TestConsiderVerify_ReaskFailureFailsTheCaptureOnProbation(t *testing.T) {
	old := verifyReaskAfter
	verifyReaskAfter = 50 * time.Millisecond
	t.Cleanup(func() { verifyReaskAfter = old })
	f := serving(oneModel)
	var broken sync.Map
	f.complete = func(string, string) (int, string) {
		if _, b := broken.Load("x"); b {
			return http.StatusInternalServerError, "engine gone"
		}
		return http.StatusOK, chatOK
	}
	c, kc, leader := verifyWith(t, f, time.Now())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.considerVerify(ctx, leader, restoredRef{container: "engine", group: "k1"})
	d := groupRecord(t, kc)
	if d["state"] != criuGroupStateComplete || d[groupProbationKey] == "" {
		t.Fatalf("record = %v, want it verified and on probation", d)
	}
	broken.Store("x", true)
	deadline := time.Now().Add(5 * time.Second)
	for groupRecord(t, kc)["state"] != criuGroupStateRestoreFailed {
		if time.Now().After(deadline) {
			t.Fatalf("record = %v, want the capture failed by the re-ask", groupRecord(t, kc))
		}
		time.Sleep(10 * time.Millisecond)
	}
	if r := groupRecord(t, kc)["reason"]; !strings.Contains(r, "stopped serving") {
		t.Errorf("reason %q, want the re-ask named", r)
	}
}

// 8. A verified capture's failed restore fails it outright while it is on
// probation, and counts against its budget after.
func TestRecordFailure_Probation(t *testing.T) {
	cause := errors.New("the restored engine is gone")
	for _, tc := range []struct {
		name  string
		until time.Time
		want  string
	}{
		{"on probation", time.Now().Add(time.Minute), criuGroupStateRestoreFailed},
		{"past it", time.Now().Add(-time.Minute), criuGroupStateComplete},
	} {
		d := map[string]string{"state": criuGroupStateComplete, "size": "1", "checkpoint.0": "c0",
			groupProbationKey: tc.until.UTC().Format(time.RFC3339)}
		if !recordFailure(d, "c0", true, cause) || d["state"] != tc.want {
			t.Errorf("%s: record = %v, want state %s", tc.name, d, tc.want)
		}
	}
}

// 8. The connections nvsnap samples show which GPU members the requests
// reached; more batches go while one sampled is not reached, and the
// count is recorded.
func TestConsiderVerify_EngineReach(t *testing.T) {
	f := serving(oneModel)
	c, kc, leader := verifyWith(t, f, time.Now())
	batch := verifyBatch(2)
	c.engineConns = func(_ context.Context, p *corev1.Pod) ([]nscapture.Conn, error) {
		f.mu.Lock()
		n := len(f.prompts)
		f.mu.Unlock()
		if p.Name == "kimi-0" && n <= 2*batch {
			n = 0 // reached only by the second round
		}
		return []nscapture.Conn{{Local: "127.0.0.1:9000", Remote: "127.0.0.1:41000", Inbound: true, BytesReceived: uint64(n)}}, nil
	}
	considerOnce(c, leader, 10*time.Second)
	v, ok := c.servedRestores.Load("served|k1|kimi-0/engine,kimi-1/engine")
	if !ok {
		t.Fatalf("record = %v, want the restore served", groupRecord(t, kc))
	}
	if r := v.(serveVerdict).reach; r.reached != 2 || r.total != 2 {
		t.Errorf("engines reached %s, want 2/2", r)
	}
	if len(f.prompts) != 4*batch {
		t.Errorf("%d completions, want two rounds through both edge pods (%d)", len(f.prompts), 4*batch)
	}
}

// 8. A member never seen reached stops the rounds at the cap, and the
// restore still passes: the count measures, it does not gate.
func TestConsiderVerify_EngineReachStopsAtTheCap(t *testing.T) {
	f := serving(oneModel)
	c, _, leader := verifyWith(t, f, time.Now())
	c.engineConns = func(context.Context, *corev1.Pod) ([]nscapture.Conn, error) { return nil, nil }
	considerOnce(c, leader, 10*time.Second)
	v, ok := c.servedRestores.Load("served|k1|kimi-0/engine,kimi-1/engine")
	if !ok {
		t.Fatal("not served")
	}
	if r := v.(serveVerdict).reach; r.reached != 0 || r.total != 2 || r.String() != "0/2" {
		t.Errorf("engines reached %s, want 0/2", r)
	}
	if n := len(f.prompts); n > 2*verifyBatchMax {
		t.Errorf("%d completions, past the cap of %d per edge pod", n, verifyBatchMax)
	}
}

// Memo entries of a restore go once the record names another.
func TestForgetVerify(t *testing.T) {
	c := &criuAutoRestorer{}
	for _, k := range []string{"served|k1|a", "noapi|k1|a|t", "reask|k1|a", "served|k1|b", "served|k2|a"} {
		c.servedRestores.Store(k, serveVerdict{})
	}
	c.forgetVerify("k1", "b")
	var left []string
	c.servedRestores.Range(func(k, _ any) bool { left = append(left, k.(string)); return true })
	if len(left) != 2 {
		t.Errorf("left %v, want served|k1|b and served|k2|a", left)
	}
	c.forgetVerify("k1", "")
	if _, ok := c.servedRestores.Load("served|k1|b"); ok {
		t.Error("the record's restore kept after it moved on")
	}
}

// The namespace handle is released only once the dials in it are done.
func TestHeldDialerWaitsForDials(t *testing.T) {
	dialing, finish := make(chan struct{}), make(chan struct{})
	var released sync.Map
	h := &heldDialer{
		dial: func(context.Context, string, string) (net.Conn, error) {
			close(dialing)
			<-finish
			return nil, errors.New("done")
		},
		release: func() { released.Store("x", true) },
	}
	go func() { _, _ = h.DialContext(context.Background(), "tcp", "127.0.0.1:1") }()
	<-dialing
	closed := make(chan struct{})
	go func() { h.close(); close(closed) }()
	time.Sleep(20 * time.Millisecond)
	if _, ok := released.Load("x"); ok {
		t.Fatal("released while a dial ran in the namespace")
	}
	close(finish)
	<-closed
	if _, ok := released.Load("x"); !ok {
		t.Error("not released")
	}
	if _, err := h.DialContext(context.Background(), "tcp", "127.0.0.1:1"); err == nil {
		t.Error("dialed after the release")
	}
}
