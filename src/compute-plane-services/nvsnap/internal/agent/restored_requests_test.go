// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// verifyBy is how the fixture's restore was found serving ("" not yet).
func verifiedBy(c *criuAutoRestorer) string {
	v, ok := c.servedRestores.Load("served|k1|kimi-0/engine,kimi-1/engine")
	if !ok {
		return ""
	}
	return v.(serveVerdict).by
}

// fastVerify shortens the waits between attempts and the least time an
// agent tries, for the test.
func fastVerify(t *testing.T) {
	t.Helper()
	mt, b, bm := restoredRequestMinTrying, verifyBackoff, verifyBackoffMax
	restoredRequestMinTrying, verifyBackoff, verifyBackoffMax = 0, 5*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { restoredRequestMinTrying, verifyBackoff, verifyBackoffMax = mt, b, bm })
}

// fakeFrontend is an OpenAI-compatible frontend: models answers
// /v1/models (by poll count), complete answers each completion (by its
// prompt). It records the prompts it was sent.
type fakeFrontend struct {
	models   func(poll int) string
	complete func(path, prompt string) (int, string)
	polls    atomic.Int32
	mu       sync.Mutex
	prompts  []string
}

func (f *fakeFrontend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/health":
		w.WriteHeader(http.StatusOK)
	case "/v1/models":
		_, _ = w.Write([]byte(f.models(int(f.polls.Add(1)))))
	case "/v1/chat/completions", "/v1/completions":
		var req struct {
			Prompt   string `json:"prompt"`
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
			MaxTokens int `json:"max_tokens"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		prompt := req.Prompt
		if len(req.Messages) > 0 {
			prompt = req.Messages[0].Content
		}
		f.mu.Lock()
		f.prompts = append(f.prompts, prompt)
		f.mu.Unlock()
		code, body := f.complete(r.URL.Path, prompt)
		w.WriteHeader(code)
		_, _ = w.Write([]byte(body))
	default:
		http.NotFound(w, r)
	}
}

const (
	oneModel = `{"object":"list","data":[{"id":"deepseek-ai/DeepSeek-R1","object":"model"}]}`
	noModel  = `{"object":"list","data":[]}`
	chatOK   = `{"choices":[{"index":0,"message":{"role":"assistant","content":"Seven is a lucky number."}}]}`
)

func serving(models string) *fakeFrontend {
	return &fakeFrontend{
		models:   func(int) string { return models },
		complete: func(string, string) (int, string) { return http.StatusOK, chatOK },
	}
}

// verifyWith is the verify fixture (kimi-0 and kimi-1, one GPU pod each
// of the instance, restored and Ready since readyAt) served by f.
func verifyWith(t *testing.T, f http.Handler, readyAt time.Time) (*criuAutoRestorer, *fake.Clientset, *corev1.Pod) {
	t.Helper()
	fastVerify(t)
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	c, kc, leader := verifyFixture(t, readyAt.Add(-time.Second), readyAt)
	serveFrom(t, kc, srv)
	return c, kc, leader
}

func considerOnce(c *criuAutoRestorer, leader *corev1.Pod, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	c.considerVerify(ctx, leader, restoredRef{container: "engine", group: "k1"})
}

// Restored pods that serve: verified as soon as they do, with a batch of
// at least twice the GPU members, each with its own prompt.
func TestConsiderVerify_ServingVerifiesAtOnce(t *testing.T) {
	f := serving(oneModel)
	c, kc, leader := verifyWith(t, f, time.Now())
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete || d["verifiedAt"] == "" {
		t.Fatalf("record = %v, want the capture verified", d)
	}
	if by := verifiedBy(c); by != verifiedByRequests {
		t.Errorf("verified by %q, want %s", by, verifiedByRequests)
	}
	// Two edge pods (the edge unknown: every pod), each sent the batch.
	f.mu.Lock()
	defer f.mu.Unlock()
	if want := 2 * verifyBatch(2); len(f.prompts) != want {
		t.Errorf("%d completions sent, want %d", len(f.prompts), want)
	}
	seen := map[string]bool{}
	for _, p := range f.prompts[:verifyBatch(2)] {
		if seen[p] {
			t.Errorf("prompt %q sent twice in one batch", p)
		}
		seen[p] = true
	}
	if verifyBatch(2) < 4 {
		t.Errorf("batch %d for 2 GPU members, want at least 4", verifyBatch(2))
	}
}

// A served restore is not asked again on its next event; a failure
// recorded after it served (its engine died, a re-ask failed) is not
// cleared by that event: the record names the restore that served, and
// only a restore found serving anew clears failures.
func TestConsiderVerify_ServedRestoreIsNotAskedAgain(t *testing.T) {
	f := serving(oneModel)
	c, kc, leader := verifyWith(t, f, time.Now())
	setRecord(t, kc, map[string]string{"state": criuGroupStateComplete, groupRestoreFailuresKey: "1"})
	considerOnce(c, leader, 10*time.Second)
	sent := len(f.prompts)
	setRecord(t, kc, map[string]string{groupRestoreFailuresKey: "1"})
	considerOnce(c, leader, 10*time.Second)
	if len(f.prompts) != sent {
		t.Errorf("%d more completions on the second event, want none", len(f.prompts)-sent)
	}
	d := groupRecord(t, kc)
	if d[groupServedRestoreKey] != d[groupRestoredPodsKey] || d[groupRestoreFailuresKey] != "1" {
		t.Errorf("record = %v, want the served restore recorded and the later failure kept", d)
	}
}

// Model discovery slow after the restore: the frontend lists no model for
// a few polls, then lists it; the capture is verified, not failed.
func TestConsiderVerify_SlowModelDiscoveryPasses(t *testing.T) {
	f := serving("")
	f.models = func(poll int) string {
		if poll <= 3 {
			return noModel
		}
		return oneModel
	}
	c, kc, leader := verifyWith(t, f, time.Now())
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete {
		t.Fatalf("record = %v, want the capture verified once the model is listed", d)
	}
	if f.polls.Load() < 4 {
		t.Errorf("%d polls, want the empty lists retried", f.polls.Load())
	}
}

// Completions that fail with HTTP 500 past the deadline fail the restore,
// naming the status and the body.
func TestConsiderVerify_FailingRequestsFailAtTheDeadline(t *testing.T) {
	f := serving(oneModel)
	f.complete = func(string, string) (int, string) {
		return http.StatusInternalServerError, `{"error":"engine step failed: ` + strings.Repeat("x", 400) + `"}`
	}
	c, kc, leader := verifyWith(t, f, time.Now().Add(-restoredRequestDeadline-time.Second))
	considerOnce(c, leader, 10*time.Second)
	d := groupRecord(t, kc)
	if d["state"] != criuGroupStateRestoreFailed {
		t.Fatalf("record = %v, want a failed restore", d)
	}
	for _, want := range []string{"edge pod kimi-", "HTTP 500", "engine step failed", "..."} {
		if !strings.Contains(d["reason"], want) {
			t.Errorf("reason %q lacks %q", d["reason"], want)
		}
	}
	if got := remainingPods(t, kc); len(got) != 1 || got[0] != "other-0" {
		t.Errorf("pods left = %v, want only the other instance's", got)
	}
}

// The same failing requests before the deadline decide nothing: the
// check keeps asking (here until its context ends).
func TestConsiderVerify_FailingRequestsBeforeTheDeadlineWait(t *testing.T) {
	f := serving(oneModel)
	f.complete = func(string, string) (int, string) { return http.StatusInternalServerError, "boom" }
	c, kc, leader := verifyWith(t, f, time.Now())
	considerOnce(c, leader, 300*time.Millisecond)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateVerifying {
		t.Errorf("record = %v, want it still being verified", d)
	}
	if got := remainingPods(t, kc); len(got) != 3 {
		t.Errorf("pods left = %v, want all", got)
	}
	if len(f.prompts) < 2 {
		t.Errorf("%d completions, want the attempt retried", len(f.prompts))
	}
}

// HTTP 200 without generated text is not serving.
func TestConsiderVerify_EmptyCompletionIsNotServing(t *testing.T) {
	f := serving(oneModel)
	f.complete = func(string, string) (int, string) {
		return http.StatusOK, `{"choices":[{"message":{"role":"assistant","content":""}}]}`
	}
	c, kc, leader := verifyWith(t, f, time.Now().Add(-restoredRequestDeadline-time.Second))
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateRestoreFailed || !strings.Contains(d["reason"], "no generated text") {
		t.Errorf("record = %v, want a failed restore with no generated text", d)
	}
}

// A server without chat (or a model without a chat template) is asked by
// plain completions.
func TestConsiderVerify_CompletionsWithoutChat(t *testing.T) {
	f := serving(oneModel)
	f.complete = func(path, _ string) (int, string) {
		if path == "/v1/chat/completions" {
			return http.StatusBadRequest, `{"error":"no chat template"}`
		}
		return http.StatusOK, `{"choices":[{"index":0,"text":" seven"}]}`
	}
	c, kc, leader := verifyWith(t, f, time.Now())
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete {
		t.Errorf("record = %v, want the capture verified by completions", d)
	}
}

// A reasoning model's short answer is all reasoning: generated text too.
func TestGenerated(t *testing.T) {
	for body, want := range map[string]bool{
		chatOK: true,
		`{"choices":[{"message":{"content":null,"reasoning_content":"Okay, the user"}}]}`: true,
		`{"choices":[{"text":" seven"}]}`:                                                 true,
		`{"choices":[{"message":{"content":""}}]}`:                                        false,
		`{"choices":[]}`: false,
		`not json`:       false,
	} {
		if got := generated([]byte(body)); got != want {
			t.Errorf("generated(%s) = %v, want %v", body, got, want)
		}
	}
}

// An edge that speaks no OpenAI-compatible API (/v1/models 404) is not
// passed at once: its restore is verified by readiness alone, once every
// pod has been Ready for restoredReadyHeldFor, and counted so.
func TestConsiderVerify_NoOpenAIAPIFallsBackToReadiness(t *testing.T) {
	noAPI := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	})
	c, kc, leader := verifyWith(t, noAPI, time.Now().Add(-time.Minute))
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateVerifying {
		t.Fatalf("record = %v after a minute Ready, want it still being verified", d)
	}
	c, kc, leader = verifyWith(t, noAPI, time.Now().Add(-restoredReadyHeldFor-time.Second))
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete {
		t.Fatalf("record = %v, want it verified by readiness", d)
	}
	if by := verifiedBy(c); by != readinessNoAPI {
		t.Errorf("verified by %q, want %s", by, readinessNoAPI)
	}
}

// A restored pod gone (deleted) decides nothing, even with requests
// failing past the deadline: the namespace's next restore verifies it.
func TestConsiderVerify_PodGoneIsUndecided(t *testing.T) {
	f := serving(noModel)
	c, kc, leader := verifyWith(t, f, time.Now().Add(-restoredRequestDeadline-time.Minute))
	if err := kc.CoreV1().Pods("fn").Delete(context.Background(), "kimi-1", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateVerifying {
		t.Errorf("record = %v, want it still being verified", d)
	}
	if f.polls.Load() != 0 {
		t.Errorf("%d polls with a restored pod gone, want none", f.polls.Load())
	}
}

// The edge is what the namespace's NVCF worker health-checks, not a pod
// name: with the worker naming a Service that selects kimi-0, kimi-1 (a
// worker behind it, which answers 500) is not asked.
func TestConsiderVerify_OnlyTheEdgeIsAsked(t *testing.T) {
	f := serving(oneModel)
	c, kc, leader := verifyWith(t, f, time.Now())
	broken := httptest.NewServer(serving(noModel))
	defer broken.Close()
	ctx := context.Background()
	k1, _ := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{})
	k1.Spec.Containers[1].ReadinessProbe.HTTPGet.Port = intstr.FromString("http")
	k1.Spec.Containers[1].Ports = []corev1.ContainerPort{{Name: "http", ContainerPort: int32(portOf(t, broken.URL))}}
	if _, err := kc.CoreV1().Pods("fn").Update(ctx, k1, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	k0, _ := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{})
	k0.Labels = map[string]string{"app": "frontend"}
	if _, err := kc.CoreV1().Pods("fn").Update(ctx, k0, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	worker := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "utils", Namespace: "fn"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "utils",
			Env: []corev1.EnvVar{{Name: "INSTANCE_ID", Value: "i"}, {Name: "INFERENCE_SERVICE_NAME", Value: "frontend"}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	if _, err := kc.CoreV1().Pods("fn").Create(ctx, &worker, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	svc := corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "frontend", Namespace: "fn"},
		Spec: corev1.ServiceSpec{Selector: map[string]string{"app": "frontend"}}}
	if _, err := kc.CoreV1().Services("fn").Create(ctx, &svc, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete {
		t.Fatalf("record = %v, want it verified through the edge alone", d)
	}
	if want := verifyBatch(2); len(f.prompts) != want {
		t.Errorf("%d completions, want one batch (%d) through the one edge pod", len(f.prompts), want)
	}
}

func portOf(t *testing.T, url string) int {
	t.Helper()
	p, err := strconv.Atoi(url[strings.LastIndex(url, ":")+1:])
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// apiPorts: HTTP probe ports first (readiness, startup, liveness; named
// ports resolved), then TCP probe ports, then declared ports; an HTTPS
// probe, another host's, or a UDP port is left out.
func TestAPIPorts(t *testing.T) {
	p := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{
		{Name: "worker",
			Ports:          []corev1.ContainerPort{{ContainerPort: 9000}, {ContainerPort: 53, Protocol: corev1.ProtocolUDP}},
			ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(9001)}}},
			LivenessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
				Port: intstr.FromInt32(9443), Scheme: corev1.URISchemeHTTPS}}}},
		{Name: "frontend",
			Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8787}},
			ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
				Port: intstr.FromString("http")}}},
			StartupProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
				Host: "10.0.0.1", Port: intstr.FromInt32(7000)}}}},
	}}}
	want := []int{8787, 9001, 9000}
	if got := apiPorts(p); !reflect.DeepEqual(got, want) {
		t.Errorf("apiPorts = %v, want %v", got, want)
	}
}

// Wiring: the restored-pod watch (considerRestored, the production call
// site) runs the verification by requests, off its own goroutine, and the
// capture of a serving restore is verified.
func TestRestoredWatch_VerifiesByRequests(t *testing.T) {
	f := serving(oneModel)
	c, kc, leader := verifyWith(t, f, time.Now())
	c.a.runtime = pidRuntime{pid: 0} // no container to probe: the engine is not found gone
	leader.Annotations[webhook.CRIUGroupOrdinalAnnotation], leader.Annotations[webhook.CRIUGroupSizeAnnotation] = "0", "2"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // ends the re-ask the pass starts
	c.considerRestored(ctx, leader)
	deadline := time.Now().Add(5 * time.Second)
	for groupRecord(t, kc)["state"] != criuGroupStateComplete {
		if time.Now().After(deadline) {
			t.Fatalf("record = %v, want the capture verified from the watch", groupRecord(t, kc))
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(f.prompts) == 0 {
		t.Error("verified without a request")
	}
}
