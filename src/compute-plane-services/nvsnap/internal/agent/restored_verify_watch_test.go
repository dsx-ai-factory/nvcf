// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// What happens to a restore after it served: the re-ask, probation, the
// served restore kept across an agent restart, a namespace being taken
// down, and where the requests leave from.

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// waitRecord polls the fixture's record until done holds of it, at most
// within; it returns the record last read.
func waitRecord(t *testing.T, kc *fake.Clientset, within time.Duration, done func(map[string]string) bool) map[string]string {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		d := groupRecord(t, kc)
		if done(d) || time.Now().After(deadline) {
			return d
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func promptsSent(f *fakeFrontend) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.prompts)
}

func shortReask(t *testing.T) {
	t.Helper()
	old := verifyReaskAfter
	verifyReaskAfter = 50 * time.Millisecond
	t.Cleanup(func() { verifyReaskAfter = old })
}

// reaskOutcome returns a channel told the outcome of c's re-asks.
func reaskOutcome(c *criuAutoRestorer) chan string {
	done := make(chan string, 4)
	c.reasked = func(_, why string) { done <- why }
	return done
}

// awaitReask waits for a re-ask's outcome.
func awaitReask(t *testing.T, done chan string) string {
	t.Helper()
	select {
	case why := <-done:
		return why
	case <-time.After(30 * time.Second):
		t.Fatal("the re-ask never finished")
		return ""
	}
}

// B1. The frontend answers 503 for a while at the re-ask (its discovery
// refreshing, a rolling restart of another replica): the re-ask keeps
// asking as patiently as the verify does, so the blip neither fails the
// restore nor counts against the capture.
func TestReask_BlipIsRiddenOut(t *testing.T) {
	shortReask(t)
	f := serving(oneModel)
	var blipUntil atomic.Int64
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" && time.Now().UnixNano() < blipUntil.Load() {
			http.Error(w, "no instances", http.StatusServiceUnavailable)
			return
		}
		f.ServeHTTP(w, r)
	})
	c, kc, leader := verifyWith(t, h, time.Now())
	done := reaskOutcome(c)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.considerVerify(ctx, leader, restoredRef{container: "engine", group: "k1"})
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete {
		t.Fatalf("verify: %v", d)
	}
	sent := promptsSent(f)
	// Past the re-ask's first tries (backoff 5-10 ms): tens of attempts.
	blipUntil.Store(time.Now().Add(verifyReaskAfter + 500*time.Millisecond).UnixNano())
	if why := awaitReask(t, done); why != "" {
		t.Errorf("the re-ask failed the restore over a blip: %s", why)
	}
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete || d[groupRestoreFailuresKey] != "" {
		t.Fatalf("record = %v: a frontend blip at the re-ask failed a restore that served", d)
	}
	if promptsSent(f) < sent+2*verifyBatch(2) {
		t.Fatalf("the re-ask sent no batch past the blip")
	}
}

// Major 1. A restore that stops serving at the re-ask, while NVCF routes
// traffic to it, is measured and logged, never ended: no pod is deleted
// and nothing counts against the capture. Only an engine's death (the
// restored-pod watch) ends a restore that served.
func TestReask_FailureIsLoggedNotActedOn(t *testing.T) {
	shortReask(t)
	oldD := restoredRequestDeadline
	restoredRequestDeadline = 200 * time.Millisecond
	t.Cleanup(func() { restoredRequestDeadline = oldD })
	f := serving(oneModel)
	var broken atomic.Bool
	f.complete = func(string, string) (int, string) {
		if broken.Load() {
			return http.StatusInternalServerError, "engine gone"
		}
		return http.StatusOK, chatOK
	}
	c, kc, leader := verifyWith(t, f, time.Now())
	done := reaskOutcome(c)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.considerVerify(ctx, leader, restoredRef{container: "engine", group: "k1"})
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete || d[groupProbationKey] == "" {
		t.Fatalf("record = %v, want it verified and on probation", d)
	}
	broken.Store(true)
	if why := awaitReask(t, done); !strings.Contains(why, "engine gone") {
		t.Fatalf("re-ask outcome %q, want the failure measured", why)
	}
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete || d[groupRestoreFailuresKey] != "" {
		t.Errorf("record = %v, want it untouched by the re-ask", d)
	}
	if left := remainingPods(t, kc); len(left) < 2 {
		t.Errorf("pods left = %v, want the restored pods kept", left)
	}
}

// B1. On probation only an engine's sure death fails the capture
// outright; any other failed restore counts against its budget. Past
// probation both count.
func TestRecordFailure_ProbationIsForEngineDeathOnly(t *testing.T) {
	plain := errors.New("the restored engine stopped serving: 500")
	died := restoredGoneCause("container main restarted after the restore", true)
	for _, tc := range []struct {
		name  string
		until time.Time
		cause error
		want  string
		fails string
	}{
		{"died on probation", time.Now().Add(time.Minute), died, criuGroupStateRestoreFailed, ""},
		{"requests on probation", time.Now().Add(time.Minute), plain, criuGroupStateComplete, "1"},
		{"died past it", time.Now().Add(-time.Minute), died, criuGroupStateComplete, "1"},
		{"requests past it", time.Now().Add(-time.Minute), plain, criuGroupStateComplete, "1"},
	} {
		d := map[string]string{"state": criuGroupStateComplete, "size": "1", "checkpoint.0": "c0",
			groupProbationKey: tc.until.UTC().Format(time.RFC3339)}
		if !recordFailure(d, "c0", true, tc.cause) || d["state"] != tc.want || d[groupRestoreFailuresKey] != tc.fails {
			t.Errorf("%s: record = %v, want state %s with %q failures", tc.name, d, tc.want, tc.fails)
		}
	}
}

// B1. The watch's cause is an engine death only when it is sure.
func TestRestoredGoneCause(t *testing.T) {
	if c := restoredGoneCause("container main restarted after the restore", true); !engineDied(c) {
		t.Errorf("a sure death %v is not marked one", c)
	}
	if c := restoredGoneCause("only the placeholder's shell runs", false); engineDied(c) {
		t.Errorf("an unsure one %v is marked a death", c)
	}
	if c := restoredGoneCause("x", true); c.Error() != "the restored engine is gone: x" {
		t.Errorf("cause %q", c)
	}
}

// B2. An edge replica that is not Ready (still starting, no IP yet), and
// that the restore did not make, is not asked: the re-ask passes through
// the Ready ones.
func TestReask_StartingEdgeReplicaIsNotAsked(t *testing.T) {
	shortReask(t)
	f := serving(oneModel)
	c, kc, leader := verifyWith(t, f, time.Now())
	done := reaskOutcome(c)
	ctx := context.Background()
	for _, n := range []string{"kimi-0", "kimi-1"} {
		p, _ := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{})
		if p.Labels == nil {
			p.Labels = map[string]string{}
		}
		p.Labels["app"] = "frontend"
		if _, err := kc.CoreV1().Pods("fn").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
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
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c.considerVerify(cctx, leader, restoredRef{container: "engine", group: "k1"})
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete {
		t.Fatalf("verify: %v", d)
	}
	nu := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "frontend-new", Namespace: "fn", UID: "uid-new", Labels: map[string]string{"app": "frontend"}},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "fe", Ports: []corev1.ContainerPort{{ContainerPort: 8000}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodPending}}
	if _, err := kc.CoreV1().Pods("fn").Create(ctx, &nu, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if why := awaitReask(t, done); why != "" {
		t.Errorf("the re-ask failed the restore: %s", why)
	}
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete || d[groupRestoreFailuresKey] != "" {
		t.Fatalf("record = %v: a starting edge replica the restore did not make failed it", d)
	}
}

// B2. With no edge pod Ready, nothing is decided: the restore is not
// failed for a frontend that has not started, however long its own pods
// have been Ready.
func TestConsiderVerify_NoReadyEdgeDecidesNothing(t *testing.T) {
	fastVerify(t)
	long := time.Now().Add(-25 * time.Minute)
	c, kc, leader := verifyFixture(t, long, long)
	addFrontend(t, kc, "frontend-0", 8000)
	ctx := context.Background()
	fe, err := kc.CoreV1().Pods("fn").Get(ctx, "frontend-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fe.Status.PodIP, fe.Status.Conditions = "", nil // starting: no IP, not Ready
	if _, err := kc.CoreV1().Pods("fn").Update(ctx, fe, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	considerOnce(c, leader, 10*time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateVerifying {
		t.Fatalf("record = %v, want it still being verified", d)
	}
}

// B3. A pod of a restore that served may drop its readiness later (a
// probe blip) without that being read as "never Ready".
func TestRestoreReady_ServedRestoreBlipIsNoFailure(t *testing.T) {
	now := time.Now()
	a := restoredPod("a", now.Add(-30*time.Minute), now.Add(-29*time.Minute))
	b := restoredPod("b", now.Add(-30*time.Minute), time.Time{})
	if _, _, _, why := restoreReady([]corev1.Pod{a, b}, []types.UID{"a", "b"}, now, true); why != "" {
		t.Errorf("a readiness blip of a restore that served is a failure: %s", why)
	}
	if _, _, _, why := restoreReady([]corev1.Pod{a, b}, []types.UID{"a", "b"}, now, false); why == "" {
		t.Error("a pod never Ready 30 min after its restore is no failure")
	}
}

// B3. The verify records on the record which restore served, so an agent
// that restarts (its memory gone) does not fail it later.
func TestConsiderVerify_RecordsTheServedRestore(t *testing.T) {
	c, kc, leader := verifyWith(t, serving(oneModel), time.Now())
	considerOnce(c, leader, 10*time.Second)
	d := groupRecord(t, kc)
	if d["state"] != criuGroupStateComplete || d[groupServedRestoreKey] != d[groupRestoredPodsKey] {
		t.Fatalf("record = %v, want the served restore recorded", d)
	}
	if _, err := time.Parse(time.RFC3339, d[groupServedAtKey]); err != nil {
		t.Errorf("servedAt %q: %v", d[groupServedAtKey], err)
	}
}

// B3. A namespace restore of a verified capture that served, read by an
// agent that restarted since, whose pod is now not Ready and was restored
// long ago: not failed, not asked again.
func TestNamespaceRestoreServedBeforeARestartIsKept(t *testing.T) {
	key := nscapture.RecordKeyPrefix + "served"
	restored := time.Now().Add(-restoredServeDeadline - 10*time.Minute)
	r := restoredPod("p0", restored, time.Time{})
	r.Namespace = "fn"
	r.Annotations[nscapture.SessionAnnotation] = key
	r.Annotations[webhook.CRIUGroupAnnotation] = key
	r.Status.Phase = corev1.PodRunning
	rec := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName(key), Namespace: "nvsnap-system"},
		Data: map[string]string{"state": nscapture.StateComplete, groupRestoredPodsKey: "p0/main",
			groupServedRestoreKey: "p0/main", groupServedAtKey: restored.Add(time.Minute).UTC().Format(time.RFC3339)}}
	kc := fake.NewSimpleClientset(&r, rec)
	a := &Agent{kubeClient: kc, log: logrus.New()}
	a.config.CheckpointDir = t.TempDir()
	a.criuRestorer().considerVerify(context.Background(), &r, restoredRef{container: "main", group: key})
	if left := remainingPods(t, kc); len(left) != 1 {
		t.Fatalf("pods left = %v; a restore that served was ended", left)
	}
	// Another restore's served mark is not this one's.
	rec2 := rec.DeepCopy()
	rec2.Data[groupServedRestoreKey] = "other/main"
	kc2 := fake.NewSimpleClientset(r.DeepCopy(), rec2)
	b := &Agent{kubeClient: kc2, log: logrus.New()}
	b.config.CheckpointDir = t.TempDir()
	b.criuRestorer().considerVerify(context.Background(), &r, restoredRef{container: "main", group: key})
	if left := remainingPods(t, kc2); len(left) != 0 {
		t.Fatalf("pods left = %v; a restore that never served must end", left)
	}
}

// B4. A rank whose peer is being deleted (a scale-down) dies with it: no
// failure is recorded and nothing is deleted.
func TestFailRestored_PeerBeingDeletedDecidesNothing(t *testing.T) {
	c, kc, leader := verifyFixture(t, time.Now(), time.Now())
	ctx := context.Background()
	peer, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	now := metav1.Now()
	peer.DeletionTimestamp = &now
	if _, err := kc.CoreV1().Pods("fn").Update(ctx, peer, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.failRestored(ctx, leader, restoredRef{container: "engine", group: "k1"},
		restoredGoneCause("container engine restarted after the restore", true))
	if d := groupRecord(t, kc); d["state"] != criuGroupStateVerifying || d["reason"] != "" {
		t.Fatalf("record = %v: a scale-down recorded a failure", d)
	}
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{}); err != nil {
		t.Errorf("the rank was deleted: %v", err)
	}
}

// B4. A namespace being deleted decides nothing either; one that is not
// still records the failure.
func TestFailRestored_NamespaceTerminatingDecidesNothing(t *testing.T) {
	for _, terminating := range []bool{true, false} {
		c, kc, leader := verifyFixture(t, time.Now(), time.Now())
		ctx := context.Background()
		ns, err := kc.CoreV1().Namespaces().Get(ctx, "fn", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if terminating {
			ns.Status.Phase = corev1.NamespaceTerminating
			if _, err := kc.CoreV1().Namespaces().Update(ctx, ns, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		c.failRestored(ctx, leader, restoredRef{container: "engine", group: "k1"},
			restoredGoneCause("container engine restarted after the restore", true))
		d := groupRecord(t, kc)
		if terminating && d["state"] != criuGroupStateVerifying {
			t.Errorf("terminating: record = %v, want nothing recorded", d)
		}
		if !terminating && d["state"] != criuGroupStateRestoreFailed {
			t.Errorf("live: record = %v, want the failure recorded", d)
		}
	}
}

// B5. An edge pod on another node, no NVCF worker pod here: the requests
// leave from a restored member here (a GPU member first), not the host.
func TestVerifySource_RestoredMemberBeforeTheHost(t *testing.T) {
	cfg := nscapture.DefaultConfig()
	edge := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "fe"}, Spec: corev1.PodSpec{NodeName: "n1", Containers: []corev1.Container{{Name: "fe"}}}}
	cpu := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "router", UID: "r"}, Spec: corev1.PodSpec{NodeName: "n2", Containers: []corev1.Container{{Name: "router"}}}}
	gpu := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "decode", UID: "d"}, Spec: corev1.PodSpec{NodeName: "n2", Containers: []corev1.Container{{Name: "engine",
		Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}}}}}}
	other := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "etcd", UID: "e"}, Spec: corev1.PodSpec{NodeName: "n2", Containers: []corev1.Container{{Name: "etcd"}}}}
	pods := []corev1.Pod{other, cpu, gpu}
	if p, c := verifySource(edge, pods, []types.UID{"r", "d"}, "n2", cfg); p == nil || p.Name != "decode" || c != "engine" {
		t.Errorf("from %v/%s, want the restored GPU member", p, c)
	}
	if p, _ := verifySource(edge, pods, []types.UID{"r"}, "n2", cfg); p == nil || p.Name != "router" {
		t.Errorf("from %v, want the restored member", p)
	}
	if p, _ := verifySource(edge, pods, nil, "n2", cfg); p != nil {
		t.Errorf("from %s, want the agent's network (no restored member here)", p.Name)
	}
}

// B6. A member never seen reached stops the extra rounds at
// verifyReachRounds.
func TestConsiderVerify_EngineReachRoundsAreCapped(t *testing.T) {
	f := serving(oneModel)
	c, _, leader := verifyWith(t, f, time.Now())
	c.engineConns = func(context.Context, *corev1.Pod) ([]nscapture.Conn, error) { return nil, nil }
	considerOnce(c, leader, 10*time.Second)
	const rounds = 3 // P(a member missed by 1+3 batches) < e^-8
	if verifyReachRounds != rounds {
		t.Errorf("verifyReachRounds = %d, want %d", verifyReachRounds, rounds)
	}
	batch := verifyBatch(2)
	if n, max := promptsSent(f), 2*batch*(1+rounds); n > max {
		t.Errorf("%d completions, want at most %d (the batch and %d more rounds through each of 2 edge pods)", n, max, rounds)
	}
}

// B6. Memo entries of a record never revisited go once they are older
// than a record lives.
func TestSweepVerifyMemo(t *testing.T) {
	c := &criuAutoRestorer{}
	now := time.Now()
	c.servedRestores.Store("served|k1|a", serveVerdict{at: now.Add(-idleRecordAge - time.Hour)})
	c.servedRestores.Store("reask|k2|a", serveVerdict{at: now.Add(-idleRecordAge - time.Hour)})
	c.servedRestores.Store("served|k3|a", serveVerdict{at: now.Add(-time.Hour)})
	c.sweepVerifyMemo(now)
	var left []string
	c.servedRestores.Range(func(k, _ any) bool { left = append(left, k.(string)); return true })
	if len(left) != 1 || left[0] != "served|k3|a" {
		t.Errorf("left %v, want only served|k3|a", left)
	}
}

// B6. The real frontend pod (a Dynamo frontend with a readiness helper
// container): its ports are asked in apiPorts' order; the helper's port
// answers /v1/models with 404 and the API is found on the frontend's.
func TestCheckEdgePod_RealFrontendFixture(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "webhook", "testdata", "realpods", "frontend.json"))
	if err != nil {
		t.Fatal(err)
	}
	var p corev1.Pod
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	ports := apiPorts(&p)
	if len(ports) != 2 || ports[0] != 8000 || ports[1] != 8001 {
		t.Fatalf("apiPorts = %v, want [8000 8001] (the frontend's own probes first, then the helper's)", ports)
	}
	helper := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/live" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer helper.Close()
	fe := httptest.NewServer(serving(oneModel))
	defer fe.Close()
	var mu sync.Mutex
	var asked []int
	byPort := map[int]string{8001: helper.Listener.Addr().String(), 8000: fe.Listener.Addr().String()}
	for _, order := range [][]int{{8000, 8001}, {8001, 8000}} {
		asked = nil
		hc := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			_, port, _ := net.SplitHostPort(addr)
			n, _ := strconv.Atoi(port)
			mu.Lock()
			asked = append(asked, n)
			mu.Unlock()
			return (&net.Dialer{}).DialContext(ctx, network, byPort[n])
		}}}
		q := p.DeepCopy()
		q.Status.PodIP = "127.0.0.1"
		if order[0] == 8001 {
			// The helper's port first: the order a placeholder that lost
			// the frontend's probes would give.
			q.Spec.Containers[0], q.Spec.Containers[1] = q.Spec.Containers[1], q.Spec.Containers[0]
		}
		v, why, use, n := checkEdgePod(context.Background(), hc, q, 2, false, true)
		if v != edgeServed || n != 2 || use.base != "http://127.0.0.1:8000" {
			t.Errorf("order %v: verdict %v (%s), base %q, %d sent; want served through 8000", order, v, why, use.base, n)
		}
		if len(asked) == 0 || asked[0] != order[0] {
			t.Errorf("order %v: asked %v", order, asked)
		}
		if use.release != nil {
			use.release()
		}
	}
}

// pastProbationCalls records the calls of c.pastProbation.
func pastProbationCalls(c *criuAutoRestorer) *atomic.Int32 {
	var n atomic.Int32
	c.pastProbation = func(context.Context, string) { n.Add(1) }
	return &n
}

// Major 2. What cannot be undone after a pass (an int tree's namespace
// group settle) waits for the probation of a pass by requests to end
// without failure: not at the pass, but once it is over.
func TestAfterProbation_RunsOnceAPassByRequestsIsPastProbation(t *testing.T) {
	old := verifyProbation
	verifyProbation = 1500 * time.Millisecond
	t.Cleanup(func() { verifyProbation = old })
	c, kc, leader := verifyWith(t, serving(oneModel), time.Now())
	calls := pastProbationCalls(c)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.considerVerify(ctx, leader, restoredRef{container: "engine", group: "k1"})
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete || d[groupProbationKey] == "" {
		t.Fatalf("record = %v, want a pass by requests on probation", d)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("ran %d times during probation", n)
	}
	waitUntil(t, "the run past probation", func() bool { return calls.Load() == 1 })
}

// Major 2. An engine death during probation fails the capture: what waits
// for the probation never runs.
func TestAfterProbation_NeverRunsAfterAnEngineDeathOnProbation(t *testing.T) {
	old := verifyProbation
	verifyProbation = 2 * time.Second // the record keeps whole seconds
	t.Cleanup(func() { verifyProbation = old })
	c, kc, leader := verifyWith(t, serving(oneModel), time.Now())
	calls := pastProbationCalls(c)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.considerVerify(ctx, leader, restoredRef{container: "engine", group: "k1"})
	until, err := time.Parse(time.RFC3339, groupRecord(t, kc)[groupProbationKey])
	if err != nil {
		t.Fatal(err)
	}
	c.failRestored(ctx, leader, restoredRef{container: "engine", group: "k1"},
		restoredGoneCause("container engine restarted after the restore", true))
	if d := groupRecord(t, kc); d["state"] != criuGroupStateRestoreFailed {
		t.Fatalf("record = %v, want the capture failed by the engine's death on probation", d)
	}
	time.Sleep(time.Until(until) + 1500*time.Millisecond)
	if n := calls.Load(); n != 0 {
		t.Errorf("ran %d times after the capture failed on probation", n)
	}
}

// Major 2. A pass by readiness has no probation: it runs at once.
func TestAfterProbation_ReadinessPassRunsAtOnce(t *testing.T) {
	long := time.Now().Add(-restoredReadyHeldFor - time.Minute)
	c, kc, leader := verifyFixture(t, long, long)
	calls := pastProbationCalls(c)
	c.considerVerify(context.Background(), leader, restoredRef{container: "engine", group: "k1"})
	if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete || d[groupProbationKey] != "" {
		t.Fatalf("record = %v, want a readiness pass without probation", d)
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("ran %d times, want once at the pass", n)
	}
}

// Major 2. The gate the node sweep applies: complete, past probation, no
// failed restore counted.
func TestProbationOver(t *testing.T) {
	now := time.Now()
	at := func(d time.Duration) string { return now.Add(d).UTC().Format(time.RFC3339) }
	for _, tc := range []struct {
		name string
		d    map[string]string
		want bool
	}{
		{"no probation", map[string]string{"state": criuGroupStateComplete}, true},
		{"past it", map[string]string{"state": criuGroupStateComplete, groupProbationKey: at(-time.Minute)}, true},
		{"on it", map[string]string{"state": criuGroupStateComplete, groupProbationKey: at(time.Minute)}, false},
		{"a failure counted", map[string]string{"state": criuGroupStateComplete, groupProbationKey: at(-time.Minute), groupRestoreFailuresKey: "1"}, false},
		{"failed", map[string]string{"state": criuGroupStateRestoreFailed, groupProbationKey: at(-time.Minute)}, false},
		{"verifying", map[string]string{"state": criuGroupStateVerifying}, false},
	} {
		if got := probationOver(tc.d, now); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

// Major 1. An edge that is Ready but saturated (a 503 or 429, or a
// request that waits past its timeout in a full queue) is busy, not
// failed: once every pod has held Ready for restoredReadyHeldFor the
// restore passes on readiness, counted "busy".
func TestConsiderVerify_SaturatedEdgeIsBusyNotFailed(t *testing.T) {
	oldT := verifyRequestTimeout
	verifyRequestTimeout = 100 * time.Millisecond
	t.Cleanup(func() { verifyRequestTimeout = oldT })
	for _, tc := range []struct {
		name     string
		models   int
		complete func(string, string) (int, string)
	}{
		{"completions 503", http.StatusOK, func(string, string) (int, string) { return http.StatusServiceUnavailable, "overloaded" }},
		{"completions 429", http.StatusOK, func(string, string) (int, string) { return http.StatusTooManyRequests, "rate limited" }},
		{"completion queued past its timeout", http.StatusOK, func(string, string) (int, string) {
			time.Sleep(400 * time.Millisecond)
			return http.StatusOK, chatOK
		}},
		{"models 503", http.StatusServiceUnavailable, nil},
		{"models 429", http.StatusTooManyRequests, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := serving(oneModel)
			if tc.complete != nil {
				f.complete = tc.complete
			}
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/models" && tc.models != http.StatusOK {
					http.Error(w, "busy", tc.models)
					return
				}
				f.ServeHTTP(w, r)
			})
			c, kc, leader := verifyWith(t, h, time.Now().Add(-restoredReadyHeldFor-time.Minute))
			considerOnce(c, leader, 10*time.Second)
			if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete {
				t.Fatalf("record = %v, want it verified on readiness: a busy edge is not a failed restore", d)
			}
			if by := verifiedBy(c); by != readinessBusy {
				t.Errorf("verified by %q, want %s", by, readinessBusy)
			}
		})
	}
}

// Major 1. Busy before the pods have held Ready long enough decides
// nothing: no failure at the request deadline.
func TestConsiderVerify_BusyBeforeTheReadinessHoldDecidesNothing(t *testing.T) {
	f := serving(oneModel)
	f.complete = func(string, string) (int, string) { return http.StatusServiceUnavailable, "overloaded" }
	c, kc, leader := verifyWith(t, f, time.Now().Add(-restoredRequestDeadline-time.Minute))
	considerOnce(c, leader, time.Second)
	if d := groupRecord(t, kc); d["state"] != criuGroupStateVerifying {
		t.Fatalf("record = %v, want it still being verified", d)
	}
}

// Major 1. A definite failure still fails: a restored engine refusing the
// connection, or a 5xx other than 503.
func TestConsiderVerify_DefiniteFailuresStillFail(t *testing.T) {
	t.Run("refused by a restored engine", func(t *testing.T) {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := l.Addr().String()
		_ = l.Close() // nothing listens there now
		srv := httptest.NewUnstartedServer(serving(oneModel))
		c, kc, leader := verifyWith(t, srv.Config.Handler, time.Now().Add(-restoredReadyHeldFor-time.Minute))
		_, port, _ := net.SplitHostPort(addr)
		pn, _ := strconv.Atoi(port)
		for _, n := range []string{"kimi-0", "kimi-1"} {
			p, _ := kc.CoreV1().Pods("fn").Get(context.Background(), n, metav1.GetOptions{})
			p.Spec.Containers[1].ReadinessProbe.HTTPGet.Port = intstr.FromInt32(int32(pn))
			if _, err := kc.CoreV1().Pods("fn").Update(context.Background(), p, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		considerOnce(c, leader, 10*time.Second)
		if d := groupRecord(t, kc); d["state"] != criuGroupStateRestoreFailed {
			t.Fatalf("record = %v, want a failed restore: the restored engine refuses", d)
		}
	})
	t.Run("HTTP 500", func(t *testing.T) {
		f := serving(oneModel)
		f.complete = func(string, string) (int, string) { return http.StatusInternalServerError, "engine step failed" }
		c, kc, leader := verifyWith(t, f, time.Now().Add(-restoredReadyHeldFor-time.Minute))
		considerOnce(c, leader, 10*time.Second)
		if d := groupRecord(t, kc); d["state"] != criuGroupStateRestoreFailed {
			t.Fatalf("record = %v, want a failed restore", d)
		}
	})
}

// Minor 1. GET /v1/models answering 400 or 501 is a port without the API,
// like 404 or 405: verified by readiness, not failed.
func TestConsiderVerify_Models400And501AreNoAPI(t *testing.T) {
	for _, code := range []int{http.StatusBadRequest, http.StatusNotImplemented} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/health" {
					w.WriteHeader(http.StatusOK)
					return
				}
				http.Error(w, "unsupported", code)
			})
			c, kc, leader := verifyWith(t, h, time.Now().Add(-restoredReadyHeldFor-time.Minute))
			considerOnce(c, leader, 10*time.Second)
			if d := groupRecord(t, kc); d["state"] != criuGroupStateComplete {
				t.Fatalf("record = %v, want it verified by readiness", d)
			}
			if by := verifiedBy(c); by != readinessNoAPI {
				t.Errorf("verified by %q, want %s", by, readinessNoAPI)
			}
		})
	}
}

// resetListener accepts connections and resets each at once.
func resetListener(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			if tc, ok := conn.(*net.TCPConn); ok {
				_ = tc.SetLinger(0)
			}
			_ = conn.Close()
		}
	}()
	return l.Addr().(*net.TCPAddr).Port
}

// declareOnly makes the fixture's restored pods serve nothing on a probe
// port, only declare port.
func declareOnly(t *testing.T, kc *fake.Clientset, port int, probe bool) {
	t.Helper()
	for _, n := range []string{"kimi-0", "kimi-1"} {
		p, _ := kc.CoreV1().Pods("fn").Get(context.Background(), n, metav1.GetOptions{})
		e := &p.Spec.Containers[1]
		e.ReadinessProbe = nil
		e.Ports = []corev1.ContainerPort{{ContainerPort: int32(port)}}
		if probe {
			e.ReadinessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(int32(port))}}}
		}
		if _, err := kc.CoreV1().Pods("fn").Update(context.Background(), p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
}

// Minor 1. With the edge unknown every restored pod is asked; one that
// resets the connection on a port it only declares (no probe names it:
// a side channel, not an HTTP API) has no API there, and is verified by
// readiness. On a probe's port the reset fails the restore.
func TestConsiderVerify_ResetOnADeclaredPortIsNoAPI(t *testing.T) {
	for _, probe := range []bool{false, true} {
		c, kc, leader := verifyWith(t, serving(oneModel), time.Now().Add(-restoredReadyHeldFor-time.Minute))
		declareOnly(t, kc, resetListener(t), probe)
		considerOnce(c, leader, 10*time.Second)
		d := groupRecord(t, kc)
		switch {
		case !probe && (d["state"] != criuGroupStateComplete || verifiedBy(c) != readinessNoAPI):
			t.Errorf("declared port: record = %v, verified by %q; want readiness-only", d, verifiedBy(c))
		case probe && d["state"] != criuGroupStateRestoreFailed:
			t.Errorf("probe port: record = %v, want a failed restore", d)
		}
	}
}

// Minor 2. One listed model answering 5xx does not fail an edge on which
// another generates: the batch goes to the models that generate, the
// others are logged. With none generating, the 5xx fails it.
func TestConsiderVerify_OneFailingModelDoesNotFailTheEdge(t *testing.T) {
	for _, goodToo := range []bool{true, false} {
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/health":
				w.WriteHeader(http.StatusOK)
			case "/v1/models":
				_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"good"},{"id":"broken"}]}`))
			default:
				var req struct {
					Model string `json:"model"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				if req.Model == "good" && goodToo {
					_, _ = w.Write([]byte(chatOK))
					return
				}
				http.Error(w, "model crashed", http.StatusInternalServerError)
			}
		})
		c, kc, leader := verifyWith(t, h, time.Now().Add(-restoredReadyHeldFor-time.Minute))
		considerOnce(c, leader, 10*time.Second)
		d := groupRecord(t, kc)
		switch {
		case goodToo && (d["state"] != criuGroupStateComplete || verifiedBy(c) != verifiedByRequests):
			t.Errorf("one model generates: record = %v, verified by %q; want verified by requests", d, verifiedBy(c))
		case !goodToo && d["state"] != criuGroupStateRestoreFailed:
			t.Errorf("none generates: record = %v, want a failed restore", d)
		}
	}
}
