// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/runtime"
)

// startSleeper starts a process that runs until killed, as a server
// would, and returns it with its done channel.
func startSleeper(t *testing.T) (*exec.Cmd, chan struct{}) {
	t.Helper()
	cmd := exec.Command("sleep", "30")
	waited, err := startPinned(cmd)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { <-waited; close(done) }()
	t.Cleanup(func() { _ = cmd.Process.Kill(); <-done })
	return cmd, done
}

// A renewal that waited for the lock past the server's time does not
// extend it: the clock is read once the lock is held.
func TestPodServes_RenewReadsTheClockUnderTheLock(t *testing.T) {
	cmd, done := startSleeper(t)
	srv := &railsPodServe{pod: "u1", ns: "tenant-a", addr: "[fdcd::1]:9890", until: time.Now().Add(100 * time.Millisecond),
		size: 1 << 30, cmd: cmd, done: done}
	s := &railsPodServes{m: map[string]*railsPodServe{"ck": srv}}
	s.mu.Lock()
	type result struct{ ok, expired bool }
	got := make(chan result, 1)
	go func() {
		_, ok, expired := s.renew("ck", srv, time.Now().Add(time.Hour))
		got <- result{ok, expired}
	}()
	time.Sleep(300 * time.Millisecond) // past srv.until, the renewal waiting for the lock
	s.mu.Unlock()
	r := <-got
	if r.ok || !r.expired {
		t.Errorf("renewed=%v expired=%v, want a server whose time passed during the lock wait not renewed", r.ok, r.expired)
	}
}

// The stderr kept of a process is its tail, so its final error line is
// reported however much it wrote before.
func TestLimitedBuffer_KeepsTheTail(t *testing.T) {
	var b bytes.Buffer
	l := &limitedBuffer{buf: &b, max: 1 << 10}
	for range 200 {
		if n, err := l.Write([]byte("progress line, long enough to fill the buffer\n")); err != nil || n != 46 {
			t.Fatalf("write: %d %v", n, err)
		}
	}
	_, _ = l.Write([]byte("bind [fdcd::1]:9890: Cannot assign requested address\n"))
	if b.Len() > 1<<10 {
		t.Errorf("kept %d bytes, max %d", b.Len(), 1<<10)
	}
	if got := strings.TrimSpace(lastLine(b.String())); got != "bind [fdcd::1]:9890: Cannot assign requested address" {
		t.Errorf("last line %q, want the final error", got)
	}
	// One write larger than the buffer keeps its own tail.
	b.Reset()
	big := strings.Repeat("a", 3<<10) + "\nlast\n"
	if n, _ := l.Write([]byte(big)); n != len(big) {
		t.Errorf("wrote %d, want %d", n, len(big))
	}
	if b.Len() != 1<<10 || strings.TrimSpace(lastLine(b.String())) != "last" {
		t.Errorf("kept %d bytes ending %q", b.Len(), lastLine(b.String()))
	}
}

// stubPodNICs makes startPodServe find pod's NICs at once, running during
// before returning them.
func stubPodNICs(t *testing.T, during func()) {
	t.Helper()
	old := railsPodNetnsNICs
	t.Cleanup(func() { railsPodNetnsNICs = old })
	railsPodNetnsNICs = func(*Agent, context.Context, *corev1.Pod) (railsProc, []railsNIC, error) {
		if during != nil {
			during()
		}
		return railsProc{pid: 99, container: "0123456789abcdef"}, []railsNIC{{dev: "mlx5_0", addr: net.ParseIP("fdcd::1")}}, nil
	}
}

// The production start path reads the pod's namespace's scope again after
// the wait for its NICs: a namespace that left the checkpoint's scope
// during that wait gets no server. Fails if the check is removed or moved
// above the NIC wait (the start then goes on and fails on the missing
// rails secret instead).
func TestStartPodServe_RechecksTheScopeAfterTheNICWait(t *testing.T) {
	c := newRailsCluster(t)
	a, _ := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	var left atomic.Bool
	stubPodNICs(t, func() { left.Store(true) })
	scopeOf := func(string) (string, error) {
		if left.Load() {
			return "the capture belongs to another tenant scope", nil
		}
		return "", nil
	}
	pod := nicWorker("decode", "node-A", 4, corev1.PodRunning)
	pod.Namespace = "tenant-a"
	srv, err := a.startPodServe(t.Context(), pod, "ck", 0, time.Now().Add(time.Minute), 1<<30, scopeOf)
	if srv != nil || err == nil || !strings.Contains(err.Error(), "another tenant scope") {
		t.Errorf("server %v, error %v; want the start refused on the scope read after the NIC wait", srv, err)
	}
}

// blockingRuntime's container lookups wait until their context ends.
type blockingRuntime struct{ runtime.Runtime }

func (blockingRuntime) FindContainerByPod(ctx context.Context, _, _, _ string) (*runtime.ContainerInfo, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// The preparation of a server (the rails-tools lookup) ends with the
// request: a stalled lookup does not hold the start, and its slot, once the
// fetcher has gone.
func TestStartPodServe_PreparationEndsWithTheRequest(t *testing.T) {
	c := newRailsCluster(t)
	a, _ := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	a.config.Rails.SecretFile = filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(a.config.Rails.SecretFile, []byte("0123456789abcdef0123"), 0o600); err != nil {
		t.Fatal(err)
	}
	a.runtime = blockingRuntime{}
	stubPodNICs(t, nil)
	in := func(string) (string, error) { return "", nil }
	pod := nicWorker("decode", "node-A", 4, corev1.PodRunning)
	ctx, cancel := context.WithCancel(t.Context())
	errc := make(chan error, 1)
	go func() {
		_, err := a.startPodServe(ctx, pod, "ck", 0, time.Now().Add(time.Minute), 1<<30, in)
		errc <- err
	}()
	time.Sleep(200 * time.Millisecond)
	cancel()
	select {
	case err := <-errc:
		if err == nil {
			t.Error("a start whose request ended returned no error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the rails-tools lookup outlived the request")
	}
}

// A starting server whose claim passes before it listens is killed then,
// not at the end of the readiness wait.
func TestWaitPodServeListening_EndsAtTheClaim(t *testing.T) {
	defer func(d time.Duration) { railsNetnsServeReady = d }(railsNetnsServeReady)
	railsNetnsServeReady = 20 * time.Second
	cmd, done := startSleeper(t)
	srv := &railsPodServe{cmd: cmd, done: done, until: time.Now().Add(300 * time.Millisecond)}
	t0 := time.Now()
	var stderr bytes.Buffer
	err := waitPodServeListening(t.Context(), srv, filepath.Join(t.TempDir(), "never.ready"), &stderr)
	if err == nil || !strings.Contains(err.Error(), "claim ended") {
		t.Errorf("error %v, want the claim's end", err)
	}
	if d := time.Since(t0); d > 3*time.Second {
		t.Errorf("returned after %s, want soon after the claim's end", d)
	}
	select {
	case <-done:
	default:
		t.Error("the starting server was left running")
	}
}

// askingSource answers every pod-serve request with 409 (no pod serves),
// counting them, and proxies the rest to the peer agent at peerURL.
func askingSource(t *testing.T, peerURL string) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var asked atomic.Int32
	target, _ := url.Parse(peerURL)
	proxy := httputil.NewSingleHostReverseProxy(target)
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/rails/pod-serve/") {
			asked.Add(1)
			http.Error(w, "no pod of the scope serves yet", http.StatusConflict)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(src.Close)
	return src, &asked
}

// A source node whose only tenant pod is on the host network is not waited
// for: the source never serves from such a pod.
func TestFetchOverRails_PodNICsDoesNotWaitOnAHostNetworkSource(t *testing.T) {
	defer func(w, e time.Duration) { railsPodSourceWait, railsPodSourceRetry = w, e }(railsPodSourceWait, railsPodSourceRetry)
	railsPodSourceWait, railsPodSourceRetry = 2*time.Second, 50*time.Millisecond
	alwaysWaitForPodSources(t)
	peerURL, id, _ := newPeerAgent(t)
	src, asked := askingSource(t, peerURL)
	hostNet := nicWorker("prefill-src", "node-A", 4, corev1.PodRunning) // not Ready: starting
	hostNet.Spec.HostNetwork = true
	c := newRailsCluster(t, nicNode("receiver-node", 4), nicNode("node-A", 4),
		nicWorker("decode", "receiver-node", 4, corev1.PodRunning), hostNet)
	a, dir := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	local := filepath.Join(dir, id)
	if err := os.MkdirAll(local, 0o755); err != nil {
		t.Fatal(err)
	}
	ctx := withRailsPod(t.Context(), nicWorker("decode", "receiver-node", 4, corev1.PodRunning))
	_ = a.fetchOverRails(ctx, id, local, []peerInfo{{NodeName: "node-A", AgentURL: src.URL}})
	if n := asked.Load(); n != 1 {
		t.Errorf("asked %d times, want once", n)
	}
}

// A short positive wait still holds asks after the first: the pause
// between asks is shortened to fit it.
func TestFetchOverRails_PodNICsAsksAgainWithinAShortWait(t *testing.T) {
	defer func(w, e time.Duration) { railsPodSourceWait, railsPodSourceRetry = w, e }(railsPodSourceWait, railsPodSourceRetry)
	railsPodSourceWait, railsPodSourceRetry = time.Second, 10*time.Second
	alwaysWaitForPodSources(t)
	peerURL, id, _ := newPeerAgent(t)
	src, asked := askingSource(t, peerURL)
	c := newRailsCluster(t, nicNode("receiver-node", 4), nicNode("node-A", 4),
		nicWorker("decode", "receiver-node", 4, corev1.PodRunning), nicWorker("prefill-src", "node-A", 4, corev1.PodRunning))
	a, dir := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	local := filepath.Join(dir, id)
	if err := os.MkdirAll(local, 0o755); err != nil {
		t.Fatal(err)
	}
	ctx := withRailsPod(t.Context(), nicWorker("decode", "receiver-node", 4, corev1.PodRunning))
	t0 := time.Now()
	_ = a.fetchOverRails(ctx, id, local, []peerInfo{{NodeName: "node-A", AgentURL: src.URL}})
	if n := asked.Load(); n < 2 {
		t.Errorf("asked %d times within a 1 s wait, want more than once", n)
	}
	if d := time.Since(t0); d > 8*time.Second {
		t.Errorf("the fetch took %s, past the wait", d)
	}
	if got := podSourceRetry(8 * time.Second); got != 2*time.Second {
		t.Errorf("pause within an 8 s wait %s, want 2s", got)
	}
}
