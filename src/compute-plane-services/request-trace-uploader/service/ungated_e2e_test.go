// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/codes"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend/backendtest"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/config"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/internal/journalfs"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/service"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/telemetry"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/uploadertest"
)

const (
	gatedPath   = "/hook"
	ungatedPath = "/callback"
)

// postStatus sends an empty POST on a fresh connection and returns the
// status, or 0 when no response came.
func postStatus(url string) int {
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 2 * time.Second}
	resp, err := client.Post(url, "application/json", strings.NewReader("{}"))
	if err != nil {
		return 0
	}
	resp.Body.Close()
	return resp.StatusCode
}

// holdSpool takes the spool lock as another uploader would, so the
// uploader's startup waits for it until the test ends.
func holdSpool(t *testing.T, spool *uploadertest.Spool) {
	t.Helper()
	holder, err := journalfs.Open(context.Background(), journalfs.Config{
		SpoolDir: spool.Dir,
		StateDir: filepath.Join(spool.Dir, "request-trace-uploader-state"),
		Holder:   "old-uploader",
		LockWait: time.Second,
	}, journalfs.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = holder.Close() })
}

// runExtended runs the uploader until the test stops it and returns the
// stop function and a channel that gets Run's error.
func runExtended(t *testing.T, uploader *service.Uploader) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	exited := make(chan struct{})
	go func() { defer close(exited); done <- uploader.Run(ctx) }()
	// Stop Run and wait for it even when the test fails before it does.
	t.Cleanup(func() { cancel(); <-exited })
	return cancel, done
}

// While startup waits for another holder's spool lock, a path the extension
// serves outside the gate reaches its handler, and a gated path still gets
// 503 without reaching it.
func TestAnUngatedPathIsServedWhileStartupWaitsForTheSpool(t *testing.T) {
	spool, _ := spoolWith(t, []string{uploadertest.RequestEnd("a", 1)})
	holdSpool(t, spool)
	var gatedReached atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+gatedPath, func(w http.ResponseWriter, r *http.Request) { gatedReached.Store(true) })
	mux.HandleFunc("POST "+ungatedPath, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	health, base := listen(t)
	extra, extraURL := listen(t)
	uploader := newUploader(t, spool, backendtest.NewFake(), service.Options{
		Listener: health, ExtraListener: extra,
		Extension: service.Extension{Addr: "127.0.0.1:0", Handler: mux, UngatedPaths: []string{ungatedPath}},
	}, map[string]string{config.EnvDrainTimeout: "1s"})
	cancel, done := runExtended(t, uploader)
	waitFor(t, "liveness", func() bool { return statusOf(base+"/livez") == http.StatusOK })
	if got := statusOf(base + "/readyz"); got == http.StatusOK {
		t.Fatal("the uploader is ready while another holder has the spool")
	}
	if got := postStatus(extraURL + ungatedPath); got != http.StatusNoContent {
		t.Errorf("ungated path status = %d before the spool is held, want 204", got)
	}
	if got := postStatus(extraURL + gatedPath); got != http.StatusServiceUnavailable || gatedReached.Load() {
		t.Errorf("gated path status = %d, reached the handler %v; want 503 before the spool is held", got, gatedReached.Load())
	}
	cancel()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop during the spool lock wait")
	}
}

// A request on an ungated path is counted, timed and traced as any other
// extension request, and a panic there is handled the same way: no
// response, counted as an error.
func TestAnUngatedRequestIsCountedTracedAndGuardedLikeAnyOther(t *testing.T) {
	spool, _ := spoolWith(t, []string{uploadertest.RequestEnd("a", 1)})
	holdSpool(t, spool)
	recorder, provider := pinnedRecorder(t)
	metrics := newMetrics(t)
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+gatedPath, func(w http.ResponseWriter, r *http.Request) {})
	mux.HandleFunc("POST "+ungatedPath, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("POST /panics", func(w http.ResponseWriter, r *http.Request) { panic("ungated handler failed") })
	health, base := listen(t)
	extra, extraURL := listen(t)
	uploader := newUploader(t, spool, backendtest.NewFake(), service.Options{
		Listener: health, ExtraListener: extra, Metrics: metrics, Tracer: provider.Tracer("test"),
		Extension: service.Extension{Addr: "127.0.0.1:0", Handler: mux, UngatedPaths: []string{ungatedPath, "/panics"}},
	}, map[string]string{config.EnvDrainTimeout: "1s"})
	cancel, done := runExtended(t, uploader)
	waitFor(t, "liveness", func() bool { return statusOf(base+"/livez") == http.StatusOK })
	for path, want := range map[string]int{ungatedPath: http.StatusNoContent, gatedPath: http.StatusServiceUnavailable, "/panics": 0} {
		if got := postStatus(extraURL + path); got != want {
			t.Errorf("POST %s status = %d, want %d", path, got, want)
		}
	}
	cancel()
	<-done
	for status, want := range map[string]float64{"2xx": 1, "5xx": 1, "error": 1} {
		labels := telemetry.Labels{"status": status}
		if got, _ := metrics.Value(telemetry.ExtraListenerRequests, labels); got != want {
			t.Errorf("extra_listener_requests{status=%s} = %v, want %v", status, got, want)
		}
		if count, _, _ := metrics.Histogram(telemetry.ExtraListenerRequestDuration, labels); float64(count) != want {
			t.Errorf("extra_listener_request.duration{status=%s} count = %d, want %v", status, count, want)
		}
	}
	statuses := map[string]codes.Code{}
	for _, span := range spansNamed(recorder, "request-trace-uploader.extension_request") {
		for _, kv := range span.Attributes() {
			if kv.Key == "status" {
				statuses[kv.Value.AsString()] = span.Status().Code
			}
		}
	}
	if code, ok := statuses["2xx"]; !ok || code == codes.Error {
		t.Errorf("2xx span: present %v, status %v; want present without error", ok, code)
	}
	if code, ok := statuses["error"]; !ok || code != codes.Error {
		t.Errorf("panic span: present %v, status %v; want an error span", ok, code)
	}
}

// statusHook runs a function before each status call, so a test can act
// while the drain's final pass polls.
type statusHook struct {
	*backendtest.Fake
	before func()
}

func (s statusHook) Status(ctx context.Context, id string) (backend.Status, error) {
	s.before()
	return s.Fake.Status(ctx, id)
}

// At the stop request a gated path gets 503 at once, while an ungated path
// is still served through the drain wait, past the point where the gated
// requests' listener time ends, and through the final pass. Once Run
// returns, the listener refuses connections.
func TestAnUngatedPathIsServedUntilRunReturns(t *testing.T) {
	spool, _ := spoolWith(t)
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+gatedPath, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("POST "+ungatedPath, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	health, base := listen(t)
	extra, extraURL := listen(t)
	var stopping atomic.Bool
	var finalMu sync.Mutex
	finalPass := map[string]int{}
	client := statusHook{Fake: backendtest.NewFake(), before: func() {
		if !stopping.Load() {
			return
		}
		finalMu.Lock()
		defer finalMu.Unlock()
		finalPass[ungatedPath] = postStatus(extraURL + ungatedPath)
		finalPass[gatedPath] = postStatus(extraURL + gatedPath)
	}}
	// The listener's time for gated requests ends by 2 s, half the drain
	// timeout; the minimum wait keeps the drain waiting until 3 s.
	uploader := newUploader(t, spool, client, service.Options{
		Listener: health, ExtraListener: extra,
		Extension: service.Extension{Addr: "127.0.0.1:0", Handler: mux, UngatedPaths: []string{ungatedPath}},
	}, map[string]string{
		config.EnvScanInterval: "1h", config.EnvStatusInterval: "1h",
		config.EnvDrainTimeout: "4s", config.EnvDrainQuiet: "1s", config.EnvDrainMinWait: "3s",
	})
	cancel, done := runExtended(t, uploader)
	waitFor(t, "readiness", func() bool { return statusOf(base+"/readyz") == http.StatusOK })
	// A segment that closes now is taken during the drain wait, so the
	// final pass polls its job.
	spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("next-active", 2)).Bytes())

	stopping.Store(true)
	stopped := time.Now()
	cancel()
	if got := postStatus(extraURL + gatedPath); got != http.StatusServiceUnavailable {
		t.Errorf("gated path status = %d after the stop request, want 503", got)
	}
	type answer struct {
		at     time.Duration
		status int
	}
	var answers []answer
	polled := make(chan struct{})
	returned := make(chan struct{})
	go func() {
		defer close(polled)
		for {
			select {
			case <-returned:
				return
			default:
			}
			if status := postStatus(extraURL + ungatedPath); status != 0 {
				answers = append(answers, answer{time.Since(stopped), status})
			}
			time.Sleep(25 * time.Millisecond)
		}
	}()
	err := <-done
	close(returned)
	<-polled
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v", err)
	}
	lateServed := false
	for _, a := range answers {
		if a.status != http.StatusNoContent {
			t.Errorf("ungated path status = %d at %v after the stop request, want 204", a.status, a.at)
		}
		lateServed = lateServed || (a.status == http.StatusNoContent && a.at >= 2500*time.Millisecond)
	}
	if !lateServed {
		t.Errorf("no ungated request served 2.5 s or more after the stop request, while the drain still waited; got %v", answers)
	}
	finalMu.Lock()
	if finalPass[ungatedPath] != http.StatusNoContent || finalPass[gatedPath] != http.StatusServiceUnavailable {
		t.Errorf("during the final pass: %v, want the ungated path 204 and the gated path 503", finalPass)
	}
	finalMu.Unlock()
	if conn, err := net.DialTimeout("tcp", strings.TrimPrefix(extraURL, "http://"), time.Second); err == nil {
		conn.Close()
		t.Error("the extension's listener still takes connections after Run returned")
	}
}

// An ungated handler still running when Run ends is cut off within what is
// left of the drain timeout: Run returns and the request gets no response.
func TestAnUngatedHandlerStillRunningWhenRunEndsIsCutOff(t *testing.T) {
	spool, _ := spoolWith(t)
	var started atomic.Bool
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+ungatedPath, func(w http.ResponseWriter, r *http.Request) {
		started.Store(true)
		<-release
	})
	health, base := listen(t)
	extra, extraURL := listen(t)
	uploader := newUploader(t, spool, backendtest.NewFake(), service.Options{
		Listener: health, ExtraListener: extra,
		Extension: service.Extension{Addr: "127.0.0.1:0", Handler: mux, UngatedPaths: []string{ungatedPath}},
	}, map[string]string{
		config.EnvScanInterval: "1h", config.EnvStatusInterval: "1h",
		config.EnvDrainTimeout: "2s", config.EnvDrainQuiet: "500ms", config.EnvDrainMinWait: "1s",
	})
	cancel, done := runExtended(t, uploader)
	waitFor(t, "readiness", func() bool { return statusOf(base+"/readyz") == http.StatusOK })
	stopped := time.Now()
	cancel()
	// Sent during the drain, so only an ungated path reaches the handler.
	posted := blockedPost(t, extraURL+ungatedPath)
	waitFor(t, "the ungated request to reach its handler", started.Load)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
	// The drain waits about 1 s; the last stop takes what is left of the
	// 2 s drain timeout, so the pod's grace period still covers Run.
	if ran := time.Since(stopped); ran > 2500*time.Millisecond {
		t.Errorf("Run returned %v after the stop request, want within the 2 s drain timeout", ran)
	}
	select {
	case err := <-posted:
		if err == nil {
			t.Fatal("the stuck ungated request got a response, want its connection closed")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the stuck ungated request is still open after Run returned")
	}
}

// slowCloseListener hands out connections whose Close waits before it
// closes, so a test sees what the server sends while a close is under way.
// closing is closed when the first Close begins.
type slowCloseListener struct {
	net.Listener
	delay   time.Duration
	closing chan struct{}
	once    *sync.Once
}

func (l slowCloseListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &slowCloseConn{Conn: conn, l: l}, nil
}

type slowCloseConn struct {
	net.Conn
	l slowCloseListener
}

func (c *slowCloseConn) Close() error {
	c.l.once.Do(func() { close(c.l.closing) })
	time.Sleep(c.l.delay)
	return c.Conn.Close()
}

// sendOn writes one empty POST on conn and reads its response, or returns
// the error that ended the read.
func sendOn(conn net.Conn, reader *bufio.Reader, path string) (int, error) {
	if _, err := fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: test\r\nContent-Length: 0\r\n\r\n", path); err != nil {
		return 0, err
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	resp, err := http.ReadResponse(reader, nil)
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	return resp.StatusCode, nil
}

// cutBesideUngated runs an uploader whose extension serves gatedPath with
// gated, which gets a channel closed when a connection begins to close,
// and the ungated path, whose handler answers 204 after ungatedDelay. Its
// listener's connections close slowly. It returns the listener's address,
// a channel closed when the gated handler starts, and the stop function
// and Run's result. The gated requests are cut off about 1 s after the
// stop, and the drain keeps the listener serving the ungated path until
// about 3 s.
func cutBesideUngated(t *testing.T, gated func(w http.ResponseWriter, r *http.Request, closing <-chan struct{}), ungatedDelay time.Duration) (addr string, gatedStarted <-chan struct{}, stop context.CancelFunc, done <-chan error) {
	t.Helper()
	spool, _ := spoolWith(t)
	started := make(chan struct{})
	var once sync.Once
	health, base := listen(t)
	extra, _ := listen(t)
	slow := slowCloseListener{Listener: extra, delay: 300 * time.Millisecond, closing: make(chan struct{}), once: &sync.Once{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+gatedPath, func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(started) })
		gated(w, r, slow.closing)
	})
	mux.HandleFunc("POST "+ungatedPath, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(ungatedDelay)
		w.WriteHeader(http.StatusNoContent)
	})
	uploader := newUploader(t, spool, backendtest.NewFake(), service.Options{
		Listener: health, ExtraListener: slow,
		Extension: service.Extension{Addr: "127.0.0.1:0", Handler: mux, UngatedPaths: []string{ungatedPath}},
	}, map[string]string{
		config.EnvScanInterval: "1h", config.EnvStatusInterval: "1h",
		config.EnvDrainTimeout: "4s", config.EnvDrainQuiet: "1s", config.EnvDrainMinWait: "3s",
	})
	stop, done = runExtended(t, uploader)
	waitFor(t, "readiness", func() bool { return statusOf(base+"/readyz") == http.StatusOK })
	return extra.Addr().String(), started, stop, done
}

// returnsOnCancel is a gated handler that returns, writing nothing, as soon
// as its context ends.
func returnsOnCancel(w http.ResponseWriter, r *http.Request, _ <-chan struct{}) {
	<-r.Context().Done()
}

// cutOffResponse sends one gated request on a new connection, stops the
// uploader once the handler has started, and returns the status the cut-off
// request got, or 0 with the error that ended it.
func cutOffResponse(t *testing.T, gated func(http.ResponseWriter, *http.Request, <-chan struct{})) (int, error) {
	t.Helper()
	addr, started, stop, done := cutBesideUngated(t, gated, 0)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	type result struct {
		status int
		err    error
	}
	got := make(chan result, 1)
	go func() {
		status, err := sendOn(conn, bufio.NewReader(conn), gatedPath)
		got <- result{status, err}
	}()
	<-started
	stop()
	r := <-got
	<-done
	return r.status, r.err
}

// A gated request cut off beside an ungated path gets no response, however
// its handler ends: its connection closes before the handler learns of the
// cutoff, and the request does not end while the cutoff is under way.
func TestAGatedRequestCutOffBesideAnUngatedPathGetsNoResponse(t *testing.T) {
	for name, gated := range map[string]func(http.ResponseWriter, *http.Request, <-chan struct{}){
		// Its implicit 200 never reaches the client.
		"a handler that returns as soon as its context ends": returnsOnCancel,
		// What it writes and flushes on cancellation is never sent.
		"a handler that answers as soon as its context ends": func(w http.ResponseWriter, r *http.Request, _ <-chan struct{}) {
			<-r.Context().Done()
			w.WriteHeader(http.StatusNoContent)
			_ = http.NewResponseController(w).Flush()
		},
		// One that returns on its own just as the cutoff begins still
		// sends nothing: the request ends only once the cutoff is done.
		"a handler that returns as the cutoff begins": func(w http.ResponseWriter, r *http.Request, closing <-chan struct{}) {
			<-closing
		},
	} {
		t.Run(name, func(t *testing.T) {
			if status, err := cutOffResponse(t, gated); err == nil {
				t.Errorf("the cut-off gated request got status %d, want no response", status)
			}
		})
	}
}

// A gated request's cutoff never closes its connection under a later
// request: if the cut-off request was answered, an ungated request sent
// next on the same kept-alive connection is answered too.
func TestAGatedCutoffNeverClosesALaterRequestOnTheSameConnection(t *testing.T) {
	addr, started, stop, done := cutBesideUngated(t, returnsOnCancel, 500*time.Millisecond)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	reader := bufio.NewReader(conn)
	got := make(chan error, 1)
	go func() {
		_, err := sendOn(conn, reader, gatedPath)
		got <- err
	}()
	<-started
	stop()
	if err := <-got; err == nil {
		if status, err := sendOn(conn, reader, ungatedPath); err != nil {
			t.Errorf("an ungated request on the cut-off request's kept-alive connection was cut short: %v", err)
		} else if status != http.StatusNoContent {
			t.Errorf("ungated request on the kept-alive connection got %d, want 204", status)
		}
	}
	// A new connection is served as usual.
	if status := postStatus("http://" + addr + ungatedPath); status != http.StatusNoContent {
		t.Errorf("ungated request on a new connection got %d, want 204", status)
	}
	<-done
}
